"""Test de bout en bout : injecte un accident via « control » et attend l'alerte dans « alerts ».
Code de sortie : 0 = alerte reçue, 1 = pas d'alerte avant le délai."""
import argparse
import json
import sys
import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:29092")
    p.add_argument("--zone", default="Lac 1")
    p.add_argument("--timeout", type=int, default=180, help="secondes d'attente de l'alerte")
    args = p.parse_args()

    consumer = KafkaConsumer(bootstrap_servers=args.bootstrap, enable_auto_commit=False,
                             value_deserializer=lambda b: json.loads(b.decode("utf-8")))
    parts = [TopicPartition("alerts", i) for i in (consumer.partitions_for_topic("alerts") or [])]
    if not parts:
        print("ÉCHEC : topic « alerts » introuvable")
        return 1
    consumer.assign(parts)
    consumer.seek_to_end(*parts)
    consumer.poll(timeout_ms=500)

    producer = KafkaProducer(bootstrap_servers=args.bootstrap,
                             value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    producer.send("control", {"scenario": "accident", "zone": args.zone, "duration_min": 15})
    producer.flush()
    t0 = time.time()
    print(f"Accident injecté sur {args.zone} : attente de l'alerte (max {args.timeout} s)...")

    while time.time() - t0 < args.timeout:
        for records in consumer.poll(timeout_ms=1000).values():
            for m in records:
                a = m.value
                if a.get("type") == "accident" and a.get("zone") == args.zone:
                    print(f"RÉUSSI : alerte « accident » reçue au bout de {time.time() - t0:.0f} s "
                          f"(gravité {a.get('gravite')}, heure simulée {a.get('ts')})")
                    return 0
    print("ÉCHEC : aucune alerte reçue (le scoring et le simulateur tournent-ils ?)")
    return 1


if __name__ == "__main__":
    sys.exit(main())