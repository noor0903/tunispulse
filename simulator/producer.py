import argparse
import json
import random
import time
from datetime import datetime, timedelta

from kafka import KafkaProducer

from generator import load_zones, make_events


def main():
    parser = argparse.ArgumentParser(description="Producteur Kafka TunisPulse")
    parser.add_argument("--bootstrap", default="localhost:29092", help="adresse de Kafka")
    parser.add_argument("--seed", type=int, default=42, help="graine aléatoire")
    parser.add_argument("--rate", type=float, default=10.0, help="messages par seconde")
    parser.add_argument("--ticks", type=int, default=0, help="nombre de pas (0 = infini)")
    parser.add_argument("--start", default=None, help="date simulée de départ (défaut : maintenant)")
    parser.add_argument("--step-min", type=int, default=1, help="minutes simulées par pas")
    args = parser.parse_args()

    rng = random.Random(args.seed)
    zones = load_zones()
    if args.start:
        ts = datetime.fromisoformat(args.start)
    else:
        ts = datetime.now().replace(second=0, microsecond=0)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    delay = 1.0 / args.rate if args.rate > 0 else 0
    n = 0       # compteur d'événements (pour event_id)
    sent = 0    # messages envoyés
    tick = 0
    try:
        while args.ticks == 0 or tick < args.ticks:
            for zone in zones:
                n += 1
                traffic, air, weather = make_events(ts, zone, rng, n)
                for topic, msg in (("traffic", traffic),
                                   ("air_quality", air),
                                   ("weather", weather)):
                    producer.send(topic, key=zone["name"], value=msg)
                    sent += 1
                    time.sleep(delay)
            tick += 1
            print(f"pas {tick} (heure simulée {ts.isoformat()}) : {sent} messages envoyés")
            ts += timedelta(minutes=args.step_min)
    except KeyboardInterrupt:
        print("Arrêt demandé")
    finally:
        producer.flush()
        producer.close()
        print(f"Terminé : {sent} messages envoyés")


if __name__ == "__main__":
    main()