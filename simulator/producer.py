import argparse
import json
import random
import time
from datetime import datetime, timedelta

from kafka import KafkaConsumer, KafkaProducer

from generator import load_zones, make_events
from scenarios import SCENARIO_TYPES, ScenarioManager


def parse_inject(text):
    """'3:accident:Lac 1:10' ou '3:sensor_fault:Ariana:5:outlier'
    = au pas n°3, scénario dans la zone, pendant N minutes (mode facultatif)."""
    parts = text.split(":")
    if len(parts) < 4:
        raise argparse.ArgumentTypeError("format attendu : pas:type:zone:durée[:mode]")
    tick, kind, zone, duration = parts[:4]
    if kind not in SCENARIO_TYPES:
        raise argparse.ArgumentTypeError(f"scénario inconnu : {kind} ({SCENARIO_TYPES})")
    params = {"mode": parts[4]} if len(parts) > 4 else {}
    return int(tick), kind, zone, int(duration), params


def maybe_missing(topic, msg, rng, rate):
    """Avec une probabilité 'rate', met une valeur à None (valeur manquante)."""
    if rate <= 0 or rng.random() >= rate:
        return msg
    msg = dict(msg)
    field = {"traffic": "avg_speed_kmh", "air_quality": "pm25", "weather": "temp_c"}[topic]
    msg[field] = None
    return msg


def decode_control(raw):
    """Décode un message du topic control ; un message invalide devient {}."""
    try:
        value = json.loads(raw.decode("utf-8"))
        return value if isinstance(value, dict) else {}
    except (ValueError, UnicodeDecodeError):
        return {}


def read_control(consumer):
    """Retourne la liste des commandes arrivées dans 'control'."""
    commands = []
    for records in consumer.poll(timeout_ms=300).values():
        for record in records:
            commands.append(record.value)
    return commands


def main():
    parser = argparse.ArgumentParser(description="Producteur Kafka TunisPulse")
    parser.add_argument("--bootstrap", default="localhost:29092", help="adresse de Kafka")
    parser.add_argument("--seed", type=int, default=42, help="graine aléatoire")
    parser.add_argument("--rate", type=float, default=10.0, help="messages par seconde")
    parser.add_argument("--ticks", type=int, default=0, help="nombre de pas (0 = infini)")
    parser.add_argument("--start", default=None, help="date simulée de départ (défaut : maintenant)")
    parser.add_argument("--step-min", type=int, default=1, help="minutes simulées par pas")
    parser.add_argument("--inject", action="append", default=[], type=parse_inject,
                        help='scénario "pas:type:zone:durée_min", répétable')
    parser.add_argument("--dup-rate", type=float, default=0.02, help="proportion de doublons")
    parser.add_argument("--late-rate", type=float, default=0.03, help="proportion de messages en retard")
    parser.add_argument("--late-ticks", type=int, default=3, help="retard (en pas) des messages en retard")
    parser.add_argument("--missing-rate", type=float, default=0.01, help="proportion de valeurs manquantes")
    args = parser.parse_args()

    rng = random.Random(args.seed)            # flux de base
    imp_rng = random.Random(args.seed + 1)    # imperfections (indépendantes du flux de base)
    zones = load_zones()
    zone_names = {z["name"] for z in zones}
    if args.start:
        ts = datetime.fromisoformat(args.start)
    else:
        ts = datetime.now().replace(second=0, microsecond=0)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    consumer = KafkaConsumer(
        "control",
        bootstrap_servers=args.bootstrap,
        auto_offset_reset="latest",          # on ne lit que les nouvelles commandes
        value_deserializer=decode_control,
    )
    consumer.poll(timeout_ms=1000)           # démarre l'abonnement avant la boucle
    print("Simulateur démarré, à l'écoute du topic control (Ctrl+C pour arrêter)")

    manager = ScenarioManager()
    state = {"delay": 1.0 / args.rate if args.rate > 0 else 0}
    counters = {"sent": 0}
    late_buffer = []   # (pas de livraison, topic, clé, message)

    def send(topic, key, msg):
        producer.send(topic, key=key, value=msg)
        counters["sent"] += 1
        time.sleep(state["delay"])

    n = 0
    tick = 0
    try:
        while args.ticks == 0 or tick < args.ticks:
            tick += 1

            # 1) scénarios demandés en ligne de commande pour ce pas
            for t, kind, zone_name, duration, params in args.inject:
                if t == tick:
                    inc = manager.inject(kind, zone_name, ts, duration, **params)
                    print(f"  >> scénario injecté : {kind} sur {zone_name}, "
                          f"{inc.start.time()} -> {inc.end.time()}")

            # 1b) commandes reçues dans le topic control
            for cmd in read_control(consumer):
                kind = cmd.get("scenario")
                if kind in SCENARIO_TYPES:
                    zone_name = cmd.get("zone", "ALL")
                    if zone_name != "ALL" and zone_name not in zone_names:
                        print(f"  >> commande ignorée : zone inconnue ({zone_name})")
                        continue
                    inc = manager.inject(kind, zone_name, ts, int(cmd.get("duration_min", 10)),
                                         **cmd.get("params", {}))
                    print(f"  >> scénario reçu via control : {kind} sur {zone_name}, "
                          f"{inc.start.time()} -> {inc.end.time()}")
                if "rate" in cmd:
                    new_rate = float(cmd["rate"])
                    if new_rate > 0:
                        state["delay"] = 1.0 / new_rate
                        print(f"  >> nouveau débit : {new_rate} messages/s")

            # 2) messages en retard qui arrivent maintenant
            ready = [m for m in late_buffer if m[0] <= tick]
            late_buffer = [m for m in late_buffer if m[0] > tick]
            for _, topic, key, msg in ready:
                send(topic, key, msg)

            # 3) événements du pas courant
            for zone in zones:
                n += 1
                active = manager.active_for(ts, zone["name"])
                traffic, air, weather = make_events(ts, zone, rng, n, active, manager.last_traffic)
                for topic, msg in (("traffic", traffic),
                                   ("air_quality", air),
                                   ("weather", weather)):
                    msg = maybe_missing(topic, msg, imp_rng, args.missing_rate)
                    if imp_rng.random() < args.late_rate:
                        late_buffer.append((tick + args.late_ticks, topic, zone["name"], msg))
                        continue
                    send(topic, zone["name"], msg)
                    if imp_rng.random() < args.dup_rate:
                        send(topic, zone["name"], msg)   # doublon

            print(f"pas {tick} (heure simulée {ts.isoformat()}) : {counters['sent']} messages envoyés")
            ts += timedelta(minutes=args.step_min)

        for _, topic, key, msg in late_buffer:   # derniers messages en retard
            send(topic, key, msg)
    except KeyboardInterrupt:
        print("Arrêt demandé")
    finally:
        producer.flush()
        producer.close()
        consumer.close()
        print(f"Terminé : {counters['sent']} messages envoyés")
        print("Journal des incidents : data/incidents.jsonl")


if __name__ == "__main__":
    main()