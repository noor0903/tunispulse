import argparse
import json

from kafka import KafkaProducer

parser = argparse.ArgumentParser(description="Envoie une commande au simulateur (topic control)")
parser.add_argument("scenario", help="accident, rain, pollution, sensor_fault ou local_event")
parser.add_argument("--zone", default="ALL", help='nom de zone ou "ALL"')
parser.add_argument("--duration", type=int, default=10, help="durée en minutes simulées")
parser.add_argument("--mode", default=None, help="pour sensor_fault : null, frozen ou outlier")
parser.add_argument("--bootstrap", default="localhost:29092")
args = parser.parse_args()

cmd = {"scenario": args.scenario, "zone": args.zone,
       "duration_min": args.duration, "params": {}}
if args.mode:
    cmd["params"]["mode"] = args.mode

producer = KafkaProducer(
    bootstrap_servers=args.bootstrap,
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
)
producer.send("control", value=cmd)
producer.flush()
print("Envoyé :", cmd)