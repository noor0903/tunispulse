"""Test de charge TunisPulse.

1) Hors ligne : débit du générateur et du détecteur d'anomalies (événements/seconde).
2) Kafka      : le producteur monte en débit (paliers) vers un topic dédié « loadtest »
                (les vrais topics ne sont pas touchés) ; on mesure le débit réellement
                atteint et la latence d'acquittement du broker (p50 / p95).

Usage :
    python tests/load_test.py --offline
    python tests/load_test.py --rates 50,200,500,1000 --duration 10
Résultat : ml/reports/load_test.json
"""
import argparse
import json
import random
import statistics
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "simulator"))
sys.path.insert(0, str(ROOT / "ml"))

from generator import load_zones, make_events          # noqa: E402
from anomaly import StreamingDetector                   # noqa: E402


def offline_benchmark(n_ticks=2000):
    zones = load_zones()
    rng = random.Random(42)
    ts = datetime(2026, 12, 7, 7, 0)
    events = []
    t0 = time.perf_counter()
    for _ in range(n_ticks):
        for z in zones:
            events.extend(make_events(ts, z, rng, len(events)))
        ts += timedelta(minutes=1)
    gen_s = time.perf_counter() - t0

    det = StreamingDetector()
    traffic = [e for e in events if "vehicle_count" in e]
    air = {(e["zone"], e["ts"]): e["pm25"] for e in events if "pm25" in e}
    t0 = time.perf_counter()
    for e in traffic:
        det.update(e["zone"], e["avg_speed_kmh"], e["vehicle_count"], air.get((e["zone"], e["ts"])))
    det_s = time.perf_counter() - t0
    return {"generateur_evt_par_s": round(len(events) / gen_s),
            "detecteur_mesures_par_s": round(len(traffic) / det_s),
            "evenements": len(events)}


def kafka_benchmark(bootstrap, rates, duration):
    from kafka import KafkaProducer
    zones = load_zones()
    rng = random.Random(1)
    ts = datetime(2026, 12, 7, 7, 0)
    producer = KafkaProducer(bootstrap_servers=bootstrap, linger_ms=5,
                             key_serializer=lambda k: k.encode(),
                             value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode())
    results = []
    for rate in rates:
        lat, errors, sent = [], [0], 0
        start = time.perf_counter()
        while time.perf_counter() - start < duration:
            for z in zones:
                traffic, _, _ = make_events(ts, z, rng, sent)
                t_send = time.perf_counter()
                fut = producer.send("loadtest", key=z["name"], value=traffic)
                fut.add_callback(lambda _m, t=t_send: lat.append((time.perf_counter() - t) * 1000))
                fut.add_errback(lambda _e: errors.__setitem__(0, errors[0] + 1))
                sent += 1
                wait = start + sent / rate - time.perf_counter()
                if wait > 0:
                    time.sleep(wait)
            ts += timedelta(minutes=1)
        producer.flush()
        elapsed = time.perf_counter() - start
        lat.sort()
        results.append({
            "debit_cible": rate, "debit_atteint": round(sent / elapsed), "messages": sent,
            "erreurs": errors[0],
            "latence_ack_p50_ms": round(statistics.median(lat), 1) if lat else None,
            "latence_ack_p95_ms": round(lat[int(0.95 * len(lat)) - 1], 1) if len(lat) > 20 else None,
        })
        print(results[-1])
    producer.close()
    return results


def main():
    p = argparse.ArgumentParser(description="Test de charge TunisPulse")
    p.add_argument("--bootstrap", default="localhost:29092")
    p.add_argument("--rates", default="50,200,500,1000", help="paliers en messages/s")
    p.add_argument("--duration", type=int, default=10, help="secondes par palier")
    p.add_argument("--offline", action="store_true", help="sans Kafka")
    args = p.parse_args()

    report = {"date": datetime.now().isoformat(timespec="seconds"), "offline": offline_benchmark()}
    print("Hors ligne :", report["offline"])
    if not args.offline:
        report["kafka"] = kafka_benchmark(args.bootstrap, [int(r) for r in args.rates.split(",")],
                                          args.duration)
    out = ROOT / "ml" / "reports" / "load_test.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print("Rapport écrit :", out)


if __name__ == "__main__":
    main()