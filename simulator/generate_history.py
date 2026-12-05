import argparse
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

from generator import load_zones, make_events
from scenarios import ScenarioManager

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "data" / "history"
JOURNAL = ROOT / "data" / "history_incidents.jsonl"


def plan_incidents(manager, zones, start, days, plan_rng):
    """Planifie des incidents aléatoires sur toute la période (reproductible grâce à la graine)."""
    names = [z["name"] for z in zones]
    for d in range(days):
        day = start + timedelta(days=d)

        def at(min_h, max_h):
            return day + timedelta(minutes=plan_rng.randint(min_h * 60, max_h * 60))

        for _ in range(3):  # 3 accidents par jour
            manager.inject("accident", plan_rng.choice(names), at(6, 22), plan_rng.randint(15, 45))
        if plan_rng.random() < 0.30:   # pluie un jour sur trois environ
            manager.inject("rain", "ALL", at(0, 22), plan_rng.randint(60, 240))
        if plan_rng.random() < 0.40:   # pic de pollution
            manager.inject("pollution", plan_rng.choice(names), at(6, 20), plan_rng.randint(60, 180))
        manager.inject("sensor_fault", plan_rng.choice(names), at(0, 22), plan_rng.randint(10, 60),
                       mode=plan_rng.choice(["null", "frozen", "outlier"]))
        if plan_rng.random() < 0.20:   # événement local en fin de journée
            manager.inject("local_event", plan_rng.choice(names), at(17, 20), plan_rng.randint(90, 150))


def main():
    parser = argparse.ArgumentParser(description="Génère un historique simulé en mode accéléré")
    parser.add_argument("--days", type=int, default=30, help="nombre de jours simulés")
    parser.add_argument("--seed", type=int, default=42, help="graine aléatoire")
    parser.add_argument("--start", default="2026-09-01T00:00:00", help="premier jour simulé")
    parser.add_argument("--step-min", type=int, default=1, help="minutes simulées entre deux mesures")
    args = parser.parse_args()

    rng = random.Random(args.seed)                # flux de base
    plan_rng = random.Random(args.seed + 100)     # planification des incidents
    zones = load_zones()
    start = datetime.fromisoformat(args.start)

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for old in OUT_DIR.glob("day=*.parquet"):
        old.unlink()

    manager = ScenarioManager(log_path=JOURNAL)
    plan_incidents(manager, zones, start, args.days, plan_rng)
    pending = sorted(manager.incidents, key=lambda i: i.start)
    print(f"{len(pending)} incidents planifiés -> {JOURNAL}")

    pool, idx, n = [], 0, 0
    steps_per_day = 24 * 60 // args.step_min
    ts = start
    for d in range(args.days):
        rows = []
        for _ in range(steps_per_day):
            while idx < len(pending) and pending[idx].start <= ts:
                pool.append(pending[idx])
                idx += 1
            pool = [i for i in pool if i.end > ts]
            for zone in zones:
                n += 1
                active = [i for i in pool if i.is_active(ts, zone["name"])]
                traffic, air, weather = make_events(ts, zone, rng, n, active, manager.last_traffic)
                rows.append({
                    "event_time": ts,
                    "zone": zone["name"],
                    "vehicle_count": traffic["vehicle_count"],
                    "avg_speed_kmh": traffic["avg_speed_kmh"],
                    "pm25": air["pm25"], "pm10": air["pm10"], "no2": air["no2"],
                    "temp_c": weather["temp_c"], "rain_mm": weather["rain_mm"],
                    "wind_kmh": weather["wind_kmh"],
                    # vérité terrain : ne JAMAIS l'utiliser comme variable d'entrée d'un modèle
                    "incident": "+".join(sorted({i.type for i in active})),
                })
            ts += timedelta(minutes=args.step_min)
        day_str = (start + timedelta(days=d)).strftime("%Y-%m-%d")
        pd.DataFrame(rows).to_parquet(OUT_DIR / f"day={day_str}.parquet", index=False)
        print(f"jour {d + 1}/{args.days} ({day_str}) : {len(rows)} lignes")

    print(f"Terminé : {args.days} jours dans {OUT_DIR}")


if __name__ == "__main__":
    main()