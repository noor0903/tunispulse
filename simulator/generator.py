import argparse
import json
import math
import random
from datetime import datetime, timedelta
from pathlib import Path

ZONES_FILE = Path(__file__).parent / "zones.json"


def load_zones(path=ZONES_FILE):
    with open(path, encoding="utf-8") as f:
        return json.load(f)["zones"]


def bump(h, center, width):
    """Cloche gaussienne : sert à fabriquer les pics horaires."""
    return math.exp(-((h - center) ** 2) / (2 * width ** 2))


def load_level(ts, zone):
    """Niveau de charge de 0 à 1 selon l'heure et le jour de la semaine."""
    h = ts.hour + ts.minute / 60
    if ts.weekday() < 5:  # lundi à vendredi
        load = (0.15
                + zone["peak_factor"] * (0.85 * bump(h, 8.25, 1.0) + 0.9 * bump(h, 17.75, 1.3))
                + 0.2 * bump(h, 13, 2.0))
    else:  # week-end
        load = 0.12 + zone["weekend_factor"] * (0.5 * bump(h, 12, 2.5) + 0.6 * bump(h, 20, 2.0))
    return max(0.0, min(load, 1.0))


def make_events(ts, zone, rng, n):
    """Retourne (traffic, air_quality, weather) pour une zone à l'instant ts."""
    load = load_level(ts, zone)
    h = ts.hour + ts.minute / 60
    iso = ts.isoformat()

    vehicles = max(0, round(zone["capacity"] * load + rng.gauss(0, 0.05 * zone["capacity"])))
    speed = max(5.0, zone["free_flow_kmh"] * (1 - 0.7 * load ** 1.5) + rng.gauss(0, 2.0))
    traffic = {
        "event_id": f"{zone['sensor_id']}-{n}",
        "ts": iso,
        "zone": zone["name"],
        "lat": zone["lat"],
        "lon": zone["lon"],
        "vehicle_count": vehicles,
        "avg_speed_kmh": round(speed, 1),
        "sensor_id": zone["sensor_id"],
    }

    pm25 = max(1.0, 12 + 25 * load * zone["pollution_factor"] + rng.gauss(0, 2.0))
    air = {
        "ts": iso,
        "zone": zone["name"],
        "pm25": round(pm25, 1),
        "pm10": round(pm25 * 1.6 + rng.gauss(0, 3), 1),
        "no2": round(max(1.0, 15 + 40 * load * zone["pollution_factor"] + rng.gauss(0, 3)), 1),
    }

    temp = 16 + 8 * math.sin((h - 9) / 24 * 2 * math.pi) + rng.gauss(0, 0.3)
    weather = {
        "ts": iso,
        "zone": zone["name"],
        "temp_c": round(temp, 1),
        "rain_mm": 0.0,
        "wind_kmh": round(max(0.0, 12 + rng.gauss(0, 3)), 1),
    }
    return traffic, air, weather


def main():
    parser = argparse.ArgumentParser(description="Simulateur TunisPulse")
    parser.add_argument("--seed", type=int, default=42, help="graine aléatoire")
    parser.add_argument("--ticks", type=int, default=3, help="nombre de pas de temps")
    parser.add_argument("--start", default="2026-12-07T07:30:00", help="date de départ simulée")
    parser.add_argument("--step-min", type=int, default=1, help="minutes simulées par pas")
    args = parser.parse_args()

    rng = random.Random(args.seed)
    zones = load_zones()
    ts = datetime.fromisoformat(args.start)
    n = 0
    for _ in range(args.ticks):
        for zone in zones:
            n += 1
            traffic, air, weather = make_events(ts, zone, rng, n)
            print("traffic     ", json.dumps(traffic, ensure_ascii=False))
            print("air_quality ", json.dumps(air, ensure_ascii=False))
            print("weather     ", json.dumps(weather, ensure_ascii=False))
        ts += timedelta(minutes=args.step_min)


if __name__ == "__main__":
    main()