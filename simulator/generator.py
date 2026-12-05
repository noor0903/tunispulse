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


def make_events(ts, zone, rng, n, incidents=(), last_traffic=None):
    """Retourne (traffic, air_quality, weather) pour une zone à l'instant ts."""
    load = load_level(ts, zone)
    h = ts.hour + ts.minute / 60
    iso = ts.isoformat()
    name = zone["name"]

    # --- valeurs de base (tous les tirages aléatoires sont toujours faits,
    #     avec ou sans incident, pour que le flux de base reste identique)
    vehicles = max(0, round(zone["capacity"] * load + rng.gauss(0, 0.05 * zone["capacity"])))
    speed = max(5.0, zone["free_flow_kmh"] * (1 - 0.7 * load ** 1.5) + rng.gauss(0, 2.0))
    pm25 = max(1.0, 12 + 25 * load * zone["pollution_factor"] + rng.gauss(0, 2.0))
    pm10 = pm25 * 1.6 + rng.gauss(0, 3)
    no2 = max(1.0, 15 + 40 * load * zone["pollution_factor"] + rng.gauss(0, 3))
    temp = 16 + 8 * math.sin((h - 9) / 24 * 2 * math.pi) + rng.gauss(0, 0.3)
    wind = max(0.0, 12 + rng.gauss(0, 3))
    rain_noise = rng.gauss(0, 1)
    rain_mm = 0.0

    # --- effets des incidents actifs
    kinds = {i.type: i for i in incidents}
    if "accident" in kinds:
        speed *= 0.35
        vehicles = round(vehicles * 1.1)
    if "rain" in kinds:
        speed *= 0.7
        rain_mm = round(max(0.5, 4 + rain_noise), 1)
    if "local_event" in kinds:
        vehicles = round(vehicles * 1.8)
        speed *= 0.6
    if "pollution" in kinds:
        pm25 += 40
        pm10 += 60
        no2 += 15

    fault = kinds.get("sensor_fault")
    if fault:
        mode = fault.params.get("mode", "null")
        if mode == "null":
            vehicles, speed = None, None
        elif mode == "frozen" and last_traffic is not None and name in last_traffic:
            vehicles, speed = last_traffic[name]
        elif mode == "outlier":
            speed = 999.0
    elif last_traffic is not None:
        last_traffic[name] = (vehicles, speed)

    traffic = {
        "event_id": f"{zone['sensor_id']}-{n}",
        "ts": iso,
        "zone": name,
        "lat": zone["lat"],
        "lon": zone["lon"],
        "vehicle_count": vehicles,
        "avg_speed_kmh": None if speed is None else round(speed, 1),
        "sensor_id": zone["sensor_id"],
    }
    air = {
        "ts": iso,
        "zone": name,
        "pm25": round(pm25, 1),
        "pm10": round(pm10, 1),
        "no2": round(no2, 1),
    }
    weather = {
        "ts": iso,
        "zone": name,
        "temp_c": round(temp, 1),
        "rain_mm": rain_mm,
        "wind_kmh": round(wind, 1),
    }
    return traffic, air, weather


def main():
    parser = argparse.ArgumentParser(description="Simulateur TunisPulse (affichage console)")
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