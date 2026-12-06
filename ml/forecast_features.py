"""Construction des variables pour prédire la congestion à +15 minutes."""
import json
from pathlib import Path

import numpy as np
import pandas as pd

HORIZON = 15                      # minutes
LAGS = (1, 2, 5, 10, 15, 30)      # retards de l'indice de congestion
ZONES_FILE = Path(__file__).resolve().parent.parent / "simulator" / "zones.json"


def load_zone_info():
    zones = json.loads(ZONES_FILE.read_text(encoding="utf-8"))["zones"]
    return {z["name"]: {"zone_id": i, "free_flow": z["free_flow_kmh"], "capacity": z["capacity"]}
            for i, z in enumerate(zones)}


def congestion_index(speed, free_flow):
    """0 = circulation fluide, 1 = quasi à l'arrêt."""
    return (1.0 - speed / free_flow).clip(0.0, 1.0)


def build_dataset(df):
    """Retourne un tableau avec les variables (X) et la cible 'target' = congestion à t+15 min.

    df : historique avec une ligne par minute et par zone.
    """
    info = load_zone_info()
    out = []
    for zone, g in df.groupby("zone", sort=False):
        g = g.sort_values("event_time").reset_index(drop=True)
        zi = info[zone]
        speed = g.avg_speed_kmh.where(g.avg_speed_kmh < 200)               # aberrant -> manquant
        cong = congestion_index(speed, zi["free_flow"]).ffill(limit=10)     # petites pannes comblées
        veh = (g.vehicle_count / zi["capacity"]).ffill(limit=10)
        f = pd.DataFrame({"event_time": g.event_time, "zone": zone, "incident": g.incident})
        f["cong_now"] = cong
        for k in LAGS:
            f[f"cong_lag{k}"] = cong.shift(k)
        for w in (5, 15, 30):
            f[f"cong_mean{w}"] = cong.rolling(w, min_periods=w).mean()
        f["cong_std15"] = cong.rolling(15, min_periods=15).std()
        f["trend5"] = cong - cong.shift(5)
        f["trend15"] = cong - cong.shift(15)
        f["veh_now"] = veh
        f["veh_lag5"] = veh.shift(5)
        f["rain_mm"] = g.rain_mm.to_numpy()
        f["pm25"] = g.pm25.to_numpy()
        f["minute_of_day"] = g.event_time.dt.hour * 60 + g.event_time.dt.minute
        f["weekday"] = g.event_time.dt.weekday
        f["is_weekend"] = (f.weekday >= 5).astype(int)
        f["zone_id"] = zi["zone_id"]
        f["target"] = congestion_index(speed, zi["free_flow"]).shift(-HORIZON)   # valeur réelle à t+15
        f["incident_future"] = g.incident.shift(-HORIZON)
        out.append(f)
    return pd.concat(out, ignore_index=True)


FEATURES = (["cong_now"] + [f"cong_lag{k}" for k in LAGS] + ["cong_mean5", "cong_mean15", "cong_mean30",
            "cong_std15", "trend5", "trend15", "veh_now", "veh_lag5", "rain_mm", "pm25",
            "minute_of_day", "weekday", "is_weekend", "zone_id"])