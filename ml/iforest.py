"""Isolation Forest sur des écarts par rapport au profil habituel (zone, heure, jour)."""
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

FEATURES = ["speed_ratio", "veh_ratio", "pm25_diff"]


def add_keys(df):
    df = df.copy()
    df["bucket"] = df.event_time.dt.hour * 6 + df.event_time.dt.minute // 10   # tranches de 10 min
    df["weekend"] = df.event_time.dt.weekday >= 5
    return df


def estimate_rain_factor(df):
    """Effet de la pluie sur la vitesse, estimé sans étiquettes (médianes par zone et tranche horaire)."""
    d = add_keys(df[df.avg_speed_kmh.notna() & (df.avg_speed_kmh < 200)])
    g = d.assign(rain=d.rain_mm > 0).groupby(["zone", "bucket", "weekend", "rain"]).avg_speed_kmh.agg(["median", "count"]).unstack("rain")
    ok = (g["count"][True] >= 20) & (g["count"][False] >= 20)
    return float((g["median"][True] / g["median"][False])[ok].median())


def build_profile(train):
    """Valeurs habituelles (médianes) par zone, tranche de 10 min et type de jour."""
    d = add_keys(train[train.avg_speed_kmh.notna() & (train.avg_speed_kmh < 200)])
    return d.groupby(["zone", "bucket", "weekend"]).agg(
        p_speed=("avg_speed_kmh", "median"), p_veh=("vehicle_count", "median"), p_pm25=("pm25", "median")).reset_index()


def make_features(df, profile, rain_factor):
    d = add_keys(df).merge(profile, on=["zone", "bucket", "weekend"], how="left")
    speed_eff = np.where(d.rain_mm > 0, d.avg_speed_kmh / rain_factor, d.avg_speed_kmh)
    d["speed_ratio"] = speed_eff / d.p_speed
    d["veh_ratio"] = d.vehicle_count / d.p_veh.clip(lower=1)
    d["pm25_diff"] = d.pm25 - d.p_pm25
    d["valid"] = d.avg_speed_kmh.notna() & (d.avg_speed_kmh < 200) & d.vehicle_count.notna() & d[FEATURES].notna().all(axis=1)
    return d


def train_model(train, contamination=0.03, seed=42):
    rain_factor = estimate_rain_factor(train)
    profile = build_profile(train)
    f = make_features(train, profile, rain_factor)
    f = f[f.valid]
    model = IsolationForest(n_estimators=100, contamination=contamination, random_state=seed, n_jobs=1)
    model.fit(f[FEATURES])
    return {"model": model, "profile": profile, "rain_factor": rain_factor}


def predict(bundle, df):
    """Retourne un tableau booléen : True = anomalie (lignes invalides -> False, gérées par les règles qualité)."""
    f = make_features(df, bundle["profile"], bundle["rain_factor"])
    out = np.zeros(len(f), dtype=bool)
    valid = f.valid.to_numpy()
    out[valid] = bundle["model"].predict(f.loc[valid, iforest_features()]) == -1
    return out


def iforest_features():
    return FEATURES