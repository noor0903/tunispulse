"""Moteur de scoring en flux : détection d'anomalies + prédiction de congestion à +15 min."""
import math
from collections import deque

import numpy as np
import pandas as pd

import iforest
from anomaly import StreamingDetector
from forecast_features import FEATURES, HORIZON, LAGS, load_zone_info

MAX_FFILL = 10
WINDOW = 31
MAX_GAP = 40
LEVELS = [0.3, 0.6]


def _isnan(x):
    return x is None or (isinstance(x, float) and math.isnan(x))


def _clean(x):
    return None if _isnan(x) else float(x)


def _fill(raw, last, bad):
    if _isnan(raw):
        bad += 1
        return (last if (last is not None and bad <= MAX_FFILL) else float("nan")), last, bad
    return raw, raw, 0


class ForecastBuffer:
    """Calcule au fil de l'eau les mêmes variables qu'à l'entraînement."""

    def __init__(self):
        self.info = load_zone_info()
        self.state = {}

    def _st(self, zone):
        return self.state.setdefault(zone, {
            "cong": deque(maxlen=WINDOW), "veh": deque(maxlen=WINDOW), "last_cong": None, "last_veh": None,
            "bad_cong": 0, "bad_veh": 0, "last_pm25": None, "last_ts": None})

    def _push(self, zi, st, speed, veh):
        raw_c = float("nan") if (_isnan(speed) or speed >= 200) else min(max(1.0 - speed / zi["free_flow"], 0.0), 1.0)
        c, st["last_cong"], st["bad_cong"] = _fill(raw_c, st["last_cong"], st["bad_cong"])
        raw_v = float("nan") if _isnan(veh) else veh / zi["capacity"]
        v, st["last_veh"], st["bad_veh"] = _fill(raw_v, st["last_veh"], st["bad_veh"])
        st["cong"].append(c)
        st["veh"].append(v)

    def update(self, zone, ts, speed, veh, pm25, rain_mm):
        zi, st = self.info[zone], self._st(zone)
        if st["last_ts"] is not None:
            gap = int((ts - st["last_ts"]).total_seconds() // 60)
            for _ in range(min(max(gap - 1, 0), MAX_GAP)):
                self._push(zi, st, float("nan"), float("nan"))
        st["last_ts"] = ts
        self._push(zi, st, speed, veh)
        if not _isnan(pm25):
            st["last_pm25"] = pm25
        pm = pm25 if not _isnan(pm25) else st["last_pm25"]
        if len(st["cong"]) < WINDOW or pm is None:
            return None
        arr, varr = np.array(st["cong"]), np.array(st["veh"])
        if np.isnan(arr).any() or np.isnan(varr[-1]) or np.isnan(varr[-6]):
            return None
        f = {"cong_now": arr[-1]}
        for k in LAGS:
            f[f"cong_lag{k}"] = arr[-1 - k]
        for w in (5, 15, 30):
            f[f"cong_mean{w}"] = arr[-w:].mean()
        f["cong_std15"] = arr[-15:].std(ddof=1)
        f["trend5"] = arr[-1] - arr[-6]
        f["trend15"] = arr[-1] - arr[-16]
        f["veh_now"] = varr[-1]
        f["veh_lag5"] = varr[-6]
        f["rain_mm"] = rain_mm
        f["pm25"] = pm
        f["minute_of_day"] = ts.hour * 60 + ts.minute
        f["weekday"] = ts.weekday()
        f["is_weekend"] = int(ts.weekday() >= 5)
        f["zone_id"] = zi["zone_id"]
        return f


class AlertManager:
    """Une alerte par épisode : on ne répète pas tant que l'anomalie continue."""

    def __init__(self, clear_after_min=3):
        self.active = {}
        self.clear_after = pd.Timedelta(minutes=clear_after_min)

    def update(self, zone, ts, types):
        new = []
        for t in types:
            if (zone, t) not in self.active:
                new.append(t)
            self.active[(zone, t)] = ts
        for key in [k for k, last in self.active.items() if k[0] == zone and ts - last > self.clear_after]:
            del self.active[key]
        return new


class ScoringEngine:
    def __init__(self, anomaly_bundle, forecast_bundle):
        params = anomaly_bundle["params"]
        self.anomaly = anomaly_bundle
        self.detector = StreamingDetector(z_thr=params["z_thr"], rain_factor=anomaly_bundle["rain_factor"])
        self.fmodel = forecast_bundle["model"]
        self.forecast = ForecastBuffer()
        self.alerts = AlertManager()
        self.last_ts = {}
        self.n_late = 0

    def process(self, pdf):
        """pdf : lignes jointes d'un micro-lot. Retourne (alertes, prédictions)."""
        pdf = pdf.copy()
        for c in ("vehicle_count", "avg_speed_kmh", "pm25", "rain_mm"):
            pdf[c] = pd.to_numeric(pdf[c], errors="coerce")
        pdf = pdf.sort_values(["event_time", "zone"]).reset_index(drop=True)
        if_flags = iforest.predict(self.anomaly, pdf)

        alerts, metas, feats = [], [], []
        for i, r in enumerate(pdf.itertuples(index=False)):
            ts, zone = r.event_time, r.zone
            last = self.last_ts.get(zone)
            if last is not None and ts <= last:
                self.n_late += 1
                continue
            self.last_ts[zone] = ts
            types = self.detector.update(zone, r.avg_speed_kmh, r.vehicle_count, r.pm25, r.rain_mm)
            for t in self.alerts.update(zone, ts, types):
                severity = "basse" if t == "sensor_fault" else ("haute" if if_flags[i] else "moyenne")
                alerts.append({"ts": ts.isoformat(), "zone": zone, "type": t, "gravite": severity,
                               "speed_kmh": _clean(r.avg_speed_kmh), "vehicle_count": _clean(r.vehicle_count),
                               "pm25": _clean(r.pm25)})
            f = self.forecast.update(zone, ts, r.avg_speed_kmh, r.vehicle_count, r.pm25, r.rain_mm)
            if f is not None:
                feats.append(f)
                metas.append((ts, zone))

        preds = []
        if feats:
            p = np.clip(self.fmodel.predict(pd.DataFrame(feats)[FEATURES]), 0.0, 1.0)
            for (ts, zone), f, v in zip(metas, feats, p):
                preds.append({"ts": ts.isoformat(), "zone": zone,
                              "target_ts": (ts + pd.Timedelta(minutes=HORIZON)).isoformat(),
                              "cong_now": float(f["cong_now"]), "cong_pred_15": float(v),
                              "level_now": int(np.digitize(f["cong_now"], LEVELS)),
                              "level_pred_15": int(np.digitize(v, LEVELS))})
        return alerts, preds