"""Évaluation des détecteurs d'anomalies contre le journal des incidents.

Découpage TEMPOREL : entraînement (jours 1-14) / validation (15-20) / test (21-30).
Les paramètres sont choisis sur la validation ; le test n'est utilisé qu'une fois, à la fin.
"""
import json
import sys
import time
from datetime import datetime
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import iforest
from anomaly import StreamingDetector

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
MODELS = Path(__file__).resolve().parent / "models"
REPORTS = Path(__file__).resolve().parent / "reports"
ANOMALY_TYPES = ["accident", "pollution", "sensor_fault", "local_event"]   # la pluie n'est pas une anomalie
GRACE_MIN = 5   # une alerte juste après la fin d'un incident reste « justifiée »


# ----------------------------------------------------------------------------- outils
def run_detector(df, detector):
    """Rejoue le flux dans l'ordre du temps ; retourne la liste des alertes de chaque ligne."""
    return [detector.update(r.zone, r.avg_speed_kmh, r.vehicle_count, r.pm25, r.rain_mm)
            for r in df.itertuples(index=False)]


def episodes(df, col, gap=2):
    """Regroupe les alertes consécutives d'une zone en épisodes."""
    eps = []
    for zone, g in df[df[col].map(len) > 0].groupby("zone"):
        cur = None
        for ts, al in zip(g.event_time, g[col]):
            if cur is not None and (ts - cur["end"]).total_seconds() <= gap * 60:
                cur["end"] = ts
                cur["types"].update(al)
            else:
                if cur:
                    eps.append(cur)
                cur = {"zone": zone, "start": ts, "end": ts, "types": set(al)}
        if cur:
            eps.append(cur)
    return eps


def evaluate(df, col, incidents):
    grace = pd.Timedelta(minutes=GRACE_MIN)
    y_true = df["incident"].apply(lambda s: any(t in s for t in ANOMALY_TYPES))
    y_pred = df[col].map(len) > 0
    tp = int((y_true & y_pred).sum()); fp = int((~y_true & y_pred).sum()); fn = int((y_true & ~y_pred).sum())
    p = tp / max(tp + fp, 1); r = tp / max(tp + fn, 1)
    f1 = 2 * p * r / max(p + r, 1e-9)

    eps = episodes(df, col)
    anomaly_incs = [i for i in incidents if i["type"] in ANOMALY_TYPES]

    def matches(ep, inc):
        return ((ep["zone"] == inc["zone"] or inc["zone"] == "ALL")
                and ep["start"] <= inc["end"] + grace and ep["end"] >= inc["start"])

    ep_ok = sum(any(matches(ep, i) for i in anomaly_incs) for ep in eps)
    ip = ep_ok / max(len(eps), 1)
    delays, per_type, detected = [], {}, 0
    for inc in anomaly_incs:
        hits = [ep for ep in eps if matches(ep, inc)]
        d = per_type.setdefault(inc["type"], {"detectes": 0, "total": 0, "delais": []})
        d["total"] += 1
        if hits:
            detected += 1
            d["detectes"] += 1
            delay = max((min(ep["start"] for ep in hits) - inc["start"]).total_seconds() / 60, 0.0)
            delays.append(delay)
            d["delais"].append(delay)
    ir = detected / max(len(anomaly_incs), 1)
    return {
        "row_precision": p, "row_recall": r, "row_f1": f1, "TP": tp, "FP": fp, "FN": fn,
        "inc_precision": ip, "inc_recall": ir, "inc_f1": 2 * ip * ir / max(ip + ir, 1e-9),
        "n_alerts": len(eps), "n_alerts_ok": ep_ok, "n_incidents": len(anomaly_incs), "n_detected": detected,
        "delay_median_min": float(np.median(delays)) if delays else None,
        "delay_mean_min": float(np.mean(delays)) if delays else None,
        "per_type": {t: {"detectes": v["detectes"], "total": v["total"],
                         "delai_median_min": float(np.median(v["delais"])) if v["delais"] else None}
                     for t, v in per_type.items()},
    }


def print_report(label, m):
    print(f"\n=== {label} ===")
    print(f"Niveau ligne    : précision={m['row_precision']:.3f} rappel={m['row_recall']:.3f} "
          f"F1={m['row_f1']:.3f} (TP={m['TP']} FP={m['FP']} FN={m['FN']})")
    print(f"Niveau incident : précision={m['inc_precision']:.3f} ({m['n_alerts_ok']}/{m['n_alerts']} alertes justifiées) "
          f"rappel={m['inc_recall']:.3f} ({m['n_detected']}/{m['n_incidents']}) F1={m['inc_f1']:.3f}")
    print(f"Délai de détection : médian={m['delay_median_min']:.1f} min, moyen={m['delay_mean_min']:.1f} min")
    for t, v in sorted(m["per_type"].items()):
        dm = v["delai_median_min"]
        if dm is not None:
            print(f"   {t:13s}: {v['detectes']}/{v['total']} détectés, délai médian {dm:.1f} min")
        else:
            print(f"   {t:13s}: {v['detectes']}/{v['total']} détectés")


def min_run_filter(flags, zones, run):
    """Garde une alerte seulement si la zone est signalée 'run' minutes d'affilée."""
    s = flags.astype(int)
    ok = s.copy()
    for k in range(1, run):
        ok = ok & s.groupby(zones).shift(k).fillna(0).astype(int)
    return ok.astype(bool)


def with_warmup(df_full, part, detector, hours=2):
    """Remplit la fenêtre du détecteur avec les 2 heures qui précèdent la période évaluée."""
    start = part.event_time.min()
    run_detector(df_full[(df_full.event_time >= start - pd.Timedelta(hours=hours))
                         & (df_full.event_time < start)], detector)


# ----------------------------------------------------------------------------- programme
def main():
    df = pd.read_parquet(DATA / "history").sort_values(["event_time", "zone"]).reset_index(drop=True)
    incidents = [json.loads(l) for l in (DATA / "history_incidents.jsonl").read_text(encoding="utf-8").splitlines()]
    for i in incidents:
        i["start"] = pd.Timestamp(i["start"]); i["end"] = pd.Timestamp(i["end"])

    t0 = df.event_time.min()
    d14, d20 = t0 + pd.Timedelta(days=14), t0 + pd.Timedelta(days=20)
    train = df[df.event_time < d14]
    valid = df[(df.event_time >= d14) & (df.event_time < d20)].copy()
    test = df[df.event_time >= d20].copy()
    inc_valid = [i for i in incidents if i["end"] >= d14 and i["start"] < d20]
    inc_test = [i for i in incidents if i["end"] >= d20]
    print(f"Entraînement : {len(train)} lignes | Validation : {len(valid)} ({len(inc_valid)} incidents) "
          f"| Test : {len(test)} ({len(inc_test)} incidents)")

    def quality_flags(part, z=5.0):
        det = StreamingDetector(z_thr=z)
        with_warmup(df, part, det)
        return run_detector(part, det)

    # ---- 1) z-score glissant : choix du seuil sur la validation
    best_z, best_key = None, None
    for z in (3.0, 4.0, 5.0, 6.0):
        valid["alerts"] = quality_flags(valid, z)
        m = evaluate(valid, "alerts", inc_valid)
        print(f"[validation] z-score seuil {z}: F1 incident={m['inc_f1']:.3f} F1 ligne={m['row_f1']:.3f}")
        key = (m["inc_f1"], m["row_f1"])
        if best_key is None or key > best_key:
            best_z, best_key = z, key
    print(f"-> seuil retenu : {best_z}")

    # ---- 2) Isolation Forest : choix de (contamination, minutes d'affilée) sur la validation
    q_valid = [a if a == ["sensor_fault"] else [] for a in quality_flags(valid)]
    best_cfg, best_key = None, None
    for c in (0.003, 0.006, 0.01, 0.015):
        bundle = iforest.train_model(train, contamination=c)
        flags = pd.Series(iforest.predict(bundle, valid), index=valid.index)
        for run in (1, 2, 3):
            ok = min_run_filter(flags, valid.zone, run)
            valid["alerts"] = [q if q else (["anomaly"] if f else []) for q, f in zip(q_valid, ok)]
            m = evaluate(valid, "alerts", inc_valid)
            print(f"[validation] IF contamination={c} run={run}: F1 incident={m['inc_f1']:.3f} F1 ligne={m['row_f1']:.3f}")
            key = (m["inc_f1"], m["row_f1"])
            if best_key is None or key > best_key:
                best_cfg, best_key = (c, run), key
    print(f"-> configuration retenue : contamination={best_cfg[0]}, minutes d'affilée={best_cfg[1]}")

    # ---- 3) évaluation finale sur le TEST (une seule fois)
    report = {"date": datetime.now().isoformat(timespec="seconds"),
              "split": {"train_days": 14, "valid_days": 6, "test_days": 10}}
    test["alerts"] = quality_flags(test, best_z)
    m_z = evaluate(test, "alerts", inc_test)
    print_report(f"TEST : z-score glissant (seuil {best_z})", m_z)
    report["zscore"] = {"z_thr": best_z, **m_z}

    c, run = best_cfg
    bundle = iforest.train_model(train, contamination=c)
    q_test = [a if a == ["sensor_fault"] else [] for a in quality_flags(test)]
    flags = pd.Series(iforest.predict(bundle, test), index=test.index)
    ok = min_run_filter(flags, test.zone, run)
    test["alerts"] = [q if q else (["anomaly"] if f else []) for q, f in zip(q_test, ok)]
    m_if = evaluate(test, "alerts", inc_test)
    print_report(f"TEST : Isolation Forest (contamination {c}, {run} min d'affilée) + règles qualité", m_if)
    report["isolation_forest"] = {"contamination": c, "min_run": run, "rain_factor": bundle["rain_factor"], **m_if}

    # ---- 4) sauvegarde du modèle versionné et du rapport
    MODELS.mkdir(exist_ok=True)
    REPORTS.mkdir(exist_ok=True)
    bundle["params"] = {"contamination": c, "min_run": run, "z_thr": best_z}
    joblib.dump(bundle, MODELS / "anomaly_iforest_v1.joblib")
    (REPORTS / "anomaly_report.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False, default=float), encoding="utf-8")
    print(f"\nModèle enregistré : {MODELS / 'anomaly_iforest_v1.joblib'}")
    print(f"Rapport enregistré : {REPORTS / 'anomaly_report.json'}")


if __name__ == "__main__":
    t = time.time()
    main()
    print(f"(durée totale {time.time() - t:.0f} s)")