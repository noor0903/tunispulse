"""Prédiction de la congestion à +15 min : entraînement, comparaison à la baseline, sauvegarde.

Découpage TEMPOREL (jamais aléatoire) : entraînement (jours 1-14), validation (15-20), test (21-30).
Le modèle n'est retenu que s'il bat la baseline « dernière valeur » (MAE et RMSE).
"""
import json
import sys
import time
from datetime import datetime
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor

try:
    import xgboost as xgb
except ImportError:            # XGBoost est facultatif : le Random Forest suffit
    xgb = None

sys.path.insert(0, str(Path(__file__).resolve().parent))
from forecast_features import FEATURES, HORIZON, build_dataset

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
MODELS = Path(__file__).resolve().parent / "models"
REPORTS = Path(__file__).resolve().parent / "reports"
ANOMALY_RE = "accident|pollution|sensor_fault|local_event"


def metrics(y, p):
    y, p = np.asarray(y), np.asarray(p)
    return {"MAE": float(np.mean(np.abs(y - p))), "RMSE": float(np.sqrt(np.mean((y - p) ** 2)))}


def level(x):
    """0 = fluide (< 0,3), 1 = dense (0,3 à 0,6), 2 = saturé (>= 0,6)."""
    return np.digitize(np.asarray(x), [0.3, 0.6])


def subsets(d):
    anomaly = d.incident.fillna("").str.contains(ANOMALY_RE) | d.incident_future.fillna("").str.contains(ANOMALY_RE)
    h = d.minute_of_day
    rush = (d.weekday < 5) & (((h >= 450) & (h <= 540)) | ((h >= 990) & (h <= 1140)))   # 7h30-9h et 16h30-19h
    return {"toutes les lignes": np.ones(len(d), dtype=bool),
            "conditions normales (sans incident)": (~anomaly).to_numpy(),
            "heures de pointe": rush.to_numpy()}


def candidates():
    cands = {"random_forest": RandomForestRegressor(n_estimators=100, max_depth=14, min_samples_leaf=5,
                                                    n_jobs=2, random_state=42)}
    if xgb is not None:
        cands["xgboost"] = xgb.XGBRegressor(n_estimators=400, max_depth=6, learning_rate=0.05, subsample=0.8,
                                            n_jobs=2, random_state=42)
    return cands


def plot_example(te, pred, name, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    zone_mask = (te.zone == "Tunis Centre").to_numpy()
    day = te[zone_mask & (te.weekday < 5).to_numpy()].event_time.dt.date.iloc[0]
    m = zone_mask & (te.event_time.dt.date == day).to_numpy()
    x = te.event_time[m] + pd.Timedelta(minutes=HORIZON)       # heure à laquelle la valeur prédite se réalise
    fig, ax = plt.subplots(figsize=(10, 4))
    ax.plot(x, te.target[m], label="réel (simulé)", color="#222", linewidth=1.2)
    ax.plot(x, te.cong_now[m], label="baseline : dernière valeur", color="#d95f02", linewidth=1, alpha=.8)
    ax.plot(x, pred[m], label=f"modèle ({name})", color="#1b9e77", linewidth=1.6)
    ax.set_title(f"Congestion à +15 min — Tunis Centre, {day}")
    ax.set_ylabel("indice de congestion (0 = fluide, 1 = bloqué)")
    ax.legend()
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def main():
    t_start = time.time()
    df = pd.read_parquet(DATA / "history")
    data = build_dataset(df).dropna(subset=FEATURES + ["target"]).reset_index(drop=True)
    t0 = data.event_time.min()
    d14, d20 = t0 + pd.Timedelta(days=14), t0 + pd.Timedelta(days=20)
    train = data[data.event_time < d14]
    valid = data[(data.event_time >= d14) & (data.event_time < d20)].reset_index(drop=True)
    test = data[data.event_time >= d20].reset_index(drop=True)
    # les mesures de capteurs en panne sont exclues de l'entraînement (comme le fera le nettoyage Spark)
    bad = train.incident.fillna("").str.contains("sensor_fault") | train.incident_future.fillna("").str.contains("sensor_fault")
    train = train[~bad]
    train_fit = train.iloc[::3]    # 1 ligne sur 3 : mesures consécutives très corrélées, entraînement plus rapide
    print(f"Entraînement : {len(train_fit)} lignes | Validation : {len(valid)} | Test : {len(test)}")

    base_val = metrics(valid.target, valid.cong_now)
    print(f"[validation] baseline « dernière valeur » : MAE={base_val['MAE']:.4f} RMSE={base_val['RMSE']:.4f}")

    # ---- 1) entraînement des candidats, choix sur la validation
    fitted, val_scores = {}, {}
    for name, model in candidates().items():
        t = time.time()
        model.fit(train_fit[FEATURES], train_fit.target)
        fitted[name] = model
        val_scores[name] = metrics(valid.target, model.predict(valid[FEATURES]))
        print(f"[validation] {name:14s}: MAE={val_scores[name]['MAE']:.4f} RMSE={val_scores[name]['RMSE']:.4f} "
              f"(entraîné en {time.time() - t:.0f} s)")
    best = min(val_scores, key=lambda n: val_scores[n]["MAE"])
    print(f"-> modèle retenu pour le test : {best}")

    # ---- 2) évaluation finale sur le TEST
    preds = {"baseline": test.cong_now.to_numpy()}
    for name, model in fitted.items():
        preds[name] = model.predict(test[FEATURES])
    report = {"date": datetime.now().isoformat(timespec="seconds"), "horizon_min": HORIZON,
              "split": {"train_days": 14, "valid_days": 6, "test_days": 10}, "best_model": best, "test": {}}
    print("\n=== TEST (10 derniers jours) ===")
    for sname, mask in subsets(test).items():
        y = test.target.to_numpy()[mask]
        row = {n: metrics(y, p[mask]) for n, p in preds.items()}
        base = row["baseline"]
        gain_mae = 100 * (1 - row[best]["MAE"] / base["MAE"])
        gain_rmse = 100 * (1 - row[best]["RMSE"] / base["RMSE"])
        print(f"\n{sname} ({int(mask.sum())} lignes)")
        for n, mt in row.items():
            print(f"   {n:14s}: MAE={mt['MAE']:.4f}  RMSE={mt['RMSE']:.4f}")
        print(f"   gain du modèle retenu vs baseline : MAE {gain_mae:+.1f} %  RMSE {gain_rmse:+.1f} %")
        row["gain_mae_pct"], row["gain_rmse_pct"] = gain_mae, gain_rmse
        report["test"][sname] = row
    acc = {n: float((level(test.target) == level(p)).mean()) for n, p in preds.items()}
    print("\nNiveau de congestion correct (fluide / dense / saturé) :",
          {n: f"{a:.1%}" for n, a in acc.items()})
    report["niveau_correct"] = acc

    # ---- 3) le modèle n'est retenu que s'il bat la baseline
    all_rows = report["test"]["toutes les lignes"]
    beats = (all_rows[best]["MAE"] < all_rows["baseline"]["MAE"]
             and all_rows[best]["RMSE"] < all_rows["baseline"]["RMSE"]
             and val_scores[best]["MAE"] < base_val["MAE"] and val_scores[best]["RMSE"] < base_val["RMSE"])
    report["beats_baseline"] = bool(beats)
    MODELS.mkdir(exist_ok=True)
    REPORTS.mkdir(exist_ok=True)
    if beats:
        joblib.dump({"model": fitted[best], "name": best, "features": FEATURES, "horizon": HORIZON,
                     "trained_at": report["date"]}, MODELS / "congestion_v1.joblib")
        print(f"\n✔ Le modèle {best} bat la baseline (MAE et RMSE) : enregistré dans {MODELS / 'congestion_v1.joblib'}")
    else:
        print("\n✘ Le modèle ne bat pas la baseline : il n'est PAS retenu (rien n'est enregistré).")

    imp = pd.Series(fitted[best].feature_importances_, index=FEATURES).sort_values(ascending=False)
    print("\nVariables les plus utiles :", ", ".join(f"{k} ({v:.2f})" for k, v in imp.head(6).items()))
    report["importance"] = {k: float(v) for k, v in imp.head(10).items()}
    try:
        plot_example(test, preds[best], best, REPORTS / "forecast_vs_real.png")
    except ImportError:
        print("(matplotlib absent : graphique ignoré)")
    (REPORTS / "forecast_report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Rapport : {REPORTS / 'forecast_report.json'}")
    print(f"(durée totale {time.time() - t_start:.0f} s)")


if __name__ == "__main__":
    main()