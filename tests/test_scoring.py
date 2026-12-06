"""Tests du scoring en flux et du modèle de prédiction (11.3)."""
import json
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from forecast_features import FEATURES, build_dataset
from scoring import AlertManager, ForecastBuffer

REPORT = Path(__file__).resolve().parent.parent / "ml" / "reports" / "forecast_report.json"
ZONE = "Lac 1"
T0 = datetime(2026, 9, 7, 7, 0)


def historique(n=60, seed=3):
    """Une heure de mesures minute par minute pour une zone (vitesse, véhicules, PM2.5, pluie)."""
    rng = np.random.default_rng(seed)
    return pd.DataFrame({
        "event_time": [T0 + timedelta(minutes=i) for i in range(n)],
        "zone": ZONE,
        "vehicle_count": rng.integers(20, 90, n).astype(float),
        "avg_speed_kmh": rng.uniform(10, 45, n).round(1),
        "pm25": rng.uniform(10, 40, n).round(1),
        "rain_mm": 0.0,
        "incident": "",
    })


# ---------- les variables du flux sont identiques à celles de l'entraînement
def test_variables_du_flux_identiques_a_l_entrainement():
    df = historique()
    train = build_dataset(df).dropna(subset=FEATURES).reset_index(drop=True)
    buf = ForecastBuffer()
    flux = []
    for r in df.itertuples(index=False):
        f = buf.update(r.zone, r.event_time, r.avg_speed_kmh, r.vehicle_count, r.pm25, r.rain_mm)
        if f is not None:
            flux.append({"event_time": r.event_time, **f})
    flux = pd.DataFrame(flux)
    assert len(flux) == len(train) > 0
    assert list(flux.event_time) == list(train.event_time)
    for col in FEATURES:
        assert np.allclose(flux[col].astype(float), train[col].astype(float), atol=1e-9), col


def test_pas_de_prediction_avant_31_minutes_d_historique():
    df = historique(40)
    buf = ForecastBuffer()
    sorties = [buf.update(r.zone, r.event_time, r.avg_speed_kmh, r.vehicle_count, r.pm25, r.rain_mm)
               for r in df.itertuples(index=False)]
    assert all(s is None for s in sorties[:30])
    assert sorties[30] is not None


def test_une_vitesse_aberrante_ne_donne_pas_de_variables_absurdes():
    df = historique()
    df.loc[40, "avg_speed_kmh"] = 999.0          # capteur en panne
    buf = ForecastBuffer()
    for r in df.itertuples(index=False):
        f = buf.update(r.zone, r.event_time, r.avg_speed_kmh, r.vehicle_count, r.pm25, r.rain_mm)
        if f is not None:
            assert 0.0 <= f["cong_now"] <= 1.0


# ---------- une alerte n'est émise qu'une fois par épisode
def test_une_seule_alerte_par_episode():
    mgr = AlertManager()
    t = pd.Timestamp(T0)
    emises = [mgr.update(ZONE, t + pd.Timedelta(minutes=i), ["accident"]) for i in range(10)]
    assert emises[0] == ["accident"]
    assert all(e == [] for e in emises[1:])


def test_nouvelle_alerte_apres_la_fin_de_l_episode():
    mgr = AlertManager(clear_after_min=3)
    t = pd.Timestamp(T0)
    assert mgr.update(ZONE, t, ["accident"]) == ["accident"]
    assert mgr.update(ZONE, t + pd.Timedelta(minutes=10), []) == []      # épisode terminé
    assert mgr.update(ZONE, t + pd.Timedelta(minutes=11), ["accident"]) == ["accident"]


def test_types_et_zones_independants():
    mgr = AlertManager()
    t = pd.Timestamp(T0)
    assert mgr.update("Lac 1", t, ["accident"]) == ["accident"]
    assert mgr.update("Lac 1", t, ["pollution"]) == ["pollution"]        # autre type
    assert mgr.update("Ariana", t, ["accident"]) == ["accident"]         # autre zone


# ---------- le modèle bat la baseline (rapport produit par train_forecast.py)
@pytest.fixture(scope="module")
def rapport():
    if not REPORT.exists():
        pytest.skip("ml/reports/forecast_report.json absent : lancez train_forecast.py")
    return json.loads(REPORT.read_text(encoding="utf-8"))


def test_le_modele_est_retenu(rapport):
    assert rapport["beats_baseline"] is True


@pytest.mark.parametrize("sous_ensemble", ["toutes les lignes", "conditions normales (sans incident)",
                                           "heures de pointe"])
def test_le_modele_bat_la_baseline_mae_et_rmse(rapport, sous_ensemble):
    ligne = rapport["test"][sous_ensemble]
    modele = rapport["best_model"]
    assert ligne[modele]["MAE"] < ligne["baseline"]["MAE"]
    assert ligne[modele]["RMSE"] < ligne["baseline"]["RMSE"]


def test_decoupage_temporel_et_non_aleatoire(rapport):
    assert rapport["split"] == {"train_days": 14, "valid_days": 6, "test_days": 10}