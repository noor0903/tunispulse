"""Tests du simulateur : reproductibilité, effets des scénarios, pannes de capteur, journal des incidents."""
import json
import random
from datetime import datetime, timedelta

import pytest

from generator import load_level, load_zones, make_events
from scenarios import Incident, ScenarioManager

ZONES = load_zones()
ZONE = ZONES[1]                                  # Lac 1
LUNDI_8H = datetime(2026, 9, 7, 8, 15)           # lundi, heure de pointe du matin


def incident(kind, **params):
    return Incident(1, kind, ZONE["name"], LUNDI_8H, LUNDI_8H + timedelta(minutes=15), params)


def events(incidents=(), seed=1, last_traffic=None, ts=LUNDI_8H):
    return make_events(ts, ZONE, random.Random(seed), 1, incidents, last_traffic)


# ---------- données de base
def test_dix_zones_valides_et_uniques():
    assert len(ZONES) == 10
    assert len({z["sensor_id"] for z in ZONES}) == 10
    assert len({z["name"] for z in ZONES}) == 10
    for z in ZONES:
        assert 36.5 < z["lat"] < 37.1 and 9.9 < z["lon"] < 10.5      # Grand Tunis
        assert z["capacity"] > 0 and z["free_flow_kmh"] > 0


def test_la_charge_est_plus_forte_en_heure_de_pointe_que_la_nuit():
    pointe = load_level(LUNDI_8H, ZONE)
    nuit = load_level(datetime(2026, 9, 7, 3, 0), ZONE)
    assert pointe > nuit * 2


def test_le_week_end_est_moins_charge_que_la_semaine():
    samedi_8h = datetime(2026, 9, 12, 8, 15)
    assert load_level(samedi_8h, ZONE) < load_level(LUNDI_8H, ZONE)


# ---------- reproductibilité
def test_meme_graine_donne_les_memes_evenements():
    assert events(seed=7) == events(seed=7)


def test_graines_differentes_donnent_des_evenements_differents():
    assert events(seed=7) != events(seed=8)


def test_format_des_messages():
    traffic, air, weather = events()
    assert set(traffic) >= {"event_id", "ts", "zone", "lat", "lon", "vehicle_count", "avg_speed_kmh", "sensor_id"}
    assert set(air) == {"ts", "zone", "pm25", "pm10", "no2"}
    assert set(weather) == {"ts", "zone", "temp_c", "rain_mm", "wind_kmh"}
    assert traffic["zone"] == air["zone"] == weather["zone"] == ZONE["name"]
    assert traffic["ts"] == LUNDI_8H.isoformat()


# ---------- effets des scénarios (même graine : seule la perturbation change)
def test_accident_divise_la_vitesse_par_trois_environ():
    normal, _, _ = events()
    accident, _, _ = events([incident("accident")])
    assert accident["avg_speed_kmh"] / normal["avg_speed_kmh"] == pytest.approx(0.35, abs=0.02)
    assert accident["vehicle_count"] >= normal["vehicle_count"]


def test_pluie_ralentit_et_produit_des_precipitations():
    (normal, _, w0), (rain, _, w1) = events(), events([incident("rain")])
    assert w0["rain_mm"] == 0.0
    assert w1["rain_mm"] >= 0.5
    assert rain["avg_speed_kmh"] / normal["avg_speed_kmh"] == pytest.approx(0.7, abs=0.02)


def test_pollution_augmente_les_particules_sans_toucher_au_trafic():
    (t0, a0, _), (t1, a1, _) = events(), events([incident("pollution")])
    assert a1["pm25"] - a0["pm25"] == pytest.approx(40, abs=0.2)
    assert a1["no2"] > a0["no2"]
    assert t0 == t1


def test_evenement_local_augmente_les_vehicules_et_ralentit():
    (normal, _, _), (event, _, _) = events(), events([incident("local_event")])
    assert event["vehicle_count"] > normal["vehicle_count"] * 1.5
    assert event["avg_speed_kmh"] < normal["avg_speed_kmh"]


# ---------- pannes de capteur
def test_panne_valeurs_manquantes():
    traffic, air, _ = events([incident("sensor_fault", mode="null")])
    assert traffic["vehicle_count"] is None and traffic["avg_speed_kmh"] is None
    assert air["pm25"] is not None                     # seul le capteur de trafic est en panne


def test_panne_valeur_aberrante():
    traffic, _, _ = events([incident("sensor_fault", mode="outlier")])
    assert traffic["avg_speed_kmh"] == 999.0


def test_panne_valeur_figee_repete_la_derniere_mesure():
    memoire = {}
    avant, _, _ = events(last_traffic=memoire, ts=LUNDI_8H - timedelta(minutes=1))     # mesure normale mémorisée
    fige, _, _ = events([incident("sensor_fault", mode="frozen")], seed=99, last_traffic=memoire)
    assert (fige["vehicle_count"], fige["avg_speed_kmh"]) == (avant["vehicle_count"], avant["avg_speed_kmh"])


# ---------- journal et gestion des scénarios
def test_injection_ecrit_le_journal_des_incidents(tmp_path):
    journal = tmp_path / "incidents.jsonl"
    mgr = ScenarioManager(log_path=journal)
    mgr.inject("accident", "Lac 1", LUNDI_8H, 15)
    mgr.inject("sensor_fault", "Radès", LUNDI_8H, 10, mode="frozen")
    lignes = [json.loads(l) for l in journal.read_text(encoding="utf-8").splitlines()]
    assert [l["type"] for l in lignes] == ["accident", "sensor_fault"]
    assert lignes[1]["params"] == {"mode": "frozen"}
    assert lignes[0]["end"] == (LUNDI_8H + timedelta(minutes=15)).isoformat()


def test_scenario_inconnu_est_refuse(tmp_path):
    mgr = ScenarioManager(log_path=tmp_path / "j.jsonl")
    with pytest.raises(ValueError):
        mgr.inject("tremblement_de_terre", "Lac 1", LUNDI_8H, 10)


def test_un_incident_n_est_actif_que_dans_sa_zone_et_sa_fenetre(tmp_path):
    mgr = ScenarioManager(log_path=tmp_path / "j.jsonl")
    mgr.inject("accident", "Lac 1", LUNDI_8H, 15)
    assert len(mgr.active_for(LUNDI_8H, "Lac 1")) == 1
    assert mgr.active_for(LUNDI_8H, "Ariana") == []                                  # autre zone
    assert mgr.active_for(LUNDI_8H - timedelta(minutes=1), "Lac 1") == []            # avant
    assert mgr.active_for(LUNDI_8H + timedelta(minutes=15), "Lac 1") == []           # après (fin exclue)


def test_scenario_sur_toutes_les_zones(tmp_path):
    mgr = ScenarioManager(log_path=tmp_path / "j.jsonl")
    mgr.inject("rain", "ALL", LUNDI_8H, 30)
    assert all(len(mgr.active_for(LUNDI_8H, z["name"])) == 1 for z in ZONES)