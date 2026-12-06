"""Tests des fonctions utilitaires du producteur Kafka (sans broker)."""
import argparse
import random

import pytest

from producer import decode_control, maybe_missing, parse_inject


def test_parse_inject_simple():
    assert parse_inject("45:accident:Lac 1:15") == (45, "accident", "Lac 1", 15, {})


def test_parse_inject_avec_mode():
    assert parse_inject("3:sensor_fault:Ariana:5:outlier")[4] == {"mode": "outlier"}


@pytest.mark.parametrize("texte", ["accident:Lac 1", "3:meteorite:Lac 1:10"])
def test_parse_inject_invalide(texte):
    with pytest.raises(argparse.ArgumentTypeError):
        parse_inject(texte)


def test_decode_control_valide():
    assert decode_control(b'{"rate": 50}') == {"rate": 50}


@pytest.mark.parametrize("brut", [b"pas du json", b"[1, 2]", b"\xff\xfe"])
def test_decode_control_invalide_devient_vide(brut):
    assert decode_control(brut) == {}


def test_valeurs_manquantes_taux_zero_et_un():
    msg = {"avg_speed_kmh": 30.0, "vehicle_count": 5}
    assert maybe_missing("traffic", msg, random.Random(0), 0) == msg
    assert maybe_missing("traffic", msg, random.Random(0), 1.0)["avg_speed_kmh"] is None


def test_taux_de_valeurs_manquantes_proche_de_la_consigne():
    rng = random.Random(0)
    msg = {"pm25": 10.0}
    n = sum(maybe_missing("air_quality", msg, rng, 0.01)["pm25"] is None for _ in range(20000))
    assert 0.005 < n / 20000 < 0.02