"""Tests du détecteur d'anomalies en flux (z-score glissant + règles de qualité)."""
import random

from anomaly import StreamingDetector


def warm_up(det, zone="Lac 1", n=40, seed=0):
    rng = random.Random(seed)
    for _ in range(n):
        det.update(zone, 30 + rng.gauss(0, 1), 80 + rng.gauss(0, 3), 20 + rng.gauss(0, 1))


def test_pas_d_alerte_en_regime_normal():
    det = StreamingDetector()
    rng = random.Random(1)
    alertes = [det.update("Lac 1", 30 + rng.gauss(0, 1), 80 + rng.gauss(0, 3), 20 + rng.gauss(0, 1))
               for _ in range(100)]
    assert sum(1 for a in alertes if a) <= 2


def test_accident_chute_brutale_de_vitesse():
    det = StreamingDetector()
    warm_up(det)
    assert "accident" in det.update("Lac 1", 8.0, 85, 20)


def test_evenement_local_afflux_de_vehicules():
    det = StreamingDetector()
    warm_up(det)
    assert "local_event" in det.update("Lac 1", 18.0, 200, 20)


def test_pic_de_pollution():
    det = StreamingDetector()
    warm_up(det)
    assert "pollution" in det.update("Lac 1", 30, 80, 70)


def test_vitesse_aberrante_est_une_panne():
    det = StreamingDetector()
    warm_up(det)
    assert det.update("Lac 1", 999.0, 80, 20) == ["sensor_fault"]


def test_une_seule_valeur_manquante_est_du_bruit():
    det = StreamingDetector()
    warm_up(det)
    assert det.update("Lac 1", None, None, 20) == []


def test_deux_valeurs_manquantes_de_suite_declenchent_une_panne():
    det = StreamingDetector()
    warm_up(det)
    det.update("Lac 1", None, None, 20)
    assert det.update("Lac 1", None, None, 20) == ["sensor_fault"]


def test_valeur_figee_est_une_panne():
    det = StreamingDetector()
    warm_up(det)
    res = [det.update("Lac 1", 25.0, 90, 20) for _ in range(6)]
    assert ["sensor_fault"] in res


def test_zones_independantes():
    det = StreamingDetector()
    warm_up(det, "Lac 1")
    warm_up(det, "Ariana", seed=5)
    assert "accident" in det.update("Lac 1", 8.0, 85, 20)
    assert det.update("Ariana", 30, 80, 20) == []