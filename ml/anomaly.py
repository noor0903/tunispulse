"""Détecteur d'anomalies en flux : règles de qualité + z-score glissant par zone.

Le détecteur garde un petit état par zone (fenêtre des dernières mesures NORMALES).
Il peut donc être utilisé tel quel hors ligne (évaluation) et dans un job Spark.
"""
import math
from collections import deque

import numpy as np


def _missing(x):
    return x is None or (isinstance(x, float) and math.isnan(x))


class ZoneState:
    def __init__(self, window):
        self.speed = deque(maxlen=window)
        self.veh = deque(maxlen=window)
        self.pm25 = deque(maxlen=window)
        self.prev = None          # (vitesse, véhicules) précédents
        self.frozen_run = 0       # nombre de mesures identiques consécutives
        self.missing_run = 0      # nombre de mesures manquantes consécutives
        self.hold = 0             # durée de l'alerte en cours


class StreamingDetector:
    def __init__(self, window=30, z_thr=4.0, min_points=10, max_hold=90, max_speed=200.0,
                 frozen_steps=3, rain_factor=0.70, std_floors=(2.0, 4.0, 2.0)):
        self.window = window
        self.z_thr = z_thr
        self.min_points = min_points
        self.max_hold = max_hold
        self.max_speed = max_speed
        self.frozen_steps = frozen_steps
        self.missing_steps = 2    # 2 mesures manquantes de suite = panne (une seule = simple bruit)
        self.rain_factor = rain_factor
        self.floors = std_floors       # écarts-types minimaux : vitesse, véhicules, PM2.5
        self.zones = {}

    def _z(self, values, x, floor):
        arr = np.fromiter(values, dtype=float)
        return (x - arr.mean()) / max(arr.std(), floor)

    def update(self, zone, speed, veh, pm25, rain_mm=0.0):
        """Traite une mesure et retourne la liste des types d'anomalies détectées."""
        st = self.zones.setdefault(zone, ZoneState(self.window))
        alerts = []

        # 1) règles de qualité des données (panne de capteur)
        if _missing(speed) or _missing(veh):
            st.missing_run += 1
            st.prev = None
            st.frozen_run = 0
            return ["sensor_fault"] if st.missing_run >= self.missing_steps else []
        st.missing_run = 0
        if speed > self.max_speed:
            st.prev = None
            st.frozen_run = 0
            return ["sensor_fault"]
        if st.prev is not None and (speed, veh) == st.prev:
            st.frozen_run += 1
        else:
            st.frozen_run = 0
        st.prev = (speed, veh)
        if st.frozen_run >= self.frozen_steps:
            return ["sensor_fault"]

        # 2) z-score glissant par rapport aux dernières mesures normales de la zone
        speed_eff = speed / self.rain_factor if (rain_mm and rain_mm > 0) else speed  # on corrige l'effet pluie
        if len(st.speed) >= self.min_points:
            z_speed = self._z(st.speed, speed_eff, self.floors[0])
            z_veh = self._z(st.veh, veh, self.floors[1])
            z_pm = self._z(st.pm25, pm25, self.floors[2]) if not _missing(pm25) else 0.0
            if z_veh > self.z_thr and z_speed < -2:
                alerts.append("local_event")
            elif z_speed < -self.z_thr:
                alerts.append("accident")
            if z_pm > self.z_thr:
                alerts.append("pollution")

        # 3) mise à jour de la référence : seulement avec des mesures normales
        if alerts:
            st.hold += 1
            if st.hold > self.max_hold:      # régime durablement différent : on repart de zéro
                st.speed.clear(); st.veh.clear(); st.pm25.clear(); st.hold = 0
        else:
            st.hold = 0
            st.speed.append(speed_eff)
            st.veh.append(veh)
            if not _missing(pm25):
                st.pm25.append(pm25)
        return alerts