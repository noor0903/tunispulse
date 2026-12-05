import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

INCIDENT_LOG = Path(__file__).resolve().parent.parent / "data" / "incidents.jsonl"
SCENARIO_TYPES = ["accident", "rain", "pollution", "sensor_fault", "local_event"]


@dataclass
class Incident:
    incident_id: int
    type: str
    zone: str          # nom de zone ou "ALL" pour toutes les zones
    start: datetime
    end: datetime
    params: dict = field(default_factory=dict)

    def is_active(self, ts, zone_name):
        return self.start <= ts < self.end and self.zone in ("ALL", zone_name)


class ScenarioManager:
    """Garde la liste des incidents et écrit le journal (vérité terrain)."""

    def __init__(self, log_path=INCIDENT_LOG):
        self.incidents = []
        self.last_traffic = {}   # mémoire pour l'effet « capteur figé »
        self._next_id = 1
        self.log_path = Path(log_path)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_path.write_text("", encoding="utf-8")  # repart d'un journal vide

    def inject(self, kind, zone, start, duration_min, **params):
        if kind not in SCENARIO_TYPES:
            raise ValueError(f"Scénario inconnu : {kind}")
        incident = Incident(self._next_id, kind, zone, start,
                            start + timedelta(minutes=duration_min), params)
        self._next_id += 1
        self.incidents.append(incident)
        with open(self.log_path, "a", encoding="utf-8") as f:
            f.write(json.dumps({
                "incident_id": incident.incident_id,
                "type": kind,
                "zone": zone,
                "start": incident.start.isoformat(),
                "end": incident.end.isoformat(),
                "params": params,
            }, ensure_ascii=False) + "\n")
        return incident

    def active_for(self, ts, zone_name):
        return [i for i in self.incidents if i.is_active(ts, zone_name)]