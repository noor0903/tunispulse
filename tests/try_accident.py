import random
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "simulator"))
from generator import load_zones, make_events
from scenarios import ScenarioManager

zones = load_zones()
lac1 = next(z for z in zones if z["name"] == "Lac 1")
ts = datetime(2026, 12, 7, 7, 30)

for label, with_accident in (("normal  ", False), ("accident", True)):
    rng = random.Random(42)
    mgr = ScenarioManager(log_path=Path("data/_test_incidents.jsonl"))
    if with_accident:
        mgr.inject("accident", "Lac 1", ts, 10)
    active = mgr.active_for(ts, "Lac 1")
    traffic, air, weather = make_events(ts, lac1, rng, 1, active, mgr.last_traffic)
    print(label, "véhicules =", traffic["vehicle_count"], "| vitesse =", traffic["avg_speed_kmh"])