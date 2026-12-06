"""Rend les dossiers simulator/ et ml/ importables par les tests."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for sub in ("simulator", "ml"):
    sys.path.insert(0, str(ROOT / sub))