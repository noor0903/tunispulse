from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent / "data"

for name in ("history", "raw", "joined", "windows"):
    path = ROOT / name
    if not path.exists():
        print(f"\n{name}: absent")
        continue
    try:
        df = pd.read_parquet(path)
    except Exception as e:
        print(f"\n{name}: illisible ({e})")
        continue
    print(f"\n{name}: {len(df)} lignes | colonnes : {list(df.columns)}")
    print(df.head(3).to_string())
    if name == "history":
        print(df["incident"].replace("", "normal").value_counts().to_string())
        print("valeurs manquantes :", df.isna().sum()[lambda s: s > 0].to_dict())