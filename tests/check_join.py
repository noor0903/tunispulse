from pathlib import Path

import pandas as pd

df = pd.read_parquet(Path(__file__).resolve().parent.parent / "data" / "joined")
per_min = df.groupby("event_time").size()
print("minutes couvertes :", per_min.index.min(), "->", per_min.index.max())
print("lignes par minute (idéal = 10) :")
print(per_min.to_string())