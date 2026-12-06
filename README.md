# TunisPulse

Plateforme de supervision temps réel du trafic et de la qualité de l'air du Grand Tunis.
Chaîne : simulateur → Kafka → Spark Structured Streaming → IA (anomalies + prédiction) → alertes.

## Livrables
- **Livrable 1** : flux minimal simulateur → Kafka → Spark.
- **Livrable 2** : jobs Spark (fenêtres, jointures, stockage) et modèles d'IA intégrés au flux.

## Contenu
- `docker-compose.yml` : Kafka (KRaft), création des 5 topics, Spark (profil `spark`)
- `Dockerfile.spark` : image Spark avec pandas et scikit-learn
- `simulator/` : zones, générateur (profils horaires, bruit, `--seed`), scénarios (accident, pluie, pollution, panne de capteur, événement local), imperfections (doublons, retards, valeurs manquantes), producteur Kafka, commandes via le topic `control`, génération de l'historique sur 30 jours
- `spark_jobs/` : `stream_clean.py` (nettoyage), `stream_windows.py` (fenêtres glissantes 5 min / 1 min), `stream_join.py` (jointure trafic + air + météo), `stream_store.py` (stockage Parquet), `stream_score.py` (IA dans le flux)
- `ml/` : `anomaly.py` (détecteur), `iforest.py` (Isolation Forest), `evaluate_anomaly.py`, `forecast_features.py`, `train_forecast.py`, `scoring.py` (moteur de scoring en flux)
- `tests/` : scripts de vérification

## Lancer
```
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose --profile spark build spark
docker compose --profile spark up -d
```

Générer l'historique, puis entraîner les modèles (dans le conteneur) :
```
python simulator/generate_history.py --days 30 --seed 42
docker exec tp-spark python3 /opt/ml/evaluate_anomaly.py
docker exec tp-spark python3 /opt/ml/train_forecast.py
```

Lancer le scoring en direct (terminal 1), puis le simulateur avec un accident (terminal 2) :
```
docker exec tp-spark /opt/spark/bin/spark-submit --master "local[2]" --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/ivy /opt/spark_jobs/stream_score.py
python simulator/producer.py --rate 20 --ticks 90 --seed 7 --inject "45:accident:Lac 1:15"
```
Les alertes sont publiées dans le topic Kafka `alerts` et écrites dans `data/alerts` ; les prédictions sont dans `data/predictions` (Parquet).

## Résultats (Livrable 2)

Découpage temporel : entraînement jours 1-14, validation 15-20, test 21-30 (jamais de découpage aléatoire).

**Prédiction de la congestion à +15 min** (Random Forest, test sur 10 jours)

| | Baseline « dernière valeur » | Random Forest | Gain |
|---|---|---|---|
| MAE | 0,0520 | 0,0354 | −31,9 % |
| RMSE | 0,0765 | 0,0563 | −26,5 % |
| Niveau correct (fluide / dense / saturé) | 92,2 % | 95,2 % | |

Aux heures de pointe : MAE 0,0665 → 0,0379 (−43,0 %).

**Détection d'anomalies** (test sur 10 jours, 46 incidents réels)

| | Précision | Rappel | F1 | Délai médian |
|---|---|---|---|---|
| Z-score glissant (alertes en direct) | 0,958 | 0,978 | 0,968 | 0 min |
| Isolation Forest + règles qualité | 1,000 | 1,000 | 1,000 | 2 min |

Les chiffres de l'Isolation Forest portent sur un petit échantillon simulé : ils sont à nuancer.

**Test en direct** : un accident injecté sur Lac 1 est détecté à la minute même de son injection (gravité « haute »), et publié dans le topic `alerts`.

## Choix techniques
- Kafka en mode KRaft, un seul nœud, pour limiter la mémoire (8 Go).
- Spark en mode local dans un conteneur.
- Topics partitionnés (3 partitions), clé du message = zone.
- Le trafic n'est dédoublonné que pour le scoring : les valeurs nulles ou aberrantes sont gardées, car elles servent à détecter les capteurs en panne.
- Une seule mesure manquante est du bruit ; deux de suite déclenchent une alerte de capteur en panne.
- Le champ `incident` de l'historique est la vérité terrain : il n'est jamais utilisé comme variable des modèles.
- Un modèle n'est enregistré que s'il bat la baseline.