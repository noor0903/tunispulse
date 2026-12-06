# TunisPulse

Plateforme de supervision temps réel du trafic et de la qualité de l'air du Grand Tunis. Chaîne : simulateur → Kafka → Spark Structured Streaming → IA (anomalies + prédiction) → alertes → tableau de bord Streamlit.

Projet de Master IA (2ème année), réalisé seule.

## Livrables

- **Livrable 1** : flux minimal simulateur → Kafka → Spark.
- **Livrable 2** : jobs Spark (fenêtres, jointures, stockage) et modèles d'IA intégrés au flux.
- **Livrable 3** : tableau de bord Streamlit, tests (pytest et charge), rapport technique, démonstration de bout en bout.

## Architecture

```mermaid
flowchart LR
    SIM[Simulateur Python] -->|traffic, air_quality, weather| K[(Kafka)]
    K --> SP[Spark Structured Streaming<br/>nettoyage, jointure, scoring IA]
    SP -->|alerts| K
    SP --> PQ[(Parquet<br/>alerts, predictions)]
    K --> DASH[Dashboard Streamlit]
    PQ --> DASH
    DASH -->|control| K
    K -->|control| SIM
```

| Composant | Rôle | Technologie |
|---|---|---|
| Simulateur | Mesures de 10 zones, scénarios et pannes, écoute `control` | Python, kafka-python |
| Kafka | 5 topics × 3 partitions : `traffic`, `air_quality`, `weather`, `alerts`, `control` | apache/kafka 3.8.0 (KRaft) |
| Spark | Nettoyage, déduplication, jointure, scoring par micro-lots de 10 s | PySpark 3.5.3 |
| IA | Prévision de congestion à 15 min, détection d'anomalies | scikit-learn |
| Dashboard | KPIs, carte, alertes, prévisions, santé du pipeline, pilotage | Streamlit, Plotly |

## Prérequis

- Windows 10 (ou Linux/macOS), 8 Go de RAM minimum
- Docker Desktop
- Python 3.12 et Git
- Ports libres : 29092 (Kafka) et 8501 (Streamlit)

## Contenu

- `docker-compose.yml` : Kafka (KRaft), création des 5 topics, Spark (profil `spark`)
- `Dockerfile.spark` : image Spark avec pandas et scikit-learn
- `simulator/` : zones, générateur (profils horaires, bruit, `--seed`), scénarios (accident, pluie, pollution, panne de capteur, événement local), imperfections (doublons, retards, valeurs manquantes), producteur Kafka, commandes via le topic `control`, génération de l'historique sur 30 jours
- `spark_jobs/` : `stream_clean.py` (nettoyage), `stream_windows.py` (fenêtres glissantes 5 min / 1 min), `stream_join.py` (jointure trafic + air + météo), `stream_store.py` (stockage Parquet), `stream_score.py` (IA dans le flux)
- `ml/` : `anomaly.py` (détecteur), `iforest.py` (Isolation Forest), `evaluate_anomaly.py`, `forecast_features.py`, `train_forecast.py`, `scoring.py` (moteur de scoring en flux)
- `dashboard/` : `app.py` (application Streamlit), `kafka_io.py` (lecture et envoi Kafka)
- `tests/` : 47 tests pytest
- `docs/` : captures d'écran, rapport technique, présentation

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

### Démonstration en direct (3 terminaux)

Ordre : A, puis C, puis B.

**A. Job de scoring (Spark)**
```
docker exec tp-spark /opt/spark/bin/spark-submit --master "local[2]" --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/ivy /opt/spark_jobs/stream_score.py
```

**C. Dashboard**
```
streamlit run dashboard\app.py
```
Ouvrir http://localhost:8501.

**B. Simulateur** (avec un accident à la minute 45)
```
python simulator/producer.py --rate 10 --ticks 90 --seed 7 --inject "45:accident:Lac 1:15"
```

Cadence conseillée : `--rate 10`, soutenable sur 8 Go. Depuis la barre latérale du dashboard, on peut aussi injecter un scénario (accident, pluie, pollution, panne de capteur, événement local) ou changer la cadence du simulateur.

Les alertes sont publiées dans le topic Kafka `alerts` et écrites dans `data/alerts` ; les prédictions sont dans `data/predictions` (Parquet).

## Tableau de bord

- Indicateurs clés : alertes actives, zones saturées, dernière mesure.
- Carte des zones (fond OpenStreetMap ou schéma de repli) et tableau d'état.
- Fil des alertes en direct.
- Courbes de prévision par zone : niveau actuel et niveau prévu à 15 min.
- Santé du pipeline : conteneurs, fraîcheur des prédictions, volumes par topic.
- Panneau de contrôle : injection de scénarios et cadence, via le topic `control`.

## Tests

```
python -m pytest tests -v
```

47 tests réussis : détecteur 9, fonctions du producteur 10, scoring et modèle 11, simulateur 17. Un test de bout en bout, exécuté manuellement, valide la chaîne : un accident injecté apparaît comme alerte dans le topic `alerts`.

## Résultats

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

Test en direct : un accident injecté sur Lac 1 est détecté à la minute même de son injection (gravité « haute ») et publié dans le topic `alerts`.

**Test de charge**

| Composant | Cadence | Résultat |
|---|---|---|
| Kafka seul | 50, 200, 500 msg/s | absorbé |
| Spark | 10 msg/s | soutenable : lots de 5 à 6 s pour un déclencheur de 10 s |
| Spark | 50 msg/s | pic absorbé en lots plus gros, retard d'environ 2 lots (20 à 40 s) |
| Mémoire | pendant les tests | Spark ≈ 780 Mo / 2 Go, Kafka ≈ 600 Mo / 2 Go |

Le coût d'un micro-lot est dominé par un surcoût fixe d'environ 5 s. Avec le dashboard actif en parallèle, le job a pris du retard à 20 msg/s.

## Choix techniques

- Kafka en mode KRaft, un seul nœud, pour limiter la mémoire (8 Go).
- Spark en mode local dans un conteneur.
- Topics partitionnés (3 partitions), clé du message = zone.
- Le trafic n'est dédoublonné que pour le scoring : les valeurs nulles ou aberrantes sont gardées, car elles servent à détecter les capteurs en panne.
- Une seule mesure manquante est du bruit ; deux de suite déclenchent une alerte de capteur en panne.
- Le champ `incident` de l'historique est la vérité terrain : il n'est jamais utilisé comme variable des modèles.
- Un modèle n'est enregistré que s'il bat la baseline.
- Une seule alerte par épisode, clôturée après 3 minutes sans anomalie.

## Perspectives

résumé automatique des alertes par LLM, sources de données réelles.

## Captures d'écran

![Dashboard](docs/dashboard.png)
![Prévisions](docs/previsions.png)
