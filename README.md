# TunisPulse – Livrable 1 : flux minimal

Plateforme de supervision temps réel du trafic et de la qualité de l'air du Grand Tunis.
Ce livrable valide la chaîne simulateur → Kafka → Spark.

## Contenu
- `docker-compose.yml` : Kafka (KRaft), création des 5 topics, Spark (profil `spark`)
- `simulator/zones.json` : 10 zones du Grand Tunis
- `simulator/generator.py` : génération des événements (profils horaires, bruit, `--seed`)
- `simulator/producer.py` : publication dans Kafka (débit réglable)
- `spark_jobs/check_kafka.py` : lecture du topic `traffic` par Spark Structured Streaming

## Lancer
```
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose up -d
python simulator/producer.py --ticks 5 --rate 20
docker compose --profile spark up -d spark
docker exec tp-spark /opt/spark/bin/spark-submit --master "local[2]" --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/ivy /opt/spark_jobs/check_kafka.py
```

## Résultat
Spark affiche les événements de trafic publiés par le simulateur (voir capture d'écran).

## Choix techniques
- Kafka en mode KRaft, un seul nœud, pour limiter la mémoire (8 Go).
- Spark en mode local dans un conteneur.
- Topics partitionnés (3 partitions), clé du message = zone.
