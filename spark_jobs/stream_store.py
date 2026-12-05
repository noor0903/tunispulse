import shutil
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import (AIR_SCHEMA, KAFKA, TRAFFIC_SCHEMA, WEATHER_SCHEMA, clean_air,
                    clean_traffic, clean_weather, join_streams, read_topic, window_traffic)

duration = int(sys.argv[1]) if len(sys.argv) > 1 else 150
OUT = "/opt/data"

# repart de zéro à chaque test : supprime anciens fichiers et checkpoints
for sub in ("raw", "joined", "windows", "checkpoints"):
    shutil.rmtree(f"{OUT}/{sub}", ignore_errors=True)

spark = SparkSession.builder.appName("TunisPulse-store").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "4")

# 1) historique BRUT : les messages Kafka tels quels, rangés par topic
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", "traffic,air_quality,weather")
       .option("startingOffsets", "latest")
       .load()
       .select("topic", F.col("value").cast("string").alias("value"),
               F.col("timestamp").alias("kafka_ts")))

# 2) flux nettoyé et joint (trafic + air + météo)
joined = join_streams(
    clean_traffic(read_topic(spark, "traffic", TRAFFIC_SCHEMA)),
    clean_air(read_topic(spark, "air_quality", AIR_SCHEMA)),
    clean_weather(read_topic(spark, "weather", WEATHER_SCHEMA)),
)

# 3) historique AGRÉGÉ : fenêtres glissantes par zone
windows = window_traffic(clean_traffic(read_topic(spark, "traffic", TRAFFIC_SCHEMA)))


def sink(df, name, partition=None):
    writer = (df.writeStream.format("parquet")
              .option("path", f"{OUT}/{name}")
              .option("checkpointLocation", f"{OUT}/checkpoints/{name}")
              .outputMode("append")
              .trigger(processingTime="10 seconds"))
    if partition:
        writer = writer.partitionBy(partition)
    return writer.start()


sink(raw, "raw", "topic")
sink(joined, "joined")
sink(windows, "windows")

print(">>> Stockage démarré (raw, joined, windows) : lancez maintenant le simulateur")
spark.streams.awaitAnyTermination(duration)
for q in spark.streams.active:
    q.stop()
print("Terminé")