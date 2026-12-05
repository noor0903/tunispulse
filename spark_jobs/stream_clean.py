import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import MAX_SPEED, TRAFFIC_SCHEMA, clean_traffic, read_topic

duration = int(sys.argv[1]) if len(sys.argv) > 1 else 120

spark = SparkSession.builder.appName("TunisPulse-clean").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "4")   # économise la mémoire

raw = read_topic(spark, "traffic", TRAFFIC_SCHEMA)
clean = clean_traffic(raw)

stats = {"total": 0, "nulls": 0, "outliers": 0, "clean": 0}


def report_raw(batch_df, batch_id):
    row = batch_df.agg(
        F.count("*").alias("total"),
        F.sum(F.when(F.col("vehicle_count").isNull() | F.col("avg_speed_kmh").isNull(), 1)
              .otherwise(0)).alias("nulls"),
        F.sum(F.when(F.col("avg_speed_kmh") > MAX_SPEED, 1).otherwise(0)).alias("outliers"),
    ).first()
    stats["total"] += row["total"] or 0
    stats["nulls"] += row["nulls"] or 0
    stats["outliers"] += row["outliers"] or 0
    if row["total"]:
        print(f"[brut]   lot {batch_id} : {row['total']} messages | "
              f"cumul : total={stats['total']} manquantes={stats['nulls']} aberrantes={stats['outliers']}")


def report_clean(batch_df, batch_id):
    n = batch_df.count()
    stats["clean"] += n
    if n:
        print(f"[propre] lot {batch_id} : {n} événements valides | cumul propres={stats['clean']}")


q1 = raw.writeStream.foreachBatch(report_raw).trigger(processingTime="5 seconds").start()
q2 = clean.writeStream.foreachBatch(report_clean).trigger(processingTime="5 seconds").start()

print(">>> Jobs démarrés : lancez maintenant le simulateur")
spark.streams.awaitAnyTermination(duration)
for q in spark.streams.active:
    q.stop()

rejected = stats["total"] - stats["clean"]
print(f"\nRÉSUMÉ : {stats['total']} messages reçus | {stats['nulls']} avec valeur manquante | "
      f"{stats['outliers']} aberrants | {stats['clean']} conservés | {rejected} écartés au total "
      f"(dont les doublons)")