import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import (AIR_SCHEMA, TRAFFIC_SCHEMA, WEATHER_SCHEMA, clean_air,
                    clean_traffic, clean_weather, join_streams, read_topic)

duration = int(sys.argv[1]) if len(sys.argv) > 1 else 150
watch_zone = sys.argv[2] if len(sys.argv) > 2 else "Radès"

spark = SparkSession.builder.appName("TunisPulse-join").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "4")

traffic = clean_traffic(read_topic(spark, "traffic", TRAFFIC_SCHEMA))
air = clean_air(read_topic(spark, "air_quality", AIR_SCHEMA))
weather = clean_weather(read_topic(spark, "weather", WEATHER_SCHEMA))
joined = join_streams(traffic, air, weather)

stats = {"n": 0, "rain": 0}


def show_batch(batch_df, batch_id):
    row = batch_df.agg(
        F.count("*").alias("n"),
        F.sum(F.when(F.col("rain_mm") > 0, 1).otherwise(0)).alias("rain"),
        F.max("pm25").alias("max_pm25"),
    ).first()
    n = row["n"] or 0
    if n:
        stats["n"] += n
        stats["rain"] += row["rain"] or 0
        print(f"--- lot {batch_id} : {n} lignes jointes | avec pluie : {row['rain'] or 0} "
              f"| PM2.5 max : {row['max_pm25']} | cumul : {stats['n']} ---")
        (batch_df.filter(F.col("zone") == watch_zone)
                 .orderBy("event_time")
                 .select("event_time", "zone", "vehicle_count", "avg_speed_kmh", "pm25", "rain_mm")
                 .show(6, truncate=False))


query = joined.writeStream.foreachBatch(show_batch).trigger(processingTime="5 seconds").start()
print(f">>> Jointure démarrée (zone suivie : {watch_zone}) : lancez maintenant le simulateur")
query.awaitTermination(duration)
query.stop()
print(f"\nRÉSUMÉ : {stats['n']} lignes jointes, dont {stats['rain']} sous la pluie")