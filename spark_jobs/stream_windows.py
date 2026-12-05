import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import TRAFFIC_SCHEMA, clean_traffic, read_topic, window_traffic

duration = int(sys.argv[1]) if len(sys.argv) > 1 else 150
watch_zone = sys.argv[2] if len(sys.argv) > 2 else "Lac 1"

spark = SparkSession.builder.appName("TunisPulse-windows").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "4")

windows = window_traffic(clean_traffic(read_topic(spark, "traffic", TRAFFIC_SCHEMA)))


def show_batch(batch_df, batch_id):
    n = batch_df.count()
    if n:
        print(f"--- lot {batch_id} : {n} fenêtres fermées (toutes zones) ---")
        (batch_df.filter(F.col("zone") == watch_zone)
                 .orderBy("window_start")
                 .show(10, truncate=False))


query = windows.writeStream.foreachBatch(show_batch).trigger(processingTime="5 seconds").start()
print(f">>> Job fenêtres démarré (zone suivie : {watch_zone}) : lancez maintenant le simulateur")
query.awaitTermination(duration)
query.stop()