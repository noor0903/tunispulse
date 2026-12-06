import sys
import shutil
import time  # AJOUT
import traceback

sys.path.insert(0, "/opt/ml")
sys.path.insert(0, "/opt/spark_jobs")

import joblib
import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

from common import (KAFKA, TRAFFIC_SCHEMA, AIR_SCHEMA, WEATHER_SCHEMA,
                    read_topic, clean_weather, join_streams)
from scoring import ScoringEngine

DATA = "/opt/data"
MODELS = "/opt/ml/models"

ALERT_SCHEMA = StructType([
    StructField("ts", StringType()), StructField("zone", StringType()), StructField("type", StringType()),
    StructField("gravite", StringType()), StructField("speed_kmh", DoubleType()),
    StructField("vehicle_count", DoubleType()), StructField("pm25", DoubleType())])
PRED_SCHEMA = StructType([
    StructField("ts", StringType()), StructField("zone", StringType()), StructField("target_ts", StringType()),
    StructField("cong_now", DoubleType()), StructField("cong_pred_15", DoubleType()),
    StructField("level_now", IntegerType()), StructField("level_pred_15", IntegerType())])


def dedup_traffic(df):
    """Trafic : on enlève les doublons mais on GARDE les valeurs nulles/aberrantes
    (le détecteur doit les voir pour signaler un capteur en panne)."""
    return (df.filter(F.col("zone").isNotNull() & F.col("event_time").isNotNull())
              .withWatermark("event_time", "5 minutes")
              .dropDuplicates(["event_id", "event_time"]))


def dedup_air(df):
    return (df.filter(F.col("zone").isNotNull() & F.col("event_time").isNotNull())
              .withWatermark("event_time", "5 minutes")
              .dropDuplicates(["zone", "event_time"]))


def build_joined(spark):
    traffic = dedup_traffic(read_topic(spark, "traffic", TRAFFIC_SCHEMA))
    air = dedup_air(read_topic(spark, "air_quality", AIR_SCHEMA))
    weather = clean_weather(read_topic(spark, "weather", WEATHER_SCHEMA))
    return join_streams(traffic, air, weather)


def make_batch_function(engine):
    stats = {"rows": 0, "alerts": 0, "preds": 0}

    def score_batch(batch_df, batch_id):
        t_start = time.time()  # AJOUT
        try:
            pdf = batch_df.select("event_time", "zone", "vehicle_count", "avg_speed_kmh",
                                  "pm25", "rain_mm").toPandas()
            if pdf.empty:
                return
            pdf["event_time"] = pd.to_datetime(pdf["event_time"])
            alerts, preds = engine.process(pdf)
            spark = batch_df.sparkSession
            if alerts:
                adf = spark.createDataFrame(alerts, schema=ALERT_SCHEMA)
                adf.write.mode("append").parquet(f"{DATA}/alerts")
                (adf.select(F.col("zone").alias("key"), F.to_json(F.struct(*adf.columns)).alias("value"))
                    .write.format("kafka").option("kafka.bootstrap.servers", KAFKA)
                    .option("topic", "alerts").save())
            if preds:
                spark.createDataFrame(preds, schema=PRED_SCHEMA).write.mode("append").parquet(f"{DATA}/predictions")
            stats["rows"] += len(pdf)
            stats["alerts"] += len(alerts)
            stats["preds"] += len(preds)
            print(f"[lot {batch_id}] {len(pdf)} lignes en {time.time() - t_start:.1f} s | {len(alerts)} alerte(s) | {len(preds)} prédiction(s) "  # MODIFIÉ
                  f"| cumul : {stats['rows']} lignes, {stats['alerts']} alertes, {stats['preds']} prédictions",
                  flush=True)
            for a in alerts:
                print(f"   ALERTE {a['type']:<12} {a['zone']:<14} gravité={a['gravite']:<7} à {a['ts']}", flush=True)
        except Exception:
            traceback.print_exc()
            raise

    return score_batch


def main():
    duration = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    engine = ScoringEngine(joblib.load(f"{MODELS}/anomaly_iforest_v1.joblib"),
                           joblib.load(f"{MODELS}/congestion_v1.joblib"))

    for sub in ("alerts", "predictions", "_checkpoints/score"):
        shutil.rmtree(f"{DATA}/{sub}", ignore_errors=True)

    spark = (SparkSession.builder.appName("tp-score")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    query = (build_joined(spark).writeStream.foreachBatch(make_batch_function(engine))
             .option("checkpointLocation", f"{DATA}/_checkpoints/score")
             .trigger(processingTime="10 seconds").outputMode("append").start())
    print("Scoring démarré — en attente de données Kafka (lancez le simulateur)...", flush=True)
    if duration > 0:
        query.awaitTermination(duration)
        query.stop()
    else:
        query.awaitTermination()


if __name__ == "__main__":
    main()