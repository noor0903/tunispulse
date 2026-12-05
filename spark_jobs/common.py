from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType)

KAFKA = "kafka:9092"
MAX_SPEED = 200.0   # au-delà, la vitesse est considérée comme aberrante

TRAFFIC_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("ts", StringType()),
    StructField("zone", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("vehicle_count", IntegerType()),
    StructField("avg_speed_kmh", DoubleType()),
    StructField("sensor_id", StringType()),
])

AIR_SCHEMA = StructType([
    StructField("ts", StringType()),
    StructField("zone", StringType()),
    StructField("pm25", DoubleType()),
    StructField("pm10", DoubleType()),
    StructField("no2", DoubleType()),
])

WEATHER_SCHEMA = StructType([
    StructField("ts", StringType()),
    StructField("zone", StringType()),
    StructField("temp_c", DoubleType()),
    StructField("rain_mm", DoubleType()),
    StructField("wind_kmh", DoubleType()),
])


def read_topic(spark, topic, schema, starting="latest"):
    """Lit un topic Kafka et décode le JSON en colonnes. 'event_time' = heure de l'événement."""
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", topic)
           .option("startingOffsets", starting)
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
               .select("d.*")
               .withColumn("event_time", F.to_timestamp("ts")))


def clean_traffic(df):
    """Écarte les valeurs manquantes et aberrantes, puis supprime les doublons."""
    valid = (F.col("event_id").isNotNull()
             & F.col("event_time").isNotNull()
             & F.col("zone").isNotNull()
             & F.col("vehicle_count").isNotNull()
             & F.col("avg_speed_kmh").isNotNull()
             & (F.col("vehicle_count") >= 0)
             & F.col("avg_speed_kmh").between(0, MAX_SPEED))
    return (df.filter(valid)
              .withWatermark("event_time", "5 minutes")
              .dropDuplicates(["event_id", "event_time"]))


def window_traffic(clean_df):
    """Agrégats par zone sur des fenêtres de 5 min glissant toutes les 1 min."""
    agg = (clean_df
           .groupBy(F.window("event_time", "5 minutes", "1 minute").alias("w"), "zone")
           .agg(F.round(F.avg("avg_speed_kmh"), 1).alias("avg_speed_kmh"),
                F.round(F.min("avg_speed_kmh"), 1).alias("min_speed_kmh"),
                F.round(F.avg("vehicle_count"), 1).alias("avg_vehicles"),
                F.count("*").alias("n_events")))
    return agg.select(F.col("w.start").alias("window_start"),
                      F.col("w.end").alias("window_end"),
                      "zone", "avg_speed_kmh", "min_speed_kmh", "avg_vehicles", "n_events")


def clean_air(df):
    """Écarte les valeurs manquantes ou aberrantes, puis supprime les doublons."""
    valid = (F.col("zone").isNotNull() & F.col("event_time").isNotNull()
             & F.col("pm25").isNotNull() & F.col("pm10").isNotNull() & F.col("no2").isNotNull()
             & F.col("pm25").between(0, 500))
    return (df.filter(valid)
              .withWatermark("event_time", "5 minutes")
              .dropDuplicates(["zone", "event_time"]))


def clean_weather(df):
    valid = (F.col("zone").isNotNull() & F.col("event_time").isNotNull()
             & F.col("temp_c").isNotNull() & F.col("rain_mm").isNotNull() & F.col("wind_kmh").isNotNull()
             & F.col("temp_c").between(-10, 55)
             & (F.col("rain_mm") >= 0) & (F.col("wind_kmh") >= 0))
    return (df.filter(valid)
              .withWatermark("event_time", "5 minutes")
              .dropDuplicates(["zone", "event_time"]))


def join_streams(traffic_c, air_c, weather_c):
    """Jointure trafic + pollution + météo, par zone et par instant."""
    t = traffic_c.select("event_id", "event_time", "zone", "vehicle_count", "avg_speed_kmh")
    a = air_c.select("zone", "event_time", "pm25", "pm10", "no2")
    w = weather_c.select("zone", "event_time", "temp_c", "rain_mm", "wind_kmh")
    return t.join(a, ["zone", "event_time"], "inner").join(w, ["zone", "event_time"], "inner")