from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType)

spark = SparkSession.builder.appName("TunisPulse-check").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_id", StringType()),
    StructField("ts", StringType()),
    StructField("zone", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("vehicle_count", IntegerType()),
    StructField("avg_speed_kmh", DoubleType()),
    StructField("sensor_id", StringType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "traffic")
       .option("startingOffsets", "earliest")
       .load())

df = (raw.select(from_json(col("value").cast("string"), schema).alias("d"))
         .select("d.*"))

query = (df.writeStream.format("console")
         .outputMode("append")
         .option("truncate", "false")
         .option("numRows", 15)
         .start())

query.awaitTermination(40)  # laisse tourner 40 secondes
query.stop()