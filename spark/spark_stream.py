import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, date_format
from pyspark.sql.types import StructType, StringType, DoubleType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "user-activity")
OUTPUT_BASE = os.getenv("OUTPUT_BASE", "output")

RAW_OUT = f"{OUTPUT_BASE}/data/raw/user_activity"
AGG_OUT = f"{OUTPUT_BASE}/data/processed/category_counts"
CHECKPOINT = f"{OUTPUT_BASE}/checkpoints/realtime-ecom"

schema = (
    StructType()
    .add("event_id", StringType())
    .add("user_id", StringType())
    .add("event_type", StringType())
    .add("product_id", StringType())
    .add("category", StringType())
    .add("price", DoubleType())
    .add("timestamp", StringType())
    .add("session_id", StringType())
    .add("referrer", StringType())
    .add("device", StringType())
)

# Starts a Spark application named RealtimeEcomPipeline
spark = (SparkSession.builder
         .appName("RealtimeEcomPipeline")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# --- 1) Source: Kafka ---
src = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "latest")
       .load())

# --- 2) Parse JSON + event-time column ---
events = (src.select(from_json(col("value").cast("string"), schema).alias("data"))
             .select("data.*")
             .withColumn("ts", to_timestamp(col("timestamp")))
             .withColumn("date", date_format(col("ts"), "yyyy-MM-dd")))

# --- 3) Raw sink (optional but shows lineage) ---
events.writeStream.format("json")     .option("path", RAW_OUT)     .option("checkpointLocation", CHECKPOINT + "/raw")     .partitionBy("date")     .outputMode("append")     .start()

# --- 4) 1-min windowed counts per category w/ watermark ---
agg = (events
       .withWatermark("ts", "3 minutes")
       .groupBy(window(col("ts"), "1 minute"), col("category"))
       .count()
       .withColumn("date", date_format(col("window.start"), "yyyy-MM-dd")))

agg.writeStream.format("parquet")     .option("path", AGG_OUT)     .option("checkpointLocation", CHECKPOINT + "/agg")     .partitionBy("date")     .outputMode("append")     .start()

# --- 5) Console sink for demo visibility ---
(agg.selectExpr("CAST(window.start AS STRING) as window_start",
                "CAST(window.end AS STRING) as window_end",
                "category", "count")
    .writeStream.format("console")
    .outputMode("update")
    .option("truncate", "false")
    .start())

spark.streams.awaitAnyTermination()
