import json
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType
)

# measurement ve window_end mesajları icin ortak spark şeması
raw_schema = StructType([
    StructField("schema_version", StringType()),
    StructField("message_id", StringType()),
    StructField("message_type", StringType()),
    StructField("run_id", StringType()),
    StructField("scenario_id", StringType()),
    StructField("control_mode", StringType()),
    StructField("seed", IntegerType()),
    StructField("junction_id", StringType()),
    StructField("tls_id", StringType()),
    StructField("approach_id", StringType()),
    StructField("lane_id", StringType()),
    StructField("window_id", IntegerType()),
    StructField("sim_time_s", IntegerType()),
    StructField("produced_at_utc", StringType()),
    StructField("vehicle_count", IntegerType()),
    StructField("queue_length", IntegerType()),
    StructField("waiting_time_s", DoubleType()),
    StructField("mean_speed_mps", DoubleType()),
    StructField("occupancy_pct", DoubleType()),
    StructField("active_plan_id", StringType()),
    StructField("pending_plan_id", StringType()),
    StructField("expected_records", IntegerType())
])

config_path = Path(__file__).resolve().parents[1] / "shared" / "config" / "settings.json"

with config_path.open("r", encoding="utf-8") as file:
    settings = json.load(file)

bootstrap_servers = settings["kafka"]["bootstrap_servers"]["docker"]
raw_topic = settings["kafka"]["topics"]["raw"]
trigger_interval = settings["spark"]["trigger_interval_s"]

spark = SparkSession.builder \
    .appName("MessageTypeTest") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", bootstrap_servers) \
    .option("subscribe", raw_topic) \
    .option("startingOffsets", "latest") \
    .load()

# json mesajını tanımlanan spark şemasına göre ayrıştır
parsed_df = raw_df.select(
    col("key").cast("string").alias("key"),
    from_json(col("value").cast("string"), raw_schema).alias("data"),
    col("partition"),
    col("offset")
)

# json alanlarını ayrı dataframe sütunlarına çıkar
traffic_df = parsed_df.select(
    "key",
    "data.*",
    "partition",
    "offset"
)

# mesaj türlerine göre ayrı veri akışları
measurements_df = traffic_df.filter(
    col("message_type") == "measurement"
)

window_ends_df = traffic_df.filter(
    col("message_type") == "window_end"
)

measurement_query = measurements_df.select(
    "message_id",
    "run_id",
    "junction_id",
    "window_id",
    "sim_time_s",
    "lane_id",
    "vehicle_count",
    "queue_length"
).writeStream \
    .queryName("Measurements") \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .trigger(processingTime=f"{trigger_interval} seconds") \
    .start()

window_end_query = window_ends_df.select(
    "message_id",
    "run_id",
    "junction_id",
    "window_id",
    "sim_time_s",
    "expected_records"
).writeStream \
    .queryName("WindowEnds") \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .trigger(processingTime=f"{trigger_interval} seconds") \
    .start()

spark.streams.awaitAnyTermination()