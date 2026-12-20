import json
from pathlib import Path
from pyspark.sql import SparkSession

config_path = Path(__file__).resolve().parents[1] / "shared" / "config" / "settings.json"

with config_path.open("r", encoding="utf-8") as file:
    settings = json.load(file)

bootstrap_servers = settings["kafka"]["bootstrap_servers"]["docker"]
raw_topic = settings["kafka"]["topics"]["raw"]
trigger_interval = settings["spark"]["trigger_interval_s"]

spark = SparkSession.builder \
    .appName("KafkaReadTest") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# eski test mesajlarını okumamak icin latest kullanılıyor
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", bootstrap_servers) \
    .option("subscribe", raw_topic) \
    .option("startingOffsets", "latest") \
    .load()

# kafka binary formatındaki mesajları okunabilir metne dönüştür
messages_df = raw_df.selectExpr(
    "CAST(key AS STRING) AS key",
    "CAST(value AS STRING) AS value",
    "topic",
    "partition",
    "offset"
)

# test aşamasında gelen mesajları terminale yazdır
query = messages_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .trigger(processingTime=f"{trigger_interval} seconds") \
    .start()

query.awaitTermination()