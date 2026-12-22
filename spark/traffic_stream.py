import json
import math
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

from traffic_schema import raw_schema
from window_manager import WindowManager
from traffic_validator import TrafficValidator
from metrics_calculator import MetricsCalculator
from metrics_message import MetricsMessageBuilder
from metrics_producer import MetricsProducer


project_root = Path(__file__).resolve().parents[1]

config_path = project_root / "shared" / "config" / "settings.json"

with config_path.open("r", encoding="utf-8") as file:
    settings = json.load(file)

bootstrap_servers = settings["kafka"]["bootstrap_servers"]["docker"]
raw_topic = settings["kafka"]["topics"]["raw"]
trigger_interval = settings["spark"]["trigger_interval_s"]

# kalıcı state ve checkpoint dizinleri
state_path = Path("/app/state")
db_path = state_path / "traffic_state.db"
checkpoint_path = state_path / "checkpoint"
stream_id = "traffic-stream-v1"

validator = TrafficValidator()
metrics_calculator = MetricsCalculator()
metrics_message_builder = MetricsMessageBuilder()
metrics_producer = MetricsProducer()
spark = SparkSession.builder \
    .appName("TrafficStream") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", bootstrap_servers) \
    .option("subscribe", raw_topic) \
    .option("startingOffsets", "latest") \
    .load()

# sözleşme doğrulaması icin orijinal json içeriğini koru
parsed_df = raw_df.select(
    col("key").cast("string").alias("key"),
    col("value").cast("string").alias("raw_payload"),
    from_json(col("value").cast("string"), raw_schema).alias("data"),
    col("partition"),
    col("offset")
)

traffic_df = parsed_df.select(
    "key",
    "raw_payload",
    "data.*",
    "partition",
    "offset"
)

def reject_invalid_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")
    
def parse_finite_float(value):
    number = float(value)

    if not math.isfinite(number):
        raise ValueError(f"Non-finite JSON number: {value}")

    return number

# aynı json alanının birden fazla gönderilmesini engeller
def reject_duplicate_keys(pairs):
    result = {}

    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key}")

        result[key] = value

    return result

def process_batch(batch_df, batch_id):
    manager = WindowManager(db_path)

    try:
        # önceki batch'lerden kalan mesajlari tekrar gonder
        metrics_producer.publish_pending(manager)

        if manager.is_batch_processed(stream_id, batch_id):
            print(f"[BATCH {batch_id}] Already processed")
            return

        batch_started_at = time.perf_counter()

        input_records = 0
        added_records = 0
        accepted_window_ends = 0
        rejected_records = 0
        duplicate_records = 0
        completed_windows = 0
        incomplete_windows = 0

        run_ids = set()

        # mesajları kafka offset sırasına gore isle
        rows = batch_df.orderBy("partition", "offset").toLocalIterator()

        for row in rows:

            input_records += 1

            #okunamayan json mesajlarını reddet
            try:
                message = json.loads(
                    row["raw_payload"],
                    parse_constant=reject_invalid_constant,
                    parse_float=parse_finite_float,
                    object_pairs_hook=reject_duplicate_keys
                )
            except (ValueError, TypeError) as error:
                rejected_records += 1
                print(f"[REJECTED] offset={row['offset']} invalid json: {error}")
                continue

            #sözleşemeye uymayan mesajları pencereye ekleme
            errors = validator.validate(message)
            
            # sözleşme geçerliyse ortak config ile uyumunu kontrol et
            if not errors:
                errors = validator.validate_semantics(message, row["key"])

            if errors:
                rejected_records += 1
                print(
                    f"[REJECTED] partition={row['partition']}"
                    f" offset={row['offset']} errors: {errors}"
                )
                continue

            run_ids.add(message["run_id"])

            message_type = message.get("message_type")

            if message_type == "measurement":
                result = manager.add_measurement(message)

                if result == "ADDED":
                    added_records += 1
                elif result == "DUPLICATE":
                    duplicate_records += 1
                else:
                    rejected_records += 1

            elif message_type == "window_end":
                result = manager.register_window_end(message)

                if result == "REGISTERED":
                    accepted_window_ends += 1

                    status = manager.finalize_window(
                        message["run_id"],
                        message["junction_id"],
                        message["window_id"]
                    )

                    if status == "COMPLETE":
                        completed_windows += 1

                        # sadece eksiksiz pencereler icin metrik hesapla
                        measurements = manager.get_measurements(
                            message["run_id"],
                            message["junction_id"],
                            message["window_id"]
                        )

                        metrics = metrics_calculator.calculate_window(
                            measurements,
                            message["junction_id"]
                        )

                        #metrik mesajını oluştur ve outbox'a ekle
                        metrics_message = metrics_message_builder.build_message(
                            message,
                            measurements,
                            metrics
                        )

                        manager.add_outbox_message(metrics_message)

                        print(
                            f"[METRICS] run={message['run_id']} "
                            f"junction={message['junction_id']} "
                            f"window={message['window_id']} "
                            f"metrics={json.dumps(metrics)}"
                        )
                    
                    elif status == "INCOMPLETE":
                        incomplete_windows += 1

                    print(
                        f"[WINDOW] run={message['run_id']} "
                        f"junction={message['junction_id']} "
                        f"window={message['window_id']} "
                        f"status={status}"
                    )
                else:
                    rejected_records += 1

            else:
                rejected_records += 1

        processing_duration_ms = max(
            (time.perf_counter() - batch_started_at) * 1000,
            0.000001
        )

        accepted_records = added_records + accepted_window_ends

        throughput_rps = (
            input_records * 1000 / processing_duration_ms
        )

        if input_records > 0:
            performance_message = {
                "message_type": "performance",
                "schema_version": settings["schema_version"],
                "message_id": f"performance-{stream_id}-{batch_id}",
                "stream_id": stream_id,
                "batch_id": batch_id,
                "run_ids": sorted(run_ids),
                "input_records": input_records,
                "accepted_records": accepted_records,
                "rejected_records": rejected_records,
                "duplicate_records": duplicate_records,
                "completed_windows": completed_windows,
                "incomplete_windows": incomplete_windows,
                "processing_duration_ms": processing_duration_ms,
                "throughput_rps": throughput_rps,
                "processed_at_utc": datetime.now(
                    timezone.utc
                ).isoformat(
                    timespec="milliseconds"
                ).replace("+00:00", "Z")
            }

            manager.add_outbox_message(performance_message)

        # batch, pencere ve outbox kayıtlarını birlikte kaydet
        manager.mark_batch_processed(stream_id, batch_id)
        manager.connection.commit()

        # transaction tamamlandıktan sonra Kafka'ya gönder
        metrics_producer.publish_pending(manager)

        print(
            f"[PERFORMANCE] batch={batch_id} "
            f"runs={sorted(run_ids)} "
            f"input={input_records} "
            f"accepted={accepted_records} "
            f"rejected={rejected_records} "
            f"duplicates={duplicate_records} "
            f"duration_ms={processing_duration_ms:.2f} "
            f"throughput_rps={throughput_rps:.2f}"
        )

        print(
            f"[BATCH {batch_id}] "
            f"added={added_records} "
            f"rejected={rejected_records} "
            f"complete={completed_windows} "
            f"incomplete={incomplete_windows}"
        )

    except Exception:
        manager.connection.rollback()
        raise

    finally:
        manager.close()


# spark yeniden başladığında bekleyen metrikleri gönder
startup_manager = WindowManager(db_path)

try:
    metrics_producer.publish_pending(startup_manager)
finally:
    startup_manager.close()

query = traffic_df.writeStream \
    .queryName("TrafficWindowProcessor") \
    .foreachBatch(process_batch) \
    .outputMode("append") \
    .option("checkpointLocation", str(checkpoint_path)) \
    .trigger(processingTime=f"{trigger_interval} seconds") \
    .start()

query.awaitTermination()