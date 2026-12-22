import json
import math
import os
from pathlib import Path

from confluent_kafka import Consumer, KafkaError
from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import ValidationError

from writer import ClickHouseWriter


BASE_DIR = Path(__file__).resolve().parents[1]

settings = json.loads(
    (BASE_DIR / "shared/config/settings.json").read_text(encoding="utf-8")
)

kafka_settings = settings["kafka"]
topics = kafka_settings["topics"]

topic_contracts = {
    topics["metrics"]: "traffic_metrics.schema.json",
    topics["commands"]: "traffic_commands.schema.json",
    topics["events"]: "traffic_events.schema.json",
    topics["performance"]: "traffic_performance.schema.json"
}

validators = {}

for topic, schema_file in topic_contracts.items():
    schema = json.loads(
        (BASE_DIR / "shared/contracts" / schema_file).read_text(
            encoding="utf-8"
        )
    )

    Draft202012Validator.check_schema(schema)

    validators[topic] = Draft202012Validator(
        schema,
        format_checker=FormatChecker()
    )

# standart dışı sayısal degerlerin reddedilmesi
def reject_invalid_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")


def parse_finite_float(value):
    number = float(value)

    if not math.isfinite(number):
        raise ValueError(f"Non-finite number: {value}")

    return number


# json içerisindeki tekrarlanan alanların reddedilmesi
def reject_duplicate_keys(pairs):
    result = {}

    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key}")

        result[key] = value

    return result

def validate_semantics(message, kafka_key):

    if message["message_type"] == "performance":
        if (
            kafka_key is None
            or kafka_key.decode("utf-8") != message["stream_id"]
        ):
            raise ValueError("Kafka key does not match stream_id")

        classified_records = (
            message["accepted_records"]
            + message["rejected_records"]
            + message["duplicate_records"]
        )

        if message["input_records"] != classified_records:
            raise ValueError("Invalid performance record counts")

        expected_throughput = (
            message["input_records"] * 1000
            / message["processing_duration_ms"]
        )

        if not math.isclose(
            message["throughput_rps"],
            expected_throughput,
            rel_tol=1e-6,
            abs_tol=1e-6
        ):
            raise ValueError("Invalid throughput calculation")

        return

    # kafka anahtarı ile kavsak kimliginin uyumu
    if kafka_key is None or kafka_key.decode("utf-8") != message["junction_id"]:
        raise ValueError("Kafka key does not match junction_id")

    if message["message_type"] == "metrics":
        # yalnızca eksiksiz pencerelerin kaydedilmesi
        if message["expected_records"] != message["received_records"]:
            raise ValueError("Incomplete metric window")

        expected_approaches = {
            "main_east",
            "main_west",
            "side_north",
            "side_south"
        }

        received_approaches = {
            approach["approach_id"]
            for approach in message["approaches"]
        }

        if received_approaches != expected_approaches:
            raise ValueError("Invalid approach coverage")

        window_size = settings["simulation"]["window_size_s"]
        expected_start = message["window_id"] * window_size
        expected_end = expected_start + window_size

        # pencere kimligi ile zaman aralığının uyumu
        if (
            message["window_start_s"] != expected_start
            or message["window_end_s"] != expected_end
            or message["sim_time_s"] != expected_end
        ):
            raise ValueError("Invalid window boundaries")

def main():
    kafka_env = os.getenv("KAFKA_ENV", "docker")

    consumer = Consumer({
        "bootstrap.servers": kafka_settings["bootstrap_servers"][kafka_env],
        "group.id": "clickhouse-writer-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False
    })

    writer = None

    try:
        writer = ClickHouseWriter()

        consumer.subscribe(list(topic_contracts))

        print("[STARTED] ClickHouse Writer is ready")

        while True:
            kafka_message = consumer.poll(1.0)

            if kafka_message is None:
                continue

            if kafka_message.error():
                if kafka_message.error().code() == KafkaError._PARTITION_EOF:
                    continue

                raise RuntimeError(str(kafka_message.error()))

            topic = kafka_message.topic()

            
            # mesajın yapısal ve semantik olarak doğrulanması
            try:
                message = json.loads(
                    kafka_message.value(),
                    parse_constant=reject_invalid_constant,
                    parse_float=parse_finite_float,
                    object_pairs_hook=reject_duplicate_keys
                )

                validators[topic].validate(message)
                validate_semantics(message, kafka_message.key())

            except (ValueError, ValidationError, TypeError) as error:
                print(
                    f"[REJECTED] topic={topic} "
                    f"offset={kafka_message.offset()} "
                    f"reason={error}"
                )

                consumer.commit(
                    message=kafka_message,
                    asynchronous=False
                )

                continue

           
            # kayıt başarısızsa offset ilerletilmemeli
            try:
                writer.write(message)

            except Exception as error:
                print(
                    f"[WRITE_ERROR] topic={topic} "
                    f"message_id={message['message_id']} "
                    f"offset={kafka_message.offset()} "
                    f"reason={error}"
                )

                raise

            consumer.commit(
                message=kafka_message,
                asynchronous=False
            )

            print(
                f"[STORED] topic={topic} "
                f"message_id={message['message_id']} "
                f"offset={kafka_message.offset()}"
            )

    except KeyboardInterrupt:
        print("[STOPPED] ClickHouse Writer")

    finally:
        consumer.close()

        if writer is not None:
            writer.close()


if __name__ == "__main__":
    main()