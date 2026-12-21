import json
import os
from pathlib import Path

from confluent_kafka import Consumer, KafkaError
from jsonschema import Draft202012Validator, FormatChecker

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
    topics["events"]: "traffic_events.schema.json"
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

            
            message = json.loads(kafka_message.value())
            validators[topic].validate(message)

           
            writer.write(message)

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