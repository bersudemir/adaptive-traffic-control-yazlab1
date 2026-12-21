
import argparse
import json

from uuid import uuid4

from confluent_kafka import Consumer, Producer
from jsonschema import Draft202012Validator, FormatChecker

from .decision import DecisionEngine
from .commands import create_command


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


def main():

    # Ortak config ve decision threshold dosyaları okunur.
    settings = load_json("shared/config/settings.json")

    thresholds = load_json(
        "shared/config/decision_thresholds.json"
    )

    junctions = load_json(
        "shared/config/junctions.json"
    )

    kafka_settings = settings["kafka"]

    # Windows ve Docker ortamları desteklenir.
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--kafka-environment",
        choices=list(kafka_settings["bootstrap_servers"]),
        default="windows"
    )

    args = parser.parse_args()

    bootstrap_servers = kafka_settings[
        "bootstrap_servers"
    ][args.kafka_environment]

    delivery_timeout = kafka_settings[
        "producer_delivery_timeout_s"
    ]

    metrics_topic = kafka_settings["topics"]["metrics"]
    commands_topic = kafka_settings["topics"]["commands"]

    # Beklenen TLS ID ve kayıt sayıları belirlenir.
    junction_map = {}

    window_size = settings["simulation"]["window_size_s"]

    interval = settings["simulation"]["measurement_interval_s"]

    for junction in junctions["junctions"]:

        lane_count = sum(
            len(approach["lane_ids"])
            for approach in junction["approaches"]
        )

        junction_map[junction["junction_id"]] = {
            "tls_id": junction["tls_id"],
            "expected_records": (
                lane_count * window_size // interval
            )
        }

    # Gelen ve giden mesajların V1.1 schema kontrolü.
    metrics_validator = Draft202012Validator(
        load_json(
            "shared/contracts/traffic_metrics.schema.json"
        ),
        format_checker=FormatChecker()
    )

    commands_validator = Draft202012Validator(
        load_json(
            "shared/contracts/traffic_commands.schema.json"
        ),
        format_checker=FormatChecker()
    )

    engine = DecisionEngine(settings, thresholds)

    # Consumer, Spark tarafından gönderilen metrics okur.
    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "broker.address.family": "v4",
        "group.id": f"decision-service-{uuid4()}",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False
    })

    # Producer, Gateway için command mesajı gönderir.
    producer = Producer({
        "bootstrap.servers": bootstrap_servers,
        "broker.address.family": "v4",
        "client.id": "decision-service",
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": delivery_timeout * 1000
    })

    delivery_errors = []

    def delivery_callback(error, message):

        if error is not None:
            delivery_errors.append(str(error))

    # Partition ataması tamamlandığında servis hazırdır.
    def on_assign(consumer, partitions):

        consumer.assign(partitions)

        print(
            "[READY] Decision service metrics bekliyor.",
            flush=True
        )

    consumer.subscribe(
        [metrics_topic],
        on_assign=on_assign
    )

    print("DECISION SERVICE")
    print("Kafka:", bootstrap_servers)
    print("Input topic:", metrics_topic)
    print("Output topic:", commands_topic)

    try:

        while True:

            # Yeni metric mesajı beklenir.
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                raise RuntimeError(str(message.error()))

            metric = json.loads(
                message.value().decode("utf-8")
            )

            # Eksik veya hatalı mesajla karar verilmez.
            metrics_validator.validate(metric)

            junction_id = metric["junction_id"]

            expected = junction_map[junction_id]

            if message.key() != junction_id.encode("utf-8"):
                raise ValueError("Gecersiz Kafka message key.")

            if metric["tls_id"] != expected["tls_id"]:
                raise ValueError("Gecersiz TLS ID.")

            if (
                metric["expected_records"]
                != expected["expected_records"]
                or metric["received_records"]
                != expected["expected_records"]
            ):
                raise ValueError("Eksik pencere kayitlari.")

            expected_end = (
                metric["window_id"] + 1
            ) * window_size

            if (
                metric["window_end_s"] != expected_end
                or metric["sim_time_s"] != expected_end
                or metric["window_start_s"]
                != expected_end - window_size
            ):
                raise ValueError("Gecersiz window bilgileri.")

            # Daha önce yazdığımız karar algoritması.
            decision = engine.decide(metric)

            if decision is None:

                # Duplicate window tekrar işlenmez.
                consumer.commit(
                    message=message,
                    asynchronous=False
                )

                continue

            # Karar, ortak command formatına dönüştürülür.
            command = create_command(metric, decision)

            commands_validator.validate(command)

            # Kafka üzerinden Gateway'e command gönderilir.
            producer.produce(
                topic=commands_topic,
                key=junction_id.encode("utf-8"),
                value=json.dumps(
                    command,
                    ensure_ascii=False,
                    allow_nan=False
                ).encode("utf-8"),
                on_delivery=delivery_callback
            )

            remaining = producer.flush(delivery_timeout)

            if delivery_errors or remaining > 0:

                raise RuntimeError(
                    "Command teslim edilemedi: "
                    + "; ".join(delivery_errors)
                )

            # Command teslim edilmeden metric offset onaylanmaz.
            consumer.commit(
                message=message,
                asynchronous=False
            )

            print(
                f"[DECISION] "
                f"{junction_id} | "
                f"t={command['sim_time_s']} | "
                f"{command['density_level']} | "
                f"{command['action']} | "
                f"{command['current_plan_id']} -> "
                f"{command['target_plan_id']} | "
                f"{command['reason']}",
                flush=True
            )

    except KeyboardInterrupt:

        print("\nDecision service durduruldu.")

    finally:

        consumer.close()

        producer.flush(delivery_timeout)


if __name__ == "__main__":
    main()
