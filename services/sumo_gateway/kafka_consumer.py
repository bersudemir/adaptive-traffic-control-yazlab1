
import json

from uuid import uuid4

from confluent_kafka import (
    Consumer,
    TopicPartition
)

from jsonschema import (
    Draft202012Validator,
    FormatChecker
)


class CommandConsumer:

    def __init__(self, settings, kafka_environment="windows"):

        kafka_settings = settings["kafka"]

        self.topic = kafka_settings["topics"]["commands"]

        # Decision service ile aynı Kafka broker kullanılır.
        bootstrap_servers = kafka_settings[
            "bootstrap_servers"
        ][kafka_environment]

        # Her gateway başlangıcı için ayrı consumer group.
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "broker.address.family": "v4",
            "group.id": f"sumo-gateway-{uuid4()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "latest"
        })

        # Ortak V1.1 command schema okunur.
        with open(
            "shared/contracts/traffic_commands.schema.json",
            encoding="utf-8"
        ) as file:

            schema = json.load(file)

        self.validator = Draft202012Validator(
            schema,
            format_checker=FormatChecker()
        )


    def start(self):

        # Eski simulation run komutları okunmaz.
        # Mevcut topic'in son offset değerinden başlanır.
        partition = TopicPartition(self.topic, 0)

        low, high = self.consumer.get_watermark_offsets(
            partition,
            timeout=10
        )

        self.consumer.assign([
            TopicPartition(self.topic, 0, high)
        ])

        print(
            "[READY] Gateway command consumer hazir.",
            flush=True
        )


    def poll(self, timeout=1.0):

        # Kafka'dan yeni command beklenir.
        message = self.consumer.poll(timeout)

        if message is None:
            return None

        if message.error():
            raise RuntimeError(str(message.error()))

        command = json.loads(
            message.value().decode("utf-8")
        )

        # Gelen command ortak sözleşmeye uygun mu?
        self.validator.validate(command)

        # Kafka key ile junction_id aynı olmalı.
        expected_key = command[
            "junction_id"
        ].encode("utf-8")

        if message.key() != expected_key:
            raise ValueError("Gecersiz command message key.")

        # KEEP komutunda mevcut ve hedef plan aynı olmalı.
        if (
            command["action"] == "KEEP"
            and command["current_plan_id"]
            != command["target_plan_id"]
        ):
            raise ValueError("Gecersiz KEEP command.")

        # SWITCH komutunda hedef plan farklı olmalı.
        if (
            command["action"] == "SWITCH"
            and command["current_plan_id"]
            == command["target_plan_id"]
        ):
            raise ValueError("Gecersiz SWITCH command.")

        return command


    def close(self):

        # Consumer bağlantısı güvenli şekilde kapatılır.
        self.consumer.close()
