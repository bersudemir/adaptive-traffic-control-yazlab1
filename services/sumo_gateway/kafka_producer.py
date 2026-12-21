
import json

from confluent_kafka import Producer
from jsonschema import Draft202012Validator, FormatChecker


class TrafficProducer:

    def __init__(self, settings, kafka_environment="windows"):

        kafka_settings = settings["kafka"]

        self.topic = kafka_settings["topics"]["raw"]

        self.events_topic = kafka_settings["topics"]["events"]

        self.delivery_timeout_s = kafka_settings[
            "producer_delivery_timeout_s"
        ]

        self.delivery_errors = []
        self.delivered_count = 0

        self.producer = Producer({
            "bootstrap.servers": kafka_settings[
                "bootstrap_servers"
            ][kafka_environment],

            "broker.address.family": "v4",
            "client.id": "sumo-gateway",
            "enable.idempotence": True,
            "acks": "all",

            "message.timeout.ms": (
                self.delivery_timeout_s * 1000
            )
        })

        # Event mesajları ortak schema ile doğrulanır.
        with open(
            "shared/contracts/traffic_events.schema.json",
            encoding="utf-8"
        ) as file:

            schema = json.load(file)

        self.event_validator = Draft202012Validator(
            schema,
            format_checker=FormatChecker()
        )


    def delivery_callback(self, error, message):

        if error is not None:
            self.delivery_errors.append(str(error))

        else:
            self.delivered_count += 1


    def check_errors(self):

        if self.delivery_errors:

            raise RuntimeError(
                "Kafka mesaj teslim hatasi: "
                + "; ".join(self.delivery_errors)
            )


    def publish(self, message):

        self.check_errors()

        message_type = message["message_type"]

        # Message type üzerinden doğru topic seçilir.
        if message_type == "event":

            self.event_validator.validate(message)

            topic = self.events_topic

        elif message_type in ("measurement", "window_end"):

            topic = self.topic

        else:

            raise ValueError("Gecersiz message type.")


        # Window marker'dan önce ölçümlerin teslimi sağlanır.
        if message_type == "window_end":
            self.flush()

        key = message["junction_id"].encode("utf-8")

        value = json.dumps(
            message,
            ensure_ascii=False,
            allow_nan=False
        ).encode("utf-8")

        self.producer.produce(
            topic=topic,
            key=key,
            value=value,
            on_delivery=self.delivery_callback
        )

        self.producer.poll(0)

        self.check_errors()


    def flush(self):

        remaining = self.producer.flush(
            self.delivery_timeout_s
        )

        self.check_errors()

        if remaining > 0:

            raise TimeoutError(
                f"Kafka'ya teslim edilemeyen "
                f"mesaj sayisi: {remaining}"
            )
