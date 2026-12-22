import json
from pathlib import Path
from confluent_kafka import Producer


class MetricsProducer:
    def __init__(self):
        project_root = Path(__file__).resolve().parents[1]
        config_path = project_root / "shared" / "config" / "settings.json"

        with config_path.open("r", encoding="utf-8") as file:
            settings = json.load(file)

        kafka_settings = settings["kafka"]

        self.topic = kafka_settings["topics"]["metrics"]
        self.performance_topic = kafka_settings["topics"]["performance"]
        self.delivery_timeout = kafka_settings["producer_delivery_timeout_s"]

        self.producer = Producer({
            "bootstrap.servers": kafka_settings["bootstrap_servers"]["docker"],
            "enable.idempotence": True,
            "acks": "all",
            "message.timeout.ms": self.delivery_timeout * 1000
        })

    def publish(self, junction_id, payload, topic=None):
        delivery_results = []

        # kafka'nın gönderim sonucunu al
        def delivery_callback(error, message):
            delivery_results.append(error)

        self.producer.produce(
            topic=topic or self.topic,
            key=junction_id,
            value=payload,
            on_delivery=delivery_callback
        )

        remaining = self.producer.flush(self.delivery_timeout + 1)

        # gönderim onayı alinmadan mesajı başarılı sayma
        if remaining > 0 or not delivery_results:
            raise RuntimeError("Kafka delivery confirmation missing")

        if delivery_results[0] is not None:
            raise RuntimeError(
                f"Kafka delivery failed: {delivery_results[0]}"
            )

    def publish_pending(self, manager):
        pending_messages = manager.get_pending_messages()

        for message in pending_messages:
            payload = json.loads(message["payload"])

            if payload["message_type"] == "performance":
                topic = self.performance_topic
            else:
                topic = self.topic

            self.publish(
                message["junction_id"],
                message["payload"],
                topic=topic
            )



            # onaylanan her mesajın durumunu kalıcı olarak güncelle
            manager.mark_message_sent(message["message_id"])
            manager.connection.commit()

            print(
                f"[PUBLISHED] message_id={message['message_id']} "
                f"topic={topic} "
                f"key={message['junction_id']}"
            )