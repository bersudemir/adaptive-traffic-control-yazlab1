
import json
import sys
import time
import subprocess

from collections import Counter
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from jsonschema import Draft202012Validator, FormatChecker


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


settings = load_json("shared/config/settings.json")
kafka = settings["kafka"]
topics = kafka["topics"]

connection = {
    "bootstrap.servers": kafka["bootstrap_servers"]["windows"],
    "broker.address.family": "v4"
}


def validator(name):
    return Draft202012Validator(
        load_json(f"shared/contracts/traffic_{name}.schema.json"),
        format_checker=FormatChecker()
    )


command_validator = validator("commands")
event_validator = validator("events")


def create_command(marker, measurement, target):
    command_id = str(uuid4())
    timestamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    active = measurement["active_plan_id"]

    command = {
        field: marker[field]
        for field in (
            "schema_version", "run_id", "scenario_id",
            "control_mode", "seed", "junction_id",
            "tls_id", "window_id", "sim_time_s"
        )
    }

    command.update({
        "message_id": command_id,
        "command_id": command_id,
        "message_type": "command",
        "source_metric_id": str(uuid4()),
        "source_last_produced_at_utc": measurement["produced_at_utc"],
        "processed_at_utc": timestamp,
        "command_created_at_utc": timestamp,
        "action": "KEEP" if target == active else "SWITCH",
        "current_plan_id": active,
        "target_plan_id": target,
        "density_level": "low",
        "reason": "control_failure_test"
    })

    command_validator.validate(command)
    return command


def verify_results(name, events, exit_code, previous_command, stopped):
    counts = Counter(e["event_type"] for e in events)

    expected = {
        "fixed": {"kept": 6},
        "duplicate_late": {
            "kept": 29, "accepted": 1, "applied": 1,
            "duplicate": 1, "rejected": 1
        },
        "timeout": {"timeout": 1, "rejected": 2}
    }

    if name != "connection":
        assert counts == expected[name], counts

    if name in ("fixed", "duplicate_late"):
        assert exit_code == 0
    else:
        assert exit_code != 0

    if name in ("fixed", "timeout"):
        assert all(e["active_plan_id"] == "P0" for e in events)

    if name == "timeout":
        assert any(
            e["event_type"] == "timeout" and e["junction_id"] == "J3"
            for e in events
        )

    if name == "duplicate_late":
        applied = next(e for e in events if e["event_type"] == "applied")

        assert applied["junction_id"] == "J1"
        assert applied["active_plan_id"] == "P1"
        assert applied["command_id"] == previous_command["command_id"]

        reasons = {e["reason"] for e in events}
        assert {"duplicate_command", "late_command"} <= reasons

    if name == "connection":
        assert stopped

    print("Event sayilari:", dict(counts))
    print(f"[OK] {name}", flush=True)


def run_test(name):
    print(f"\nTEST: {name}", flush=True)

    consumer = Consumer({
        **connection,
        "group.id": f"failure-test-{uuid4()}",
        "enable.auto.commit": False,
        "log_level": 0
    })

    producer = Producer({
        **connection,
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 30000,
        "log_level": 0
    })

    process = None
    stopped = False
    run_id = None
    previous_command = None

    events = []
    measurements = {}
    delivery_errors = []

    def delivery_callback(error, message):
        if error is not None:
            delivery_errors.append(str(error))

    def send(command):
        producer.produce(
            topics["commands"],
            key=command["junction_id"].encode(),
            value=json.dumps(command).encode(),
            on_delivery=delivery_callback
        )

        assert producer.flush(30) == 0
        assert not delivery_errors

    try:
        # Sadece yeni Kafka mesajları okunur.
        partitions = []

        for topic in (topics["raw"], topics["events"]):
            _, high = consumer.get_watermark_offsets(
                TopicPartition(topic, 0), timeout=10
            )

            partitions.append(TopicPartition(topic, 0, high))

        consumer.assign(partitions)

        adaptive = name == "duplicate_late"

        process = subprocess.Popen([
            sys.executable, "-m", "services.sumo_gateway.main",
            "--scenario", "S1",
            "--control-mode", "adaptive" if adaptive else "fixed",
            "--seed", "42",
            "--duration", "100" if adaptive else "20"
        ])

        deadline = time.monotonic() + 150
        idle = 0

        while time.monotonic() < deadline:
            message = consumer.poll(1.0)

            if message is None:
                if process.poll() is not None:
                    idle += 1
                    if idle >= 3:
                        break
                continue

            idle = 0

            if message.error():
                raise RuntimeError(str(message.error()))

            data = json.loads(message.value())

            if run_id is None:
                if message.topic() != topics["raw"]:
                    continue
                run_id = data["run_id"]

            if data["run_id"] != run_id:
                continue

            junction = data["junction_id"]
            key = (junction, data["window_id"])

            if message.topic() == topics["events"]:
                event_validator.validate(data)
                events.append(data)
                continue

            if data["message_type"] == "measurement":
                measurements[key] = data
                continue

            if data["message_type"] != "window_end":
                continue

            # Kafka bağlantısını bilinçli kes.
            if name == "connection":
                subprocess.run([
                    "docker", "compose", "-f", "infra/compose.yaml",
                    "stop", "kafka"
                ], check=True, timeout=60)

                stopped = True
                break

            # J3 cevabını göndermeyerek timeout oluştur.
            if name == "timeout" and junction == "J3":
                print("[TEST] J3 cevabi gonderilmiyor.")
                continue

            measurement = measurements[key]
            sim_time = data["sim_time_s"]

            switch_test = adaptive and junction == "J1" and sim_time == 20

            target = (
                "P1" if switch_test
                else measurement["active_plan_id"]
            )

            command = create_command(data, measurement, target)

            # Önceki pencerenin komutunu tekrar gönder.
            if adaptive and junction == "J1" and sim_time == 30:
                assert previous_command is not None
                send(previous_command)
                print("[TEST] Late command gonderildi.")

            send(command)

            # Aynı SWITCH komutunu ikinci kez gönder.
            if switch_test:
                previous_command = command
                send(command)
                print("[TEST] Duplicate command gonderildi.")

        exit_code = process.wait(timeout=100)

        verify_results(
            name, events, exit_code, previous_command, stopped
        )

    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            process.wait(timeout=10)

        consumer.close()

        if stopped:
            subprocess.run([
                "docker", "compose", "-f", "infra/compose.yaml",
                "up", "-d", "kafka"
            ], check=True, timeout=90)

        producer.flush(5)


if __name__ == "__main__":
    names = sys.argv[1:] or ["fixed", "duplicate_late", "timeout"]

    for name in names:
        assert name in ("fixed", "duplicate_late", "timeout", "connection")
        run_test(name)

    print("\n[OK] Tum secilen kontrol testleri basarili.")
