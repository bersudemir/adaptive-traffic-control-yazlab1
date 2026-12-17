
import json
import time

from uuid import uuid4
from datetime import datetime, timezone

from confluent_kafka import (
    Consumer,
    Producer,
    TopicPartition
)

from jsonschema import (
    Draft202012Validator,
    FormatChecker
)


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


def utc_now():
    return datetime.now(timezone.utc).isoformat().replace(
        "+00:00", "Z"
    )


settings = load_json("shared/config/settings.json")

kafka = settings["kafka"]
topics = kafka["topics"]
bootstrap = kafka["bootstrap_servers"]["windows"]

timeout = kafka["producer_delivery_timeout_s"]


# Ortak command ve event schema dosyaları.
command_validator = Draft202012Validator(
    load_json("shared/contracts/traffic_commands.schema.json"),
    format_checker=FormatChecker()
)

event_validator = Draft202012Validator(
    load_json("shared/contracts/traffic_events.schema.json"),
    format_checker=FormatChecker()
)


consumer = Consumer({
    "bootstrap.servers": bootstrap,
    "broker.address.family": "v4",
    "group.id": f"control-test-{uuid4()}",
    "enable.auto.commit": False
})

producer = Producer({
    "bootstrap.servers": bootstrap,
    "broker.address.family": "v4",
    "enable.idempotence": True,
    "acks": "all",
    "message.timeout.ms": timeout * 1000
})


# Her kavşak için testte uygulanacak hedef plan.
target_plans = {
    "J1": "P1",
    "J2": "P2",
    "J3": "P1"
}

run_id = None

commands = {}
events = []

last_measurements = {}

delivery_errors = []


def delivery_callback(error, message):
    if error is not None:
        delivery_errors.append(str(error))


def flush():
    remaining = producer.flush(timeout)

    if remaining or delivery_errors:
        raise RuntimeError(
            f"Kafka delivery error: {delivery_errors}"
        )


# Window_end geldiğinde test command oluşturulur.
def create_test_command(marker):

    junction_id = marker["junction_id"]
    window_id = marker["window_id"]
    sim_time = marker["sim_time_s"]

    measurement = last_measurements[
        (junction_id, window_id)
    ]

    active_plan = measurement["active_plan_id"]

    # 20. saniyede SWITCH, diğer pencerelerde KEEP.
    target_plan = (
        target_plans[junction_id]
        if sim_time == 20
        else active_plan
    )

    command_id = str(uuid4())
    timestamp = utc_now()

    return {
        "schema_version": marker["schema_version"],
        "message_id": command_id,
        "message_type": "command",
        "command_id": command_id,

        "run_id": marker["run_id"],
        "scenario_id": marker["scenario_id"],
        "control_mode": marker["control_mode"],
        "seed": marker["seed"],

        "junction_id": junction_id,
        "tls_id": marker["tls_id"],

        "window_id": window_id,
        "sim_time_s": sim_time,

        # Spark kullanılmadığı için test metric ID oluşturulur.
        "source_metric_id": str(uuid4()),

        "source_last_produced_at_utc": (
            measurement["produced_at_utc"]
        ),

        "processed_at_utc": timestamp,
        "command_created_at_utc": timestamp,

        "action": (
            "SWITCH"
            if target_plan != active_plan
            else "KEEP"
        ),

        "current_plan_id": active_plan,
        "target_plan_id": target_plan,

        "density_level": (
            "high" if sim_time == 20 else "low"
        ),

        "reason": "b7_integration_test"
    }


try:

    # Eski run mesajlarını okumamak için son offset alınır.
    partitions = []

    for topic in [topics["raw"], topics["events"]]:

        partition = TopicPartition(topic, 0)

        low, high = consumer.get_watermark_offsets(
            partition,
            timeout=10
        )

        partitions.append(
            TopicPartition(topic, 0, high)
        )

    consumer.assign(partitions)

    print("B7 - KAFKA CONTROL TESTI")
    print("[READY] Gateway baslatilabilir.", flush=True)

    # Sonsuz bekleme oluşmasını engeller.
    deadline = time.monotonic() + 180

    while time.monotonic() < deadline:

        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            raise RuntimeError(str(message.error()))

        data = json.loads(
            message.value().decode("utf-8")
        )

        if run_id is None:

            if (
                message.topic() != topics["raw"]
                or data["control_mode"] != "adaptive"
            ):
                continue

            run_id = data["run_id"]

            print("Run ID:", run_id)


        if data["run_id"] != run_id:
            continue

        junction_id = data["junction_id"]

        assert message.key() == junction_id.encode("utf-8")


        if message.topic() == topics["raw"]:

            key = (
                junction_id,
                data["window_id"]
            )

            if data["message_type"] == "measurement":

                # Pencerenin son ölçümü ve gerçek plan saklanır.
                last_measurements[key] = data

            elif data["message_type"] == "window_end":

                command = create_test_command(data)

                command_validator.validate(command)

                assert key not in commands

                commands[key] = command

                producer.produce(
                    topics["commands"],
                    key=junction_id.encode("utf-8"),
                    value=json.dumps(command).encode("utf-8"),
                    on_delivery=delivery_callback
                )

                flush()

                if command["action"] == "SWITCH":

                    print(
                        f"[SENT] {junction_id} | "
                        f"t={command['sim_time_s']} | "
                        f"SWITCH {command['target_plan_id']}"
                    )


        elif message.topic() == topics["events"]:

            event_validator.validate(data)

            events.append(data)

            assert data["event_type"] in (
                "accepted", "applied", "kept"
            ), data

            # Event ile command arasındaki zincir doğrulanır.
            key = (
                junction_id,
                data["window_id"]
            )

            command = commands[key]

            for field in [
                "run_id",
                "command_id",
                "source_metric_id",
                "source_last_produced_at_utc",
                "processed_at_utc",
                "command_created_at_utc"
            ]:
                assert data[field] == command[field]

            if data["event_type"] == "accepted":

                assert data["active_plan_id"] == "P0"

                assert data["pending_plan_id"] == (
                    target_plans[junction_id]
                )

            elif data["event_type"] == "applied":

                assert data["previous_plan_id"] == "P0"

                assert data["active_plan_id"] == (
                    target_plans[junction_id]
                )

                assert data["pending_plan_id"] is None

                assert data["applied_sim_time_s"] == 91

                print(
                    f"[OK] {junction_id} | "
                    f"APPLIED {data['active_plan_id']} | "
                    f"t={data['applied_sim_time_s']}"
                )

            elif data["event_type"] == "kept":

                assert data["active_plan_id"] == (
                    command["current_plan_id"]
                )


        # 120 saniye / 10 saniye * 3 kavşak = 36 command.
        # 33 kept + 3 accepted + 3 applied = 39 event.
        if len(commands) == 36 and len(events) == 39:
            break


    assert len(commands) == 36
    assert len(events) == 39

    for event_type, expected_count in [
        ("kept", 33),
        ("accepted", 3),
        ("applied", 3)
    ]:

        count = sum(
            event["event_type"] == event_type
            for event in events
        )

        assert count == expected_count

        print(f"[OK] {event_type}: {count}")


    # Her komut en fazla bir kez uygulanmış olmalı.
    applied_ids = [
        event["command_id"]
        for event in events
        if event["event_type"] == "applied"
    ]

    assert len(applied_ids) == len(set(applied_ids))

    assert {
        event["junction_id"]
        for event in events
        if event["event_type"] == "applied"
    } == set(target_plans)

    print("\n[OK] 36 command / 39 event kontrol edildi.")
    print("[OK] B7 Kafka-SUMO kontrol testi basarili.")


finally:

    consumer.close()
    producer.flush(timeout)
