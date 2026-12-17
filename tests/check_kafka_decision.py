
import json
import time

from datetime import datetime, timezone
from uuid import uuid4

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
junctions = load_json("shared/config/junctions.json")

experiment_settings = load_json(
    "shared/config/experiment_settings.json"
)

kafka = settings["kafka"]
bootstrap = kafka["bootstrap_servers"]["windows"]

metrics_topic = kafka["topics"]["metrics"]
commands_topic = kafka["topics"]["commands"]

window_size = settings["simulation"]["window_size_s"]

warmup_s = experiment_settings["warmup_s"]
warmup_windows = warmup_s // window_size

junction_map = {
    junction["junction_id"]: junction
    for junction in junctions["junctions"]
}


# Ortak mesaj formatları kontrol edilir.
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


producer = Producer({
    "bootstrap.servers": bootstrap,
    "broker.address.family": "v4",
    "enable.idempotence": True,
    "acks": "all",
    "message.timeout.ms": 30000
})

consumer = Consumer({
    "bootstrap.servers": bootstrap,
    "broker.address.family": "v4",
    "group.id": f"decision-test-{uuid4()}",
    "enable.auto.commit": False
})


# Test için örnek trafik göstergeleri oluşturulur.
def make_indicators(queue):

    return {
        "avg_vehicle_count": queue,
        "avg_queue_length": queue,
        "avg_waiting_time_s": 5.0 if queue else None,
        "mean_speed_mps": 0.0 if queue else None,
        "occupancy_pct": 20.0 if queue else 0.0
    }


# Spark'ın göndereceği formatta metric oluşturulur.
def make_metric(
    run_id,
    junction_id,
    window_id,
    control_mode,
    main_queue=0,
    side_queue=0
):

    junction = junction_map[junction_id]

    lane_count = sum(
        len(approach["lane_ids"])
        for approach in junction["approaches"]
    )

    expected_records = (
        lane_count * window_size
        // settings["simulation"]["measurement_interval_s"]
    )

    end_s = (window_id + 1) * window_size
    timestamp = utc_now()

    approaches = []

    for approach in junction["approaches"]:

        approach_id = approach["approach_id"]

        queue = (
            main_queue / 2
            if approach_id.startswith("main_")
            else side_queue / 2
        )

        approaches.append({
            "approach_id": approach_id,
            **make_indicators(queue)
        })

    total_lane_length = sum(
        sum(a["lane_lengths_m"].values())
        for a in junction["approaches"]
    )

    occupied_lane_length = sum(
        sum(a["lane_lengths_m"].values())
        for a in junction["approaches"]
        if (
            main_queue > 0
            if a["approach_id"].startswith("main_")
            else side_queue > 0
        )
    )

    junction_metrics = make_indicators(
        main_queue + side_queue
    )

    junction_metrics["occupancy_pct"] = (
        20.0 * occupied_lane_length / total_lane_length
    )

    return {
        "schema_version": settings["schema_version"],
        "message_id": str(uuid4()),
        "message_type": "metrics",
        "run_id": run_id,
        "scenario_id": "S1",
        "control_mode": control_mode,
        "seed": 42,
        "junction_id": junction_id,
        "tls_id": junction["tls_id"],
        "window_id": window_id,
        "window_start_s": end_s - window_size,
        "window_end_s": end_s,
        "sim_time_s": end_s,
        "source_window_end_id": str(uuid4()),
        "source_last_produced_at_utc": timestamp,
        "processed_at_utc": timestamp,
        "expected_records": expected_records,
        "received_records": expected_records,
        "complete": True,
        "active_plan_id": "P0",
        "pending_plan_id": None,
        "junction_metrics": junction_metrics,
        "approaches": approaches
    }


# Metric gönderilir ve karşılık gelen command doğrulanır.
def send_and_check(
    metric,
    expected_action,
    expected_plan,
    expected_reason=None
):

    metrics_validator.validate(metric)

    delivery_errors = []

    def delivery_callback(error, message):
        if error is not None:
            delivery_errors.append(str(error))

    producer.produce(
        metrics_topic,
        key=metric["junction_id"].encode("utf-8"),
        value=json.dumps(
            metric, allow_nan=False
        ).encode("utf-8"),
        on_delivery=delivery_callback
    )

    remaining = producer.flush(30)

    if remaining or delivery_errors:
        raise RuntimeError(
            f"Metric teslim edilemedi: {delivery_errors}"
        )

    deadline = time.monotonic() + 40

    while time.monotonic() < deadline:

        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            raise RuntimeError(str(message.error()))

        command = json.loads(
            message.value().decode("utf-8")
        )

        # Başka run mesajları dikkate alınmaz.
        if command["run_id"] != metric["run_id"]:
            continue

        assert command["source_metric_id"] == metric["message_id"]

        commands_validator.validate(command)

        assert message.key() == metric["junction_id"].encode("utf-8")

        # Metric ve command arasındaki bilgiler korunmalı.
        for field in [
            "run_id",
            "scenario_id",
            "control_mode",
            "seed",
            "junction_id",
            "tls_id",
            "window_id",
            "sim_time_s",
            "source_last_produced_at_utc",
            "processed_at_utc"
        ]:
            assert command[field] == metric[field]

        assert command["current_plan_id"] == metric["active_plan_id"]
        assert command["action"] == expected_action, command
        assert command["target_plan_id"] == expected_plan, command

        if expected_reason is not None:
            assert command["reason"] == expected_reason, command

        print(
            f"[OK] {command['junction_id']} | "
            f"t={command['sim_time_s']} | "
            f"{command['action']} "
            f"{command['target_plan_id']} | "
            f"{command['reason']}"
        )

        return

    raise TimeoutError("Decision command alinamadi.")


try:

    # Sadece yeni command mesajları okunur.
    partition = TopicPartition(commands_topic, 0)

    low, high = consumer.get_watermark_offsets(
        partition,
        timeout=10
    )

    consumer.assign([
        TopicPartition(commands_topic, 0, high)
    ])

    print("KAFKA DECISION TESTI")
    print("=" * 50)

    # TEST 1 - Fixed mode
    print("\nFIXED MODE")

    metric = make_metric(
        str(uuid4()),
        "J2",
        0,
        "fixed",
        main_queue=20
    )

    send_and_check(
        metric,
        "KEEP",
        "P0",
        "fixed_mode"
    )

    # TEST 2, 3, 4 - Kavşak bazlı adaptive kontrol.
    expected_plans = {
        "J1": "P1",
        "J2": "P0",
        "J3": "P1"
    }

    run_id = str(uuid4())

    for junction_id, target_plan in expected_plans.items():

        print(f"\nADAPTIVE MODE - {junction_id}")

        # Warmup boyunca HIGH olsa bile P0 korunmalı.
        for window_id in range(warmup_windows):

            metric = make_metric(
                run_id,
                junction_id,
                window_id,
                "adaptive",
                main_queue=20
            )

            send_and_check(
                metric,
                "KEEP",
                "P0",
                "warmup_period"
            )

        # Warmup sonrası ilk pencere.
        metric = make_metric(
            run_id,
            junction_id,
            warmup_windows,
            "adaptive",
            main_queue=10
        )

        send_and_check(metric, "KEEP", "P0")

        # Warmup sonrası ikinci ardışık pencere.
        metric = make_metric(
            run_id,
            junction_id,
            warmup_windows + 1,
            "adaptive",
            main_queue=10
        )

        expected_action = (
            "KEEP" if target_plan == "P0"
            else "SWITCH"
        )

        send_and_check(
            metric,
            expected_action,
            target_plan
        )

    total_checks = (
        1 + len(expected_plans) * (warmup_windows + 2)
    )

    print(
        f"\n[OK] {total_checks}/{total_checks} "
        "Kafka command kontrolu basarili."
    )

finally:

    consumer.close()
    producer.flush(30)
