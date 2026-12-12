
import json
from copy import deepcopy
from pathlib import Path
from datetime import datetime

from jsonschema import Draft202012Validator, FormatChecker


contracts = Path("shared/contracts")
examples = contracts / "examples"

schemas = {}
messages = {}
passed = 0


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


def check_valid(schema_name, message, label):
    global passed

    schemas[schema_name].validate(message)
    print(f"[OK] {label}")
    passed += 1


def check_invalid(schema_name, message, label):
    global passed

    assert not schemas[schema_name].is_valid(message), label
    print(f"[OK] Hatali mesaj reddedildi: {label}")
    passed += 1


print("G0 - MESAJ SOZLESMESI TESTI V1.1")
print("=" * 60)

for name in ["raw", "metrics", "commands", "events"]:
    schema = load_json(
        contracts / f"traffic_{name}.schema.json"
    )

    Draft202012Validator.check_schema(schema)

    schemas[name] = Draft202012Validator(
        schema,
        format_checker=FormatChecker()
    )


tests = [
    ("raw", "traffic_raw"),
    ("raw", "traffic_window_end"),
    ("metrics", "traffic_metrics"),
    ("commands", "traffic_commands"),
    ("events", "traffic_events")
]

for schema_name, example_name in tests:
    message = load_json(
        examples / f"{example_name}.json"
    )

    messages[example_name] = message

    check_valid(schema_name, message, example_name)


# Bos serit testi

empty_lane = deepcopy(messages["traffic_raw"])

empty_lane.update({
    "vehicle_count": 0,
    "queue_length": 0,
    "waiting_time_s": 0,
    "mean_speed_mps": None,
    "occupancy_pct": 0
})

check_valid("raw", empty_lane, "Bos seritte null hiz")


# Hatali mesaj testleri

bad = deepcopy(empty_lane)
bad["mean_speed_mps"] = 0

check_invalid("raw", bad, "Bos seritte sifir hiz")


bad = deepcopy(messages["traffic_raw"])
bad["mean_speed_mps"] = None

check_invalid("raw", bad, "Arac varken null hiz")


bad = deepcopy(messages["traffic_raw"])
bad["expected_records"] = 70

check_invalid("raw", bad, "Olcumde expected_records")


bad = deepcopy(messages["traffic_window_end"])
del bad["expected_records"]

check_invalid("raw", bad, "Eksik expected_records")


bad = deepcopy(messages["traffic_window_end"])
bad["vehicle_count"] = 5

check_invalid("raw", bad, "Window_end icinde trafik olcumu")


bad = deepcopy(messages["traffic_raw"])
bad["schema_version"] = "1.0"

check_invalid("raw", bad, "Eski sema surumu")


bad = deepcopy(messages["traffic_metrics"])
bad["complete"] = False

check_invalid("metrics", bad, "Tamamlanmamis pencere")


bad = deepcopy(messages["traffic_metrics"])
del bad["junction_metrics"]

check_invalid("metrics", bad, "Eksik kavsak metrikleri")


bad = deepcopy(messages["traffic_commands"])
bad["action"] = "CHANGE"

check_invalid("commands", bad, "Eski CHANGE komutu")


bad = deepcopy(messages["traffic_commands"])

bad.update({
    "control_mode": "fixed",
    "action": "SWITCH",
    "target_plan_id": "P1"
})

check_invalid("commands", bad, "Fixed modda SWITCH")


bad = deepcopy(messages["traffic_events"])
bad["event_type"] = "applied"

check_invalid("events", bad, "Eksik uygulama zamani")


# Gecerli SWITCH komutu

switch = deepcopy(messages["traffic_commands"])

switch.update({
    "action": "SWITCH",
    "target_plan_id": "P1"
})

check_valid("commands", switch, "SWITCH komutu")


# Gecerli uygulama olayi

applied = deepcopy(messages["traffic_events"])

applied.update({
    "event_type": "applied",
    "active_plan_id": "P1",
    "target_plan_id": "P1",
    "pending_plan_id": None,
    "applied_sim_time_s": 90,
    "applied_at_utc": "2026-12-10T15:00:05Z",
    "event_at_utc": "2026-12-10T15:00:05Z"
})

check_valid("events", applied, "Plan uygulama olayi")


# Mesajlar arasi tutarlilik

raw = messages["traffic_raw"]
end = messages["traffic_window_end"]
metrics = messages["traffic_metrics"]
command = messages["traffic_commands"]
event = messages["traffic_events"]

assert metrics["expected_records"] == end["expected_records"]
assert metrics["received_records"] == metrics["expected_records"]

assert metrics["source_window_end_id"] == end["message_id"]
assert command["source_metric_id"] == metrics["message_id"]
assert event["source_metric_id"] == metrics["message_id"]
assert event["command_id"] == command["command_id"]

assert {
    item["approach_id"]
    for item in metrics["approaches"]
} == {
    "main_east",
    "main_west",
    "side_north",
    "side_south"
}

assert command["current_plan_id"] == command["target_plan_id"]

for message in [metrics, command, event]:
    assert (
        message["source_last_produced_at_utc"]
        == raw["produced_at_utc"]
    )

for field in [
    "run_id", "junction_id", "tls_id", "window_id",
    "scenario_id", "control_mode", "seed"
]:
    assert all(
        message[field] == raw[field]
        for message in [end, metrics, command, event]
    )

timestamps = [
    raw["produced_at_utc"],
    end["produced_at_utc"],
    metrics["processed_at_utc"],
    command["command_created_at_utc"],
    event["event_at_utc"]
]

times = [
    datetime.fromisoformat(value.replace("Z", "+00:00"))
    for value in timestamps
]

assert times == sorted(times)

print("[OK] Mesajlar arasi kimlik ve zaman zinciri")
passed += 1

print("=" * 60)
print(f"Basarili test sayisi: {passed}")
print("SONUC: Tum sozlesme testleri basarili.")
