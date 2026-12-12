
import json
import sys
from pathlib import Path
from collections import Counter

from jsonschema import Draft202012Validator, FormatChecker


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from services.sumo_gateway.gateway import run_gateway


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


settings = load_json("shared/config/settings.json")
junction_config = load_json("shared/config/junctions.json")
schema = load_json(
    "shared/contracts/traffic_raw.schema.json"
)

validator = Draft202012Validator(
    schema,
    format_checker=FormatChecker()
)

messages = []

duration = 30
window_size = settings["simulation"]["window_size_s"]

lane_ids = {}

for junction in junction_config["junctions"]:
    lane_ids[junction["junction_id"]] = {
        lane_id
        for approach in junction["approaches"]
        for lane_id in approach["lane_ids"]
    }


def local_publish(message):
    validator.validate(message)
    messages.append(message)


print("B4 - SUMO GATEWAY TESTI V1.1")
print("=" * 60)

result = run_gateway(
    scenario_id="S1",
    control_mode="fixed",
    seed=42,
    publish_message=local_publish,
    duration=duration
)

counts = Counter(
    message["message_type"]
    for message in messages
)

total_lanes = sum(len(ids) for ids in lane_ids.values())
window_count = duration // window_size

assert counts["measurement"] == duration * total_lanes

assert counts["window_end"] == (
    window_count * len(lane_ids)
)

assert result["measurement_count"] == counts["measurement"]
assert result["window_end_count"] == counts["window_end"]
assert result["simulation_time_s"] == duration

assert len({
    message["message_id"]
    for message in messages
}) == len(messages)

assert all(
    message["run_id"] == result["run_id"]
    for message in messages
)

assert all(
    message["schema_version"] == settings["schema_version"]
    for message in messages
)

assert all(
    message["produced_at_utc"].endswith("Z")
    for message in messages
)


# Pencere ve serit butunlugu

for window_id in range(window_count):

    print(f"\nPencere: {window_id}")

    for junction_id, lanes in lane_ids.items():

        group = [
            message for message in messages
            if message["junction_id"] == junction_id
            and message["window_id"] == window_id
        ]

        measurements = [
            message for message in group
            if message["message_type"] == "measurement"
        ]

        endings = [
            message for message in group
            if message["message_type"] == "window_end"
        ]

        expected = len(lanes) * window_size

        assert len(measurements) == expected
        assert len(endings) == 1
        assert endings[0]["expected_records"] == expected
        assert group[-1]["message_type"] == "window_end"

        start = window_id * window_size + 1
        end = (window_id + 1) * window_size

        assert endings[0]["sim_time_s"] == end

        expected_pairs = {
            (second, lane_id)
            for second in range(start, end + 1)
            for lane_id in lanes
        }

        actual_pairs = [
            (message["sim_time_s"], message["lane_id"])
            for message in measurements
        ]

        assert len(actual_pairs) == len(set(actual_pairs))
        assert set(actual_pairs) == expected_pairs

        print(
            f"[OK] {junction_id}: "
            f"{expected} olcum + 1 window_end"
        )


# Olcum degerlerinin kontrolu

empty_count = 0

for message in messages:

    if message["message_type"] != "measurement":
        continue

    assert message["active_plan_id"] == "P0"
    assert message["pending_plan_id"] is None

    assert message["queue_length"] <= message["vehicle_count"]

    if message["vehicle_count"] == 0:

        assert message["mean_speed_mps"] is None
        assert message["waiting_time_s"] == 0
        assert message["queue_length"] == 0
        assert message["occupancy_pct"] == 0

        empty_count += 1

    else:
        assert message["mean_speed_mps"] is not None


assert empty_count > 0

print("\n" + "=" * 60)
print("WINDOW_END MESAJ ORNEGI")
print("=" * 60)

example = next(
    message for message in messages
    if message["message_type"] == "window_end"
)

print(json.dumps(example, indent=4, ensure_ascii=False))

print("\nTEST SONUCLARI")
print("=" * 60)
print(f"Run ID: {result['run_id']}")
print(f"Simulasyon suresi: {result['simulation_time_s']}")
print(f"Olcum mesaji: {counts['measurement']}")
print(f"Pencere sonu mesaji: {counts['window_end']}")
print(f"Toplam mesaj: {len(messages)}")
print(f"Bos serit olcumu: {empty_count}")
print("JSON sozlesmesi: Gecerli")
print("Mesaj kimlikleri: Benzersiz")
print("Pencere kayitlari: Eksiksiz")
print("Serit ve zaman eslesmeleri: Dogru")
print("Aktif plan: P0")
print("Bekleyen plan: null")
print("\n[OK] Gateway V1.1 testi basarili.")
