
# Trafik senaryolarindaki kuyruk dagilimlarini inceler.
# Karar algoritmasinin yogunluk esiklerine temel olusturur.

import argparse
import json
import sys

from pathlib import Path
from collections import defaultdict
from statistics import mean, quantiles


# Proje servislerine erisim saglanir.
sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from services.sumo_gateway.gateway import run_gateway


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


# Ortak konfigurasyonlar okunur.
settings = load_json("shared/config/settings.json")
junctions = load_json("shared/config/junctions.json")
scenarios = load_json("shared/config/scenarios.json")

window_size = settings["simulation"]["window_size_s"]
duration = scenarios["simulation_duration_s"]


# Kalibrasyon parametreleri terminalden alinir.
parser = argparse.ArgumentParser()

parser.add_argument(
    "--scenario",
    choices=list(scenarios["scenarios"]),
    default="S1"
)

parser.add_argument(
    "--seed",
    type=int,
    default=settings["experiments"]["seeds"][0]
)

parser.add_argument(
    "--warmup",
    type=int,
    default=300
)

args = parser.parse_args()

warmup_s = args.warmup

if (
    warmup_s < 0
    or warmup_s >= duration
    or warmup_s % window_size != 0
):
    raise ValueError("Gecersiz isinma suresi.")


# Her seridin ait oldugu yol grubu belirlenir.
lane_groups = {}
group_lanes = defaultdict(set)

for junction in junctions["junctions"]:

    junction_id = junction["junction_id"]

    for approach in junction["approaches"]:

        road_type = approach["road_type"]

        for lane_id in approach["lane_ids"]:

            lane_groups[(junction_id, lane_id)] = road_type

            group_lanes[
                (junction_id, road_type)
            ].add(lane_id)


# Her pencerenin ham kuyruk olcumleri saklanir.
window_measurements = defaultdict(dict)


def collect_message(message):

    if message["message_type"] != "measurement":
        return

    if message["sim_time_s"] <= warmup_s:
        return

    junction_id = message["junction_id"]
    lane_id = message["lane_id"]

    road_type = lane_groups[(junction_id, lane_id)]

    group_key = (
        junction_id,
        road_type,
        message["window_id"]
    )

    measurement_key = (
        message["sim_time_s"],
        lane_id
    )

    # Ayni serit ve saniye tekrar hesaplanmamalidir.
    if measurement_key in window_measurements[group_key]:
        raise RuntimeError("Tekrarlanan olcum bulundu.")

    window_measurements[group_key][measurement_key] = (
        message["queue_length"]
    )


print("B6 - YOGUNLUK ESIKLERI KALIBRASYONU")
print("=" * 60)
print("Senaryo:", args.scenario)
print("Seed:", args.seed)


# Trafik, sabit P0 plani altinda olculur.
result = run_gateway(
    scenario_id=args.scenario,
    control_mode="fixed",
    seed=args.seed,
    publish_message=collect_message,
    duration=duration
)


# Tum pencerelerin kuyruk ortalamalari hesaplanir.
queue_samples = defaultdict(list)
disruption_samples = defaultdict(list)

for key, measurements in window_measurements.items():

    junction_id, road_type, window_id = key

    lanes = group_lanes[(junction_id, road_type)]

    start_s = window_id * window_size + 1
    end_s = (window_id + 1) * window_size

    expected_keys = {
        (second, lane_id)
        for second in range(start_s, end_s + 1)
        for lane_id in lanes
    }

    # Eksik veya hatali serit-zaman kayitlari kontrol edilir.
    assert set(measurements) == expected_keys

    # Serit kuyruklari toplanir ve pencere suresine bolunur.
    avg_queue = sum(measurements.values()) / window_size

    group = (junction_id, road_type)

    queue_samples[group].append(avg_queue)

    # S2 ve S3 icin aksama donemi ayrica incelenir.
    scenario = scenarios["scenarios"][args.scenario]
    disruption = scenario["disruption"]
    periods = scenario["demand_periods"]

    if args.scenario == "S2":

        normal_demand = periods[0]["main_vehs_per_hour"]

        for period in periods:

            if (
                period["main_vehs_per_hour"] > normal_demand
                and start_s > period["start_s"]
                and end_s <= period["end_s"]
            ):
                disruption_samples[group].append(avg_queue)

    elif disruption is not None:

        if (
            start_s > disruption["start_s"]
            and end_s <= disruption["end_s"]
        ):
            disruption_samples[group].append(avg_queue)


# Kuyruk dagiliminin istatistikleri raporlanir.
def print_statistics(values):

    percentiles = quantiles(
        values,
        n=100,
        method="inclusive"
    ) if len(values) > 1 else [values[0]] * 99

    print("Pencere sayisi:", len(values))
    print("Minimum:", round(min(values), 2))
    print("Ortalama:", round(mean(values), 2))
    print("P50:", round(percentiles[49], 2))
    print("P75:", round(percentiles[74], 2))
    print("P90:", round(percentiles[89], 2))
    print("P95:", round(percentiles[94], 2))
    print("Maksimum:", round(max(values), 2))


print("\nKALIBRASYON SONUCLARI")
print("=" * 60)
print("Run ID:", result["run_id"])
print("Simulasyon suresi:", duration)
print("Isinma suresi:", warmup_s)

expected_windows = (
    duration - warmup_s
) // window_size

for junction in junctions["junctions"]:

    junction_id = junction["junction_id"]

    print("\nKavsak:", junction_id)
    print("-" * 50)

    for road_type in ["main", "side"]:

        group = (junction_id, road_type)
        values = queue_samples[group]

        assert len(values) == expected_windows

        print("\nYol grubu:", road_type)
        print("GENEL:")
        print_statistics(values)

        if disruption_samples[group]:

            print("\nAKSAMA DONEMI:")
            print_statistics(disruption_samples[group])


print("\n[OK] Kalibrasyon verileri hesaplandi.")
