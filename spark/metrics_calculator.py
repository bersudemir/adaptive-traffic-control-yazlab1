import json
from pathlib import Path


class MetricsCalculator:
    def __init__(self):
        project_root = Path(__file__).resolve().parents[1]
        config_path = project_root / "shared" / "config"

        with (config_path / "settings.json").open(
            "r", encoding="utf-8"
        ) as file:
            settings = json.load(file)

        with (config_path / "junctions.json").open(
            "r", encoding="utf-8"
        ) as file:
            junction_config = json.load(file)

        self.window_size = settings["simulation"]["window_size_s"]
        self.measurement_interval = settings["simulation"]["measurement_interval_s"]
        self.measurement_count = self.window_size // self.measurement_interval

        self.lane_lengths = {}
        self.junction_approaches = {}

        # kavşakların yaklaşım ve şerit uzunluklarını al
        for junction in junction_config["junctions"]:
            junction_id = junction["junction_id"]

            self.lane_lengths[junction_id] = {}
            self.junction_approaches[junction_id] = []

            for approach in junction["approaches"]:
                self.junction_approaches[junction_id].append(
                    approach["approach_id"]
                )

                self.lane_lengths[junction_id].update(
                    approach["lane_lengths_m"]
                )

    def calculate_metrics(self, measurements, junction_id):
        total_vehicles = 0
        total_queue = 0
        total_waiting_time = 0
        weighted_speed = 0
        weighted_occupancy = 0
        total_lane_length = 0

        # pencere boyunca alınan ölçümleri topla
        for measurement in measurements:
            vehicle_count = measurement["vehicle_count"]
            lane_length = self.lane_lengths[junction_id][
                measurement["lane_id"]
            ]

            total_vehicles += vehicle_count
            total_queue += measurement["queue_length"]
            total_waiting_time += measurement["waiting_time_s"]

            # hız ortalamasında araç sayısını dikkate al
            if vehicle_count > 0:
                weighted_speed += (
                    measurement["mean_speed_mps"] * vehicle_count
                )

            # doluluk oranını şerit uzunluğuna gore ağırlıklandır
            weighted_occupancy += (
                measurement["occupancy_pct"] * lane_length
            )

            total_lane_length += lane_length

        # araç yoksa hız ve bekleme süresi hesaplanamaz
        avg_waiting_time = None
        mean_speed = None

        if total_vehicles > 0:
            avg_waiting_time = total_waiting_time / total_vehicles
            mean_speed = weighted_speed / total_vehicles

        return {
            "avg_vehicle_count": total_vehicles / self.measurement_count,
            "avg_queue_length": total_queue / self.measurement_count,
            "avg_waiting_time_s": avg_waiting_time,
            "mean_speed_mps": mean_speed,
            "occupancy_pct": (
                min(100.0, max(0.0, weighted_occupancy / total_lane_length))
                if total_lane_length > 0
                else 0.0
            )
        }

    def calculate_window(self, measurements, junction_id):
        # kavşağın tamami için metrikleri hesapla
        junction_metrics = self.calculate_metrics(
            measurements, junction_id
        )

        approaches = []

        # her yaklaşımın metriklerini ayrı hesapla
        for approach_id in self.junction_approaches[junction_id]:
            approach_measurements = [
                measurement
                for measurement in measurements
                if measurement["approach_id"] == approach_id
            ]

            approach_metrics = self.calculate_metrics(
                approach_measurements, junction_id
            )

            approaches.append({
                "approach_id": approach_id,
                **approach_metrics
            })

        return {
            "junction_metrics": junction_metrics,
            "approaches": approaches
        }