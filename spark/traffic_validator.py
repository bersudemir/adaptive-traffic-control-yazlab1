import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


class TrafficValidator:
    def __init__(self):
        project_root = Path(__file__).resolve().parents[1]
        schema_path = project_root / "shared" / "contracts" / "traffic_raw.schema.json"

        # ortak veri sözleşmesini yükle
        with schema_path.open("r", encoding="utf-8") as file:
            schema = json.load(file)

        # sözleşmenin kendi yapısını doğrula
        Draft202012Validator.check_schema(schema)

        # tarih formatı dahil mesaj doğrulamasını hazırla
        self.validator = Draft202012Validator(
            schema,
            format_checker=FormatChecker()
        )

        # ortak sistem ve kavşak ayarlarını yukle
        config_path = project_root / "shared" / "config"

        with (config_path / "settings.json").open("r", encoding="utf-8") as file:
            settings = json.load(file)

        with (config_path / "junctions.json").open("r", encoding="utf-8") as file:
            junction_config = json.load(file)

        with (config_path / "scenarios.json").open("r", encoding="utf-8") as file:
            scenario_config = json.load(file)

        self.window_size = settings["simulation"]["window_size_s"]
        self.measurement_interval = settings["simulation"]["measurement_interval_s"]
        self.simulation_duration = scenario_config["simulation_duration_s"]

        self.junctions = {}
        self.lane_approaches = {}

        # kavşak ve şerit bilgilerine doğrudan erişmek icin
        for junction in junction_config["junctions"]:
            junction_id = junction["junction_id"]
            self.junctions[junction_id] = junction
            self.lane_approaches[junction_id] = {}

            for approach in junction["approaches"]:
                for lane_id in approach["lane_ids"]:
                    self.lane_approaches[junction_id][lane_id] = approach["approach_id"]

    def validate(self, message):
        # sözleşmeye uymayan alanları ve hata nedenlerini topla
        errors = []

        

        for error in self.validator.iter_errors(message):
            field = ".".join(str(part) for part in error.absolute_path)
            field = field or "message"

            errors.append(f"{field}: {error.message}")

        return errors

    def get_expected_records(self, junction_id):
        lane_count = len(self.lane_approaches[junction_id])
        measurement_count = self.window_size // self.measurement_interval

        return lane_count * measurement_count

    def validate_semantics(self, message, kafka_key):
        errors = []

        junction_id = message["junction_id"]
        window_id = message["window_id"]
        sim_time = message["sim_time_s"]

        # kafka key ve kavşak eşleşmesi
        if kafka_key != junction_id:
            errors.append("Kafka key does not match junction_id")

        if junction_id not in self.junctions:
            errors.append("Unknown junction_id")
            return errors

        junction = self.junctions[junction_id]

        if message["tls_id"] != junction["tls_id"]:
            errors.append("Invalid tls_id for junction")

        # pencerenin başlangıç ve bitiş zamanları
        window_start = window_id * self.window_size
        window_end = window_start + self.window_size

        if window_end > self.simulation_duration:
            errors.append("Window exceeds simulation duration")

        if message["message_type"] == "measurement":
            lane_id = message["lane_id"]
            approach_id = message["approach_id"]

            # şerit belirtilen kavşak ve yaklaşıma ait olmalı
            if lane_id not in self.lane_approaches[junction_id]:
                errors.append("Invalid lane_id for junction")

            elif self.lane_approaches[junction_id][lane_id] != approach_id:
                errors.append("Invalid approach_id for lane")

            # ölçüm doğru pencere ve ölçüm aralığında olmalı
            if not window_start < sim_time <= window_end:
                errors.append("Measurement outside window")

            if (sim_time - window_start) % self.measurement_interval != 0:
                errors.append("Invalid measurement interval")

            if message["queue_length"] > message["vehicle_count"]:
                errors.append("Queue length exceeds vehicle count")

        elif message["message_type"] == "window_end":
            # bitiş mesajı pencerenin son saniyesinde gelmeli
            if sim_time != window_end:
                errors.append("Invalid window_end time")

            expected_records = self.get_expected_records(junction_id)

            if message["expected_records"] != expected_records:
                errors.append("Invalid expected_records")

        return errors