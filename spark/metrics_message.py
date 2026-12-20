import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


class MetricsMessageBuilder:
    def __init__(self):
        project_root = Path(__file__).resolve().parents[1]

        config_path = project_root / "shared" / "config" / "settings.json"
        schema_path = (
            project_root / "shared" / "contracts" / "traffic_metrics.schema.json"
        )

        with config_path.open("r", encoding="utf-8") as file:
            settings = json.load(file)

        with schema_path.open("r", encoding="utf-8") as file:
            schema = json.load(file)

        self.window_size = settings["simulation"]["window_size_s"]

        Draft202012Validator.check_schema(schema)

        self.validator = Draft202012Validator(
            schema,
            format_checker=FormatChecker()
        )

    def parse_timestamp(self, timestamp):
        return datetime.fromisoformat(timestamp.replace("Z", "+00:00"))

    def build_message(self, window_end, measurements, metrics):
        expected_records = window_end["expected_records"]
        received_records = len(measurements)

        # eksik pencere icin metrik mesajı olusturma
        if received_records != expected_records:
            raise ValueError("Incomplete window")

        window_id = window_end["window_id"]
        window_start = window_id * self.window_size
        window_end_time = window_start + self.window_size

        # son simülasyon adımındaki sinyal planini al
        last_measurement = max(
            measurements,
            key=lambda measurement: (
                measurement["sim_time_s"],
                self.parse_timestamp(measurement["produced_at_utc"])
            )
        )

        # marker yerine son üretilen ölçümün zamanını kullan
        last_produced_measurement = max(
            measurements,
            key=lambda measurement: self.parse_timestamp(
                measurement["produced_at_utc"]
            )
        )

        # aynı pencere yeniden işlenirse mesaj kimliği degismesin
        identity = json.dumps([
            window_end["run_id"],
            window_end["junction_id"],
            window_id
        ])

        message_id = "metrics-" + uuid.uuid5(
            uuid.NAMESPACE_URL,
            identity
        ).hex

        message = {
            "schema_version": window_end["schema_version"],
            "message_id": message_id,
            "message_type": "metrics",
            "run_id": window_end["run_id"],
            "scenario_id": window_end["scenario_id"],
            "control_mode": window_end["control_mode"],
            "seed": window_end["seed"],
            "junction_id": window_end["junction_id"],
            "tls_id": window_end["tls_id"],
            "window_id": window_id,
            "window_start_s": window_start,
            "window_end_s": window_end_time,
            "sim_time_s": window_end["sim_time_s"],
            "source_window_end_id": window_end["message_id"],
            "source_last_produced_at_utc": (
                last_produced_measurement["produced_at_utc"]
            ),
            "processed_at_utc": datetime.now(timezone.utc).isoformat(
                timespec="milliseconds"
            ).replace("+00:00", "Z"),
            "expected_records": expected_records,
            "received_records": received_records,
            "complete": True,
            "active_plan_id": last_measurement["active_plan_id"],
            "pending_plan_id": last_measurement["pending_plan_id"],
            "junction_metrics": metrics["junction_metrics"],
            "approaches": metrics["approaches"]
        }

        # kafka'ya gönderilmeden once ortak sözleşmeyi doğrula
        self.validator.validate(message)

        return message