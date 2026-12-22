import os
from datetime import datetime

import clickhouse_connect


class ClickHouseWriter:
    def __init__(self):
        # clickhouse bağlantı ayarları
        self.client = clickhouse_connect.get_client(
            host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
            port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
            username=os.getenv("CLICKHOUSE_USER", "traffic_user"),
            password=os.environ["CLICKHOUSE_PASSWORD"],
            database=os.getenv("CLICKHOUSE_DB", "traffic")
        )

    @staticmethod
    def convert_value(column, value):
        if value is not None and column.endswith("_at_utc"):
            return datetime.fromisoformat(value.replace("Z", "+00:00"))

        return value

    def insert_rows(self, table, columns, records):
        rows = [
            [
                self.convert_value(column, record.get(column))
                for column in columns
            ]
            for record in records
        ]

        self.client.insert(
            table,
            rows,
            column_names=columns
        )

    def write_metrics(self, message):
        common_columns = [
            "schema_version",
            "message_id",
            "run_id",
            "scenario_id",
            "control_mode",
            "seed",
            "junction_id",
            "tls_id",
            "window_id",
            "window_start_s",
            "window_end_s",
            "sim_time_s"
        ]

        metric_columns = [
            "avg_vehicle_count",
            "avg_queue_length",
            "avg_waiting_time_s",
            "mean_speed_mps",
            "occupancy_pct"
        ]

        junction_columns = common_columns + [
            "source_window_end_id",
            "source_last_produced_at_utc",
            "processed_at_utc",
            "expected_records",
            "received_records",
            "complete",
            "active_plan_id",
            "pending_plan_id"
        ] + metric_columns

        # kavsak metriklerinin tek kayda donusturulmesi
        junction_record = {
            **message,
            **message["junction_metrics"]
        }

        self.insert_rows(
            "junction_metrics",
            junction_columns,
            [junction_record]
        )

        approach_columns = common_columns + [
            "processed_at_utc",
            "approach_id"
        ] + metric_columns

        # 4 yaklasımın ayrı kayıtlar olarak hazırlanması
        approach_records = [
            {**message, **approach}
            for approach in message["approaches"]
        ]

        self.insert_rows(
            "approach_metrics",
            approach_columns,
            approach_records
        )

    def write_command(self, message):
        columns = [
            "schema_version",
            "message_id",
            "command_id",
            "run_id",
            "scenario_id",
            "control_mode",
            "seed",
            "junction_id",
            "tls_id",
            "window_id",
            "sim_time_s",
            "source_metric_id",
            "source_last_produced_at_utc",
            "processed_at_utc",
            "command_created_at_utc",
            "action",
            "current_plan_id",
            "target_plan_id",
            "density_level",
            "reason"
        ]

        self.insert_rows("control_commands", columns, [message])

    def write_event(self, message):
        columns = [
            "schema_version",
            "message_id",
            "run_id",
            "scenario_id",
            "control_mode",
            "seed",
            "junction_id",
            "tls_id",
            "window_id",
            "sim_time_s",
            "event_type",
            "command_id",
            "source_metric_id",
            "previous_plan_id",
            "active_plan_id",
            "target_plan_id",
            "pending_plan_id",
            "source_last_produced_at_utc",
            "processed_at_utc",
            "command_created_at_utc",
            "event_at_utc",
            "applied_at_utc",
            "applied_sim_time_s",
            "reason"
        ]

        self.insert_rows("control_events", columns, [message])

    def write_performance(self, message):
        columns = [
            "schema_version",
            "message_id",
            "stream_id",
            "batch_id",
            "run_ids",
            "input_records",
            "accepted_records",
            "rejected_records",
            "duplicate_records",
            "completed_windows",
            "incomplete_windows",
            "processing_duration_ms",
            "throughput_rps",
            "processed_at_utc"
        ]

        self.insert_rows("system_performance", columns, [message])

    def write(self, message):
        # mesaj turune gore ilgili tabloya yonlendirme
        message_type = message["message_type"]

        if message_type == "metrics":
            self.write_metrics(message)
        elif message_type == "command":
            self.write_command(message)
        elif message_type == "event":
            self.write_event(message)
        elif message_type == "performance":
            self.write_performance(message)
        else:
            raise ValueError(f"Unsupported message type: {message_type}")

    def close(self):
        self.client.close()