
from datetime import datetime, timezone
from uuid import uuid4


def create_command(metric, decision):

    # Duplicate pencere için command oluşturulmaz.
    if decision is None:
        return None

    # Her komut için benzersiz ID oluşturulur.
    command_id = str(uuid4())

    # Komutun oluşturulduğu gerçek zaman (UTC).
    created_at = (
        datetime.now(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )

    # V1.1 command message formatı
    command = {
        "schema_version": metric["schema_version"],
        "message_id": command_id,
        "message_type": "command",
        "command_id": command_id,

        # Komutun ait olduğu simulation run bilgileri
        "run_id": metric["run_id"],
        "scenario_id": metric["scenario_id"],
        "control_mode": metric["control_mode"],
        "seed": metric["seed"],

        # Hangi kavşak için karar verildi?
        "junction_id": metric["junction_id"],
        "tls_id": metric["tls_id"],

        # Kararın ait olduğu zaman penceresi
        "window_id": metric["window_id"],
        "sim_time_s": metric["sim_time_s"],

        # Raw -> Metric -> Command veri zinciri
        "source_metric_id": metric["message_id"],
        "source_last_produced_at_utc": (
            metric["source_last_produced_at_utc"]
        ),
        "processed_at_utc": metric["processed_at_utc"],
        "command_created_at_utc": created_at,

        # Decision engine tarafından üretilen karar
        "action": decision["action"],
        "current_plan_id": decision["current_plan_id"],
        "target_plan_id": decision["target_plan_id"],
        "density_level": decision["density_level"],
        "reason": decision["reason"]
    }

    return command
