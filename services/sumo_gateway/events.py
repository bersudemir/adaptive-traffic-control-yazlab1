
from datetime import datetime, timezone
from uuid import uuid4


def create_event(
    run_context,
    junction,
    window_id,
    sim_time,
    event_type,
    active_plan,
    pending_plan,
    reason,
    command=None,
    previous_plan=None,
    applied_sim_time=None
):

    # Event'in gerçekleştiği gerçek zaman.
    timestamp = (
        datetime.now(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )

    event = {
        "schema_version": run_context["schema_version"],
        "message_id": str(uuid4()),
        "message_type": "event",

        # Simulation run bilgileri
        "run_id": run_context["run_id"],
        "scenario_id": run_context["scenario_id"],
        "control_mode": run_context["control_mode"],
        "seed": run_context["seed"],

        # Kavşak ve pencere bilgileri
        "junction_id": junction["junction_id"],
        "tls_id": junction["tls_id"],
        "window_id": window_id,
        "sim_time_s": sim_time,

        # Gerçekleşen event ve güncel signal plan
        "event_type": event_type,
        "active_plan_id": active_plan,

        "target_plan_id": (
            command["target_plan_id"]
            if command is not None
            else None
        ),

        "pending_plan_id": pending_plan,
        "event_at_utc": timestamp,
        "reason": reason
    }

    # Komut varsa kaynak mesaj zinciri korunur.
    # Bu zaman bilgileri latency hesabında kullanılacak.
    if command is not None:

        for field in [
            "command_id",
            "source_metric_id",
            "source_last_produced_at_utc",
            "processed_at_utc",
            "command_created_at_utc"
        ]:
            event[field] = command[field]

    # Plan gerçekten uygulandıysa uygulama bilgileri eklenir.
    if event_type == "applied":

        if (
            command is None
            or previous_plan is None
            or applied_sim_time is None
            or pending_plan is not None
        ):
            raise ValueError(
                "Applied event bilgileri eksik."
            )

        event["previous_plan_id"] = previous_plan
        event["applied_at_utc"] = timestamp
        event["applied_sim_time_s"] = applied_sim_time

    return event
