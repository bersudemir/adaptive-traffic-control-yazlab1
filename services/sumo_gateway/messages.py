
from datetime import datetime, timezone
from uuid import uuid4


def utc_now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def get_window_id(sim_time, window_size):
    return (int(sim_time) - 1) // window_size


def create_base_message(
    run_context,
    junction_id,
    tls_id,
    sim_time,
    window_id,
    message_type
):
    return {
        "schema_version": run_context["schema_version"],
        "message_id": str(uuid4()),
        "message_type": message_type,
        "run_id": run_context["run_id"],
        "scenario_id": run_context["scenario_id"],
        "control_mode": run_context["control_mode"],
        "seed": run_context["seed"],
        "junction_id": junction_id,
        "tls_id": tls_id,
        "window_id": window_id,
        "sim_time_s": sim_time,
        "produced_at_utc": utc_now()
    }


def create_measurement_message(
    run_context,
    measurement,
    sim_time,
    window_id
):
    message = create_base_message(
        run_context,
        measurement["junction_id"],
        measurement["tls_id"],
        sim_time,
        window_id,
        "measurement"
    )

    message.update(measurement)

    return message


def create_window_end_message(
    run_context,
    junction_id,
    tls_id,
    sim_time,
    window_id,
    expected_records
):
    message = create_base_message(
        run_context,
        junction_id,
        tls_id,
        sim_time,
        window_id,
        "window_end"
    )

    message["expected_records"] = expected_records

    return message
