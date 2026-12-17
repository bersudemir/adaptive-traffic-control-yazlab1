
import time


def wait_for_commands(
    consumer,
    run_context,
    junctions,
    window_id,
    sim_time,
    timeout_s,
    seen_command_ids
):

    expected_junctions = {
        junction["junction_id"]: junction["tls_id"]
        for junction in junctions
    }

    received_commands = {}
    rejected_commands = []

    # Timeout gerçek zaman üzerinden hesaplanır.
    deadline = time.monotonic() + timeout_s

    while len(received_commands) < len(expected_junctions):

        remaining = deadline - time.monotonic()

        if remaining <= 0:
            break

        command = consumer.poll(
            timeout=min(1.0, remaining)
        )

        if command is None:
            continue

        # Farklı run mesajları bu simülasyona ait değildir.
        if command["run_id"] != run_context["run_id"]:
            continue

        junction_id = command["junction_id"]
        reason = None

        if time.monotonic() >= deadline:
            reason = "late_command"

        elif any(
            command[field] != run_context[field]
            for field in [
                "scenario_id",
                "control_mode",
                "seed"
            ]
        ):
            reason = "run_context_mismatch"

        elif junction_id not in expected_junctions:
            reason = "unknown_junction"

        elif command["tls_id"] != expected_junctions[junction_id]:
            reason = "invalid_tls_id"

        elif command["window_id"] < window_id:
            reason = "late_command"

        elif command["window_id"] > window_id:
            reason = "future_command"

        elif command["sim_time_s"] != sim_time:
            reason = "invalid_sim_time"

        # Command ID bütün run boyunca kontrol edilir.
        elif (
            command["command_id"] in seen_command_ids
            or junction_id in received_commands
        ):
            reason = "duplicate_command"

        if reason is not None:

            rejected_commands.append({
                "command": command,
                "reason": reason
            })

            continue

        seen_command_ids.add(
            command["command_id"]
        )

        received_commands[junction_id] = command


    missing_junctions = [
        junction_id
        for junction_id in expected_junctions
        if junction_id not in received_commands
    ]

    return {
        "commands": received_commands,
        "rejected_commands": rejected_commands,
        "missing_junctions": missing_junctions,
        "complete": not missing_junctions
    }
