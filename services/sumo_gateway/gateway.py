
import json
import os
from pathlib import Path
from uuid import uuid4

import traci

from .measurements import collect_measurements
from .disruption import LaneClosure
from .messages import (
    get_window_id,
    create_measurement_message,
    create_window_end_message
)


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


def run_gateway(
    scenario_id,
    control_mode,
    seed,
    publish_message,
    duration=None
):
    settings = load_json("shared/config/settings.json")
    junction_config = load_json("shared/config/junctions.json")
    scenario_config = load_json("shared/config/scenarios.json")

    junctions = junction_config["junctions"]
    scenario = scenario_config["scenarios"][scenario_id]

    window_size = settings["simulation"]["window_size_s"]
    step_length = settings["simulation"]["step_length_s"]
    measurement_interval = settings["simulation"]["measurement_interval_s"]

    if step_length != 1 or measurement_interval != 1:
        raise ValueError("Gateway su anda 1 saniyelik orneklemeyi destekler.")

    if duration is None:
        duration = scenario_config["simulation_duration_s"]

    if duration <= 0 or duration % window_size != 0:
        raise ValueError("Simulasyon suresi pencere suresinin kati olmalidir.")

    if control_mode != "fixed":
        raise ValueError("Adaptif kontrol B6 ve B7 asamasinda eklenecek.")

    run_context = {
        "schema_version": settings["schema_version"],
        "run_id": str(uuid4()),
        "scenario_id": scenario_id,
        "control_mode": control_mode,
        "seed": seed
    }

    expected_records = {}

    for junction in junctions:
        lane_count = sum(
            len(approach["lane_ids"])
            for approach in junction["approaches"]
        )

        expected_records[junction["junction_id"]] = (
            lane_count * (window_size // measurement_interval)
        )

    pending_plans = {
        junction["junction_id"]: None
        for junction in junctions
    }

    sumo_home = Path(os.environ["SUMO_HOME"])
    binary_name = "sumo.exe" if os.name == "nt" else "sumo"
    sumo_binary = sumo_home / "bin" / binary_name

    config_file = f"simulation/scenarios/{scenario_id}.sumocfg"

    measurement_count = 0
    window_end_count = 0

    traci.start([
        str(sumo_binary),
        "-c", config_file,
        "--seed", str(seed),
        "--end", str(duration),
        "--no-step-log", "true"
    ])

    try:
        for junction in junctions:
            tls_id = junction["tls_id"]

            traci.trafficlight.setProgram(
                tls_id,
                settings["control"]["default_plan_id"]
            )

            traci.trafficlight.setPhase(tls_id, 0)

        closure = LaneClosure(scenario["disruption"])

        while traci.simulation.getTime() < duration:
            closure.update(traci.simulation.getTime())

            traci.simulationStep()

            sim_time = int(traci.simulation.getTime())
            window_id = get_window_id(sim_time, window_size)

            measurements = collect_measurements(
                junctions,
                pending_plans
            )

            for measurement in measurements:
                message = create_measurement_message(
                    run_context,
                    measurement,
                    sim_time,
                    window_id
                )

                publish_message(message)
                measurement_count += 1

            if sim_time % window_size == 0:
                for junction in junctions:
                    junction_id = junction["junction_id"]

                    message = create_window_end_message(
                        run_context,
                        junction_id,
                        junction["tls_id"],
                        sim_time,
                        window_id,
                        expected_records[junction_id]
                    )

                    publish_message(message)
                    window_end_count += 1

        return {
            "run_id": run_context["run_id"],
            "simulation_time_s": traci.simulation.getTime(),
            "measurement_count": measurement_count,
            "window_end_count": window_end_count
        }

    finally:
        traci.close()
