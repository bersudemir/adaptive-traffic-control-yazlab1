
import json
import os
from pathlib import Path
from uuid import uuid4
from .performance import TrafficPerformance, read_tripinfo
import traci

from .measurements import collect_measurements
from .disruption import LaneClosure
from .signal_control import SignalController
from .lockstep import wait_for_commands
from .events import create_event

from .messages import (
    get_window_id,
    create_measurement_message,
    create_window_end_message
)


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


class SumoGateway:

    def __init__(
        self, scenario_id, control_mode, seed,
        publish_message, duration=None,
        command_consumer=None, flush_messages=None,
        gui=False
    ):
        self.gui = gui
        self.settings = load_json("shared/config/settings.json")
        config = load_json("shared/config/scenarios.json")

        self.junctions = load_json(
            "shared/config/junctions.json"
        )["junctions"]

        self.junction_map = {
            j["junction_id"]: j for j in self.junctions
        }

        self.scenario = config["scenarios"][scenario_id]
        self.window_size = self.settings["simulation"]["window_size_s"]

        self.duration = (
            config["simulation_duration_s"]
            if duration is None else duration
        )

        self.publish = publish_message
        self.consumer = command_consumer
        self.flush = flush_messages
        self.lockstep = command_consumer is not None

        self.validate_settings(control_mode)

        # Her simulation run kendi kimliğine sahiptir.
        self.context = {
            "schema_version": self.settings["schema_version"],
            "run_id": str(uuid4()),
            "scenario_id": scenario_id,
            "control_mode": control_mode,
            "seed": seed
        }

        self.expected_records = {
            j["junction_id"]: self.window_size * sum(
                len(a["lane_ids"]) for a in j["approaches"]
            )
            for j in self.junctions
        }

        self.controller = SignalController(self.junctions)
        self.closure = LaneClosure(self.scenario["disruption"])

        self.seen_command_ids = set()
        self.valid_run = True

        self.sim_time = 0
        self.window_id = 0

        self.measurement_count = 0
        self.window_end_count = 0
        self.event_count = 0
        # Deney ayarları
        experiment_settings = load_json(
            "shared/config/experiment_settings.json"
        )

        self.warmup_s = experiment_settings["warmup_s"]

        # Her run için ayrı performans ölçümü.
        self.performance = TrafficPerformance(self.warmup_s)

        self.output_dir = (
            Path("experiments/results") / self.context["run_id"]
        )

        self.tripinfo_path = self.output_dir / "tripinfo.xml"
        self.summary_path = self.output_dir / "summary.xml"

        self.performance_result = {}

    def validate_settings(self, control_mode):
        simulation = self.settings["simulation"]

        if (
            simulation["step_length_s"] != 1
            or simulation["measurement_interval_s"] != 1
        ):
            raise ValueError("Ornekleme araligi 1 saniye olmali.")

        if self.duration <= 0 or self.duration % self.window_size:
            raise ValueError("Sure, pencere suresinin kati olmali.")

        if control_mode not in ("fixed", "adaptive"):
            raise ValueError("Gecersiz control mode.")

        if control_mode == "adaptive" and not self.lockstep:
            raise ValueError("Adaptive mode consumer gerektirir.")

        if self.lockstep and self.flush is None:
            raise ValueError("Lockstep flush fonksiyonu gerektirir.")

    
    def start_sumo(self):

        # Grafik arayuz veya headless SUMO secimi.
        binary = "sumo-gui" if self.gui else "sumo"

        if os.name == "nt":
            binary += ".exe"

        sumo_binary = (
            Path(os.environ["SUMO_HOME"]) / "bin" / binary
        )

        if not sumo_binary.is_file():
            raise FileNotFoundError(
                f"SUMO binary bulunamadi: {sumo_binary}"
            )

        scenario_id = self.context["scenario_id"]

        self.output_dir.mkdir(
            parents=True, exist_ok=True
        )

        command = [
            str(sumo_binary),
            "-c", f"simulation/scenarios/{scenario_id}.sumocfg",
            "--seed", str(self.context["seed"]),
            "--end", str(self.duration),
            "--no-step-log", "true",
            "--tripinfo-output", str(self.tripinfo_path),
            "--tripinfo-output.write-unfinished", "true",
            "--summary-output", str(self.summary_path)
        ]

        # GUI'ye ozel baslatma ve goruntuleme ayarlari.
        if self.gui:
            command.extend([
                "--start",
                "--delay", "100"
            ])

        print(
            f"[SUMO] Mode: {'GUI' if self.gui else 'HEADLESS'}",
            flush=True
        )

        traci.start(command)


    def initialize_signals(self):
        for junction in self.junctions:
            tls_id = junction["tls_id"]

            traci.trafficlight.setProgram(
                tls_id, self.settings["control"]["default_plan_id"]
            )
            traci.trafficlight.setPhase(tls_id, 0)

        if self.lockstep:
            self.controller.initialize()

    def emit_event(
        self, junction_id, event_type, reason,
        command=None, previous_plan=None, applied_sim_time=None
    ):
        junction = self.junction_map[junction_id]

        # Command varsa orijinal pencere bilgisi korunur.
        event = create_event(
            run_context=self.context,
            junction=junction,
            window_id=(
                command["window_id"] if command else self.window_id
            ),
            sim_time=(
                command["sim_time_s"] if command else self.sim_time
            ),
            event_type=event_type,
            active_plan=traci.trafficlight.getProgram(junction["tls_id"]),
            pending_plan=self.controller.get_pending_plans()[junction_id],
            reason=reason,
            command=command,
            previous_plan=previous_plan,
            applied_sim_time=applied_sim_time
        )

        self.publish(event)
        self.event_count += 1

    def apply_pending_commands(self):
        # SignalController güvenli faz geçişlerini yönetir.
        for result in self.controller.update():
            command = result["command"]

            self.emit_event(
                command["junction_id"],
                "applied",
                "safe_boundary_reached",
                command=command,
                previous_plan=result["previous_plan_id"],
                applied_sim_time=result["applied_sim_time_s"]
            )

    
    def publish_measurements(self):
        pending = self.controller.get_pending_plans()

        measurements = collect_measurements(
            self.junctions, pending
        )

        # Mevcut ölçümler deney performansı için de kullanılır.
        self.performance.update(self.sim_time, measurements)

        for measurement in measurements:
            self.publish(create_measurement_message(
                self.context, measurement,
                self.sim_time, self.window_id
            ))

            self.measurement_count += 1


    def publish_window_end(self):
        for junction in self.junctions:
            junction_id = junction["junction_id"]

            self.publish(create_window_end_message(
                self.context,
                junction_id,
                junction["tls_id"],
                self.sim_time,
                self.window_id,
                self.expected_records[junction_id]
            ))

            self.window_end_count += 1

    def process_command(self, command):
        junction_id = command["junction_id"]
        tls_id = self.junction_map[junction_id]["tls_id"]

        active_plan = traci.trafficlight.getProgram(tls_id)

        if command["current_plan_id"] != active_plan:
            self.emit_event(
                junction_id, "rejected",
                "active_plan_mismatch", command
            )
            return False

        if command["action"] == "KEEP":
            self.emit_event(
                junction_id, "kept",
                command["reason"], command
            )
            return True

        accepted, reason = self.controller.request_switch(command)

        self.emit_event(
            junction_id,
            "accepted" if accepted else "rejected",
            reason,
            command
        )

        return accepted

    def process_window(self):
        # Marker dahil tüm mesajların Kafka'ya teslimini bekle.
        self.flush()

        result = wait_for_commands(
            self.consumer,
            self.context,
            self.junctions,
            self.window_id,
            self.sim_time,
            self.settings["control"]["decision_timeout_s"],
            self.seen_command_ids
        )

        for rejected in result["rejected_commands"]:
            command = rejected["command"]
            reason = rejected["reason"]

            if command["junction_id"] in self.junction_map:
                self.emit_event(
                    command["junction_id"],
                    "duplicate" if reason == "duplicate_command"
                    else "rejected",
                    reason,
                    command
                )

        if not result["complete"]:
            self.valid_run = False

            for junction_id in result["missing_junctions"]:
                self.emit_event(
                    junction_id, "timeout", "decision_timeout"
                )

            for command in result["commands"].values():
                self.emit_event(
                    command["junction_id"],
                    "rejected", "window_incomplete", command
                )

            print("[INVALID RUN] Decision timeout.", flush=True)

        else:
            for command in result["commands"].values():
                if not self.process_command(command):
                    self.valid_run = False

            if not self.valid_run:
                print("[INVALID RUN] Command reddedildi.", flush=True)

        self.flush()

    def finish_pending_commands(self):
        # Run bittiğinde uygulanamayan komutlar kaydedilir.
        for junction_id, command in list(
            self.controller.pending_commands.items()
        ):
            if command is not None:
                self.controller.pending_commands[junction_id] = None

                self.emit_event(
                    junction_id, "rejected",
                    "run_ended_before_application", command
                )

        self.flush()

    def report_error(self, error):
        # Kafka kesildiyse event gönderimi başarısız olabilir.
        try:
            for junction_id in self.junction_map:
                self.emit_event(
                    junction_id, "error",
                    f"{type(error).__name__}: {error}"
                )

            self.flush()

        except Exception as event_error:
            print("[EVENT ERROR]", event_error, flush=True)

    def result(self):
        return {
            "run_id": self.context["run_id"],
            "simulation_time_s": traci.simulation.getTime(),
            "measurement_count": self.measurement_count,
            "window_end_count": self.window_end_count,
            "event_count": self.event_count,
            "lockstep": self.lockstep,
            "valid_run": self.valid_run if self.lockstep else None
        }

    def run(self):
        print(
            f"[RUN] {self.context['run_id']} | "
            f"{self.context['scenario_id']} | "
            f"{self.context['control_mode']}",
            flush=True
        )

        self.start_sumo()

        try:
            self.initialize_signals()

            # Ana simulation loop
            while traci.simulation.getTime() < self.duration:
                self.closure.update(traci.simulation.getTime())
                traci.simulationStep()

                self.sim_time = int(traci.simulation.getTime())
                self.window_id = get_window_id(
                    self.sim_time, self.window_size
                )

                if self.lockstep:
                    self.apply_pending_commands()

                self.publish_measurements()

                if self.sim_time % self.window_size == 0:
                    self.publish_window_end()

                    if self.lockstep:
                        self.process_window()

                        if not self.valid_run:
                            break

            if self.lockstep:
                self.finish_pending_commands()

           
            # SUMO kapanmadan önce anlık sonuçlar alınır.
            self.performance_result = self.performance.get_results()

            result = self.result()

        except Exception as error:
            if self.lockstep:
                self.report_error(error)
            raise

        finally:
            traci.close()

        # TripInfo dosyası SUMO kapandıktan sonra okunur.
        trip_results = read_tripinfo(
            self.tripinfo_path, self.warmup_s
        )

        result.update({
            "scenario_id": self.context["scenario_id"],
            "control_mode": self.context["control_mode"],
            "seed": self.context["seed"],
            "requested_duration_s": self.duration,
            "performance": {
                **self.performance_result,
                **trip_results
            }
        })

        # Final run sonuçları JSON formatında saklanır.
        with open(
            self.output_dir / "result.json",
            "w",
            encoding="utf-8"
        ) as file:
            json.dump(result, file, indent=4)

        print(f"[RESULTS] {self.output_dir}", flush=True)

        return result



# Eski testler ve calibration kodları aynı şekilde çalışabilir.
def run_gateway(
    scenario_id, control_mode, seed,
    publish_message, duration=None,
    command_consumer=None, flush_messages=None,
    gui=False
):

    gateway = SumoGateway(
        scenario_id, control_mode, seed,
        publish_message, duration,
        command_consumer, flush_messages,
        gui=gui
    )

    return gateway.run()