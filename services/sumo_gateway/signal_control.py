import json

import traci


class SignalController:

    def __init__(self, junctions):

        # Ortak kontrol parametreleri okunur.
        with open(
            "shared/config/settings.json",
            encoding="utf-8"
        ) as file:
            settings = json.load(file)

        control = settings["control"]

        self.available_plans = control["available_plan_ids"]
        self.default_plan = control["default_plan_id"]
        self.cycle_duration = control["cycle_duration_s"]

        self.junctions = {
            junction["junction_id"]: junction
            for junction in junctions
        }

        # Her kavsak icin en fazla bir bekleyen komut.
        self.pending_commands = {
            junction_id: None
            for junction_id in self.junctions
        }

        self.previous_phases = {}
        self.programs = {}

    def initialize(self):

        for junction_id, junction in self.junctions.items():

            tls_id = junction["tls_id"]

            # SUMO icinde tanimli sinyal programlari.
            programs = {
                logic.programID: logic
                for logic in
                traci.trafficlight.getAllProgramLogics(tls_id)
            }

            if not all(
                plan in programs
                for plan in self.available_plans
            ):
                raise ValueError(
                    f"{junction_id}: Eksik sinyal plani."
                )

            reference = programs[self.default_plan].phases

            for plan in self.available_plans:

                phases = programs[plan].phases

                if len(phases) != junction["phase_count"]:
                    raise ValueError("Gecersiz phase count.")

                if [p.state for p in phases] != [
                    p.state for p in reference
                ]:
                    raise ValueError("Phase state uyumsuzlugu.")

                if (
                    sum(p.duration for p in phases)
                    != self.cycle_duration
                ):
                    raise ValueError("Gecersiz cycle suresi.")

                # Ana ve yan yol yesilleri disindaki
                # gecis fazlarinin sureleri korunur.
                for index, phase in enumerate(phases):

                    if index not in (0, 2):

                        if (
                            phase.duration
                            != reference[index].duration
                        ):
                            raise ValueError(
                                "Gecis fazi suresi degistirilmis."
                            )

            self.programs[junction_id] = programs

            self.previous_phases[junction_id] = (
                traci.trafficlight.getPhase(tls_id)
            )

    def get_pending_plans(self):

        return {
            junction_id: (
                command["target_plan_id"]
                if command is not None
                else None
            )
            for junction_id, command
            in self.pending_commands.items()
        }

    def request_switch(self, command):

        junction_id = command["junction_id"]
        junction = self.junctions[junction_id]

        tls_id = junction["tls_id"]

        if command["tls_id"] != tls_id:
            return False, "invalid_tls_id"

        if command["control_mode"] != "adaptive":
            return False, "switch_not_allowed"

        if command["action"] != "SWITCH":
            return False, "invalid_action"

        active_plan = traci.trafficlight.getProgram(tls_id)

        target_plan = command["target_plan_id"]

        if command["current_plan_id"] != active_plan:
            return False, "active_plan_mismatch"

        if target_plan not in self.available_plans:
            return False, "invalid_target_plan"

        if target_plan == active_plan:
            return False, "target_already_active"

        if self.pending_commands[junction_id] is not None:
            return False, "pending_plan_exists"

        self.pending_commands[junction_id] = command

        return True, "waiting_safe_boundary"

    def update(self):

        applied_commands = []

        for junction_id, junction in self.junctions.items():

            tls_id = junction["tls_id"]

            current_phase = traci.trafficlight.getPhase(tls_id)

            previous_phase = self.previous_phases[junction_id]

            last_phase = junction["phase_count"] - 1

            command = self.pending_commands[junction_id]

            # Son faz tamamlanmadan plan degistirilmez.
            safe_boundary = (
                previous_phase == last_phase
                and current_phase == 0
            )

            if command is not None and safe_boundary:

                previous_plan = (
                    traci.trafficlight.getProgram(tls_id)
                )

                target_plan = command["target_plan_id"]

                if previous_plan != command["current_plan_id"]:
                    raise RuntimeError(
                        "Bekleyen command aktif planla uyumsuz."
                    )

                first_phase = self.programs[
                    junction_id
                ][target_plan].phases[0]

                # Yeni plan guvenli cycle sinirinda baslatilir.
                traci.trafficlight.setProgram(
                    tls_id, target_plan
                )

                traci.trafficlight.setPhase(
                    tls_id, 0
                )

                traci.trafficlight.setPhaseDuration(
                    tls_id, first_phase.duration
                )

                # Planin gercekten uygulandigini dogrula.
                if (
                    traci.trafficlight.getProgram(tls_id)
                    != target_plan
                    or traci.trafficlight.getPhase(tls_id) != 0
                    or traci.trafficlight.getRedYellowGreenState(
                        tls_id
                    ) != first_phase.state
                ):
                    raise RuntimeError(
                        "Sinyal plani uygulanamadi."
                    )

                sim_time = traci.simulation.getTime()

                self.pending_commands[junction_id] = None

                applied_commands.append({
                    "command": command,
                    "previous_plan_id": previous_plan,
                    "active_plan_id": target_plan,
                    "applied_sim_time_s": sim_time
                })

                print(
                    f"[APPLIED] {junction_id} | "
                    f"t={sim_time} | "
                    f"{previous_plan} -> {target_plan}",
                    flush=True
                )

            self.previous_phases[junction_id] = (
                traci.trafficlight.getPhase(tls_id)
            )

        return applied_commands