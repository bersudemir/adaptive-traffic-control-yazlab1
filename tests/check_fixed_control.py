
# Sinyal planlarinin SUMO'ya yuklendigini
# ve sabit P0 kontrolunun calistigini dogrular.

import json
import os
from pathlib import Path

import traci

with open("shared/config/junctions.json", encoding="utf-8") as file:
    config = json.load(file)

sumo_binary = str(
    Path(os.environ["SUMO_HOME"]) / "bin" / "sumo.exe"
)

print("B3.4 - SABIT ZAMANLI KONTROL TESTI")
print("=" * 60)

traci.start([
    sumo_binary,
    "-c", "simulation/scenarios/S1.sumocfg",
    "--no-step-log", "true"
])

try:
    plan_count = 0

    # Her kavsagin sinyal programlarini kontrol et.
    for junction in config["junctions"]:

        tls_id = junction["tls_id"]

        programs = {
            program.programID: program
            for program in traci.trafficlight.getAllProgramLogics(tls_id)
        }

        print("\nKavsak:", junction["junction_id"])

        for plan_id in ["P0", "P1", "P2"]:

            assert plan_id in programs, "Eksik sinyal plani."

            phases = programs[plan_id].phases

            durations = [
                phase.duration for phase in phases
            ]

            assert sum(durations) == 90
            assert len(phases) == junction["phase_count"]

            # Orijinal sinyal durumlarinin korundugunu kontrol et.
            assert [p.state for p in phases] == [
                p.state for p in programs["0"].phases
            ]

            print(f"[OK] {plan_id}: {durations}")

            plan_count += 1

        # Simulasyon baslamadan P0 planini sec.
        traci.trafficlight.setProgram(tls_id, "P0")
        traci.trafficlight.setPhase(tls_id, 0)

    print("\nDogrulanan program sayisi:", plan_count)

    assert plan_count == 9

    # 270 saniye boyunca sabit P0 kontrolunu test et.
    phase_history = {
        junction["junction_id"]: set()
        for junction in config["junctions"]
    }

    departed = 0
    arrived = 0

    for step in range(270):

        traci.simulationStep()

        departed += traci.simulation.getDepartedNumber()
        arrived += traci.simulation.getArrivedNumber()

        for junction in config["junctions"]:

            tls_id = junction["tls_id"]

            active_plan = traci.trafficlight.getProgram(tls_id)

            assert active_plan == "P0", "P0 plani degisti."

            phase = traci.trafficlight.getPhase(tls_id)

            phase_history[junction["junction_id"]].add(phase)

    print("\nSABIT KONTROL SONUCLARI")
    print("=" * 60)

    for junction in config["junctions"]:

        junction_id = junction["junction_id"]
        observed = phase_history[junction_id]

        assert len(observed) == junction["phase_count"]

        print("Kavsak:", junction_id)
        print("Aktif plan: P0")
        print("Gozlemlenen fazlar:", sorted(observed))

    print("\nSimulasyon suresi:", traci.simulation.getTime())
    print("Simulasyona giren arac:", departed)
    print("Rotasini tamamlayan arac:", arrived)

    assert departed > 0
    assert arrived > 0

    print("\n[OK] Sabit zamanli kontrol testi basarili.")

finally:
    traci.close()
