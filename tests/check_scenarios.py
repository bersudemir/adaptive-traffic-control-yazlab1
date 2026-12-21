
# Uc trafik senaryosunu calistirir.
# Arac talebini, kuyruklari ve serit kapanmasini test eder.

import json
import os
import sys
from pathlib import Path

import traci

# Projenin ortak servislerine erisim sagla.
sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from services.sumo_gateway.disruption import LaneClosure

with open("shared/config/scenarios.json", encoding="utf-8") as file:
    config = json.load(file)

with open("shared/config/junctions.json", encoding="utf-8") as file:
    junctions = json.load(file)

sumo_binary = str(
    Path(os.environ["SUMO_HOME"]) / "bin" / "sumo.exe"
)

duration = config["simulation_duration_s"]

# Planlanan arac sayilari ortak talep ayarlarindan hesaplanir.
# Yol aginda iki ana yol ve alti yan yol rotasi bulunur.
expected = {}

for scenario_id, scenario in config["scenarios"].items():

    total = 0

    for period in scenario["demand_periods"]:

        period_duration = (
            period["end_s"] - period["start_s"]
        )

        hourly_demand = (
            2 * period["main_vehs_per_hour"]
            + 6 * period["side_vehs_per_hour"]
        )

        total += hourly_demand * period_duration / 3600

    expected[scenario_id] = int(total)

# Olcum yapilacak tum giris seritleri.
lane_ids = [
    lane_id
    for junction in junctions["junctions"]
    for approach in junction["approaches"]
    for lane_id in approach["lane_ids"]
]

results = {}

for scenario_id, scenario in config["scenarios"].items():

    print("\n" + "=" * 60)
    print("SENARYO:", scenario_id, "-", scenario["name"])
    print("=" * 60)

    traci.start([
        sumo_binary,
        "-c", f"simulation/scenarios/{scenario_id}.sumocfg",
        "--no-step-log", "true",
        "--seed", "42"
    ])

    try:
        closure = LaneClosure(scenario["disruption"])

        departed = 0
        arrived = 0
        teleports = 0

        queue_sum = 0
        max_queue = 0
        samples = 0

        closure_verified = False
        reopening_verified = False

        disruption = scenario["disruption"]

        while traci.simulation.getTime() < duration:

            sim_time = traci.simulation.getTime()

            # Varsa yol aksamasini uygula.
            closure.update(sim_time)

            # Serit kapanmasini gercek izinlerden dogrula.
            if disruption is not None:

                lane_id = disruption["lane_id"]

                disallowed = traci.lane.getDisallowed(
                    lane_id
                )

                if sim_time == disruption["start_s"]:

                    closure_verified = (
                        "passenger" in disallowed
                    )

                if sim_time == disruption["end_s"]:

                    reopening_verified = (
                        "passenger" not in disallowed
                    )

            # Simulasyonu bir saniye ilerlet.
            traci.simulationStep()

            departed += (
                traci.simulation.getDepartedNumber()
            )

            arrived += (
                traci.simulation.getArrivedNumber()
            )

            teleports += (
                traci.simulation.getStartingTeleportNumber()
            )

            # 19 giris seridindeki toplam kuyrugu oku.
            queue = sum(
                traci.lane.getLastStepHaltingNumber(lane_id)
                for lane_id in lane_ids
            )

            queue_sum += queue
            max_queue = max(max_queue, queue)
            samples += 1

        active = traci.vehicle.getIDCount()

        results[scenario_id] = {
            "expected": expected[scenario_id],
            "departed": departed,
            "arrived": arrived,
            "active": active,
            "not_inserted": expected[scenario_id] - departed,
            "avg_queue": round(queue_sum / samples, 2),
            "max_queue": max_queue,
            "teleports": teleports
        }

        if disruption is not None:

            print("Kapanma dogrulandi:", closure_verified)
            print("Acilma dogrulandi:", reopening_verified)

            assert closure_verified, "Serit kapanmadi."
            assert reopening_verified, "Serit acilmadi."

        assert departed > 0, "Arac girisi olmadi."
        assert arrived > 0, "Araclar rotalarini tamamlamadi."

        print("[OK] Senaryo calistirildi.")

    finally:
        traci.close()


print("\n" + "=" * 60)
print("B2 - SENARYO KARSILASTIRMA SONUCLARI")
print("=" * 60)

for scenario_id, result in results.items():

    print("\nSenaryo:", scenario_id)
    print("Planlanan arac:", result["expected"])
    print("Simulasyona giren:", result["departed"])
    print("Rotasini tamamlayan:", result["arrived"])
    print("Yolda kalan:", result["active"])
    print("Giris yapamayan:", result["not_inserted"])
    print("Ortalama toplam kuyruk:", result["avg_queue"])
    print("Maksimum toplam kuyruk:", result["max_queue"])
    print("Teleport:", result["teleports"])

print("\nPilot test tamamlandi.")
