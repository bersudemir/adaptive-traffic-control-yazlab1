
import json
import os
import sys

from pathlib import Path
from uuid import uuid4

import traci


sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from services.sumo_gateway.signal_control import SignalController


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


junctions = load_json(
    "shared/config/junctions.json"
)["junctions"]

settings = load_json(
    "shared/config/settings.json"
)

seed = settings["experiments"]["seeds"][0]

sumo_home = Path(os.environ["SUMO_HOME"])

sumo_binary = sumo_home / "bin" / (
    "sumo.exe" if os.name == "nt" else "sumo"
)


# Her kavşak için hedef signal plan belirlenir.
target_plans = {
    "J1": "P1",
    "J2": "P2",
    "J3": "P1"
}


# Test sırasında kullanılacak SWITCH command.
def make_command(junction, target_plan):

    return {
        "command_id": str(uuid4()),
        "junction_id": junction["junction_id"],
        "tls_id": junction["tls_id"],
        "control_mode": "adaptive",
        "action": "SWITCH",
        "current_plan_id": "P0",
        "target_plan_id": target_plan
    }


print("B7 - SAFE SIGNAL CONTROL TESTI")
print("=" * 60)


# Gerçek SUMO simulation başlatılır.
traci.start([
    str(sumo_binary),
    "-c", "simulation/scenarios/S1.sumocfg",
    "--seed", str(seed),
    "--end", "200",
    "--no-step-log", "true"
])


try:

    # Bütün kavşaklar P0 ile başlar.
    for junction in junctions:

        tls_id = junction["tls_id"]

        traci.trafficlight.setProgram(
            tls_id, "P0"
        )

        traci.trafficlight.setPhase(
            tls_id, 0
        )

    controller = SignalController(junctions)

    controller.initialize()

    print("[OK] Signal programlari dogrulandi.")

    applied = {}


    # Her saniye trafik simülasyonu ilerletilir.
    while traci.simulation.getTime() < 200:

        previous_phases = {
            junction["junction_id"]:
                traci.trafficlight.getPhase(
                    junction["tls_id"]
                )
            for junction in junctions
        }

        traci.simulationStep()

        sim_time = int(
            traci.simulation.getTime()
        )

        # Pending command varsa safe boundary kontrol edilir.
        results = controller.update()

        for result in results:

            command = result["command"]

            junction_id = command["junction_id"]

            junction = next(
                j for j in junctions
                if j["junction_id"] == junction_id
            )

            tls_id = junction["tls_id"]

            # Plan yalnızca son fazdan phase 0'a geçerken
            # uygulanmış olmalıdır.
            assert previous_phases[junction_id] == (
                junction["phase_count"] - 1
            )

            assert traci.trafficlight.getPhase(
                tls_id
            ) == 0

            assert traci.trafficlight.getProgram(
                tls_id
            ) == target_plans[junction_id]

            # Aynı command ikinci kez uygulanmamalı.
            assert junction_id not in applied

            applied[junction_id] = result

            assert controller.get_pending_plans()[
                junction_id
            ] is None

            print(
                f"[OK] {junction_id}: "
                "Safe boundary kontrolu basarili."
            )


        # 20. saniyede bütün kavşaklara SWITCH gönderilir.
        if sim_time == 20:

            for junction in junctions:

                junction_id = junction["junction_id"]

                command = make_command(
                    junction,
                    target_plans[junction_id]
                )

                accepted, reason = (
                    controller.request_switch(command)
                )

                assert accepted, reason

                # Command kabul edildi ama hemen uygulanmadı.
                assert traci.trafficlight.getProgram(
                    junction["tls_id"]
                ) == "P0"

                assert controller.get_pending_plans()[
                    junction_id
                ] == target_plans[junction_id]

                print(
                    f"[OK] {junction_id} | "
                    f"t={sim_time} | "
                    f"Pending: {target_plans[junction_id]}"
                )

                # Pending varken ikinci SWITCH reddedilmeli.
                accepted, reason = (
                    controller.request_switch(command)
                )

                assert not accepted

                assert reason == "pending_plan_exists"


        # Plan uygulanana kadar P0 korunmalı.
        for junction in junctions:

            junction_id = junction["junction_id"]

            expected_plan = (
                target_plans[junction_id]
                if junction_id in applied
                else "P0"
            )

            assert traci.trafficlight.getProgram(
                junction["tls_id"]
            ) == expected_plan


    # Test sonunda üç kavşak da yeni plana geçmiş olmalı.
    assert set(applied) == set(target_plans)

    print("\nUYGULAMA SONUCLARI")
    print("=" * 60)

    for junction_id, result in applied.items():

        applied_time = result["applied_sim_time_s"]

        delay = applied_time - 20

        assert 0 < delay <= 90

        print(
            f"{junction_id} | "
            f"P0 -> {result['active_plan_id']} | "
            f"Uygulama zamani: {applied_time} s | "
            f"Bekleme: {delay} s"
        )

    print(
        "\n[OK] 3/3 guvenli signal gecisi basarili."
    )

finally:

    traci.close()
