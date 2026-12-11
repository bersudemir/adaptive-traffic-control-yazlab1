
# SUMO ve TraCI baglantisini, arac rotalarini,
# trafik isiklarini ve giris seritlerini test eder.

import json
import os
from pathlib import Path

import traci

with open("shared/config/junctions.json", encoding="utf-8") as file:
    config = json.load(file)

sumo_binary = str(
    Path(os.environ["SUMO_HOME"]) / "bin" / "sumo.exe"
)

# B1.6 testinde bulunan arac rotalari.
route_forward = """
1161084610#2
1392830025#1
1392830025#2
1392830025#3
1392830025#4
1392830025#5
1392830025#6
1392830025#7
1392830025#8
1392830025#9
439891253#0
182802979#0
182802979#1
182802979#2
182802979#3
-1392830028#1
1392830029#0
""".split()

route_backward = """
-1392830028#1
1392830029#0
1392830029#1
1392830026#0
1392830026#1
1161084610#0
1161084610#1
1161084610#2
372701770#0
""".split()

print("B1.7 - SUMO VE TRACI TESTI")
print("=" * 60)

# SUMO simülasyonunu baslat.
traci.start([
    sumo_binary,
    "--net-file", config["network_file"],
    "--step-length", "1",
    "--time-to-teleport", "-1",
    "--seed", "42"
])

try:
    print("[OK] SUMO ve TraCI baglantisi kuruldu.")

    # Test rotalarini ve araclarini ekle.
    traci.route.add("route_forward", route_forward)
    traci.route.add("route_backward", route_backward)

    traci.vehicle.add("test_forward", "route_forward")
    traci.vehicle.add("test_backward", "route_backward")

    print("[OK] Iki test araci eklendi.")

    # Trafik isiklarini ve giris seritlerini oku.
    lane_count = 0

    for junction in config["junctions"]:
        tls_id = junction["tls_id"]

        phase = traci.trafficlight.getPhase(tls_id)
        state = traci.trafficlight.getRedYellowGreenState(tls_id)

        print("\nKavsak:", junction["junction_id"])
        print("Aktif faz:", phase)
        print("Sinyal durumu:", state)

        for approach in junction["approaches"]:
            for lane_id in approach["lane_ids"]:
                traci.lane.getLastStepVehicleNumber(lane_id)
                traci.lane.getLastStepHaltingNumber(lane_id)
                traci.lane.getWaitingTime(lane_id)
                traci.lane.getLastStepMeanSpeed(lane_id)
                traci.lane.getLastStepOccupancy(lane_id)

                lane_count += 1

    print("\n[OK] Okunabilen giris seridi:", lane_count)

    # Araclarin rotalarini tamamlamasini bekle.
    arrived = set()
    teleport_count = 0

    for step in range(1200):
        traci.simulationStep()

        arrived.update(
            traci.simulation.getArrivedIDList()
        )

        teleport_count += len(
            traci.simulation.getStartingTeleportIDList()
        )

        if {"test_forward", "test_backward"}.issubset(arrived):
            break

    print("\nSIMULASYON SONUCLARI")
    print("=" * 60)

    print("Simulasyon suresi:", traci.simulation.getTime(), "s")
    print("Rotasini tamamlayan araclar:", sorted(arrived))
    print("Tamamlanan rota:", len(arrived), "/ 2")
    print("Teleport sayisi:", teleport_count)

    assert lane_count == 19, "Serit sayisi uyusmuyor."
    assert len(arrived) == 2, "Tum araclar rotayi tamamlamadi."
    assert teleport_count == 0, "Teleport tespit edildi."

    print("\n[OK] B1.7 testi basarili.")

finally:
    traci.close()
