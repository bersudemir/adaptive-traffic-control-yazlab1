
# Kavsaklarin mevcut sinyal programlarini,
# faz surelerini ve kontrollu seritlerini inceler.

import json

import sumolib

with open("shared/config/junctions.json", encoding="utf-8") as file:
    config = json.load(file)

# Trafik isigi programlariyla birlikte yol agini oku.
net = sumolib.net.readNet(
    config["network_file"],
    withPrograms=True
)

print("B3.1 - SINYAL PROGRAMI INCELEMESI")
print("=" * 60)

for junction in config["junctions"]:

    tls = net.getTLS(junction["tls_id"])

    # Seritlerin ana veya yan yol grubunu belirle.
    lane_groups = {
        lane_id: approach["road_type"]
        for approach in junction["approaches"]
        for lane_id in approach["lane_ids"]
    }

    print("\nKavsak:", junction["junction_id"])
    print("Konum:", junction["name"])
    print("-" * 60)

    programs = tls.getPrograms()

    for program_id, program in programs.items():

        print("Program ID:", program_id)

        phases = program.getPhases()

        cycle_duration = sum(
            phase.duration for phase in phases
        )

        print("Faz sayisi:", len(phases))
        print("Toplam cevrim:", cycle_duration, "s")

        for index, phase in enumerate(phases):

            main_green = set()
            side_green = set()

            # Yesil isik verilen seritleri belirle.
            for connection in tls.getConnections():

                lane = connection[0]
                link_index = connection[2]

                signal = phase.state[link_index]

                if signal not in ("G", "g"):
                    continue

                lane_id = lane.getID()

                group = lane_groups.get(lane_id)

                if group == "main":
                    main_green.add(lane_id)

                elif group == "side":
                    side_green.add(lane_id)

            print("\nFaz:", index)
            print("Sure:", phase.duration, "s")
            print("Sinyal:", phase.state)
            print("Yesil ana yol:", sorted(main_green))
            print("Yesil yan yol:", sorted(side_green))

    print("=" * 60)
