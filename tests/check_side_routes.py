
# Her kavsagin yan yol yaklasimlari icin
# otomobil gecisine uygun rotalari belirler.

import json
import math

import sumolib

with open("shared/config/junctions.json", encoding="utf-8") as file:
    config = json.load(file)

net = sumolib.net.readNet(config["network_file"])

# Aracin yol uzerindeki hareket yonunu hesapla.
def get_direction(lane):
    shape = lane.getShape()

    dx = shape[-1][0] - shape[0][0]
    dy = shape[-1][1] - shape[0][1]

    return math.atan2(dy, dx)


print("B2.1 - YAN YOL ROTA TESTI")
print("=" * 60)

found = 0

for junction in config["junctions"]:

    tls = net.getTLS(junction["tls_id"])

    for approach in junction["approaches"]:

        if approach["road_type"] != "side":
            continue

        candidates = []

        for connection in tls.getConnections():

            from_lane = connection[0]
            to_lane = connection[1]

            if from_lane.getID() not in approach["lane_ids"]:
                continue

            if not to_lane.allows("passenger"):
                continue

            # Duz gecise en yakin baglantiyi bul.
            angle1 = get_direction(from_lane)
            angle2 = get_direction(to_lane)

            difference = abs(math.atan2(
                math.sin(angle2 - angle1),
                math.cos(angle2 - angle1)
            ))

            candidates.append((
                difference,
                from_lane.getEdge().getID(),
                to_lane.getEdge().getID()
            ))

        print("\nKavsak:", junction["junction_id"])
        print("Yaklasim:", approach["approach_id"])

        if not candidates:
            print("[HATA] Uygun rota bulunamadi.")
            continue

        difference, start, end = min(candidates)

        route_id = (
            junction["junction_id"]
            + "_"
            + approach["approach_id"]
        )

        print("[OK] Yan yol rotasi bulundu.")
        print("Rota ID:", route_id)
        print("Rota:", start, end)
        print("Donus acisi:", round(
            math.degrees(difference), 2
        ))

        found += 1

print("\n" + "=" * 60)
print("Bulunan yan yol rotasi:", found, "/ 6")

assert found == 6, "Eksik yan yol rotasi var."
