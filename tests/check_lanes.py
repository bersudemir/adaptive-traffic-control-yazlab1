
# Secilen kavsaklarin arac giris seritlerini belirler.
# Serit kimliklerini, cadde isimlerini ve uzunluklarini listeler.

import json
import sumolib

# SUMO yol agini yukle.
net = sumolib.net.readNet(
    "simulation/network/denizli_ulus.net.xml"
)

# Secilen kavsaklarin bilgilerini oku.
with open("shared/config/junctions.json", encoding="utf-8") as file:
    config = json.load(file)

print("KAVSAK GIRIS SERITLERI")
print("=" * 60)

for junction in config["junctions"]:

    tls = net.getTLS(junction["tls_id"])
    lanes = {}

    # Otomobillerin kullanabildigi giris seritlerini belirle.
    for connection in tls.getConnections():
        lane = connection[0]

        if lane.allows("passenger"):
            lanes[lane.getID()] = lane

    print("\nKavsak:", junction["junction_id"])
    print("Konum:", junction["name"])
    print("-" * 60)

    # Her seridin bilgilerini yazdir.
    for lane_id, lane in sorted(lanes.items()):

        print("Serit ID:", lane_id)
        print("Yol ID:", lane.getEdge().getID())
        print("Cadde:", lane.getEdge().getName())
        print("Baslangic koordinati:", lane.getShape()[0])
        print("Bitis koordinati:", lane.getShape()[-1])
        print("Uzunluk:", round(lane.getLength(), 2), "m")
        print()

    print("Toplam giris seridi:", len(lanes))
    print("=" * 60)
