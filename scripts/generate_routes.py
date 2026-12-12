
# Uc trafik senaryosu icin SUMO rota
# ve arac talebi dosyalarini olusturur.

from pathlib import Path
import xml.etree.ElementTree as ET

# Ana yol rotalari.
main_routes = {
    "main_forward": (
        "164660510#2 "
        "1392830025#1 1392830025#2 "
        "1392830025#3 1392830025#4 "
        "1392830025#5 1392830025#6 "
        "1392830025#7 1392830025#8 "
        "1392830025#9 "
        "1392830027#0 1392830027#1 "
        "1392830027#2 1392830027#3 "
        "1392830027#4 1392830027#5 "
        "1392830027#6 369541192#0"
    ),

    "main_backward": (
        "117138943#15 "
        "1392830029#0 1392830029#1 "
        "1392830026#0 1392830026#1 "
        "1161084610#0 1161084610#1 "
        "1161084610#2 367668253#0"
    )
}

# Yan yol rotalari.
side_routes = {
    "J1_side_north": "240081454#8 624212590#0",
    "J1_side_south": "120950488#1 372701770#0",
    "J2_side_north": "-439891253#1 -640977279#2",
    "J2_side_south": "640977279#1 439891253#0",
    "J3_side_north": "-1392830028#1 -624440775#11",
    "J3_side_south": "624440775#10 1392830028#0"
}

# Senaryolara ait saatlik arac talepleri.
scenarios = {
    "S1": {"main": 450, "side": 150},
    "S2": {"main": 900, "side": 150},
    "S3": {"main": 450, "side": 150}
}

duration = 1800

output_dir = Path("simulation/routes")
output_dir.mkdir(parents=True, exist_ok=True)

# Her senaryo icin ayri rota dosyasi olustur.
for scenario_id, demand in scenarios.items():

    root = ET.Element("routes")

    root.append(ET.Comment(
        f" {scenario_id} trafik talebi ve arac rotalari "
    ))

    # Ortak otomobil tipini tanimla.
    ET.SubElement(root, "vType", {
        "id": "car",
        "vClass": "passenger",
        "accel": "2.6",
        "decel": "4.5",
        "sigma": "0.5",
        "length": "5.0",
        "minGap": "2.5",
        "maxSpeed": "13.89"
    })

    # Ana ve yan yol rotalarini ekle.
    all_routes = {**main_routes, **side_routes}

    for route_id, edges in all_routes.items():

        ET.SubElement(root, "route", {
            "id": route_id,
            "edges": edges
        })

    total_vehicles = 0

    # Her rota icin arac akisi olustur.
    for route_id in all_routes:

        if route_id in main_routes:
            hourly_demand = demand["main"]
        else:
            hourly_demand = demand["side"]

        ET.SubElement(root, "flow", {
            "id": f"{scenario_id}_{route_id}",
            "type": "car",
            "route": route_id,
            "begin": "0",
            "end": str(duration),
            "vehsPerHour": str(hourly_demand),
            "departLane": "best",
            "departSpeed": "max"
        })

        total_vehicles += hourly_demand * duration / 3600

    # XML dosyasini okunabilir bicimde kaydet.
    tree = ET.ElementTree(root)
    ET.indent(tree, space="    ")

    output_file = output_dir / f"{scenario_id}.rou.xml"

    tree.write(
        output_file,
        encoding="utf-8",
        xml_declaration=True
    )

    print(f"[OK] {output_file}")
    print("Rota sayisi:", len(all_routes))
    print("Planlanan arac sayisi:", int(total_vehicles))
    print("-" * 50)

print("Tum senaryolarin rota dosyalari olusturuldu.")
