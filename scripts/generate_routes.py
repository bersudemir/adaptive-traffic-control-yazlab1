
# Uc trafik senaryosu icin SUMO rota
# ve arac talebi dosyalarini olusturur.

import json
from pathlib import Path
import xml.etree.ElementTree as ET


# Senaryo sureleri ve arac talepleri ortak ayarlardan okunur.
with open(
    "shared/config/scenarios.json",
    encoding="utf-8"
) as file:
    config = json.load(file)

duration = config["simulation_duration_s"]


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


# Ana ve yan yol rotalari birlestirilir.
all_routes = {
    **main_routes,
    **side_routes
}


# Her senaryo icin ayri rota dosyasi olusturulur.
for scenario_id, scenario in config["scenarios"].items():

    periods = scenario["demand_periods"]

    # Talep donemlerinin bosluk veya cakisma olmadan
    # tum simulasyon suresini kapsadigi kontrol edilir.
    previous_end = 0

    for period in periods:

        start = period["start_s"]
        end = period["end_s"]

        if start != previous_end or end <= start:
            raise ValueError(
                f"{scenario_id}: Gecersiz talep donemi."
            )

        if (
            period["main_vehs_per_hour"] <= 0
            or period["side_vehs_per_hour"] <= 0
        ):
            raise ValueError(
                f"{scenario_id}: Gecersiz arac talebi."
            )

        previous_end = end

    if previous_end != duration:
        raise ValueError(
            f"{scenario_id}: Talep donemleri "
            "simulasyon suresini kapsamiyor."
        )

    root = ET.Element("routes")

    root.append(ET.Comment(
        f" {scenario_id} trafik talebi ve arac rotalari "
    ))

    # Ortak otomobil tipi tanimlanir.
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

    # Mevcut ana ve yan yol rotalari XML dosyasina eklenir.
    for route_id, edges in all_routes.items():

        ET.SubElement(root, "route", {
            "id": route_id,
            "edges": edges
        })

    total_vehicles = 0
    flow_count = 0

    # Her talep donemi icin ayri arac akislari olusturulur.
    # Donemler zaman sirasina gore yazilir.
    for period_index, period in enumerate(periods):

        start = period["start_s"]
        end = period["end_s"]

        period_duration = end - start

        print(
            f"{scenario_id} | {start}-{end} saniye | "
            f"Ana yol: {period['main_vehs_per_hour']} | "
            f"Yan yol: {period['side_vehs_per_hour']}"
        )

        for route_id in all_routes:

            # Rotanin ana veya yan yol olmasina gore talep secilir.
            if route_id in main_routes:
                hourly_demand = period["main_vehs_per_hour"]
            else:
                hourly_demand = period["side_vehs_per_hour"]

            # Tek donemli senaryolarda mevcut akis kimlikleri korunur.
            flow_id = f"{scenario_id}_{route_id}"

            if len(periods) > 1:
                flow_id += f"_p{period_index}"

            ET.SubElement(root, "flow", {
                "id": flow_id,
                "type": "car",
                "route": route_id,
                "begin": str(start),
                "end": str(end),
                "vehsPerHour": str(hourly_demand),
                "departLane": "best",
                "departSpeed": "max"
            })

            # Donemdeki teorik arac talebi hesaplanir.
            total_vehicles += (
                hourly_demand * period_duration / 3600
            )

            flow_count += 1

    # Rota dosyasinin konumu ortak ayarlardan alinir.
    output_file = Path(scenario["route_file"])

    output_file.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    # XML dosyasi okunabilir bicimde kaydedilir.
    tree = ET.ElementTree(root)

    ET.indent(tree, space="    ")

    tree.write(
        output_file,
        encoding="utf-8",
        xml_declaration=True
    )

    print(f"[OK] {output_file}")
    print("Rota sayisi:", len(all_routes))
    print("Akis sayisi:", flow_count)
    print("Planlanan arac sayisi:", int(total_vehicles))
    print("-" * 50)


print("Tum senaryolarin rota dosyalari olusturuldu.")
