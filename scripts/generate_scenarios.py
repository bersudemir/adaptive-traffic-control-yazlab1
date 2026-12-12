
# Uc trafik senaryosu icin SUMO
# yapilandirma dosyalarini olusturur.

import json
import os
from pathlib import Path
import xml.etree.ElementTree as ET

with open("shared/config/scenarios.json", encoding="utf-8") as file:
    config = json.load(file)

with open("shared/config/settings.json", encoding="utf-8") as file:
    settings = json.load(file)

with open("shared/config/junctions.json", encoding="utf-8") as file:
    junctions = json.load(file)

output_dir = Path("simulation/scenarios")
output_dir.mkdir(parents=True, exist_ok=True)

# Her senaryo icin ayri SUMO ayar dosyasi olustur.
for scenario_id, scenario in config["scenarios"].items():

    root = ET.Element("configuration")

    # Yol agi ve arac rotalari.
    inputs = ET.SubElement(root, "input")

    network_path = os.path.relpath(
        junctions["network_file"], output_dir
    ).replace("\\", "/")

    route_path = os.path.relpath(
        scenario["route_file"], output_dir
    ).replace("\\", "/")

    ET.SubElement(inputs, "net-file", {
        "value": network_path
    })

    ET.SubElement(inputs, "route-files", {
        "value": route_path
    })
        # Sinyal zamanlama planlarini yukle.
    ET.SubElement(inputs, "additional-files", {
        "value": "../signals/signal_plans.add.xml"
    })

    # Simulasyon zamani.
    time = ET.SubElement(root, "time")

    ET.SubElement(time, "begin", {"value": "0"})

    ET.SubElement(time, "end", {
        "value": str(config["simulation_duration_s"])
    })

    ET.SubElement(time, "step-length", {
        "value": str(
            settings["simulation"]["step_length_s"]
        )
    })

    # Sikisan araclarin teleport edilmesini engelle.
    processing = ET.SubElement(root, "processing")

    ET.SubElement(processing, "time-to-teleport", {
        "value": "-1"
    })

    # Varsayilan deney seed degeri.
    random = ET.SubElement(root, "random_number")

    ET.SubElement(random, "seed", {
        "value": str(settings["experiments"]["seeds"][0])
    })

    tree = ET.ElementTree(root)
    ET.indent(tree, space="    ")

    output_file = output_dir / f"{scenario_id}.sumocfg"

    tree.write(
        output_file,
        encoding="utf-8",
        xml_declaration=True
    )

    print(f"[OK] {output_file}")

print("Tum SUMO senaryo dosyalari olusturuldu.")
