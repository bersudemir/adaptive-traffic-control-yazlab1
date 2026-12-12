
# Uc kavsak icin P0, P1 ve P2 sinyal planlarini olusturur.
# Mevcut sinyal durumlarini ve guvenlik fazlarini korur.

import json
from pathlib import Path
import xml.etree.ElementTree as ET

import sumolib

with open("shared/config/junctions.json", encoding="utf-8") as file:
    config = json.load(file)

net = sumolib.net.readNet(
    config["network_file"],
    withPrograms=True
)

# Ana ve yan yol arasinda aktarilacak yesil sure.
green_shift = 15

output_dir = Path("simulation/signals")
output_dir.mkdir(parents=True, exist_ok=True)

root = ET.Element("additional")

root.append(ET.Comment(
    " P0 dengeli, P1 ana yol, P2 yan yol oncelikli plan "
))

plan_count = 0

for junction in config["junctions"]:

    tls_id = junction["tls_id"]
    tls = net.getTLS(tls_id)

    # SUMO'nun mevcut sinyal programini al.
    original_program = tls.getPrograms()["0"]
    original_phases = original_program.getPhases()

    original_durations = [
        phase.duration for phase in original_phases
    ]

    cycle_duration = sum(original_durations)

    print("\nKavsak:", junction["junction_id"])

    for plan_id in ["P0", "P1", "P2"]:

        durations = original_durations.copy()

        # Ana yolun yesil suresini artir.
        if plan_id == "P1":
            durations[0] += green_shift
            durations[2] -= green_shift

        # Yan yolun yesil suresini artir.
        elif plan_id == "P2":
            durations[0] -= green_shift
            durations[2] += green_shift

        # Cevrim suresinin degismedigini kontrol et.
        assert sum(durations) == cycle_duration

        # Tum faz sureleri pozitif olmali.
        assert all(duration > 0 for duration in durations)

        program = ET.SubElement(root, "tlLogic", {
            "id": tls_id,
            "type": "static",
            "programID": plan_id,
            "offset": "0"
        })

        # Sinyal durumlarini koru, sadece sureleri degistir.
        for index, phase in enumerate(original_phases):

            ET.SubElement(program, "phase", {
                "duration": str(durations[index]),
                "state": phase.state
            })

        print(f"[OK] {plan_id}: {durations}")
        print("Cevrim:", sum(durations), "s")

        plan_count += 1

# Sinyal programlarini XML dosyasina kaydet.
tree = ET.ElementTree(root)
ET.indent(tree, space="    ")

output_file = output_dir / "signal_plans.add.xml"

tree.write(
    output_file,
    encoding="utf-8",
    xml_declaration=True
)

assert plan_count == 9

print("\n" + "=" * 60)
print("Olusturulan sinyal programi:", plan_count)
print("Dosya:", output_file)
print("Sinyal planlari olusturuldu.")
