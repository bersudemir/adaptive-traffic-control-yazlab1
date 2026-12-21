# Uc kavsak icin sinyal planlarini olusturur.
# Mevcut sinyal durumlarini ve guvenlik fazlarini korur.

import json
import xml.etree.ElementTree as ET
from pathlib import Path

import sumolib


with open("shared/config/junctions.json", encoding="utf-8") as file:
    config = json.load(file)

with open("shared/config/settings.json", encoding="utf-8") as file:
    settings = json.load(file)

control = settings["control"]

green_shift = control["green_shift_s"]
expected_cycle = control["cycle_duration_s"]
available_plans = control["available_plan_ids"]

net = sumolib.net.readNet(
    config["network_file"],
    withPrograms=True
)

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

    original_program = tls.getPrograms()["0"]
    original_phases = original_program.getPhases()

    original_durations = [
        phase.duration for phase in original_phases
    ]

    cycle_duration = sum(original_durations)

    if cycle_duration != expected_cycle:
        raise ValueError("Orijinal cycle suresi uyumsuz.")

    print("\nKavsak:", junction["junction_id"])

    for plan_id in available_plans:

        durations = original_durations.copy()

        # Ana yol oncelikli plan.
        if plan_id == "P1":
            durations[0] += green_shift
            durations[2] -= green_shift

        # Yan yol oncelikli plan.
        elif plan_id == "P2":
            durations[0] -= green_shift
            durations[2] += green_shift

        elif plan_id != "P0":
            raise ValueError("Desteklenmeyen sinyal plani.")

        if sum(durations) != expected_cycle:
            raise ValueError("Cycle suresi degistirilemez.")

        if not all(duration > 0 for duration in durations):
            raise ValueError("Faz sureleri pozitif olmali.")

        program = ET.SubElement(root, "tlLogic", {
            "id": tls_id,
            "type": "static",
            "programID": plan_id,
            "offset": "0"
        })

        # Sinyal durumlari aynen korunur.
        for index, phase in enumerate(original_phases):

            ET.SubElement(program, "phase", {
                "duration": str(durations[index]),
                "state": phase.state
            })

        print(f"[OK] {plan_id}: {durations}")
        print("Cevrim:", sum(durations), "s")

        plan_count += 1

expected_count = (
    len(config["junctions"]) * len(available_plans)
)

if plan_count != expected_count:
    raise ValueError("Sinyal programi sayisi uyumsuz.")

tree = ET.ElementTree(root)
ET.indent(tree, space="    ")

output_file = output_dir / "signal_plans.add.xml"

tree.write(
    output_file,
    encoding="utf-8",
    xml_declaration=True
)

print("\n" + "=" * 60)
print("Olusturulan sinyal programi:", plan_count)
print("Dosya:", output_file)
print("Sinyal planlari olusturuldu.")
