
import json
import sys
from pathlib import Path

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from services.decision_service.density import (
    classify_density,
    evaluate_density
)


with open(
    "shared/config/decision_thresholds.json",
    encoding="utf-8"
) as file:
    thresholds = json.load(file)


# Esik sinirlari kontrol edilir.
for junction_id, groups in thresholds["junctions"].items():

    for road_type, limits in groups.items():

        assert 0 < limits["low"] < limits["high"]

        assert classify_density(0, limits) == "low"

        assert classify_density(
            limits["low"], limits
        ) == "medium"

        assert classify_density(
            limits["high"], limits
        ) == "high"

        print(
            f"[OK] {junction_id} - {road_type} esikleri"
        )


# J2 icin ornek yaklasim metrikleri.
metric = {
    "junction_id": "J2",
    "approaches": [
        {
            "approach_id": "main_east",
            "avg_queue_length": 8
        },
        {
            "approach_id": "main_west",
            "avg_queue_length": 7
        },
        {
            "approach_id": "side_north",
            "avg_queue_length": 0.4
        },
        {
            "approach_id": "side_south",
            "avg_queue_length": 0.3
        }
    ]
}


result = evaluate_density(metric, thresholds)

assert result["main_avg_queue"] == 15
assert abs(result["side_avg_queue"] - 0.7) < 0.000001

assert result["main_density"] == "high"
assert result["side_density"] == "low"
assert result["density_level"] == "high"

print("\nYOGUNLUK SONUCU:")
print(json.dumps(result, indent=4))

print("\n[OK] Tum yogunluk testleri basarili.")
