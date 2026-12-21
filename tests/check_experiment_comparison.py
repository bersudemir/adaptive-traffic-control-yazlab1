import csv
import sys

from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4


sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "scripts")
)

from experiment_utils import create_plan, save_json
from compare_experiments import ExperimentComparison


def expect_error(manifest_path):

    try:
        ExperimentComparison(manifest_path).load_results()

    except ValueError:
        return

    raise AssertionError("Gecersiz batch kabul edildi.")


# Test sonuclari gecici bir klasorde olusturulur.
with TemporaryDirectory() as temp:

    results_dir = Path(temp) / "results"

    batch_id = str(uuid4())

    batch_dir = results_dir / "batches" / batch_id
    batch_dir.mkdir(parents=True)

    manifest_path = batch_dir / "manifest.json"

    config = {
        "scenarios": ["S1", "S2", "S3"],
        "seeds": [42, 43, 44],
        "control_modes": ["fixed", "adaptive"],
        "duration_s": 1800,
        "warmup_s": 300,
        "minimum_plan_dwell_s": 90
    }

    manifest = {
        "batch_id": batch_id,
        "status": "complete",
        "config": config,
        "plan": create_plan(config),
        "runs": []
    }

    # 18 yapay deney sonucu olusturulur.
    for item in create_plan(config):

        run_id = str(uuid4())

        fixed = item["control_mode"] == "fixed"

        # Seed'lere gore farkli test degerleri uretilir.
        variation = item["seed"] - 43

        performance = {
            "warmup_s": 300,
            "evaluation_seconds": 1500,

            "avg_queue_length":
                (14 if fixed else 12) + variation,

            "avg_waiting_time_s":
                (30 if fixed else 24) + variation,

            "avg_travel_time_s":
                (75 if fixed else 60) + variation,

            "throughput":
                (800 if fixed else 880) + variation,

            "mean_speed_mps":
                6 if fixed else 7.2,

            "avg_stop_count":
                2 if fixed else 1.5
        }

        result = {
            **item,
            "run_id": run_id,
            "valid_run": True,
            "lockstep": True,
            "requested_duration_s": 1800,
            "simulation_time_s": 1800,
            "performance": performance
        }

        run_dir = results_dir / run_id
        run_dir.mkdir()

        save_json(run_dir / "result.json", result)

        manifest["runs"].append({
            **item,
            "run_id": run_id,
            "exit_code": 0,
            "status": "success"
        })

    save_json(manifest_path, manifest)

    # Batch disindaki bir sonucun kullanilmamasi gerekir.
    unrelated_dir = results_dir / str(uuid4())
    unrelated_dir.mkdir()

    save_json(
        unrelated_dir / "result.json",
        {"invalid_unrelated_result": True}
    )

    comparison = ExperimentComparison(manifest_path)
    rows = comparison.run()

    assert len(rows) == 18

    # Beklenen iyilesme yuzdeleri.
    expected = {
        "avg_queue_length": 14.286,
        "avg_waiting_time_s": 20,
        "avg_travel_time_s": 20,
        "throughput": 10,
        "mean_speed_mps": 20,
        "avg_stop_count": 25
    }

    for row in rows:

        assert row["improvement_pct"] == expected[
            row["metric"]
        ]

    with open(
        batch_dir / "comparison.csv",
        encoding="utf-8-sig"
    ) as file:

        assert len(list(csv.DictReader(file))) == 18

    print("[OK] 18 deney ve 18 CSV satiri")
    print("[OK] Ortalama ve iyilesme hesaplari")
    print("[OK] Batch disindaki sonuclar yok sayildi")

    # Sifira bolme ve performans kotulesmesi kontrolu.
    assert comparison.calculate_improvement(
        0, 5, "lower"
    ) is None

    assert comparison.calculate_improvement(
        20, 25, "lower"
    ) == -25

    print("[OK] Sifir referans ve negatif iyilesme")

    # Basarisiz batch reddedilmeli.
    manifest["status"] = "failed"
    save_json(manifest_path, manifest)

    expect_error(manifest_path)

    print("[OK] Basarisiz batch reddedildi")

    manifest["status"] = "complete"

    # Eksik deney reddedilmeli.
    removed = manifest["runs"].pop()
    save_json(manifest_path, manifest)

    expect_error(manifest_path)

    print("[OK] Eksik deney reddedildi")

    manifest["runs"].append(removed)

    # Tekrarlanan deney reddedilmeli.
    manifest["runs"][-1] = manifest["runs"][0].copy()
    save_json(manifest_path, manifest)

    expect_error(manifest_path)

    print("[OK] Tekrarlanan deney reddedildi")


print("\n[OK] Tum experiment comparison testleri basarili.")