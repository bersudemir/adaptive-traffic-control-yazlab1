import hashlib
import json
import math
import shutil
import subprocess
from itertools import product
from pathlib import Path
from uuid import UUID


# Performans metrikleri ve iyilesme yonleri.
METRICS = {
    "avg_queue_length": "lower",
    "avg_waiting_time_s": "lower",
    "avg_travel_time_s": "lower",
    "throughput": "higher",
    "mean_speed_mps": "higher",
    "avg_stop_count": "lower"
}


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


def save_json(path, data):

    # Manifest dosyasinin yarim yazilmasini onler.
    temp_path = path.with_suffix(".tmp")

    with open(temp_path, "w", encoding="utf-8") as file:
        json.dump(data, file, indent=4, allow_nan=False)

    temp_path.replace(path)


def create_plan(config):

    return [
        {
            "scenario_id": scenario,
            "seed": seed,
            "control_mode": mode
        }
        for scenario, seed, mode in product(
            config["scenarios"],
            config["seeds"],
            config["control_modes"]
        )
    ]


def experiment_key(item):

    return (
        item["scenario_id"],
        item["seed"],
        item["control_mode"]
    )


def validate_result(result, expected, config, run_id):

    if str(UUID(run_id)) != run_id:
        raise ValueError("Gecersiz run ID.")

    if result["run_id"] != run_id:
        raise ValueError("Run ID uyumsuz.")

    if result["valid_run"] is not True:
        raise ValueError("Gecersiz deney.")

    if result["lockstep"] is not True:
        raise ValueError("Open-loop deney kullanilamaz.")

    if experiment_key(result) != experiment_key(expected):
        raise ValueError("Deney parametreleri uyumsuz.")

    duration = config["duration_s"]
    warmup = config["warmup_s"]

    if (
        result["simulation_time_s"] != duration
        or result["requested_duration_s"] != duration
    ):
        raise ValueError("Simulasyon suresi uyumsuz.")

    performance = result["performance"]

    if performance["warmup_s"] != warmup:
        raise ValueError("Warmup suresi uyumsuz.")

    if performance["evaluation_seconds"] != duration - warmup:
        raise ValueError("Degerlendirme suresi uyumsuz.")

    # Alti performans metriginin gecerliligi.
    for metric in METRICS:

        value = performance[metric]

        if (
            type(value) not in (int, float)
            or not math.isfinite(value)
            or value < 0
        ):
            raise ValueError(f"Gecersiz metrik: {metric}")


def calculate_file_hash(path):

    # Dosyanin SHA-256 icerik ozeti hesaplanir.
    hasher = hashlib.sha256()

    with open(path, "rb") as file:

        for chunk in iter(
            lambda: file.read(65536), b""
        ):
            hasher.update(chunk)

    return hasher.hexdigest()


def create_config_snapshot(batch_dir):

    snapshot_dir = batch_dir / "config_snapshot"
    snapshot_dir.mkdir(parents=True, exist_ok=False)

    config_files = [
        "settings.json",
        "scenarios.json",
        "junctions.json",
        "decision_thresholds.json",
        "experiment_settings.json"
    ]

    file_hashes = {}

    # Deneyde kullanilan konfigurasyonlar saklanir.
    for name in config_files:

        source = Path("shared/config") / name
        target = snapshot_dir / name

        shutil.copy2(source, target)

        file_hashes[source.as_posix()] = (
            calculate_file_hash(target)
        )

    # Yol agi, rotalar ve sinyal planlarinin hash degerleri.
    patterns = [
        "network/*.net.xml",
        "routes/*.rou.xml",
        "scenarios/*.sumocfg",
        "signals/*.add.xml"
    ]

    for pattern in patterns:

        for path in sorted(
            Path("simulation").glob(pattern)
        ):

            file_hashes[path.as_posix()] = (
                calculate_file_hash(path)
            )

    # Kullanilan Git surumu ve yerel degisiklikler.
    git_commit = None
    git_dirty = None

    try:

        git_commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL
        ).strip()

        git_status = subprocess.check_output(
            ["git", "status", "--porcelain"],
            text=True,
            stderr=subprocess.DEVNULL
        ).strip()

        git_dirty = bool(git_status)

    except (
        OSError,
        subprocess.CalledProcessError
    ):
        pass

    return {
        "snapshot_dir": "config_snapshot",
        "git_commit": git_commit,
        "git_dirty": git_dirty,
        "file_hashes": file_hashes
    }