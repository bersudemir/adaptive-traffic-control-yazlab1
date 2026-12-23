import argparse
import re
import subprocess

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from experiment_utils import (
    load_json,
    save_json,
    create_plan,
    validate_result,
    create_config_snapshot
)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


class ExperimentRunner:

    def __init__(self):

        settings = load_json("shared/config/settings.json")
        scenarios = load_json("shared/config/scenarios.json")
        experiment = load_json(
            "shared/config/experiment_settings.json"
        )

        self.config = {
            "scenarios": settings["experiments"]["scenarios"],
            "seeds": settings["experiments"]["seeds"],
            "control_modes": settings["experiments"]["control_modes"],
            "duration_s": scenarios["simulation_duration_s"],
            "warmup_s": experiment["warmup_s"],
            "minimum_plan_dwell_s": experiment[
                "minimum_plan_dwell_s"
            ]
        }

        self.results_dir = Path("experiments/results")

    def run(self, dry_run=False):

        plan = create_plan(self.config)

        print(f"Toplam deney: {len(plan)}")

        # Dry run sadece deney planini gosterir.
        if dry_run:
            for index, item in enumerate(plan, 1):
                print(index, item)
            return

        # Her deney grubunun benzersiz kimligi olur.
        batch_id = str(uuid4())

        batch_dir = (
            self.results_dir / "batches" / batch_id
        )

        logs_dir = batch_dir / "logs"
        logs_dir.mkdir(parents=True, exist_ok=False)

        manifest_path = batch_dir / "manifest.json"

        manifest = {
            "batch_id": batch_id,
            "created_at_utc": utc_now(),
            "status": "running",
            "config": self.config,
            "provenance": create_config_snapshot(batch_dir),
            "plan": plan,
            "runs": []
        }

        save_json(manifest_path, manifest)

        try:

            for index, item in enumerate(plan, 1):

                scenario = item["scenario_id"]
                seed = item["seed"]
                mode = item["control_mode"]

                print(
                    f"\n[{index}/{len(plan)}] "
                    f"{scenario} | {mode} | Seed: {seed}",
                    flush=True
                )

                log_path = logs_dir / f"run_{index:02d}.log"

                record = {
                    **item,
                    "status": "running",
                    "run_id": None,
                    "log": f"logs/{log_path.name}"
                }

                manifest["runs"].append(record)
                save_json(manifest_path, manifest)

                command = [
                    "docker", "compose",
                    "-f", "infra/compose.yaml",
                    "--profile", "simulation",
                    "run", "--rm", "--no-deps", "-T",
                    "sumo-gateway",
                    "--scenario", scenario,
                    "--control-mode", mode,
                    "--seed", str(seed),
                    "--duration",
                    str(self.config["duration_s"]),
                    "--kafka-environment", "docker"
                    ]

                try:

                    # Her deneyin terminal ciktisi saklanir.
                    with open(log_path, "wb") as log:

                        completed = subprocess.run(
                            command,
                            stdout=log,
                            stderr=subprocess.STDOUT
                        )

                    record["exit_code"] = completed.returncode

                    log_text = log_path.read_text(
                        encoding="utf-8",
                        errors="replace"
                    )

                    # Gateway tarafindan uretilen run ID alinir.
                    matches = re.findall(
                        r"^\[RUN\]\s+([0-9a-f-]{36})\s+\|",
                        log_text,
                        flags=re.MULTILINE
                    )

                    if len(matches) == 1:
                        record["run_id"] = matches[0]

                    if completed.returncode != 0:
                        raise RuntimeError(
                            f"Gateway hata kodu: "
                            f"{completed.returncode}"
                        )

                    if len(matches) != 1:
                        raise RuntimeError(
                            "Run ID belirlenemedi."
                        )

                    run_id = record["run_id"]

                    result_path = (
                        self.results_dir
                        / run_id
                        / "result.json"
                    )

                    result = load_json(result_path)

                    validate_result(
                        result, item, self.config, run_id
                    )

                    record["status"] = "success"

                    print(
                        f"[OK] Deney tamamlandi: {run_id}",
                        flush=True
                    )

                except BaseException as error:

                    record["status"] = "failed"
                    record["error"] = str(error)
                    raise

                finally:
                    save_json(manifest_path, manifest)

            manifest["status"] = "complete"

        except BaseException:
            manifest["status"] = "failed"
            raise

        finally:

            manifest["finished_at_utc"] = utc_now()

            save_json(manifest_path, manifest)

            print(
                f"\nManifest: {manifest_path}",
                flush=True
            )


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--dry-run",
        action="store_true"
    )

    args = parser.parse_args()

    ExperimentRunner().run(dry_run=args.dry_run)