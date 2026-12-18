import argparse
import csv

from pathlib import Path
from statistics import mean
from uuid import UUID

from experiment_utils import (
    METRICS,
    load_json,
    create_plan,
    experiment_key,
    validate_result
)


class ExperimentComparison:

    def __init__(self, manifest_path):

        self.manifest_path = Path(manifest_path).resolve()

        self.manifest = load_json(self.manifest_path)

        self.config = self.manifest["config"]

        self.scenarios = self.config["scenarios"]
        self.seeds = self.config["seeds"]

        # Ana deney sonuc klasoru.
        self.results_dir = self.manifest_path.parents[2]

        self.results = {}

    def load_results(self):

        # Sadece tamamlanmis batch kullanilabilir.
        if self.manifest["status"] != "complete":
            raise ValueError("Deney grubu tamamlanmamis.")

        expected = {
            experiment_key(item): item
            for item in create_plan(self.config)
        }

        records = self.manifest["runs"]

        if len(records) != len(expected):
            raise ValueError("Deney sayisi uyumsuz.")

        seen_run_ids = set()

        for record in records:

            if (
                record["status"] != "success"
                or record["exit_code"] != 0
            ):
                raise ValueError("Basarisiz deney bulundu.")

            key = experiment_key(record)

            if key not in expected:
                raise ValueError(f"Beklenmeyen deney: {key}")

            if key in self.results:
                raise ValueError(f"Tekrarlanan deney: {key}")

            run_id = record["run_id"]

            if str(UUID(run_id)) != run_id:
                raise ValueError("Gecersiz run ID.")

            if run_id in seen_run_ids:
                raise ValueError("Tekrarlanan run ID.")

            seen_run_ids.add(run_id)

            # Yalnizca manifest icindeki run ID kullanilir.
            result_path = (
                self.results_dir
                / run_id
                / "result.json"
            )

            result = load_json(result_path)

            validate_result(
                result,
                expected[key],
                self.config,
                run_id
            )

            self.results[key] = result

        if set(self.results) != set(expected):
            raise ValueError("Eksik deneyler var.")

    def calculate_improvement(
        self, fixed, adaptive, direction
    ):

        # Sifira bolme engellenir.
        if fixed == 0:
            return None

        if direction == "lower":
            return (fixed - adaptive) / fixed * 100

        return (adaptive - fixed) / fixed * 100

    def compare(self):

        rows = []

        for scenario in self.scenarios:

            for metric, direction in METRICS.items():

                fixed_values = [
                    self.results[
                        (scenario, seed, "fixed")
                    ]["performance"][metric]
                    for seed in self.seeds
                ]

                adaptive_values = [
                    self.results[
                        (scenario, seed, "adaptive")
                    ]["performance"][metric]
                    for seed in self.seeds
                ]

                # Uc seed sonucunun ortalamasi alinir.
                fixed_avg = mean(fixed_values)
                adaptive_avg = mean(adaptive_values)

                improvement = self.calculate_improvement(
                    fixed_avg,
                    adaptive_avg,
                    direction
                )

                rows.append({
                    "scenario_id": scenario,
                    "metric": metric,
                    "fixed_average": round(fixed_avg, 3),
                    "adaptive_average": round(adaptive_avg, 3),
                    "improvement_pct": (
                        round(improvement, 3)
                        if improvement is not None
                        else None
                    )
                })

        return rows

    def save(self, rows):

        # CSV ilgili batch klasorune kaydedilir.
        output = (
            self.manifest_path.parent / "comparison.csv"
        )

        with open(
            output, "w", newline="", encoding="utf-8-sig"
        ) as file:

            writer = csv.DictWriter(
                file,
                fieldnames=list(rows[0].keys())
            )

            writer.writeheader()
            writer.writerows(rows)

        print(f"[OK] Karsilastirma kaydedildi: {output}")

    def run(self):

        self.load_results()

        print(f"Gecerli deney sayisi: {len(self.results)}")

        rows = self.compare()

        self.save(rows)

        return rows


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--manifest",
        required=True
    )

    args = parser.parse_args()

    ExperimentComparison(args.manifest).run()