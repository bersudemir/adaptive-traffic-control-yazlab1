
import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

# JSON mesaj şemalarını ve örnek mesajların
# bu şemalara uygunluğunu kontrol eder. 

contracts = Path("shared/contracts")
examples = contracts / "examples"

tests = [
    ("traffic_raw.schema.json", "traffic_raw.json"),
    ("traffic_raw.schema.json", "traffic_window_end.json"),
    ("traffic_metrics.schema.json", "traffic_metrics.json"),
    ("traffic_commands.schema.json", "traffic_commands.json"),
    ("traffic_events.schema.json", "traffic_events.json"),
]

print("G0 - MESAJ SOZLESMESI TESTI")
print("=" * 60)

passed = 0

for schema_name, example_name in tests:
    try:
        with open(contracts / schema_name, encoding="utf-8") as file:
            schema = json.load(file)

        with open(examples / example_name, encoding="utf-8") as file:
            example = json.load(file)

        Draft202012Validator.check_schema(schema)

        validator = Draft202012Validator(
            schema,
            format_checker=FormatChecker()
        )

        validator.validate(example)

        print(f"[OK] {example_name}")
        passed += 1

    except Exception as error:
        print(f"[HATA] {example_name}")
        print(error)

print("=" * 60)
print(f"Basarili test: {passed}/{len(tests)}")

if passed == len(tests):
    print("SONUC: Tum mesaj sozlesmeleri gecerli.")
else:
    print("SONUC: Duzeltilmesi gereken hatalar var.")
    raise SystemExit(1)
