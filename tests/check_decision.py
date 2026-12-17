
import json
import sys
from pathlib import Path

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)

from services.decision_service.decision import DecisionEngine


def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


settings = load_json("shared/config/settings.json")
thresholds = load_json("shared/config/decision_thresholds.json")


# Eski algoritma testlerinde warmup devre dışı.
def new_engine():
    engine = DecisionEngine(settings, thresholds)
    engine.warmup_s = 0
    return engine


# Spark metriklerini temsil eden test verisi.
def make_metric(
    sim_time,
    main_queue=0,
    side_queue=0,
    active_plan="P0",
    pending_plan=None,
    control_mode="adaptive",
    junction_id="J2",
    run_id="test-run"
):
    return {
        "run_id": run_id,
        "junction_id": junction_id,
        "window_id": sim_time // 10 - 1,
        "sim_time_s": sim_time,
        "complete": True,
        "control_mode": control_mode,
        "active_plan_id": active_plan,
        "pending_plan_id": pending_plan,
        "approaches": [
            {
                "approach_id": "main_east",
                "avg_queue_length": main_queue / 2
            },
            {
                "approach_id": "main_west",
                "avg_queue_length": main_queue / 2
            },
            {
                "approach_id": "side_north",
                "avg_queue_length": side_queue / 2
            },
            {
                "approach_id": "side_south",
                "avg_queue_length": side_queue / 2
            }
        ]
    }


def check(result, action, target):
    assert result["action"] == action, result
    assert result["target_plan_id"] == target, result


# Başlangıçtaki minimum dwell süresi tamamlanır.
def prepare_engine():
    engine = new_engine()

    for second in range(10, 100, 10):
        engine.decide(make_metric(second))

    return engine


# TEST 1 - Fixed mode
engine = new_engine()

for second in range(10, 121, 10):
    result = engine.decide(make_metric(
        second, main_queue=20,
        side_queue=5, control_mode="fixed"
    ))

    check(result, "KEEP", "P0")

print("[OK] Fixed mode P0 korundu.")


# TEST 2 - Tek HIGH pencere
engine = prepare_engine()

result = engine.decide(make_metric(100, main_queue=15))

check(result, "KEEP", "P0")
assert result["density_level"] == "high"

print("[OK] Tek HIGH pencere plan degistirmedi.")


# TEST 3 - Iki ardışık HIGH pencere
result = engine.decide(make_metric(110, main_queue=17))

check(result, "SWITCH", "P1")

print("[OK] Iki main HIGH pencere P1 secti.")


# TEST 4 - HIGH sayacının sıfırlanması
engine = prepare_engine()

engine.decide(make_metric(100, main_queue=15))
engine.decide(make_metric(110, main_queue=10))

result = engine.decide(make_metric(120, main_queue=16))
check(result, "KEEP", "P0")

result = engine.decide(make_metric(130, main_queue=17))
check(result, "SWITCH", "P1")

print("[OK] MEDIUM pencere HIGH sayacini sifirladi.")


# TEST 5 - Yan yol önceliği
engine = prepare_engine()

engine.decide(make_metric(100, side_queue=3))

result = engine.decide(make_metric(110, side_queue=4))

check(result, "SWITCH", "P2")

print("[OK] Iki side HIGH pencere P2 secti.")


# TEST 6 - Her iki yol HIGH
engine = prepare_engine()

engine.decide(make_metric(
    100, main_queue=16, side_queue=5
))

result = engine.decide(make_metric(
    110, main_queue=16, side_queue=5
))

# Main score: 16 / 14
# Side score: 5 / 2.5
check(result, "SWITCH", "P2")

print("[OK] Relative density karsilastirmasi.")


# TEST 7 - Hysteresis
engine = new_engine()

for second in range(10, 101, 10):
    result = engine.decide(make_metric(
        second, main_queue=10, active_plan="P1"
    ))

    check(result, "KEEP", "P1")

print("[OK] Hysteresis ile mevcut plan korundu.")


# TEST 8 - Trafiğin rahatlaması
result = engine.decide(make_metric(
    110, main_queue=2,
    side_queue=0.5, active_plan="P1"
))

check(result, "SWITCH", "P0")

print("[OK] Iki yol LOW olunca P0 secildi.")


# TEST 9 - Minimum dwell time
engine = prepare_engine()

engine.decide(make_metric(100, main_queue=15))

result = engine.decide(make_metric(110, main_queue=17))
check(result, "SWITCH", "P1")

# Gateway'in P1'i uyguladığı varsayılır.
for second in range(120, 210, 10):
    result = engine.decide(make_metric(
        second, active_plan="P1"
    ))

    check(result, "KEEP", "P1")

result = engine.decide(make_metric(
    210, active_plan="P1"
))

check(result, "SWITCH", "P0")

print("[OK] Minimum 90 saniye kontrolu.")


# TEST 10 - Bekleyen plan
engine = prepare_engine()

for second in [100, 110]:
    result = engine.decide(make_metric(
        second, side_queue=5, pending_plan="P1"
    ))

    check(result, "KEEP", "P0")

print("[OK] Pending plan varken yeni SWITCH uretilmedi.")


# TEST 11 - Duplicate pencere
engine = prepare_engine()

metric = make_metric(100, main_queue=15)

engine.decide(metric)
assert engine.decide(metric) is None

result = engine.decide(make_metric(110, main_queue=15))
check(result, "SWITCH", "P1")

print("[OK] Duplicate pencere tekrar islenmedi.")


# TEST 12 - Eksik pencere
engine = prepare_engine()

engine.decide(make_metric(100, main_queue=15))

# 110. saniyedeki pencere gelmedi.
result = engine.decide(make_metric(120, main_queue=17))

check(result, "KEEP", "P0")

print("[OK] Eksik pencere ardisikligi bozdu.")


# TEST 13 - Run ve kavşak izolasyonu
engine = prepare_engine()

engine.decide(make_metric(100, main_queue=15))

result = engine.decide(make_metric(
    110, main_queue=15, junction_id="J1"
))
check(result, "KEEP", "P0")

result = engine.decide(make_metric(
    110, main_queue=15, run_id="another-run"
))
check(result, "KEEP", "P0")

result = engine.decide(make_metric(110, main_queue=15))
check(result, "SWITCH", "P1")

print("[OK] Run ve kavsak izolasyonu.")


# TEST 14 - Kavşak bazlı threshold kontrolü
expected_plans = {
    "J1": "P1",
    "J2": "P0",
    "J3": "P1"
}

for junction_id, expected_plan in expected_plans.items():

    engine = new_engine()

    for second in range(10, 100, 10):
        engine.decide(make_metric(
            second, junction_id=junction_id
        ))

    engine.decide(make_metric(
        100, main_queue=10, junction_id=junction_id
    ))

    result = engine.decide(make_metric(
        110, main_queue=10, junction_id=junction_id
    ))

    expected_action = (
        "KEEP" if expected_plan == "P0"
        else "SWITCH"
    )

    check(result, expected_action, expected_plan)

    print(f"[OK] {junction_id}: {expected_action} {expected_plan}")


# TEST 15 - Warmup kontrolü
# Bu testte gerçek experiment settings kullanılır.
engine = DecisionEngine(settings, thresholds)

assert engine.warmup_s == 300
assert engine.min_dwell_s == 90

# Yoğun trafik olsa bile ilk 300 saniye P0 korunur.
for second in range(10, 301, 10):

    result = engine.decide(make_metric(
        second, main_queue=20
    ))

    check(result, "KEEP", "P0")
    assert result["reason"] == "warmup_period"

# Warmup sayaçları sonraki döneme taşınmamalı.
result = engine.decide(make_metric(310, main_queue=20))
check(result, "KEEP", "P0")

# Warmup sonrası ikinci HIGH pencere.
result = engine.decide(make_metric(320, main_queue=20))
check(result, "SWITCH", "P1")

print("[OK] Warmup ve HIGH sayaci kontrolu.")

print("\n[OK] 15/15 karar testi basarili.")
