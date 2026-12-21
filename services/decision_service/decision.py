
import json

from .density import evaluate_density


class DecisionEngine:

    def __init__(self, settings, thresholds):
        self.thresholds = thresholds

        self.required_windows = settings[
            "control"
        ]["consecutive_high_windows"]

        # Deney ve kontrol parametreleri config'den okunur.
        with open(
            "shared/config/experiment_settings.json",
            encoding="utf-8"
        ) as file:
            experiment_settings = json.load(file)

        self.min_dwell_s = experiment_settings["minimum_plan_dwell_s"]
        self.warmup_s = experiment_settings["warmup_s"]

        # Her run ve kavşağın durumu ayrı tutulur.
        self.states = {}

    def decide(self, metric):

        if not metric["complete"]:
            raise ValueError("Eksik pencere ile karar verilemez.")

        junction_id = metric["junction_id"]
        window_id = metric["window_id"]
        sim_time = metric["sim_time_s"]

        active_plan = metric["active_plan_id"]
        pending_plan = metric["pending_plan_id"]

        density = evaluate_density(metric, self.thresholds)

        # Farklı simülasyonların sayaçları karışmasın.
        state_key = (metric["run_id"], junction_id)

        if state_key not in self.states:
            self.states[state_key] = {
                "last_window": -1,
                "main_high_count": 0,
                "side_high_count": 0,
                "active_plan": active_plan,
                "last_plan_change_s": (
                    0 if window_id == 0 else sim_time
                )
            }

        state = self.states[state_key]

        # Duplicate veya eski pencere tekrar işlenmez.
        if window_id <= state["last_window"]:
            return None

        # Eksik pencere varsa ardışıklık bozulur.
        if window_id != state["last_window"] + 1:
            state["main_high_count"] = 0
            state["side_high_count"] = 0

        state["last_window"] = window_id

        # Planın gerçekten uygulandığı metrikten anlaşılır.
        if active_plan != state["active_plan"]:
            state["active_plan"] = active_plan
            state["last_plan_change_s"] = sim_time

            state["main_high_count"] = 0
            state["side_high_count"] = 0

        def make_decision(target_plan, reason):
            return {
                "action": (
                    "KEEP"
                    if target_plan == active_plan
                    else "SWITCH"
                ),
                "current_plan_id": active_plan,
                "target_plan_id": target_plan,
                "density_level": density["density_level"],
                "reason": reason
            }

        # Fixed mode her zaman P0 planını korur.
        if metric["control_mode"] == "fixed":

            if active_plan != "P0":
                raise ValueError("Fixed mode P0 kullanmalidir.")

            return make_decision("P0", "fixed_mode")

        # Warmup boyunca adaptive mode da P0 kullanır.
        # Warmup verileri HIGH sayaçlarına dahil edilmez.
        if sim_time <= self.warmup_s:

            if active_plan != "P0" or pending_plan is not None:
                raise ValueError("Warmup sirasinda P0 korunmalidir.")

            state["main_high_count"] = 0
            state["side_high_count"] = 0

            return make_decision("P0", "warmup_period")

        # Ana yol consecutive HIGH kontrolü
        if density["main_density"] == "high":
            state["main_high_count"] += 1
        else:
            state["main_high_count"] = 0

        # Yan yol consecutive HIGH kontrolü
        if density["side_density"] == "high":
            state["side_high_count"] += 1
        else:
            state["side_high_count"] = 0

        # Önceki plan uygulanmadıysa yeni plan isteme.
        if pending_plan is not None:
            return make_decision(
                active_plan, "pending_plan_exists"
            )

        # Minimum dwell time kontrolü
        elapsed = sim_time - state["last_plan_change_s"]

        if elapsed < self.min_dwell_s:
            return make_decision(
                active_plan, "minimum_dwell_time"
            )

        # Yeterli sayıda ardışık HIGH pencere oluştu mu?
        main_ready = (
            state["main_high_count"] >= self.required_windows
        )

        side_ready = (
            state["side_high_count"] >= self.required_windows
        )

        # Her iki yol HIGH ise relative density karşılaştırılır.
        if main_ready and side_ready:

            limits = self.thresholds["junctions"][junction_id]

            main_score = (
                density["main_avg_queue"]
                / limits["main"]["high"]
            )

            side_score = (
                density["side_avg_queue"]
                / limits["side"]["high"]
            )

            if main_score > side_score:
                return make_decision(
                    "P1", "main_relative_density_higher"
                )

            if side_score > main_score:
                return make_decision(
                    "P2", "side_relative_density_higher"
                )

            # Eşitlik varsa gereksiz plan değişikliği yapma.
            return make_decision(
                active_plan, "equal_relative_density"
            )

        # Ana yol yüksek yoğunlukta
        if main_ready:
            return make_decision(
                "P1", "consecutive_main_high"
            )

        # Yan yol yüksek yoğunlukta
        if side_ready:
            return make_decision(
                "P2", "consecutive_side_high"
            )

        # Hysteresis: İki yol da LOW ise P0'a dön.
        if (
            density["main_density"] == "low"
            and density["side_density"] == "low"
        ):
            return make_decision(
                "P0", "traffic_recovered"
            )

        # Diğer durumlarda mevcut plan korunur.
        return make_decision(
            active_plan, "keep_current_plan"
        )
