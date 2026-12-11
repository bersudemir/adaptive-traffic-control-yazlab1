# Senaryoya gore gecici serit kapanmasini uygular
# ve kapanma suresi bitince eski izinleri geri yukler.

import traci


class LaneClosure:

    def __init__(self, config):
        self.config = config
        self.closed = False
        self.original_disallowed = []

    def update(self, sim_time):

        if self.config is None:
            return

        lane_id = self.config["lane_id"]
        start = self.config["start_s"]
        end = self.config["end_s"]

        # Kapanma zamani geldiginde seridi kapat.
        if start <= sim_time < end and not self.closed:

            self.original_disallowed = list(
                traci.lane.getDisallowed(lane_id)
            )

            disallowed = set(self.original_disallowed)
            disallowed.add("passenger")

            traci.lane.setDisallowed(
                lane_id, sorted(disallowed)
            )

            self.closed = True

            print(f"[AKSAMA] {sim_time} s - Serit kapatildi.")
            print("Serit:", lane_id)

        # Kapanma suresi bitince eski izinleri geri yukle.
        elif sim_time >= end and self.closed:

            traci.lane.setDisallowed(
                lane_id, self.original_disallowed
            )

            self.closed = False

            print(f"[AKSAMA] {sim_time} s - Serit acildi.")