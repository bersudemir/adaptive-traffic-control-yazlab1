
import traci
import xml.etree.ElementTree as ET

class TrafficPerformance:

    def __init__(self, warmup_s):
        self.warmup_s = warmup_s

        self.sample_count = 0
        self.total_queue = 0
        self.max_queue = 0

        self.departed_count = 0
        self.arrived_count = 0

        self.evaluation_arrived_count = 0
        self.teleport_count = 0

    def update(self, sim_time, measurements):

        # Tüm run boyunca araç giriş ve çıkış sayıları.
        departed = traci.simulation.getDepartedNumber()
        arrived = traci.simulation.getArrivedNumber()

        self.departed_count += departed
        self.arrived_count += arrived

        self.teleport_count += (
            traci.simulation.getStartingTeleportNumber()
        )

        # Warmup dönemindeki kuyruklar
        # performans ortalamasına katılmaz.
        if sim_time <= self.warmup_s:
            return

        self.evaluation_arrived_count += arrived

        # 19 şeritte o anda duran araçların toplamı.
        queue = sum(
            measurement["queue_length"]
            for measurement in measurements
        )

        self.total_queue += queue
        self.sample_count += 1

        self.max_queue = max(self.max_queue, queue)

    def get_results(self):

        avg_queue = (
            self.total_queue / self.sample_count
            if self.sample_count else None
        )

        return {
            "warmup_s": self.warmup_s,
            "evaluation_seconds": self.sample_count,

            "avg_queue_length": (
                round(avg_queue, 3)
                if avg_queue is not None else None
            ),

            "max_queue_length": self.max_queue,

            "departed_vehicles": self.departed_count,
            "arrived_vehicles": self.arrived_count,

            "throughput": self.evaluation_arrived_count,

            "active_vehicles_at_end": (
                traci.vehicle.getIDCount()
            ),

            "pending_vehicles_at_end": len(
                traci.simulation.getPendingVehicles()
            ),

            "teleport_count": self.teleport_count
        }


def read_tripinfo(path, warmup_s):

    root = ET.parse(path).getroot()

    completed_trips = []
    unfinished_count = 0
    removed_count = 0

    for trip in root.findall("tripinfo"):

        arrival = float(trip.attrib["arrival"])

        # Tamamlanmamış yolculuklar ortalamaya katılmaz.
        if arrival < 0:
            unfinished_count += 1
            continue

        if trip.attrib.get("vaporized", "") not in ("", "false"):
            removed_count += 1
            continue

        # Isınmadan sonra başlayan ve tamamlanan yolculuklar.
        if float(trip.attrib["depart"]) < warmup_s:
            continue

        completed_trips.append(trip.attrib)

    count = len(completed_trips)

    def total(field):
        return sum(
            float(trip[field])
            for trip in completed_trips
        )

    duration = total("duration")
    distance = total("routeLength")
    waiting = total("waitingTime")
    stops = total("waitingCount")

    return {
        "evaluated_trips": count,

        "avg_travel_time_s": (
            round(duration / count, 3) if count else None
        ),

        "avg_waiting_time_s": (
            round(waiting / count, 3) if count else None
        ),

        "mean_speed_mps": (
            round(distance / duration, 3)
            if duration else None
        ),

        "total_stop_count": int(stops),

        "avg_stop_count": (
            round(stops / count, 3) if count else None
        ),

        "unfinished_trip_count": unfinished_count,
        "removed_trip_count": removed_count
    }
