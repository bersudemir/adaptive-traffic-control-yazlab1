
import traci


def collect_measurements(junctions, pending_plans=None):
    measurements = []

    if pending_plans is None:
        pending_plans = {}

    for junction in junctions:
        junction_id = junction["junction_id"]
        tls_id = junction["tls_id"]

        active_plan_id = traci.trafficlight.getProgram(tls_id)
        pending_plan_id = pending_plans.get(junction_id)

        for approach in junction["approaches"]:
            approach_id = approach["approach_id"]

            for lane_id in approach["lane_ids"]:
                vehicle_count = traci.lane.getLastStepVehicleNumber(lane_id)
                queue_length = traci.lane.getLastStepHaltingNumber(lane_id)
                waiting_time = traci.lane.getWaitingTime(lane_id)

                if vehicle_count == 0:
                    mean_speed = None
                    queue_length = 0
                    waiting_time = 0.0
                    occupancy = 0.0
                else:
                    mean_speed = round(
                        traci.lane.getLastStepMeanSpeed(lane_id), 3
                    )

                    occupancy = min(
                        traci.lane.getLastStepOccupancy(lane_id) * 100,
                        100.0
                    )

                measurement = {
                    "junction_id": junction_id,
                    "tls_id": tls_id,
                    "approach_id": approach_id,
                    "lane_id": lane_id,
                    "vehicle_count": vehicle_count,
                    "queue_length": queue_length,
                    "waiting_time_s": round(waiting_time, 3),
                    "mean_speed_mps": mean_speed,
                    "occupancy_pct": round(occupancy, 3),
                    "active_plan_id": active_plan_id,
                    "pending_plan_id": pending_plan_id
                }

                measurements.append(measurement)

    return measurements
