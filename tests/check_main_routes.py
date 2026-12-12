
# Ana yol koridorunda uc kavsaktan sirayla gecen
# ileri ve ters yon arac rotalarini arar.

import json
from collections import deque

import sumolib

with open("shared/config/junctions.json", encoding="utf-8") as file:
    config = json.load(file)

net = sumolib.net.readNet(config["network_file"])

junctions = config["junctions"]
controlled_turns = []
main_turns = []

main_streets = {
    "Ulus Caddesi",
    "Ali Aygören Bulvarı"
}

# Kavsaklarin kontrollu ana yol gecislerini belirle.
for junction in junctions:
    tls = net.getTLS(junction["tls_id"])

    main_lanes = {
        lane_id
        for approach in junction["approaches"]
        if approach["road_type"] == "main"
        for lane_id in approach["lane_ids"]
    }

    all_turns = set()
    corridor_turns = set()

    for connection in tls.getConnections():
        from_lane = connection[0]
        to_lane = connection[1]

        if not (
            from_lane.allows("passenger")
            and to_lane.allows("passenger")
        ):
            continue

        turn = (
            from_lane.getEdge().getID(),
            to_lane.getEdge().getID()
        )

        all_turns.add(turn)

        if (
            from_lane.getID() in main_lanes
            and to_lane.getEdge().getName() in main_streets
        ):
            corridor_turns.add(turn)

    controlled_turns.append(all_turns)
    main_turns.append(corridor_turns)


# BFS ile ana yol uzerinde uygun rota ara.
def find_route(order, approach_id):

    start_junction = junctions[order[0]]

    start_edges = {
        net.getLane(lane_id).getEdge().getID()
        for approach in start_junction["approaches"]
        if approach["approach_id"] == approach_id
        for lane_id in approach["lane_ids"]
    }

    queue = deque()
    visited = set()

    for edge_id in sorted(start_edges):
        queue.append((edge_id, 0, [edge_id]))
        visited.add((edge_id, 0))

    while queue:
        edge_id, progress, route = queue.popleft()
        edge = net.getEdge(edge_id)

        for next_edge, connections in edge.getOutgoing().items():

            # Ana yol disina cikma.
            if next_edge.getName() not in main_streets:
                continue

            allowed = any(
                conn.getFromLane().allows("passenger")
                and conn.getToLane().allows("passenger")
                for conn in connections
            )

            if not allowed:
                continue

            next_id = next_edge.getID()
            turn = (edge_id, next_id)
            next_progress = progress

            if turn in main_turns[order[progress]]:
                next_progress += 1

            elif any(
                turn in turns
                for turns in controlled_turns
            ):
                continue

            new_route = route + [next_id]

            if next_progress == len(order):
                return new_route

            state = (next_id, next_progress)

            if state not in visited:
                visited.add(state)

                queue.append((
                    next_id,
                    next_progress,
                    new_route
                ))

    return None


print("B2.1 - ANA YOL ROTA TESTI")
print("=" * 60)

directions = [
    ("J1 -> J2 -> J3", (0, 1, 2), "main_west"),
    ("J3 -> J2 -> J1", (2, 1, 0), "main_east")
]

for name, order, approach_id in directions:

    route = find_route(order, approach_id)

    print("\nYon:", name)

    if route:
        distance = sum(
            net.getEdge(edge_id).getLength()
            for edge_id in route
        )

        print("[OK] Ana yol rotasi bulundu.")
        print("Yol sayisi:", len(route))
        print("Mesafe:", round(distance, 2), "m")
        print("Rota:", " ".join(route))

    else:
        print("[HATA] Ana yol rotasi bulunamadi.")

print("=" * 60)
