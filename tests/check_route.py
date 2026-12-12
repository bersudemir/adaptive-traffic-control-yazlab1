
# Uc kavsaktan sirayla gecen ortak arac rotasini bulur.
# Kavsak ayarlarindaki giris seritlerini de dogrular.

import json
import sumolib
from collections import deque

with open("shared/config/junctions.json", encoding="utf-8") as file:
    config = json.load(file)

net = sumolib.net.readNet(config["network_file"])
junctions = config["junctions"]

controlled_turns = []
incoming_edges = []

# Her kavsagin seritlerini ve kontrollu gecislerini belirle.
for junction in junctions:
    tls = net.getTLS(junction["tls_id"])

    turns = set()
    actual_lanes = set()

    for connection in tls.getConnections():
        from_lane = connection[0]
        to_lane = connection[1]

        if from_lane.allows("passenger"):
            actual_lanes.add(from_lane.getID())

            if to_lane.allows("passenger"):
                turns.add((
                    from_lane.getEdge().getID(),
                    to_lane.getEdge().getID()
                ))

    configured_lanes = [
        lane_id
        for approach in junction["approaches"]
        for lane_id in approach["lane_ids"]
    ]

    assert len(configured_lanes) == len(set(configured_lanes)), \
        "Tekrarlanan serit kimligi bulundu."

    assert set(configured_lanes) == actual_lanes, \
        f"{junction['junction_id']} seritleri uyusmuyor."

    controlled_turns.append(turns)

    incoming_edges.append({
        from_edge for from_edge, to_edge in turns
    })

    print(
        f"[OK] {junction['junction_id']} - "
        f"{len(actual_lanes)} giris seridi dogrulandi."
    )


# Kavsaklardan belirtilen sirada gecen rotayi ara.
def find_route(order):
    queue = deque()
    visited = set()

    for edge_id in sorted(incoming_edges[order[0]]):
        queue.append((edge_id, 0, [edge_id]))
        visited.add((edge_id, 0))

    while queue:
        edge_id, progress, route = queue.popleft()

        edge = net.getEdge(edge_id)

        for next_edge, connections in edge.getOutgoing().items():

            # Otomobil gecisine uygun baglantilari kullan.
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

            if turn in controlled_turns[order[progress]]:
                next_progress += 1

            elif any(
                turn in controlled_turns[index]
                for index in order
            ):
                continue

            new_route = route + [next_id]

            if next_progress == len(order):
                return new_route

            state = (next_id, next_progress)

            if state not in visited:
                visited.add(state)
                queue.append((next_id, next_progress, new_route))

    return None


print("\nORTAK ARAC ROTASI TESTI")
print("=" * 60)

# Her iki yone ait rotayi kontrol et.
for order in [(0, 1, 2), (2, 1, 0)]:
    name = " -> ".join(
        junctions[index]["junction_id"]
        for index in order
    )

    route = find_route(order)

    print("\nYon:", name)

    if route:
        print("[OK] Ortak rota bulundu.")
        print("Yol sayisi:", len(route))
        print("Rota:", " ".join(route))
    else:
        print("[HATA] Ortak rota bulunamadi.")

print("=" * 60)
