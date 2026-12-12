# Secilen uc kavsak arasindaki arac yolu
# baglantilarini ve rota mesafelerini kontrol eder.
import sumolib

net = sumolib.net.readNet(
    "simulation/network/denizli_ulus.net.xml"
)

junctions = {
    "J1": "GS_cluster_1319508693_1319508738_5894428045_6161807123",
    "J2": "GS_cluster_1319509163_3715687424",
    "J3": "GS_cluster_1319867504_3715687533",
}

lights = {
    tls.getID(): tls
    for tls in net.getTrafficLights()
}


def check_route(first, second):
    start = lights[junctions[first]]
    end = lights[junctions[second]]

    start_nodes = {
        edge.getToNode()
        for edge in start.getEdges()
    }

    start_edges = [
        edge
        for node in start_nodes
        for edge in node.getOutgoing()
        if edge.allows("passenger")
    ]

    end_edges = [
        edge
        for edge in end.getEdges()
        if edge.allows("passenger")
    ]

    best_distance = float("inf")

    for a in start_edges:
        for b in end_edges:
            path, distance = net.getShortestPath(
                a, b, vClass="passenger"
            )

            if path and distance < best_distance:
                best_distance = distance

    if best_distance == float("inf"):
        print(f"{first} -> {second}: ROTA YOK")
    else:
        print(f"{first} -> {second}: {best_distance:.0f} metre")


print("DENIZLI - KAVSAK BAGLANTI TESTI")
print("=" * 50)

check_route("J1", "J2")
check_route("J2", "J1")
check_route("J2", "J3")
check_route("J3", "J2")
check_route("J1", "J3")
check_route("J3", "J1")
