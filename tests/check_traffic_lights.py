# SUMO yol agindaki trafik isigi kontrolorlerini,
# cadde isimlerini ve faz sayilarini listeler.
import sumolib

net = sumolib.net.readNet(
    "simulation/network/denizli_ulus.net.xml",
    withPrograms=True
)

lights = net.getTrafficLights()

print("DENIZLI ULUS - TRAFIK ISIKLARI")
print("=" * 60)
print("Toplam kontrolor:", len(lights))

for tls in lights:
    streets = set()
    nodes = set()

    for edge in tls.getEdges():
        nodes.add(edge.getToNode())

    for node in nodes:
        for edge in node.getIncoming() + node.getOutgoing():
            if edge.getName():
                streets.add(edge.getName())

    print("\nTLS ID:", tls.getID())
    print("Caddeler:", ", ".join(sorted(streets)))

    for program in tls.getPrograms().values():
        print("Faz sayisi:", len(program.getPhases()))

    print("-" * 60)
