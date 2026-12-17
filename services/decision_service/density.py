
# Yol gruplarinin kuyruk yogunluklarini hesaplar.


def classify_density(avg_queue, thresholds):

    if avg_queue >= thresholds["high"]:
        return "high"

    if avg_queue >= thresholds["low"]:
        return "medium"

    return "low"


def evaluate_density(metric, thresholds):

    junction_id = metric["junction_id"]

    junction_thresholds = thresholds["junctions"][junction_id]

    # Ana ve yan yol yaklasimlari ayri toplanir.
    queues = {
        "main": 0.0,
        "side": 0.0
    }

    expected_approaches = {
        "main_east",
        "main_west",
        "side_north",
        "side_south"
    }

    received_approaches = [
        approach["approach_id"]
        for approach in metric["approaches"]
    ]

    # Eksik veya tekrarlanan yaklasimlar kabul edilmez.
    if (
        len(received_approaches) != 4
        or set(received_approaches) != expected_approaches
    ):
        raise ValueError("Gecersiz yaklasim metrikleri.")

    for approach in metric["approaches"]:

        approach_id = approach["approach_id"]

        road_type = (
            "main" if approach_id.startswith("main_")
            else "side"
        )

        queues[road_type] += approach["avg_queue_length"]

    # Her yol grubu kendi esikleriyle degerlendirilir.
    main_density = classify_density(
        queues["main"],
        junction_thresholds["main"]
    )

    side_density = classify_density(
        queues["side"],
        junction_thresholds["side"]
    )

    # Kavsagin genel yogunlugu en yuksek seviyedir.
    levels = ["low", "medium", "high"]

    junction_density = max(
        main_density,
        side_density,
        key=levels.index
    )

    return {
        "main_avg_queue": queues["main"],
        "side_avg_queue": queues["side"],
        "main_density": main_density,
        "side_density": side_density,
        "density_level": junction_density
    }
