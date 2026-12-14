import argparse
import json

from .gateway import run_gateway, load_json
from .kafka_producer import TrafficProducer


def parse_args(settings):

    experiments = settings["experiments"]
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--scenario",
        choices=experiments["scenarios"],
        default=experiments["scenarios"][0]
    )

    parser.add_argument(
        "--control-mode",
        choices=["fixed"],
        default="fixed"
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=experiments["seeds"][0]
    )

    parser.add_argument("--duration", type=int)

    parser.add_argument(
        "--kafka-environment",
        choices=list(
            settings["kafka"]["bootstrap_servers"]
        ),
        default="windows"
    )

    return parser.parse_args()


def main():

    settings = load_json("shared/config/settings.json")
    args = parse_args(settings)

    producer = TrafficProducer(
        settings,
        args.kafka_environment
    )

    result = run_gateway(
        scenario_id=args.scenario,
        control_mode=args.control_mode,
        seed=args.seed,
        publish_message=producer.publish,
        duration=args.duration
    )

    producer.flush()

    expected = (
        result["measurement_count"]
        + result["window_end_count"]
    )

    if producer.delivered_count != expected:
        raise RuntimeError(
            "Kafka teslim sayisi uyumsuz."
        )

    print("\nGATEWAY SONUCU")
    print(json.dumps(result, indent=4))
    print("Kafka teslim edilen:", producer.delivered_count)


if __name__ == "__main__":
    main()
