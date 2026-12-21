import argparse
import json

from .gateway import load_json, run_gateway
from .kafka_consumer import CommandConsumer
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
        choices=experiments["control_modes"],
        default="fixed"
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=experiments["seeds"][0]
    )

    parser.add_argument(
        "--duration",
        type=int
    )

    parser.add_argument(
        "--kafka-environment",
        choices=list(settings["kafka"]["bootstrap_servers"]),
        default="windows"
    )

    parser.add_argument(
        "--open-loop",
        action="store_true"
    )

    # Istege bagli grafik arayuz destegi.
    parser.add_argument(
        "--gui",
        action="store_true",
        help="SUMO grafik arayuzu ile calistir."
    )

    args = parser.parse_args()

    if args.open_loop and args.control_mode == "adaptive":
        parser.error("Adaptive mode open-loop calisamaz.")

    return args


def main():

    settings = load_json("shared/config/settings.json")

    args = parse_args(settings)

    producer = TrafficProducer(
        settings,
        args.kafka_environment
    )

    consumer = None

    try:

        # Ham veri yayinlanmadan once consumer hazirlanir.
        if not args.open_loop:

            consumer = CommandConsumer(
                settings,
                args.kafka_environment
            )

            consumer.start()

        print(
            f"SUMO GATEWAY | {args.scenario} | "
            f"{args.control_mode} | Seed: {args.seed}"
        )

        result = run_gateway(
            scenario_id=args.scenario,
            control_mode=args.control_mode,
            seed=args.seed,
            publish_message=producer.publish,
            duration=args.duration,
            command_consumer=consumer,
            flush_messages=producer.flush,
            gui=args.gui
        )

        producer.flush()

        expected = sum(
            result[field]
            for field in (
                "measurement_count",
                "window_end_count",
                "event_count"
            )
        )

        if producer.delivered_count != expected:
            raise RuntimeError(
                "Kafka teslim sayisi uyumsuz."
            )

        print("\nGATEWAY SONUCU")
        print(json.dumps(result, indent=4))

        print(
            "Kafka teslim edilen:",
            producer.delivered_count
        )

        if result["valid_run"] is False:
            raise SystemExit(1)

    finally:

        if consumer is not None:
            consumer.close()


if __name__ == "__main__":
    main()
