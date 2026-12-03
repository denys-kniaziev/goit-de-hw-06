import argparse
import random
import time
import uuid
from datetime import datetime, timezone

from config import SENSORS_TOPIC, make_producer


PROFILES = {
    "normal": ((25, 45), (15, 85)),
    "hot-dry": ((41, 45), (15, 19)),
    "cold-wet": ((25, 29), (81, 85)),
}


def make_reading(sensor_id, rng, profile="normal"):
    temperature_range, humidity_range = PROFILES[profile]
    return {
        "id": sensor_id,
        "temperature": round(rng.uniform(*temperature_range), 2),
        "humidity": round(rng.uniform(*humidity_range), 2),
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    }


def main():
    parser = argparse.ArgumentParser(description="Publish readings from one sensor.")
    parser.add_argument("--id", default=uuid.uuid4().hex[:8])
    parser.add_argument("--topic", default=SENSORS_TOPIC)
    parser.add_argument("--profile", choices=PROFILES, default="normal")
    parser.add_argument("--interval", type=float, default=2)
    parser.add_argument("--count", type=int, default=0, help="0 means continuous.")
    parser.add_argument("--seed", type=int)
    args = parser.parse_args()
    if args.interval < 0 or args.count < 0:
        parser.error("interval and count must not be negative")
    producer = make_producer()
    rng = random.Random(args.seed)
    sent = 0
    print(f"Sensor {args.id} -> {args.topic} | profile={args.profile}", flush=True)
    try:
        while args.count == 0 or sent < args.count:
            value = make_reading(args.id, rng, args.profile)
            metadata = producer.send(args.topic, key=args.id, value=value).get(timeout=10)
            print(
                f"{value['timestamp']} id={args.id} "
                f"T={value['temperature']:.2f}C H={value['humidity']:.2f}% "
                f"SENT partition={metadata.partition} offset={metadata.offset}",
                flush=True,
            )
            sent += 1
            if args.count == 0 or sent < args.count:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nSensor stopped.", flush=True)
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
