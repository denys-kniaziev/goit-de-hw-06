import argparse
import json

from config import ALERTS_TOPIC, make_consumer


def main():
    parser = argparse.ArgumentParser(description="Read Spark window alerts from Kafka.")
    parser.add_argument("--topic", default=ALERTS_TOPIC)
    parser.add_argument("--group-id", default="hw06_alert_reader_denys_kniaziev")
    args = parser.parse_args()
    consumer = make_consumer(args.topic, args.group_id)
    print(f"Listening: {args.topic}", flush=True)
    try:
        for record in consumer:
            print(
                f"RECEIVED {record.topic} partition={record.partition} offset={record.offset}",
                flush=True,
            )
            print(json.dumps(record.value, indent=2), flush=True)
            consumer.commit()
    except KeyboardInterrupt:
        print("\nReader stopped.", flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
