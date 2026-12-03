import os

from kafka import KafkaConsumer, KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
SENSORS_TOPIC = "building_sensors_denys_kniaziev_hw06"
ALERTS_TOPIC = "alerts_denys_kniaziev_hw06"


def make_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
        key_serializer=DefaultSerializer(),
        value_serializer=JsonSerializer(),
        acks="all",
        enable_idempotence=True,
        max_block_ms=10000,
    )


def make_consumer(topic, group_id):
    return KafkaConsumer(
        topic,
        bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
        group_id=group_id,
        auto_offset_reset="earliest",
        value_deserializer=JsonSerializer(),
        enable_auto_commit=False,
        max_poll_records=1,
    )
