from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config import ALERTS_TOPIC, BOOTSTRAP_SERVERS, SENSORS_TOPIC


def main():
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS.split(","))
    try:
        for topic in (SENSORS_TOPIC, ALERTS_TOPIC):
            try:
                admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
        for topic in sorted(admin.list_topics()):
            if topic in (SENSORS_TOPIC, ALERTS_TOPIC):
                print(topic)
    finally:
        admin.close()


if __name__ == "__main__":
    main()
