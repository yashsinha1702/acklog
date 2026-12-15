"""Creates a topic on the broker with librdkafka, the C client that many other
Kafka libraries are built on (used here through the confluent-kafka package),
and reads it back.

    python topics_librdkafka.py                   uses 127.0.0.1:9092
    python topics_librdkafka.py 127.0.0.1:9093    another address
"""
import sys
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
topic = f"compat-librdkafka-{int(time.time() * 1000)}"  # a new name on every run
failed = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


def create(client, name):
    """Returns None if the topic was created, otherwise Kafka's error code."""
    new_topic = NewTopic(name, num_partitions=3, replication_factor=1)
    future = client.create_topics([new_topic], request_timeout=10)[name]
    try:
        future.result(timeout=10)
        return None
    except KafkaException as error:
        return error.args[0].code()


try:
    client = AdminClient({"bootstrap.servers": address, "client.id": "compat-check"})
    client.list_topics(timeout=5)  # raises an error right away if no broker answers

    check(create(client, topic) is None, f"created {topic} with 3 partitions")
    check(create(client, topic) == KafkaError.TOPIC_ALREADY_EXISTS, "creating it again says it already exists")

    metadata = client.list_topics(timeout=10)
    check(topic in metadata.topics, "the topic is in the list of topics")

    partitions = metadata.topics[topic].partitions
    check(len(partitions) == 3, "it has 3 partitions")
    check(all(p.leader >= 0 for p in partitions.values()), "every partition has a leader")
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
