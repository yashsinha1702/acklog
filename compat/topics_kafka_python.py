"""Creates a topic on the broker with kafka-python, a Kafka client written in
pure Python, and reads it back.

    python topics_kafka_python.py                   uses 127.0.0.1:9092
    python topics_kafka_python.py 127.0.0.1:9093    another address
"""
import sys
import time

from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
topic = f"compat-kafka-python-{int(time.time() * 1000)}"  # a new name on every run
failed = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


try:
    client = KafkaAdminClient(bootstrap_servers=address, client_id="compat-check", request_timeout_ms=10000)
    new_topic = NewTopic(topic, num_partitions=3, replication_factor=1)

    client.create_topics([new_topic])  # raises an error if the broker refuses
    check(True, f"created {topic} with 3 partitions")

    try:
        client.create_topics([new_topic])
        check(False, "creating it again says it already exists")
    except TopicAlreadyExistsError:
        check(True, "creating it again says it already exists")

    check(topic in client.list_topics(), "the topic is in the list of topics")

    partitions = client.describe_topics([topic])[0]["partitions"]
    check(len(partitions) == 3, "it has 3 partitions")
    check(all(p["leader_id"] >= 0 for p in partitions), "every partition has a leader")

    client.close()
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
