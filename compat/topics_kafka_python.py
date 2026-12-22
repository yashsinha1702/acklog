"""Creates a topic on the broker with kafka-python, a Kafka client written in
pure Python, and reads it back, with its ID.

    python topics_kafka_python.py                   uses 127.0.0.1:9092
    python topics_kafka_python.py 127.0.0.1:9093    another address
"""
import base64
import sys
import time
import uuid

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


def topic_id(client, name):
    """Returns the topic's ID as text, the way Kafka prints it. kafka-python
    gives it in the other common form, like 790c341b-2caf-4ddd-b305-94b058486811."""
    given = client.describe_topics([name])[0]["topic_id"]
    if given is None:
        return None
    return base64.urlsafe_b64encode(uuid.UUID(str(given)).bytes).decode().rstrip("=")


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

    # The broker keeps this ID in the file "id" in the topic's folder.
    first = topic_id(client, topic)
    check(first is not None and first != "A" * 22, f"the topic has an ID: {first}")
    check(topic_id(client, topic) == first, "asking again gives the same ID")

    client.close()
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
