"""Sends messages to the broker with kafka-python and checks the offsets the
broker gives them.

    python produce_kafka_python.py                   uses 127.0.0.1:9092
    python produce_kafka_python.py 127.0.0.1:9093    another address
"""
import sys
import time

from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic

address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
topic = f"compat-kafka-python-{int(time.time() * 1000)}"  # a new name on every run
failed = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


def send(producer, values):
    """Sends the values to partition 0 and returns the offsets they got."""
    futures = [producer.send(topic, value=value.encode(), partition=0) for value in values]
    producer.flush(timeout=10)
    return [future.get(timeout=10).offset for future in futures]


try:
    admin = KafkaAdminClient(bootstrap_servers=address, client_id="compat-check", request_timeout_ms=10000)
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    admin.close()

    # kafka-python normally asks the broker to spot batches that were sent
    # twice. The broker cannot do that yet, so it is switched off here.
    producer = KafkaProducer(bootstrap_servers=address, client_id="compat-check", enable_idempotence=False)

    check(send(producer, ["a", "b", "c"]) == [0, 1, 2], "the first 3 messages get offsets 0, 1, 2")
    check(send(producer, ["d", "e"]) == [3, 4], "the next 2 get offsets 3, 4")

    producer.close()
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
