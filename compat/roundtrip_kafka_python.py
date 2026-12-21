"""Sends messages to the broker with kafka-python and reads them back.

    python roundtrip_kafka_python.py                   uses 127.0.0.1:9092
    python roundtrip_kafka_python.py 127.0.0.1:9093    another address
"""
import sys
import time

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import NewTopic

address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
topic = f"compat-kafka-python-{int(time.time() * 1000)}"  # a new name on every run
values = ["a", "b", "c", "d", "e"]
failed = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


try:
    admin = KafkaAdminClient(bootstrap_servers=address, client_id="compat-check", request_timeout_ms=10000)
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    admin.close()

    # kafka-python numbers its batches unless it is told not to, so that the
    # broker can spot a batch that is sent twice. See retry_kafka_python.py
    # for a check of that.
    producer = KafkaProducer(bootstrap_servers=address, client_id="compat-check")
    futures = [producer.send(topic, value=value.encode(), partition=0) for value in values]
    producer.flush(timeout=10)
    check([future.get(timeout=10).offset for future in futures] == [0, 1, 2, 3, 4], "5 messages sent, with offsets 0 to 4")
    producer.close()

    # Read the partition directly, from its first message. (For consumers in
    # a group, where the broker shares the partitions out between them, see
    # groups_kafka_python.py.)
    partition = TopicPartition(topic, 0)
    consumer = KafkaConsumer(bootstrap_servers=address, client_id="compat-check", group_id=None)
    consumer.assign([partition])
    check(consumer.beginning_offsets([partition])[partition] == 0, "the partition starts at offset 0")
    check(consumer.end_offsets([partition])[partition] == 5, "the partition ends at offset 5")
    consumer.seek_to_beginning(partition)

    received = []
    deadline = time.time() + 10
    while len(received) < len(values) and time.time() < deadline:
        for records in consumer.poll(timeout_ms=500).values():
            received.extend(records)
    check([record.offset for record in received] == [0, 1, 2, 3, 4], "5 messages read back, in order")
    check([record.value.decode() for record in received] == values, "they are the messages that were sent")

    start = time.time()
    nothing = consumer.poll(timeout_ms=1000)
    check(not nothing and time.time() - start >= 0.9, "with nothing new to read, the consumer waits and is not flooded with empty answers")
    consumer.close()
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
