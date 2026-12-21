"""Sends messages to the broker with librdkafka, the C client that many other
Kafka libraries are built on (used here through the confluent-kafka package),
and reads them back.

    python roundtrip_librdkafka.py                   uses 127.0.0.1:9092
    python roundtrip_librdkafka.py 127.0.0.1:9093    another address
"""
import sys
import time

from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
topic = f"compat-librdkafka-{int(time.time() * 1000)}"  # a new name on every run
values = ["a", "b", "c", "d", "e"]
failed = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


try:
    admin = AdminClient({"bootstrap.servers": address, "client.id": "compat-check"})
    admin.list_topics(timeout=5)  # raises an error right away if no broker answers
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)], request_timeout=10)[topic].result(timeout=10)

    # Each message reports back the offset it got, or an error.
    reports = []
    producer = Producer({"bootstrap.servers": address, "client.id": "compat-check", "message.timeout.ms": 10000})
    for value in values:
        producer.produce(topic, value=value.encode(), partition=0,
                         on_delivery=lambda error, message: reports.append(str(error) if error else message.offset()))
    producer.flush(15)
    check(reports == [0, 1, 2, 3, 4], "5 messages sent, with offsets 0 to 4")

    # Read the partition directly, from its first message. librdkafka wants a
    # group name even though no group is used here. (For consumers in a group,
    # where the broker shares the partitions out between them, see
    # groups_librdkafka.py.)
    consumer = Consumer({"bootstrap.servers": address, "client.id": "compat-check",
                         "group.id": "not-used", "enable.auto.commit": False})
    low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
    check((low, high) == (0, 5), "the partition starts at offset 0 and ends at offset 5")
    consumer.assign([TopicPartition(topic, 0, OFFSET_BEGINNING)])

    received = []
    deadline = time.time() + 10
    while len(received) < len(values) and time.time() < deadline:
        message = consumer.poll(1.0)
        if message is not None and not message.error():
            received.append(message)
    check([message.offset() for message in received] == [0, 1, 2, 3, 4], "5 messages read back, in order")
    check([message.value().decode() for message in received] == values, "they are the messages that were sent")
    consumer.close()
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
