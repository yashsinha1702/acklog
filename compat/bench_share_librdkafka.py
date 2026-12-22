"""Measures how fast a share consumer gets through a topic, next to an
ordinary consumer that reads the same messages. The client is librdkafka,
through the confluent-kafka package.

A share consumer takes at most 500 messages with one request (the client's
`max.poll.records`). The broker sends record batches whole, as they arrived,
and says which of the messages in them are for this consumer. So what a
request costs depends on how big the batches are: from a batch of 100
messages nothing is sent in vain, from a batch of thousands most of it is.
The script measures both, and with a third run how it goes when the consumer
takes only 50 messages at a time.

The big batches are as big as the client makes them: up to 10,000 messages
or a megabyte, whichever comes first. With messages of 100 bytes that is
about 9,000 messages.

    python bench_share_librdkafka.py                    uses 127.0.0.1:9092
    python bench_share_librdkafka.py 127.0.0.1:9093     another address
"""
import logging
import sys
import time

from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, ShareConsumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
run = int(time.time() * 1000)  # new names on every run
value = b"x" * 100  # every message is 100 bytes
total = 200_000
failed = False

# librdkafka logs that its share consumer is a preview, and that it cannot
# hand in acknowledgements when it closes. Neither is news here.
quiet = logging.getLogger("share consumer")
quiet.addHandler(logging.NullHandler())
quiet.propagate = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


def fill(topic, batch):
    """Sends the messages in record batches of at most `batch` messages."""
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)], request_timeout=10)[topic].result(timeout=10)
    producer = Producer({"bootstrap.servers": address, "linger.ms": 100, "batch.num.messages": batch})
    for _ in range(total):
        while True:
            try:
                producer.produce(topic, value=value, partition=0)
                break
            except BufferError:
                producer.poll(0.01)  # the client's queue is full, let it send some
    producer.flush()


def read_plainly(topic):
    """An ordinary consumer reads the topic. Returns the messages a second."""
    consumer = Consumer({"bootstrap.servers": address, "group.id": "not-used", "enable.auto.commit": False})
    consumer.assign([TopicPartition(topic, 0, OFFSET_BEGINNING)])
    count, started, first = 0, time.perf_counter(), None
    while count < total and time.perf_counter() - started < 120:
        messages = [m for m in consumer.consume(500, timeout=1.0) if not m.error()]
        if messages and first is None:
            first = time.perf_counter()
        count += len(messages)
    seconds = time.perf_counter() - first
    consumer.close()
    return count / seconds


def read_as_a_queue(topic, at_a_time):
    """A share consumer reads the topic. Returns the messages a second, and
    whether it was handed every message exactly once."""
    consumer = ShareConsumer({"bootstrap.servers": address, "group.id": f"{topic}-{at_a_time}",
                              "max.poll.records": at_a_time, "logger": quiet})
    consumer.subscribe([topic])
    offsets, count, started, first = set(), 0, time.perf_counter(), None
    while count < total and time.perf_counter() - started < 300:
        messages = [m for m in consumer.poll(1.0) or [] if not m.error()]
        if messages and first is None:
            first = time.perf_counter()
        count += len(messages)
        offsets.update(m.offset() for m in messages)
    seconds = time.perf_counter() - first
    consumer.poll(1.0)  # acknowledges the last messages
    consumer.close()
    return count / seconds, count == total and len(offsets) == total


try:
    admin = AdminClient({"bootstrap.servers": address})
    admin.list_topics(timeout=5)  # raises an error right away if no broker answers

    print(f"{total:,} messages of {len(value)} bytes, read by one consumer. Messages a second:")
    for batch, at_a_time in ((100, 500), (10_000, 500), (10_000, 50)):
        topic = f"bench-share-{batch}-{at_a_time}-{run}"
        fill(topic, batch)
        plain = read_plainly(topic)
        shared, each_once = read_as_a_queue(topic, at_a_time)
        print(f"       batches of up to {batch:>6,}, {at_a_time:>3} messages at a time: "
              f"share consumer {shared:>9,.0f}   ordinary consumer {plain:>9,.0f}")
        check(each_once, f"the share consumer was handed each of the {total:,} messages once")
except Exception as error:
    print("FAILED", repr(error))
    failed = True

sys.exit(1 if failed else 0)
