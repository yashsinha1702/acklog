"""Runs consumers in a group with librdkafka (through the confluent-kafka
package) and checks that the broker shares the partitions out between them.

    python groups_librdkafka.py                   uses 127.0.0.1:9092
    python groups_librdkafka.py 127.0.0.1:9093    another address
"""
import sys
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
topic = f"compat-groups-librdkafka-{int(time.time() * 1000)}"  # a new name on every run
group = topic + "-group"
partitions = 4
failed = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


class Member:
    """One consumer in the group, with the messages it has read."""

    def __init__(self):
        self.consumer = Consumer({
            "bootstrap.servers": address,
            "client.id": "compat-check",
            "group.id": group,
            "auto.offset.reset": "earliest",  # with nothing committed, start at the first message
            "enable.auto.commit": False,  # this script commits by hand, to know exactly when
            # Short times, so that the check does not take minutes.
            "session.timeout.ms": 10000,
            "heartbeat.interval.ms": 500,
        })
        self.consumer.subscribe([topic])
        self.read = []

    def poll(self):
        message = self.consumer.poll(0.1)
        if message is not None and not message.error():
            self.read.append((message.partition(), message.offset()))

    def assigned(self):
        return sorted(p.partition for p in self.consumer.assignment())


def until(condition, what, members):
    """Keeps the members polling until the condition holds. Gives up after 30 seconds."""
    give_up_at = time.time() + 30
    while not condition():
        if time.time() > give_up_at:
            raise RuntimeError(f"gave up waiting for {what}")
        for member in members:
            member.poll()


def send(count):
    """Puts `count` messages into every partition."""
    producer = Producer({"bootstrap.servers": address, "client.id": "compat-check"})
    for partition in range(partitions):
        for _ in range(count):
            producer.produce(topic, value=b"x", partition=partition)
    producer.flush(10)


try:
    admin = AdminClient({"bootstrap.servers": address, "client.id": "compat-check"})
    admin.list_topics(timeout=5)  # raises an error right away if no broker answers
    admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)], request_timeout=10)[topic].result(timeout=10)
    send(10)

    # One consumer: it gets every partition and reads everything.
    first = Member()
    until(lambda: len(first.read) >= 40, "the first consumer to read 40 messages", [first])
    check(first.assigned() == [0, 1, 2, 3], "a consumer alone in its group is given all 4 partitions")
    check(len(set(first.read)) == 40 and len(first.read) == 40, "it reads all 40 messages, each one once")
    first.consumer.commit(asynchronous=False)

    # A second consumer joins: the partitions are shared out again.
    second = Member()
    until(lambda: len(first.assigned()) == 2 and len(second.assigned()) == 2, "both consumers to have 2 partitions", [first, second])
    check(sorted(first.assigned() + second.assigned()) == [0, 1, 2, 3],
          f"with two consumers each is given 2 partitions ({first.assigned()} and {second.assigned()})")

    send(10)
    until(lambda: len(first.read) + len(second.read) >= 80, "the two consumers to read 80 messages", [first, second])
    everything = first.read + second.read
    check(len(set(everything)) == 80 and len(everything) == 80, "together they read all 80 messages, each one once")
    check(len(second.read) == 20, "the second consumer starts where the first one had got to, and reads only new messages")
    first.consumer.commit(asynchronous=False)
    second.consumer.commit(asynchronous=False)

    # The second consumer leaves: the first one takes its partitions back.
    second.consumer.close()
    until(lambda: len(first.assigned()) == 4, "the first consumer to have all partitions again", [first])
    check(True, "when a consumer leaves, the other one is given its partitions")

    # What the group has committed is where each partition ends.
    committed = first.consumer.committed([TopicPartition(topic, p) for p in range(partitions)], timeout=10)
    offsets = [p.offset for p in committed]
    check(offsets == [20, 20, 20, 20], f"the group has committed offset 20 for every partition ({offsets})")
    first.consumer.close()

    # A new consumer in the same group carries on from there.
    third = Member()
    until(lambda: len(third.assigned()) == 4, "the third consumer to be given the partitions", [third])
    send(1)
    until(lambda: len(third.read) >= 4, "the third consumer to read the 4 new messages", [third])
    for _ in range(10):  # anything it should not read would come now
        third.poll()
    check(sorted(third.read) == [(0, 20), (1, 20), (2, 20), (3, 20)],
          "a consumer that joins the group later reads only what the group has not read yet")
    third.consumer.close()
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
