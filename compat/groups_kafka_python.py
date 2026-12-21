"""Runs consumers in a group with kafka-python and checks that the broker
shares the partitions out between them.

    python groups_kafka_python.py                   uses 127.0.0.1:9092
    python groups_kafka_python.py 127.0.0.1:9093    another address
"""
import sys
import threading
import time

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import NewTopic
from kafka.errors import KafkaError

address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
topic = f"compat-groups-kafka-python-{int(time.time() * 1000)}"  # a new name on every run
group = topic + "-group"
partitions = 4
failed = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


class Member(threading.Thread):
    """One consumer in the group. It runs in a thread of its own, because a
    consumer that is joining a group waits for the others to join too."""

    def __init__(self):
        super().__init__(daemon=True)
        self.read = []
        self.assigned = []
        self.committed = {}
        self.stopping = threading.Event()
        self.start()

    def run(self):
        consumer = KafkaConsumer(
            bootstrap_servers=address,
            client_id="compat-check",
            group_id=group,
            auto_offset_reset="earliest",  # with nothing committed, start at the first message
            enable_auto_commit=False,  # this script commits by hand, to know exactly when
            # Short times, so that the check does not take minutes.
            session_timeout_ms=10000,
            heartbeat_interval_ms=500,
            max_poll_interval_ms=15000,
        )
        consumer.subscribe([topic])
        while not self.stopping.is_set():
            for records in consumer.poll(timeout_ms=100).values():
                self.read.extend((record.partition, record.offset) for record in records)
            self.assigned = sorted(p.partition for p in consumer.assignment())
            if self.read:
                try:
                    consumer.commit()
                except KafkaError:
                    pass  # the group is rebalancing just now; the next round commits
        self.committed = {p: consumer.committed(TopicPartition(topic, p)) for p in range(partitions)}
        consumer.close()  # leaves the group

    def stop(self):
        self.stopping.set()
        self.join(timeout=30)


def until(condition, what):
    give_up_at = time.time() + 30
    while not condition():
        if time.time() > give_up_at:
            raise RuntimeError(f"gave up waiting for {what}")
        time.sleep(0.05)


def send(count):
    """Puts `count` messages into every partition."""
    # kafka-python normally asks the broker to spot batches that were sent
    # twice. The broker cannot do that yet, so it is switched off here.
    producer = KafkaProducer(bootstrap_servers=address, client_id="compat-check", enable_idempotence=False)
    for partition in range(partitions):
        for _ in range(count):
            producer.send(topic, value=b"x", partition=partition)
    producer.flush(timeout=10)
    producer.close()


try:
    admin = KafkaAdminClient(bootstrap_servers=address, client_id="compat-check", request_timeout_ms=10000)
    admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    admin.close()
    send(10)

    # One consumer: it gets every partition and reads everything.
    first = Member()
    until(lambda: len(first.read) >= 40, "the first consumer to read 40 messages")
    check(first.assigned == [0, 1, 2, 3], "a consumer alone in its group is given all 4 partitions")
    check(len(set(first.read)) == 40 and len(first.read) == 40, "it reads all 40 messages, each one once")

    # A second consumer joins: the partitions are shared out again.
    second = Member()
    until(lambda: len(first.assigned) == 2 and len(second.assigned) == 2, "both consumers to have 2 partitions")
    check(sorted(first.assigned + second.assigned) == [0, 1, 2, 3],
          f"with two consumers each is given 2 partitions ({first.assigned} and {second.assigned})")

    send(10)
    until(lambda: len(first.read) + len(second.read) >= 80, "the two consumers to read 80 messages")
    everything = first.read + second.read
    check(len(set(everything)) == 80 and len(everything) == 80, "together they read all 80 messages, each one once")
    check(len(second.read) == 20, "the second consumer starts where the first one had got to, and reads only new messages")

    # The second consumer leaves: the first one takes its partitions back.
    second.stop()
    until(lambda: len(first.assigned) == 4, "the first consumer to have all partitions again")
    check(True, "when a consumer leaves, the other one is given its partitions")

    # What the group has committed is where each partition ends.
    first.stop()
    offsets = [first.committed.get(p) for p in range(partitions)]
    check(offsets == [20, 20, 20, 20], f"the group has committed offset 20 for every partition ({offsets})")

    # A new consumer in the same group carries on from there.
    third = Member()
    until(lambda: len(third.assigned) == 4, "the third consumer to be given the partitions")
    send(1)
    until(lambda: len(third.read) >= 4, "the third consumer to read the 4 new messages")
    time.sleep(1)  # anything it should not read would have come by now
    check(sorted(third.read) == [(0, 20), (1, 20), (2, 20), (3, 20)],
          "a consumer that joins the group later reads only what the group has not read yet")
    third.stop()
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
