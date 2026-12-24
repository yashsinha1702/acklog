"""Checks that clients find the broker that leads, and that they carry on when it
is killed, or cut off from the others. The client is librdkafka, through the
confluent-kafka package.

It starts three brokers of its own (see three_brokers.py), and takes about three
minutes:

    go build -o acklog .                              in the folder above
    python failover_librdkafka.py ../acklog           uses 127.0.0.1:9192 to 9194
    python failover_librdkafka.py ../acklog 9292      other ports
"""
import logging
import sys
import threading
import time
from collections import Counter, defaultdict

from confluent_kafka import AcknowledgeType, Consumer, KafkaException, Producer, ShareConsumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from three_brokers import Brokers

KILLS = 6
CUTS = 4
failed = False

# librdkafka logs that a broker is gone, and that its share consumer is a
# preview. Neither is news here.
quiet = logging.getLogger("failover")
quiet.addHandler(logging.NullHandler())
quiet.propagate = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what, flush=True)
    failed = failed or not ok


def settings(**more):
    # When a client cannot connect to a broker, it waits before it tries again,
    # and longer every time, up to 10 seconds. Here the brokers are killed so
    # often that this would be most of what we measure.
    return {"bootstrap.servers": ",".join(brokers.addresses), "logger": quiet, "reconnect.backoff.max.ms": 500, **more}


class Clients:
    """A producer, a consumer group and a share group, all on one topic."""

    def __init__(self, topic):
        self.topic = topic
        self.lock = threading.Lock()
        self.stored = {}                    # message -> when the producer heard that it is stored
        self.read = defaultdict(list)       # message -> when somebody in the consumer group has read it
        self.taken = defaultdict(list)      # message -> when somebody in the share group was handed it
        self.finished = set()               # the broker said that it has taken in the acknowledgement
        self.unsure = set()                 # it was gone before it could say
        self.came_back = []                 # messages that were handed out although they were finished
        self.problems = Counter()
        self.sending, self.reading = threading.Event(), threading.Event()
        self.sending.set(), self.reading.set()
        self.producer = threading.Thread(target=self.guard, args=(self.produce,))
        self.consumers = [threading.Thread(target=self.guard, args=(what,)) for what in [self.consume] * 2 + [self.share] * 3]
        for thread in [self.producer, *self.consumers]:
            thread.start()

    def guard(self, what):
        try:
            what()
        except Exception as error:
            self.problems[f"{what.__name__}: {error!r}"] += 1

    def produce(self):
        producer = Producer(settings(**{"enable.idempotence": True, "linger.ms": 2}))

        def delivered(error, message):
            if error:
                self.problems[f"producer: {error}"] += 1
            else:
                self.stored[int(message.value())] = time.time()

        number = 0
        while self.sending.is_set():
            producer.produce(self.topic, str(number).encode(), partition=number % 4, on_delivery=delivered)
            number += 1
            producer.poll(0)
            time.sleep(0.004)
        if left := producer.flush(60):
            self.problems["producer: messages that were not stored within a minute"] += left

    def consume(self):
        consumer = Consumer(settings(**{"group.id": f"{self.topic}-readers", "auto.offset.reset": "earliest", "auto.commit.interval.ms": 500}))
        consumer.subscribe([self.topic])
        while self.reading.is_set():
            message = consumer.poll(0.1)
            if message is None:
                continue
            if message.error():
                self.problems[f"consumer group: {message.error()}"] += 1
                continue
            with self.lock:
                self.read[int(message.value())].append(time.time())
        consumer.close()

    def share(self):
        consumer = ShareConsumer(settings(**{"group.id": f"{self.topic}-workers", "share.acknowledgement.mode": "explicit"}))
        consumer.subscribe([self.topic])
        while self.reading.is_set():
            batch = [m for m in consumer.poll(0.1) or [] if not m.error()]
            for message in batch:
                number = int(message.value())
                with self.lock:
                    self.taken[number].append(time.time())
                    if number in self.finished:
                        self.came_back.append(number)
                consumer.acknowledge(message, AcknowledgeType.ACCEPT)
            if not batch:
                continue
            try:
                answer = consumer.commit_sync(30)  # partition -> what went wrong, or None
                refused = {p.partition for p, error in answer.items() if error}
            except KafkaException:
                refused = {0, 1, 2, 3}
            with self.lock:
                for message in batch:
                    said = self.unsure if message.partition() in refused else self.finished
                    said.add(int(message.value()))
        consumer.close()

    def pauses(self, since):
        """For each kind of client: the longest time after this moment in which it
        got nothing done."""
        with self.lock:
            everyone = [list(self.stored.values()), sum(self.read.values(), []), sum(self.taken.values(), [])]
        longest = []
        for times in everyone:
            times = sorted([since, *(t for t in times if t > since), time.time()])
            longest.append(max(after - before for before, after in zip(times, times[1:])))
        return longest

    def stop(self):
        """Lets the consumers finish what is there, and stops everything."""
        self.sending.clear()
        self.producer.join()
        deadline = time.time() + 60
        while time.time() < deadline:
            with self.lock:
                if self.stored.keys() <= self.read.keys() and self.stored.keys() <= self.finished | self.unsure:
                    break
            time.sleep(0.1)
        time.sleep(3)  # in case something comes that should not
        self.reading.clear()
        for thread in self.consumers:
            thread.join()


def show_pauses(when, pauses, limit):
    for who, times in zip(["the producer has to wait", "the consumer group pauses", "the share group pauses"], zip(*pauses)):
        times = sorted(times)
        check(times[-1] < limit, f"when the leader is {when}, {who} for {times[0]:.1f} to {times[-1]:.1f} seconds")


def everything_in(topic):
    """Reads a topic from the beginning, without a group. Returns the numbers in
    each partition."""
    consumer = Consumer(settings(**{"group.id": "nobody", "enable.auto.commit": False, "enable.partition.eof": True}))
    consumer.assign([TopicPartition(topic, p, 0) for p in range(4)])
    found, ended = [[] for _ in range(4)], set()
    while len(ended) < 4:
        message = consumer.poll(30)
        if message is None:
            break
        if message.error():
            ended.add(message.partition())
        else:
            found[message.partition()].append(int(message.value()))
    consumer.close()
    return found


def expect_everything(clients, what):
    """Checks that nothing is missing, after the leader was gone for a while."""
    clients.stop()
    stored = sorted(clients.stored)
    found = everything_in(clients.topic)
    check(found == [[n for n in stored if n % 4 == p] for p in range(4)] and not clients.problems,
          f"{what}: all {len(stored)} messages are stored, each once and in order {dict(clients.problems) or ''}")
    again = sum(len(times) > 1 for times in clients.read.values())
    check(set(clients.read) == set(stored), f"the consumer group has read all of them, and {again} more than once")
    # An acknowledgement can be stored although the consumer never hears about it.
    # Then the message does not come again, and that is right.
    again = sum(len(times) > 1 for times in clients.taken.values())
    unsure = clients.unsure - clients.finished
    check(clients.finished | unsure == set(stored) and not clients.came_back,
          f"the share group has finished all of them, {again} were handed out more than once, and none that was finished "
          f"(for {len(unsure)} of them the broker was gone before it could say so)")


if len(sys.argv) < 2:
    sys.exit(__doc__)
brokers = Brokers(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 9192)
try:
    # ---- finding the leader ----
    # This client is given one address, and it is not the one of the leader.
    leader = brokers.leader()
    other = leader % 3 + 1
    admin = AdminClient({"bootstrap.servers": brokers.addresses[other - 1], "logger": quiet})
    admin.create_topics([NewTopic("killed", num_partitions=4, replication_factor=3)])["killed"].result(timeout=10)
    time.sleep(0.5)  # until the leader has heard from everyone
    cluster = admin.list_topics(timeout=10)
    partitions = cluster.topics["killed"].partitions.values()
    check(sorted(cluster.brokers) == [1, 2, 3] and cluster.controller_id == leader
          and len(partitions) == 4 and all((p.leader, p.replicas, p.isrs) == (leader, [1, 2, 3], [1, 2, 3]) for p in partitions),
          f"a client that only knows broker {other} creates a topic, and hears that broker {leader} leads and all three have a copy")
    try:
        admin.create_topics([NewTopic("too-many", num_partitions=1, replication_factor=4)])["too-many"].result(timeout=10)
        check(False, "a topic with 4 copies was created on 3 brokers")
    except KafkaException as error:
        check(error.args[0].name() == "INVALID_REPLICATION_FACTOR", f"4 copies are too many for 3 brokers: {error.args[0].str()}")

    # ---- the leader is killed, again and again ----
    clients = Clients("killed")
    time.sleep(6)
    pauses = []
    for _ in range(KILLS):
        leader = brokers.leader()
        killed = time.time()
        brokers.kill(leader)
        time.sleep(10)
        pauses.append(clients.pauses(killed))
        brokers.start()
        time.sleep(2)
    show_pauses("killed", pauses, 8)
    expect_everything(clients, f"the leader was killed {KILLS} times")

    # ---- the leader is cut off from the other brokers ----
    # Clients can still reach it. It has to send them away, although it does not
    # know who leads now.
    admin.create_topics([NewTopic("cut", num_partitions=4, replication_factor=3)])["cut"].result(timeout=10)
    clients = Clients("cut")
    time.sleep(6)
    pauses = []
    for _ in range(CUTS):
        leader = brokers.leader()
        cut = time.time()
        brokers.cut(leader)
        time.sleep(12)
        pauses.append(clients.pauses(cut))
        brokers.mend()
        time.sleep(3)
    show_pauses("cut off for 12 seconds", pauses, 11)
    expect_everything(clients, f"the leader was cut off {CUTS} times")

    # ---- two of three brokers are down ----
    # Nothing can be stored then, and nobody is told that it is.
    admin.create_topics([NewTopic("alone", num_partitions=4, replication_factor=3)])["alone"].result(timeout=10)
    clients = Clients("alone")
    time.sleep(5)
    leader = brokers.leader()
    brokers.kill(leader)
    brokers.kill(leader % 3 + 1)
    time.sleep(1)
    before = len(clients.stored)
    time.sleep(6)
    check(len(clients.stored) == before, "with two of three brokers down, no message is called stored")
    brokers.start()
    time.sleep(3)
    expect_everything(clients, "two brokers were down for 7 seconds")

    # ---- the leader does not notice that it is not the leader any more ----
    admin.create_topics([NewTopic("frozen", num_partitions=4, replication_factor=3)])["frozen"].result(timeout=10)
    clients = Clients("frozen")
    time.sleep(5)
    for _ in range(3):
        brokers.freeze(brokers.leader())
        time.sleep(3)
        brokers.thaw()
        time.sleep(3)
    expect_everything(clients, "the leader was frozen 3 times, and went on when there was another one")

    logged = brokers.logged()
    check(not logged, f"the brokers have nothing to complain about {logged[:5] or ''}")
finally:
    brokers.close()
sys.exit(failed)
