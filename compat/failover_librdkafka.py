"""Checks that clients find the broker that leads, and that they carry on when it
is killed, or cut off from the others, or when its disk hangs, and when brokers
lose their disks. The client is librdkafka, through the confluent-kafka package.

It starts three brokers of its own (see three_brokers.py), and takes about seven
minutes. The disk only hangs if there is strace on this computer:

    go build -o acklog .                              in the folder above
    python failover_librdkafka.py ../acklog           uses 127.0.0.1:9192 to 9194
    python failover_librdkafka.py ../acklog 9292      other ports
"""
import logging
import os
import shutil
import sys
import threading
import time
from collections import Counter, defaultdict

from confluent_kafka import AcknowledgeType, Consumer, KafkaError, KafkaException, Producer, ShareConsumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from three_brokers import Brokers

KILLS = 6
CUTS = 4
DEAF = 3
HANGS = 5
DISKS = 3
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
        self.shared_out = 0                 # how often somebody in the consumer group was given partitions
        self.taken = defaultdict(list)      # message -> when somebody in the share group was handed it
        self.finished = set()               # the broker said that it has taken in the acknowledgement
        self.unsure = set()                 # it was gone before it could say
        self.came_back = []                 # messages that were handed out although they were finished
        self.counts = defaultdict(set)      # message -> the counts that it was handed out with: 1 for the first time, and so on
        self.same_count = []                # messages that were handed out twice with the same count
        self.problems = Counter()
        self.sending, self.reading = threading.Event(), threading.Event()
        self.sending.set(), self.reading.set()
        self.producer = threading.Thread(target=self.guard, args=(self.produce,))
        self.consumers = [threading.Thread(target=self.guard, args=(what,)) for what in [self.consume] * 2 + [self.share] * 3]
        for thread in [self.producer, *self.consumers]:
            thread.start()
        time.sleep(6)
        self.shared_out = 0  # by now everybody has got some, and from now on they should keep them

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

        def shared_out(*_):
            self.shared_out += 1

        consumer.subscribe([self.topic], on_assign=shared_out)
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
                    if message.delivery_count() in self.counts[number]:
                        self.same_count.append(number)
                    self.counts[number].add(message.delivery_count())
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
            everyone = [list(self.stored.values()), *([t for times in seen.values() for t in times] for seen in (self.read, self.taken))]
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
        self.joined_again = self.shared_out  # they are about to leave, so the partitions are shared out anew
        self.reading.clear()
        for thread in self.consumers:
            thread.join()


def again_and_again(topic, when, how_often, harm, repair, seconds, limit):
    """Lets clients work, and meanwhile something bad happens to the leader, for a
    few seconds, again and again. Checks that nobody has to wait for longer than
    the limit, and that nothing is missing in the end."""
    admin.create_topics([NewTopic(topic, num_partitions=4, replication_factor=3)])[topic].result(timeout=10)
    clients = Clients(topic)
    pauses = []
    for _ in range(how_often):
        leader = brokers.leader()
        began = time.time()
        harm(leader)
        time.sleep(seconds)
        pauses.append(clients.pauses(began))
        repair()
        time.sleep(3)
    for who, times in zip(["the producer has to wait", "the consumer group pauses", "the share group pauses"], zip(*pauses)):
        times = sorted(times)
        check(times[-1] < limit, f"when {when}, {who} for {times[0]:.1f} to {times[-1]:.1f} seconds")
    expect_everything(clients, f"{when}, {how_often} times")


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
        if not message.error():
            found[message.partition()].append(int(message.value()))
        elif message.error().code() == KafkaError._PARTITION_EOF:
            ended.add(message.partition())
    consumer.close()
    return found


def mistakes(found, stored):
    """Compares the messages that a topic has with those that it should have. Returns
    what is wrong, or nothing."""
    if found == [[n for n in stored if n % 4 == p] for p in range(4)]:
        return ""
    times = Counter(n for numbers in found for n in numbers)
    missing, twice = sorted(set(stored) - set(times)), sorted(n for n in times if times[n] > 1)
    return f"{len(missing)} are missing {missing[:5]}, {len(twice)} are there more than once {twice[:5]}, or the order is wrong"


def send_a_lot(topic):
    """Sends 20 MB, so that the brokers forget what was in their journals before."""
    producer = Producer(settings())
    for _ in range(20000):
        producer.produce(topic, bytes(1000))
        producer.poll(0)
    if left := producer.flush(60):
        check(False, f"{left} big messages were not stored within a minute")


def wait_until(id, keeps_up):
    """Waits until the leader says that a broker keeps up with it, or that it does
    not any more. Returns how long it took."""
    started = time.time()
    while time.time() < started + 60:
        try:
            partition = admin.list_topics("disks", timeout=10).topics["disks"].partitions[0]
            if (id in partition.isrs) == keeps_up:
                return time.time() - started
        except KafkaException:
            pass  # the client has asked the broker that was killed just now
        time.sleep(0.02)
    check(False, f"broker {id} {'does not keep up' if keeps_up else 'is gone, and the leader does not notice'}")
    return 60


def expect_everything(clients, what):
    """Checks that nothing is missing, after the leader was gone for a while."""
    clients.stop()
    stored = sorted(clients.stored)
    wrong = mistakes(everything_in(clients.topic), stored)
    check(not wrong and not clients.problems,
          f"{what}: all {len(stored)} messages are stored, each once and in order {wrong} {dict(clients.problems) or ''}")
    again = sum(len(times) > 1 for times in clients.read.values())
    check(set(clients.read) == set(stored) and not clients.joined_again,
          f"the consumer group has read all of them, {again} more than once, and its members had to share out the partitions anew {clients.joined_again} times")
    # An acknowledgement can be stored although the consumer never hears about it.
    # Then the message does not come again, and that is right.
    again = sum(len(times) > 1 for times in clients.taken.values())
    unsure = clients.unsure - clients.finished
    check(clients.finished | unsure == set(stored) and not clients.came_back and not clients.same_count,
          f"the share group has finished all of them, {again} were handed out more than once, never twice with the same count, "
          f"and none that was finished (for {len(unsure)} of them the broker was gone before it could say so)")


if len(sys.argv) < 2:
    sys.exit(__doc__)
# With a journal of only a megabyte, a broker is soon too far behind.
brokers = Brokers(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 9192, "-journal-size", "1")
try:
    # ---- finding the leader ----
    # This client is given one address, and it is not the one of the leader.
    leader = brokers.leader()
    other = leader % 3 + 1
    admin = AdminClient({"bootstrap.servers": brokers.addresses[other - 1], "logger": quiet})
    admin.create_topics([NewTopic("first", num_partitions=4, replication_factor=3)])["first"].result(timeout=10)
    time.sleep(0.5)  # until the leader has heard from everyone
    cluster = admin.list_topics(timeout=10)
    partitions = cluster.topics["first"].partitions.values()
    check(sorted(cluster.brokers) == [1, 2, 3] and cluster.controller_id == leader
          and len(partitions) == 4 and all((p.leader, p.replicas, p.isrs) == (leader, [1, 2, 3], [1, 2, 3]) for p in partitions),
          f"a client that only knows broker {other} creates a topic, and hears that broker {leader} leads and all three have a copy")
    try:
        admin.create_topics([NewTopic("too-many", num_partitions=1, replication_factor=4)])["too-many"].result(timeout=10)
        check(False, "a topic with 4 copies was created on 3 brokers")
    except KafkaException as error:
        check(error.args[0].name() == "INVALID_REPLICATION_FACTOR", f"4 copies are too many for 3 brokers: {error.args[0].str()}")

    # ---- something bad happens to the leader, again and again ----
    again_and_again("killed", "the leader is killed", KILLS, brokers.kill, brokers.start, seconds=10, limit=8)

    # Now clients can still reach the old leader. It has to send them away, although
    # it does not know who leads.
    again_and_again("cut", "the leader is cut off", CUTS, brokers.cut, brokers.mend, seconds=12, limit=11)
    again_and_again("deaf", "the leader does not hear the others", DEAF, brokers.deafen, brokers.mend, seconds=12, limit=11)

    # ---- two of three brokers are down ----
    # Nothing can be stored then, and nobody is told that it is.
    admin.create_topics([NewTopic("alone", num_partitions=4, replication_factor=3)])["alone"].result(timeout=10)
    clients = Clients("alone")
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
    for _ in range(3):
        brokers.freeze(brokers.leader())
        time.sleep(3)
        brokers.thaw()
        time.sleep(3)
    expect_everything(clients, "the leader was frozen 3 times, and went on when there was another one")

    logged = brokers.logged()
    check(not logged, f"the brokers have nothing to complain about {logged[:5] or ''}")

    # ---- the disk of the leader hangs ----
    # It is up, and connected to everyone, and cannot do anything.
    if shutil.which("strace"):
        again_and_again("hangs", "the disk of the leader hangs", HANGS, brokers.hang, brokers.mend, seconds=12, limit=8)
        known = ("the disk has not answered for", "the disk has answered after")
        lines = brokers.logged()
        check(all(sum(k in line for line in lines) >= HANGS for k in known) and all(any(k in line for k in known) for line in lines),
              f"the brokers say so, and nothing else {[line for line in lines if not any(k in line for k in known)][:5] or ''}")
    else:
        print("SKIPPED what happens when the disk of the leader hangs: this needs strace")

    # ---- one broker after the other loses its disk ----
    # It comes back with an empty folder, and gets everything from the leader. Clients
    # do not notice that. Then it is needed: the leader is killed.
    admin.create_topics([NewTopic("disks", num_partitions=4, replication_factor=3)])["disks"].result(timeout=10)
    admin.create_topics([NewTopic("ballast", num_partitions=1, replication_factor=3)])["ballast"].result(timeout=10)
    clients = Clients("disks")
    getting, needing = [], []
    for i in range(DISKS):
        send_a_lot("ballast")
        leader = brokers.leader()
        victim = leader % 3 + 1
        lost = time.time()
        brokers.lose(victim)
        wait_until(victim, keeps_up=False)
        brokers.start()
        getting.append((wait_until(victim, keeps_up=True), clients.pauses(lost)[0]))
        killed = time.time()
        brokers.kill(leader)
        time.sleep(8)
        needing.append(clients.pauses(killed))
        brokers.start()
        wait_until(leader, keeps_up=True)
    size = sum(os.path.getsize(os.path.join(at, name)) for at, _, names in os.walk(brokers.data(1)) for name in names)
    times, waits = zip(*getting)
    check(max(times) < 30, f"a broker that has lost its disk had everything again after {min(times):.1f} to {max(times):.1f} seconds, "
                           f"in the end that was {size / 1e6:.0f} MB")
    check(max(waits) < 1.5, f"meanwhile, the producer had to wait for {min(waits):.2f} to {max(waits):.2f} seconds")
    times = sorted(max(pauses) for pauses in needing)
    check(times[-1] < 8, f"when the leader is killed after that, nobody has to wait for more than {times[-1]:.1f} seconds")
    expect_everything(clients, f"{DISKS} brokers have lost their disks, and after each the leader was killed")
    logged = brokers.logged()
    known = ("too far behind", "the copy was complete", "has started with an empty folder")
    check(sum("the copy was complete" in line for line in logged) >= DISKS and all(any(k in line for k in known) for line in logged),
          f"the brokers say so, and nothing else {[line for line in logged if not any(k in line for k in known)][:5] or ''}")
finally:
    brokers.close()
sys.exit(failed)
