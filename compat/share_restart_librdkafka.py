"""Checks that a share group carries on where it was when the broker is killed
and started again. The client is librdkafka's share consumer, through the
confluent-kafka package.

This check has to kill the broker, so it starts one of its own. It needs to
know where the program is:

    go build -o acklog .                                 in the folder above
    python share_restart_librdkafka.py ../acklog         uses 127.0.0.1:9192
    python share_restart_librdkafka.py ../acklog 9292    another port

The broker keeps its data in a temporary folder, which is deleted at the end.
It is always killed the hard way, in the middle of whatever it is doing.
"""
import logging
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

from confluent_kafka import AcknowledgeType, KafkaException, Producer, ShareConsumer
from confluent_kafka.admin import AdminClient, NewTopic

run = int(time.time() * 1000)  # new names on every run
failed = False

# librdkafka logs that its share consumer is a preview, and that its broker is
# gone. Neither is news here.
quiet = logging.getLogger("share consumer")
quiet.addHandler(logging.NullHandler())
quiet.propagate = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


def share_consumer(group, topic, **settings):
    consumer = ShareConsumer({"bootstrap.servers": address, "group.id": group, "logger": quiet, **settings})
    consumer.subscribe([topic])
    return consumer


def poll(consumer, seconds=0.5):
    """One poll. Returns the messages as (partition, offset, delivery count)."""
    return [(m.partition(), m.offset(), m.delivery_count()) for m in consumer.poll(seconds) or [] if not m.error()]


def poll_until_quiet(consumer, quiet_polls=4):
    """Polls until nothing has come for a few polls in a row."""
    messages, empty = [], 0
    while empty < quiet_polls:
        batch = poll(consumer)
        messages += batch
        empty = 0 if batch else empty + 1
    return messages


def new_topic(name, partitions, messages):
    """Creates a topic and sends it messages, spread evenly over its partitions."""
    topic = f"compat-restart-{name}-{run}"
    admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[topic].result(timeout=10)
    send(topic, partitions, range(messages))
    return topic


def send(topic, partitions, numbers):
    for i in numbers:
        producer.produce(topic, value=f"message {i}".encode(), partition=i % partitions)
    producer.flush(30)


class Broker:
    """An acklog of our own. It can be killed, and started again on the same data."""

    def __init__(self, program):
        self.program = os.path.abspath(program)
        self.folder = tempfile.mkdtemp(prefix="acklog-check-")
        self.log = open(os.path.join(self.folder, "broker.log"), "a+")
        self.start()

    def start(self):
        self.process = subprocess.Popen(
            [self.program, "-addr", address, "-data", os.path.join(self.folder, "data")],
            stdout=self.log, stderr=self.log)
        deadline = time.time() + 10
        while True:
            if self.process.poll() is not None or time.time() > deadline:
                sys.exit(f"the broker does not start:\n{self.logged()}")
            try:
                socket.create_connection(("127.0.0.1", port), timeout=1).close()
                if self.process.poll() is None:
                    return
            except OSError:
                time.sleep(0.01)

    def kill(self):
        self.process.kill()
        self.process.wait()

    def restart(self):
        self.kill()
        self.start()

    def logged(self):
        with open(self.log.name) as lines:
            return lines.read()


def take_and_hold(group, topic):
    """Run as a second program: takes 10 messages, says what became of six of
    them, and sits on the other four until it is killed."""
    consumer = share_consumer(group, topic, **{"max.poll.records": 10, "share.acknowledgement.mode": "explicit"})
    taken = []
    while not taken:
        taken = [m for m in consumer.poll(1.0) or [] if not m.error()]
    for message in taken:
        if message.offset() <= 3:
            consumer.acknowledge(message, AcknowledgeType.ACCEPT)
        elif message.offset() == 4:
            consumer.acknowledge(message, AcknowledgeType.RELEASE)
        elif message.offset() == 5:
            consumer.acknowledge(message, AcknowledgeType.REJECT)
    answer = consumer.commit_sync()  # partition -> what went wrong, or None
    print(len(taken), "all well" if set(answer.values()) == {None} else answer, flush=True)
    time.sleep(600)


if len(sys.argv) < 2:
    sys.exit(__doc__)
if sys.argv[1] == "--take-and-hold":
    address = sys.argv[2]
    take_and_hold(sys.argv[3], sys.argv[4])
    sys.exit(0)

port = int(sys.argv[2]) if len(sys.argv) > 2 else 9192
address = f"127.0.0.1:{port}"
broker = Broker(sys.argv[1])

try:
    admin = AdminClient({"bootstrap.servers": address, "logger": quiet})
    producer = Producer({"bootstrap.servers": address, "linger.ms": 2, "logger": quiet})

    # ---- one consumer, in the middle of its messages ----
    topic = new_topic("one", 1, 20)
    group = f"compat-restart-one-{run}"
    holder = subprocess.Popen([sys.executable, __file__, "--take-and-hold", address, group, topic],
                              stdout=subprocess.PIPE, text=True)
    said = holder.stdout.readline().strip()
    broker.kill()
    holder.kill()
    holder.wait()
    broker.start()

    consumer = share_consumer(group, topic)
    got = poll_until_quiet(consumer)
    consumer.close()
    expected = [(0, offset, 2) for offset in (4, 6, 7, 8, 9)] + [(0, offset, 1) for offset in range(10, 20)]
    check(said == "10 all well" and sorted(got) == expected,
          "a consumer has 10 messages: it finished 5, gave 1 back, and holds 4 when the broker is killed. "
          "After the restart those 5 come again, as second deliveries, and the 5 finished ones do not")

    broker.restart()
    consumer = share_consumer(group, topic)
    again = poll_until_quiet(consumer)
    consumer.close()
    check(again == [], "everything is finished now, and after one more restart nothing comes")

    # ---- three consumers, and a broker that keeps being killed ----
    # Every consumer finishes its messages with commit_sync before it asks for
    # more, and keeps going, whatever happens to the broker.
    #
    # The broker writes down that a message is out, and does not keep the consumer
    # waiting for that. So if it is killed at that very moment, the message comes
    # again as if it had not been out before. That may only happen then.
    total, kills = 6000, 5
    topic = new_topic("crowd", 3, total)
    group = f"compat-restart-crowd-{run}"
    lock = threading.Lock()
    stop = threading.Event()
    last_time = {}                 # message -> when a consumer has had it the last time, and with which count
    more_than_once = set()         # messages that have come again
    finished = set()               # the broker said that it has taken in the acknowledgement
    unsure = set()                 # the broker was killed before it could say
    came_back = []                 # messages that came although they were finished
    not_counted = []               # when a message was out, and the broker did not know that later
    killed = []                    # when the broker was killed

    def work():
        consumer = share_consumer(group, topic, **{"max.poll.records": 50})
        while not stop.is_set():
            batch = poll(consumer, 0.2)
            if not batch:
                continue
            now = time.time()
            with lock:
                for partition, offset, count in batch:
                    message = (partition, offset)
                    if message in finished:
                        came_back.append(message)
                    if message in last_time:
                        more_than_once.add(message)
                        before, count_before = last_time[message]
                        if count <= count_before:
                            not_counted.append(before)
                    last_time[message] = (now, count)
            time.sleep(0.005)  # the work
            try:
                answer = {where.partition: error for where, error in consumer.commit_sync().items()}
            except KafkaException as error:
                answer = {partition: error for partition, _, _ in batch}
            with lock:
                for partition, offset, _ in batch:
                    all_well = partition in answer and answer[partition] is None
                    (finished if all_well else unsure).add((partition, offset))
        consumer.close()

    workers = [threading.Thread(target=work) for _ in range(3)]
    for worker in workers:
        worker.start()
    deadline = time.time() + 120
    for n in range(1, kills + 1):
        while len(finished) < n * total // (kills + 1) and time.time() < deadline:
            time.sleep(0.001)
        killed.append(time.time())
        broker.restart()
    while len(finished | unsure) < total and time.time() < deadline:
        time.sleep(0.05)
    time.sleep(2)  # long enough for anything that still comes back
    stop.set()
    for worker in workers:
        worker.join()

    everything = {(i % 3, i // 3) for i in range(total)}
    check(finished | unsure == everything and set(last_time) == everything,
          f"three consumers work through {total} messages while the broker is killed {kills} times: every message is handled")
    check(came_back == [], f"none of the {len(finished)} messages that the broker had said are finished came back")
    without_reason = [t for t in not_counted if min(abs(t - k) for k in killed) > 0.05]
    check(without_reason == [] and more_than_once,
          f"{len(more_than_once)} messages came more than once, with the right count, unless they had been handed out "
          "at the very moment when the broker was killed")
    consumer = share_consumer(group, topic)
    left = poll_until_quiet(consumer)
    consumer.close()
    check(left == [], "nothing is left for a consumer that comes later")

    # ---- a message that is out every time the broker is killed ----
    topic = new_topic("unlucky", 1, 1)
    group = f"compat-restart-unlucky-{run}"
    counts = []
    while len(counts) < 10:
        consumer = share_consumer(group, topic)
        got = []
        waiting_since = time.time()
        while not got and time.time() - waiting_since < 3:
            got = poll(consumer)
        time.sleep(0.1)  # the broker does not keep a consumer waiting until it has written the count
        broker.restart()
        consumer.close()
        if not got:
            break
        counts += [count for _, _, count in got]
    send(topic, 1, [1])
    consumer = share_consumer(group, topic)
    after = poll_until_quiet(consumer)
    consumer.close()
    gave_up = f'topic "{topic}" partition 0: giving up on the message at offset 0'
    check(counts == [1, 2, 3, 4, 5] and after == [(0, 1, 1)] and gave_up in broker.logged(),
          "a message is with a consumer every time the broker is killed: it comes 5 times, counted from 1 to 5, "
          "then the broker gives up on it and says so, and the next message comes as usual")
finally:
    broker.kill()
    broker.log.close()
    shutil.rmtree(broker.folder, ignore_errors=True)

sys.exit(1 if failed else 0)
