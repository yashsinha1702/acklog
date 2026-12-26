"""Checks that clients find the broker that leads, and that they carry on when it
is killed, or cut off from the others, or when its disk hangs. The client is
kafka-python.

It starts three brokers of its own (see three_brokers.py), and takes about three
minutes. The disk only hangs if there is strace on this computer:

    go build -o acklog .                               in the folder above
    python failover_kafka_python.py ../acklog          uses 127.0.0.1:9192 to 9194
    python failover_kafka_python.py ../acklog 9292     other ports
"""
import logging
import shutil
import sys
import threading
import time
from collections import Counter, defaultdict

from kafka import ConsumerRebalanceListener, KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import NewTopic

from three_brokers import Brokers

KILLS = 5
CUTS = 3
HANGS = 4 if shutil.which("strace") else 0
failed = False
logging.basicConfig(level=logging.CRITICAL)  # that a broker is gone is not news here


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what, flush=True)
    failed = failed or not ok


def longest_pause(times, since):
    times = sorted([since, *(t for t in times if t > since), time.time()])
    return max(after - before for before, after in zip(times, times[1:]))


def produce():
    producer = KafkaProducer(bootstrap_servers=brokers.addresses, linger_ms=2)
    number = 0
    while sending.is_set():
        def delivered(_, number=number):
            stored[number] = time.time()
        producer.send("messages", str(number).encode(), partition=number % 4).add_callback(delivered).add_errback(
            lambda error: problems.update([f"producer: {error!r}"]))
        number += 1
        time.sleep(0.005)
    producer.flush(60)
    producer.close()


class SharedOut(ConsumerRebalanceListener):
    """Counts how often somebody in the consumer group was given partitions."""
    times = 0

    def on_partitions_assigned(self, assigned):
        SharedOut.times += 1

    def on_partitions_revoked(self, revoked):
        pass


def consume():
    consumer = KafkaConsumer(bootstrap_servers=brokers.addresses, group_id="readers",
                             auto_offset_reset="earliest", auto_commit_interval_ms=500)
    consumer.subscribe(["messages"], listener=SharedOut())
    while reading.is_set():
        for messages in consumer.poll(100).values():
            for message in messages:
                with lock:
                    read[int(message.value)].append(time.time())
    consumer.close()


if len(sys.argv) < 2:
    sys.exit(__doc__)
stored, read, problems, lock = {}, defaultdict(list), Counter(), threading.Lock()
sending, reading = threading.Event(), threading.Event()
sending.set(), reading.set()
brokers = Brokers(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 9192)
try:
    leader = brokers.leader()
    other = leader % 3 + 1
    admin = KafkaAdminClient(bootstrap_servers=brokers.addresses[other - 1])
    admin.create_topics([NewTopic("messages", num_partitions=4, replication_factor=3)])
    time.sleep(0.5)  # until the leader has heard from everyone
    cluster, topic = admin.describe_cluster(), admin.describe_topics(["messages"])[0]
    leaders = {p.get("leader_id", p.get("leader")) for p in topic["partitions"]}
    check(cluster["controller_id"] == leader and len(cluster["brokers"]) == 3 and leaders == {leader},
          f"a client that only knows broker {other} creates a topic, and hears that broker {leader} leads")

    threads = [threading.Thread(target=produce), threading.Thread(target=consume), threading.Thread(target=consume)]
    for thread in threads:
        thread.start()
    time.sleep(6)
    SharedOut.times = 0  # by now everybody has got some, and from now on they should keep them
    for when, how_often, harm, repair in [("the leader is killed", KILLS, brokers.kill, brokers.start),
                                          ("the leader is cut off", CUTS, brokers.cut, brokers.mend),
                                          ("the disk of the leader hangs", HANGS, brokers.hang, brokers.mend)]:
        if not how_often:
            print("SKIPPED what happens when", when)
            continue
        pauses = []
        for _ in range(how_often):
            leader = brokers.leader()
            began = time.time()
            harm(leader)
            time.sleep(10)
            with lock:
                pauses.append((longest_pause(list(stored.values()), began), longest_pause([t for times in read.values() for t in times], began)))
            repair()
            time.sleep(3)
        for who, times in zip(["the producer has to wait", "the consumer group pauses"], zip(*pauses)):
            times = sorted(times)
            check(times[-1] < 9, f"when {when}, {who} for {times[0]:.1f} to {times[-1]:.1f} seconds")

    sending.clear()
    threads[0].join()
    deadline = time.time() + 60
    while time.time() < deadline and len(read) < len(stored):
        time.sleep(0.1)
    joined_again = SharedOut.times  # they are about to leave, so the partitions are shared out anew
    reading.clear()
    for thread in threads:
        thread.join()

    everything = KafkaConsumer(bootstrap_servers=brokers.addresses, consumer_timeout_ms=5000)
    partitions = [TopicPartition("messages", p) for p in range(4)]
    everything.assign(partitions)
    everything.seek_to_beginning()
    found, ends = [[] for _ in partitions], everything.end_offsets(partitions)
    while any(everything.position(p) < ends[p] for p in partitions):
        for at, messages in everything.poll(1000).items():
            found[at.partition] += [int(m.value) for m in messages]
    everything.close()
    check(found == [[n for n in sorted(stored) if n % 4 == p] for p in range(4)] and not problems,
          f"after {KILLS} kills, {CUTS} cuts and {HANGS} hanging disks all {len(stored)} messages are stored, each once and in order {dict(problems) or ''}")
    again = sum(len(times) > 1 for times in read.values())
    check(set(read) == set(stored) and not joined_again,
          f"the consumer group has read all of them, {again} more than once, and its members had to share out the partitions anew {joined_again} times")
    logged = brokers.logged()
    others = [line for line in logged if "the disk has" not in line]
    check(sum("has not answered" in line for line in logged) >= HANGS and not others,
          f"the brokers have logged that a disk hangs, and nothing else {others[:5] or ''}")
finally:
    sending.clear(), reading.clear()
    brokers.close()
sys.exit(failed)
