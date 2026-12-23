"""Checks that a share group works as a queue: every message goes to one
consumer, and comes back if that consumer does not finish it. The client is
librdkafka's share consumer, through the confluent-kafka package.

    python share_queue_librdkafka.py                     uses 127.0.0.1:9092
    python share_queue_librdkafka.py 127.0.0.1:9093      another address
    python share_queue_librdkafka.py 127.0.0.1:9092 3    also checks that a lock runs out

A message stays locked for its consumer for 30 seconds, which is long to wait
for. The last checks are only made when the broker was started with a shorter
time, like `acklog -lock-time 3s`, and that number of seconds is given here.

A share consumer acknowledges the messages of one poll with its next poll, or
when its program calls commit_sync or commit_async. Closing is not
acknowledging: what a consumer still holds when it closes goes back to the
group, and is handed out again. So a consumer here that is done with its
messages polls until nothing more comes, or commits, before it closes.
"""
import collections
import logging
import signal
import subprocess
import sys
import threading
import time

from confluent_kafka import AcknowledgeType, Producer, ShareConsumer
from confluent_kafka.admin import AdminClient, NewTopic

address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
run = int(time.time() * 1000)  # new names on every run
failed = False

# librdkafka logs that its share consumer is a preview, which is not news here.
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


def poll_until_quiet(consumer, quiet_polls=3):
    """Polls until nothing has come for a few polls in a row."""
    messages, empty = [], 0
    while empty < quiet_polls:
        batch = poll(consumer)
        messages += batch
        empty = 0 if batch else empty + 1
    return messages


def new_topic(name, partitions, messages):
    """Creates a topic and sends it messages, spread evenly over its partitions."""
    topic = f"compat-queue-{name}-{run}"
    admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[topic].result(timeout=10)
    send(topic, partitions, range(messages))
    return topic


def send(topic, partitions, numbers):
    for i in numbers:
        producer.produce(topic, value=f"message {i}".encode(), partition=i % partitions)
    producer.flush(30)


def hold(group, topic):
    """Run as a second program: takes messages, says which, and sits on them."""
    consumer = share_consumer(group, topic, **{"max.poll.records": 6})
    taken = []
    while not taken:
        taken = poll(consumer, 1.0)
    print(" ".join(f"{partition}:{offset}" for partition, offset, _ in taken), flush=True)
    time.sleep(600)


if len(sys.argv) > 2 and sys.argv[2] == "--hold":
    hold(sys.argv[3], sys.argv[4])
    sys.exit(0)

lock_seconds = float(sys.argv[2]) if len(sys.argv) > 2 else None

try:
    admin = AdminClient({"bootstrap.servers": address})
    producer = Producer({"bootstrap.servers": address, "linger.ms": 2})

    # ---- one consumer ----
    topic = new_topic("one", 3, 30)
    group = f"compat-queue-one-{run}"
    consumer = share_consumer(group, topic)
    got = poll_until_quiet(consumer)
    consumer.close()
    expected = {(i % 3, i // 3) for i in range(30)}
    check({(p, o) for p, o, _ in got} == expected and len(got) == 30 and all(count == 1 for _, _, count in got),
          "a share consumer gets every message of the topic, each one once")

    consumer = share_consumer(group, topic)
    again = poll_until_quiet(consumer)
    consumer.close()
    check(again == [], "what it has acknowledged is done: the next consumer of the group gets nothing")

    consumer = share_consumer(group + "-other", topic)
    other = poll_until_quiet(consumer)
    consumer.close()
    check(len(other) == 30, "a second share group gets every message as well")

    # ---- two consumers at the same time ----
    # Both are in the group and waiting before the first message is sent.
    # Otherwise the one that starts first can be through all of them before
    # the other has joined.
    total = 3000
    topic = new_topic("two", 3, 0)
    group = f"compat-queue-two-{run}"
    seen = collections.Counter()
    by = collections.Counter()
    seen_lock = threading.Lock()
    all_sent = threading.Event()

    def work(name, most):
        consumer = share_consumer(group, topic, **{"max.poll.records": most})
        empty = 0
        while not all_sent.is_set() or empty < 4:
            batch = poll(consumer)
            empty = 0 if batch else empty + 1
            with seen_lock:
                for partition, offset, _ in batch:
                    seen[(partition, offset)] += 1
                    by[name] += 1
        consumer.close()

    workers = [threading.Thread(target=work, args=("first", 50)), threading.Thread(target=work, args=("second", 120))]
    for worker in workers:
        worker.start()
    time.sleep(3)
    for first in range(0, total, 100):
        send(topic, 3, range(first, first + 100))
    all_sent.set()
    for worker in workers:
        worker.join()
    check(len(seen) == total and set(seen.values()) == {1},
          f"two consumers at work together: each of the {total} messages goes to one of them, once")
    check(by["first"] > 0 and by["second"] > 0,
          f"both get a share of the work ({by['first']} and {by['second']})")

    # ---- a consumer that says what became of each message ----
    topic = new_topic("explicit", 1, 9)
    group = f"compat-queue-explicit-{run}"
    consumer = ShareConsumer({"bootstrap.servers": address, "group.id": group, "logger": quiet,
                              "share.acknowledgement.mode": "explicit"})
    refused = []
    consumer.set_acknowledgement_commit_callback(lambda offsets, error: refused.append(error) if error else None)
    consumer.subscribe([topic])
    counts = collections.defaultdict(list)  # offset -> the delivery count of each time it came
    empty = 0
    while empty < 4:
        batch = [m for m in consumer.poll(0.5) or [] if not m.error()]
        empty = 0 if batch else empty + 1
        for message in batch:
            offset = message.offset()
            counts[offset].append(message.delivery_count())
            if offset == 0 or (offset in (3, 6) and message.delivery_count() == 1):
                consumer.acknowledge(message, AcknowledgeType.RELEASE)  # 0 every time; 3 and 6 once
            elif offset in (1, 4, 7):
                consumer.acknowledge(message, AcknowledgeType.REJECT)
            else:
                consumer.acknowledge(message, AcknowledgeType.ACCEPT)
    consumer.close()
    check(all(counts[offset] == [1] for offset in (2, 5, 8)), "messages that are accepted do not come again")
    check(all(counts[offset] == [1] for offset in (1, 4, 7)), "messages that are rejected do not come again")
    check(all(counts[offset] == [1, 2] for offset in (3, 6)),
          "a message that is given back comes again, marked as its second delivery")
    check(counts[0] == [1, 2, 3, 4, 5],
          "a message that is given back every time comes five times, and then the broker gives up on it")
    check(refused == [], "the broker took every acknowledgement")

    # ---- consumers that close ----
    # A consumer closes without a word about its last messages. They are not
    # lost and not done: the other consumer of the group gets them at once.
    topic = new_topic("close", 1, 5)
    group = f"compat-queue-close-{run}"
    consumer = share_consumer(group, topic)
    taken = []
    while not taken:
        taken = poll(consumer)
    other = share_consumer(group, topic)
    nothing = poll(other) + poll(other)  # the other one has joined, and gets nothing

    closing = time.time()
    consumer.close()
    back = []
    while len(back) < len(taken) and time.time() - closing < 10:
        back += poll(other, 0.2)
    took = time.time() - closing
    check(len(taken) == 5 and nothing == [] and sorted(back) == [(0, o, 2) for o in range(5)] and took < 1,
          f"a consumer closes without a word about its 5 messages: they go to the other one at once ({took:.2f} seconds)")
    poll_until_quiet(other)
    other.close()

    # The same, but after every poll the program says that it is done with
    # those messages, and waits for the broker's answer.
    topic = new_topic("commit", 3, 30)
    group = f"compat-queue-commit-{run}"
    consumer = share_consumer(group, topic, **{"max.poll.records": 7})
    taken, answers = [], []
    while len(taken) < 30:
        batch = poll(consumer)
        taken += batch
        if batch:
            answers.append(consumer.commit_sync())  # partition -> what went wrong, or None
    consumer.close()
    consumer = share_consumer(group, topic)
    again = poll_until_quiet(consumer)
    consumer.close()
    check(len(taken) == 30 and len(answers) > 1 and all(a and set(a.values()) == {None} for a in answers) and again == [],
          f"a consumer says with commit_sync after each of its {len(answers)} polls that the messages are processed, "
          "and closes: the next one gets nothing")

    # commit_async does not wait for the broker. The answer comes to a callback.
    topic = new_topic("async", 1, 5)
    group = f"compat-queue-async-{run}"
    consumer = share_consumer(group, topic)
    answers = []  # (the offsets that were acknowledged, what went wrong or None)
    consumer.set_acknowledgement_commit_callback(
        lambda offsets, error: answers.append((sorted(o for each in offsets.values() for o in each), error)))
    taken = []
    while not taken:
        taken = poll(consumer)
    consumer.commit_async()
    waiting_since = time.time()
    while not answers and time.time() - waiting_since < 10:
        poll(consumer, 0.1)  # callbacks are called from poll
    consumer.close()
    consumer = share_consumer(group, topic)
    again = poll_until_quiet(consumer)
    consumer.close()
    check(len(taken) == 5 and answers[:1] == [([0, 1, 2, 3, 4], None)] and again == [],
          "commit_async: the broker's answer for the 5 messages comes to the callback, and the next consumer gets nothing")

    # A consumer that says what became of each message has said it for five
    # of its six when it closes. That goes to the broker with the closing.
    topic = new_topic("last", 1, 6)
    group = f"compat-queue-last-{run}"
    consumer = ShareConsumer({"bootstrap.servers": address, "group.id": group, "logger": quiet,
                              "share.acknowledgement.mode": "explicit"})
    consumer.subscribe([topic])
    taken = []
    while not taken:
        taken = [m for m in consumer.poll(0.5) or [] if not m.error()]
    for message in taken:
        if message.offset() <= 2:
            consumer.acknowledge(message, AcknowledgeType.ACCEPT)
        elif message.offset() == 3:
            consumer.acknowledge(message, AcknowledgeType.RELEASE)
        elif message.offset() == 4:
            consumer.acknowledge(message, AcknowledgeType.REJECT)
    consumer.close()  # nothing was said about offset 5
    consumer = share_consumer(group, topic)
    left = poll_until_quiet(consumer)
    consumer.close()
    check(len(taken) == 6 and sorted(left) == [(0, 3, 2), (0, 5, 2)],
          "a consumer closes after accepting 3 messages, giving 1 back and rejecting 1: "
          "the next one gets the one given back and the one not mentioned")

    # ---- a consumer that dies ----
    topic = new_topic("crash", 1, 10)
    group = f"compat-queue-crash-{run}"
    holder = subprocess.Popen([sys.executable, __file__, address, "--hold", group, topic],
                              stdout=subprocess.PIPE, text=True)
    held = {tuple(int(n) for n in each.split(":")) for each in holder.stdout.readline().split()}
    consumer = share_consumer(group, topic)
    rest = poll_until_quiet(consumer)
    check(len(held) == 6 and {(p, o) for p, o, _ in rest} == {(0, o) for o in range(10)} - held,
          "while one consumer sits on 6 messages, another gets the other 4 and not those")

    holder.send_signal(signal.SIGKILL)
    killed = time.time()
    back = []
    while len(back) < len(held) and time.time() - killed < 10:
        back += poll(consumer, 0.2)
    took = time.time() - killed
    check({(p, o) for p, o, _ in back} == held and all(count == 2 for _, _, count in back) and took < 5,
          f"the consumer is killed: its messages go to the other one at once ({took:.2f} seconds), as second deliveries")
    poll_until_quiet(consumer)
    consumer.close()
    holder.wait()

    # ---- a consumer that is too slow ----
    if lock_seconds is not None:
        topic = new_topic("slow", 1, 5)
        group = f"compat-queue-slow-{run}"
        slow = share_consumer(group, topic)
        results = []
        slow.set_acknowledgement_commit_callback(
            lambda offsets, error: results.append(error.args[0].code() if error else None))
        taken = []
        while not taken:
            taken = poll(slow)
        took_at = time.time()

        fast = share_consumer(group, topic)
        got = []
        while not got and time.time() - took_at < lock_seconds + 10:
            got = poll(fast, 0.2)
        waited = time.time() - took_at
        check(len(taken) == 5 and sorted(got) == [(0, o, 2) for o in range(5)] and lock_seconds - 0.5 < waited < lock_seconds + 2,
              f"a consumer sits on 5 messages: after the lock time ({waited:.2f} seconds) they go to another consumer")

        poll(slow)  # the slow consumer comes back and acknowledges what it once had
        poll(slow)
        check(results and results[0] == 121,
              "the slow consumer's late acknowledgement is refused: the messages are no longer its to acknowledge")
        poll_until_quiet(fast)
        slow.close()
        fast.close()

        # With commit_sync the program is told so at once.
        topic = new_topic("late", 1, 5)
        group = f"compat-queue-late-{run}"
        late = share_consumer(group, topic)
        taken = []
        while not taken:
            taken = poll(late)
        time.sleep(lock_seconds + 1)
        answer = late.commit_sync()  # partition -> what went wrong, or None
        codes = [error.args[0].code() if error else None for error in answer.values()]
        again = poll_until_quiet(late)
        late.close()
        check(len(taken) == 5 and codes == [121] and sorted(again) == [(0, o, 2) for o in range(5)],
              "a consumer commits after the lock time: commit_sync says that the messages are no longer its to "
              "acknowledge, and it is handed them again")
except Exception as error:
    print("FAILED", repr(error))
    failed = True

sys.exit(1 if failed else 0)
