"""Measures the broker with a real client, librdkafka (through the
confluent-kafka package). It does three things:

  1. One producer sends a million messages as fast as it can. The client
     packs thousands of messages into each request.
  2. Several producers each send one message at a time, waiting for the
     broker to confirm it before sending the next. Every message is its own
     request here, so this shows what a request costs.
  3. One consumer reads everything back.

    python bench_librdkafka.py                       8 producers in part 2, 127.0.0.1:9092
    python bench_librdkafka.py 32                    32 producers in part 2
    python bench_librdkafka.py 32 127.0.0.1:9093     another address
"""
import sys
import threading
import time

from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

producers = int(sys.argv[1]) if len(sys.argv) > 1 else 8
address = sys.argv[2] if len(sys.argv) > 2 else "127.0.0.1:9092"
topic = f"bench-librdkafka-{int(time.time() * 1000)}"  # a new name on every run

value = b"x" * 100  # every message is 100 bytes
bulk = 1_000_000  # messages in part 1
each = 1_000  # messages per producer in part 2
failed = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


def send_one_at_a_time(waits):
    """Sends messages one by one and notes how long each took to be confirmed."""
    producer = Producer({"bootstrap.servers": address, "client.id": "bench", "linger.ms": 0})
    for _ in range(each):
        started = time.perf_counter()

        def confirmed(error, message):
            if not error:
                waits.append(time.perf_counter() - started)

        producer.produce(topic, value=value, partition=0, on_delivery=confirmed)
        producer.flush()


def end_of_partition():
    consumer = Consumer({"bootstrap.servers": address, "client.id": "bench", "group.id": "not-used"})
    _, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
    consumer.close()
    return high


try:
    admin = AdminClient({"bootstrap.servers": address, "client.id": "bench"})
    admin.list_topics(timeout=5)  # raises an error right away if no broker answers
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)], request_timeout=10)[topic].result(timeout=10)

    # 1. A million messages, as fast as the client can send them.
    print(f"1. one producer sends {bulk:,} messages of {len(value)} bytes")
    producer = Producer({"bootstrap.servers": address, "client.id": "bench"})
    started = time.perf_counter()
    for _ in range(bulk):
        while True:
            try:
                producer.produce(topic, value=value, partition=0)
                break
            except BufferError:
                producer.poll(0.01)  # the client's queue is full, let it send some
    producer.flush()  # wait until the broker has confirmed everything
    seconds = time.perf_counter() - started
    print(f"       took {seconds:.2f} s: {bulk / seconds:,.0f} messages a second, "
          f"{bulk * len(value) / seconds / 1e6:.0f} MB a second")
    check(end_of_partition() == bulk, f"the partition holds exactly {bulk:,} messages")

    # 2. One message at a time, from several producers at once. Each has its
    # own connection, and they all send to the same partition.
    print(f"2. {producers} producers each send {each:,} messages, one at a time")
    waits = []
    threads = [threading.Thread(target=send_one_at_a_time, args=(waits,)) for _ in range(producers)]
    started = time.perf_counter()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    seconds = time.perf_counter() - started
    waits.sort()
    check(len(waits) == producers * each, f"all {producers * each:,} messages were confirmed")
    if waits:
        print(f"       took {seconds:.2f} s: {len(waits) / seconds:,.0f} messages a second")
        print(f"       half were confirmed within {waits[len(waits) // 2] * 1000:.2f} ms, "
              f"99 in 100 within {waits[len(waits) * 99 // 100] * 1000:.2f} ms")

    # 3. Read everything back. When the client has more messages than this program
    # has taken, it takes a break, and usually that is a whole second. Then the
    # breaks would be most of what we measure.
    expected = bulk + producers * each
    print(f"3. one consumer reads all {expected:,} messages back")
    consumer = Consumer({"bootstrap.servers": address, "client.id": "bench", "group.id": "not-used",
                         "enable.auto.commit": False, "fetch.queue.backoff.ms": 1})
    consumer.assign([TopicPartition(topic, 0, OFFSET_BEGINNING)])
    count = 0
    in_order = True
    started = time.perf_counter()
    while count < expected and time.perf_counter() - started < 120:
        messages = consumer.consume(10000, timeout=1.0)
        offsets = [message.offset() for message in messages if not message.error()]
        in_order = in_order and offsets == list(range(count, count + len(offsets)))
        count += len(offsets)
    seconds = time.perf_counter() - started
    consumer.close()
    print(f"       took {seconds:.2f} s: {count / seconds:,.0f} messages a second")
    check(count == expected and in_order, "every message was read, in order")
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
