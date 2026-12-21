"""Checks that the broker stores each message once, even when the producer has
to send it twice. The client is librdkafka (through the confluent-kafka
package).

The messages go through a proxy that loses one in three of the broker's
answers (see lossy_proxy.py), so the producer sends those batches again. With
"enable.idempotence" the producer numbers its batches and the broker can tell
that it has seen them. The same is then done without it, to show what the
numbering prevents.

The broker has to send its clients to the proxy:

    ./acklog -advertise 127.0.0.1:9093
    python retry_librdkafka.py                                   the broker is at 127.0.0.1:9092, the proxy goes on 127.0.0.1:9093
    python retry_librdkafka.py 127.0.0.1:9092 127.0.0.1:9093     the same, spelled out
"""
import sys
import time

from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from lossy_proxy import LossyProxy

broker_address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
proxy_address = sys.argv[2] if len(sys.argv) > 2 else "127.0.0.1:9093"
values = [f"message-{number:03d}" for number in range(300)]
failed = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


def send(topic, numbered):
    """Sends every value to the topic, in batches of 5 at most, and returns
    the offset that the producer was told for each value."""
    producer = Producer({
        "bootstrap.servers": proxy_address,
        "client.id": "compat-check",
        "enable.idempotence": numbered,
        "acks": "all",
        "batch.num.messages": 5,
        "message.timeout.ms": 60000,
        # Lost connections are the point of this check: come back from them
        # quickly, and do not print a line about each one.
        "reconnect.backoff.ms": 10,
        "retry.backoff.ms": 10,
        "retry.backoff.max.ms": 50,
        "log.connection.close": False,
    })
    told = {}

    def note(error, message):
        told[message.value().decode()] = str(error) if error else message.offset()

    for value in values:
        producer.produce(topic, value=value.encode(), partition=0, on_delivery=note)
        producer.poll(0)
    producer.flush(90)
    return told


def read(topic):
    """Returns the values that the topic's partition holds, in order."""
    consumer = Consumer({"bootstrap.servers": proxy_address, "client.id": "compat-check",
                         "group.id": "not-used", "enable.auto.commit": False})
    partition = TopicPartition(topic, 0)
    _, end = consumer.get_watermark_offsets(partition, timeout=10)
    consumer.assign([TopicPartition(topic, 0, OFFSET_BEGINNING)])

    stored = []
    deadline = time.time() + 30
    while len(stored) < end and time.time() < deadline:
        message = consumer.poll(1.0)
        if message is not None and not message.error():
            stored.append(message.value().decode())
    consumer.close()
    return stored


try:
    proxy = LossyProxy(proxy_address, broker_address, lose_every=3, quiet=True)
    proxy.start()

    admin = AdminClient({"bootstrap.servers": proxy_address, "client.id": "compat-check"})
    brokers = admin.list_topics(timeout=5).brokers.values()  # raises an error right away if no broker answers
    if [f"{broker.host}:{broker.port}" for broker in brokers] != [proxy_address]:
        sys.exit(f"The broker does not send its clients to the proxy. Start it with: -advertise {proxy_address}")

    stamp = int(time.time() * 1000)  # new topic names on every run
    with_numbers, without_numbers = f"retry-librdkafka-numbered-{stamp}", f"retry-librdkafka-plain-{stamp}"
    for topic in (with_numbers, without_numbers):
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)], request_timeout=10)[topic].result(timeout=10)

    # With numbered batches.
    told = send(with_numbers, numbered=True)
    lost = proxy.lost
    stored = read(with_numbers)
    check(lost > 0, f"the proxy lost {lost} of the broker's answers, so the producer had to send those batches again")
    check(all(isinstance(told.get(value), int) for value in values), f"the producer was told that all {len(values)} messages are stored")
    check(stored == values, f"the partition holds each of the {len(values)} messages once, in the order they were sent")
    check(all(told.get(value) == offset for offset, value in enumerate(stored)), "every message is at the offset that the producer was told")

    # Without them, for comparison.
    send(without_numbers, numbered=False)
    lost = proxy.lost - lost
    stored = read(without_numbers)
    check(set(stored) == set(values), "without numbered batches, no message is missing either")
    check(lost > 0 and len(stored) > len(values),
          f"but after {lost} lost answers the partition holds {len(stored)} messages instead of {len(values)}: some are there more than once")
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
