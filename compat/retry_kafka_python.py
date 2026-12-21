"""Checks that the broker stores each message once, even when the producer has
to send it twice. The client is kafka-python.

The messages go through a proxy that loses one in three of the broker's
answers (see lossy_proxy.py), so the producer sends those batches again.
kafka-python numbers its batches unless it is told not to, and then the broker
can tell that it has seen them. The same is then done with the numbering
switched off, to show what it prevents.

The broker has to send its clients to the proxy:

    ./acklog -advertise 127.0.0.1:9093
    python retry_kafka_python.py                                   the broker is at 127.0.0.1:9092, the proxy goes on 127.0.0.1:9093
    python retry_kafka_python.py 127.0.0.1:9092 127.0.0.1:9093     the same, spelled out
"""
import sys
import time

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import NewTopic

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
    """Sends every value to the topic, 5 at a time, and returns the offset
    that the producer was told for each value."""
    # Lost connections are the point of this check, so come back from them
    # quickly.
    settings = dict(bootstrap_servers=proxy_address, client_id="compat-check", acks="all",
                    reconnect_backoff_ms=10, retry_backoff_ms=10)
    if not numbered:
        settings.update(enable_idempotence=False, retries=100)
    producer = KafkaProducer(**settings)

    futures = {}
    for start in range(0, len(values), 5):
        for value in values[start:start + 5]:
            futures[value] = producer.send(topic, value=value.encode(), partition=0)
        producer.flush(timeout=60)
    told = {value: future.get(timeout=60).offset for value, future in futures.items()}
    producer.close()
    return told


def read(topic):
    """Returns the values that the topic's partition holds, in order."""
    partition = TopicPartition(topic, 0)
    consumer = KafkaConsumer(bootstrap_servers=proxy_address, client_id="compat-check", group_id=None)
    consumer.assign([partition])
    end = consumer.end_offsets([partition])[partition]
    consumer.seek_to_beginning(partition)

    stored = []
    deadline = time.time() + 30
    while len(stored) < end and time.time() < deadline:
        for records in consumer.poll(timeout_ms=500).values():
            stored.extend(record.value.decode() for record in records)
    consumer.close()
    return stored


try:
    proxy = LossyProxy(proxy_address, broker_address, lose_every=3, quiet=True)
    proxy.start()

    admin = KafkaAdminClient(bootstrap_servers=proxy_address, client_id="compat-check", request_timeout_ms=10000)
    brokers = admin.describe_cluster()["brokers"]
    if [f"{broker['host']}:{broker['port']}" for broker in brokers] != [proxy_address]:
        sys.exit(f"The broker does not send its clients to the proxy. Start it with: -advertise {proxy_address}")

    stamp = int(time.time() * 1000)  # new topic names on every run
    with_numbers, without_numbers = f"retry-kafka-python-numbered-{stamp}", f"retry-kafka-python-plain-{stamp}"
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1) for topic in (with_numbers, without_numbers)])
    admin.close()

    # With numbered batches.
    told = send(with_numbers, numbered=True)
    lost = proxy.lost
    stored = read(with_numbers)
    check(lost > 0, f"the proxy lost {lost} of the broker's answers, so the producer had to send those batches again")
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
