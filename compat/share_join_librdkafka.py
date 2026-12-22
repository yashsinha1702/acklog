"""Checks that a share consumer gets into a share group and out of it again.
The client is librdkafka's share consumer, through the confluent-kafka
package.

The broker cannot hand out messages to a share group yet, so nothing the
consumer reads can show that it is in the group. What shows it is how the
broker treats an ordinary consumer that wants to use the same group. A group
is either a share group or a consumer group: while it has members of one
kind, a consumer of the other kind is turned away.

    python share_join_librdkafka.py                   uses 127.0.0.1:9092
    python share_join_librdkafka.py 127.0.0.1:9093    another address
"""
import logging
import sys
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, ShareConsumer
from confluent_kafka.admin import AdminClient, NewTopic

address = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092"
run = int(time.time() * 1000)  # new names on every run
topic = f"compat-share-{run}"
group = f"compat-share-{run}"
failed = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


def poll_until(consumer, seconds, wanted):
    """Polls an ordinary consumer until wanted() is true or the time is up.
    Returns the error codes that the consumer reported on the way."""
    errors = []
    deadline = time.time() + seconds
    while time.time() < deadline and not wanted(errors):
        message = consumer.poll(0.5)
        if message is not None and message.error():
            errors.append(message.error().code())
    return errors


try:
    admin = AdminClient({"bootstrap.servers": address})
    admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])[topic].result(timeout=10)

    # The share consumer asks for a topic that does not exist. With partitions
    # to read it would ask the broker for messages, the broker would not
    # understand, and the consumer could not close in an orderly way.
    share = ShareConsumer({"bootstrap.servers": address, "group.id": group})
    share.subscribe([topic + "-not-created"])
    for _ in range(4):
        share.poll(0.5)  # gives the consumer the time to join

    assigned = []
    ordinary = Consumer({"bootstrap.servers": address, "group.id": group})
    ordinary.subscribe([topic], on_assign=lambda consumer, partitions: assigned.extend(partitions))

    errors = poll_until(ordinary, 15, lambda errors: bool(errors) or bool(assigned))
    check(KafkaError.INCONSISTENT_GROUP_PROTOCOL in errors and not assigned,
          "the share consumer is in the group: an ordinary consumer is turned away from it")

    share.close()
    poll_until(ordinary, 30, lambda errors: bool(assigned))
    check(len(assigned) == 3, "the share consumer has left: the ordinary consumer gets in, and is given the 3 partitions")

    # And the other way round. Being turned away ends a share consumer for
    # good, so it shows up as an exception. The client also logs it as a
    # fatal error; the logger keeps that line off the screen.
    quiet = logging.getLogger("turned away")
    quiet.addHandler(logging.NullHandler())
    quiet.propagate = False
    share = ShareConsumer({"bootstrap.servers": address, "group.id": group, "logger": quiet})
    share.subscribe([topic + "-not-created"])
    refused_with = None
    try:
        for _ in range(20):
            share.poll(0.5)
    except KafkaException as error:
        refused_with = error.args[0].code()
    check(refused_with == KafkaError.GROUP_ID_NOT_FOUND,
          "while the ordinary consumer is in the group, a share consumer is turned away from it")

    ordinary.close()
    try:
        share.close()
    except KafkaException:
        pass  # it has given up already
except Exception as error:
    print("FAILED", error)
    failed = True

sys.exit(1 if failed else 0)
