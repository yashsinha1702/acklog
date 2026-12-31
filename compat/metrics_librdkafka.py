"""Checks the pages on which brokers show how they are doing. Real clients work with
three brokers (librdkafka, through the confluent-kafka package), and the numbers have
to fit to what the clients know. The pages are read with the library of the Prometheus
project.

    go build -o acklog .                             in the folder above
    python metrics_librdkafka.py ../acklog           uses 127.0.0.1:9192 to 9194
    python metrics_librdkafka.py ../acklog 9292      other ports

It starts the brokers itself (see three_brokers.py), kills the one that leads, and cuts
the connection between the two others.
"""
import json
import logging
import sys
import time
import urllib.request

from confluent_kafka import AcknowledgeType, Consumer, Producer, ShareConsumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client.parser import text_string_to_metric_families

from three_brokers import Brokers

failed = False
quiet = logging.getLogger("clients")  # librdkafka says that a broker is gone, and that share groups are a preview
quiet.addHandler(logging.NullHandler())
quiet.propagate = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what)
    failed = failed or not ok


def page_of(id):
    """Reads the page of a broker: every value, by its name, or by its name and its labels."""
    with urllib.request.urlopen(f"http://{brokers.pages[id]}/metrics", timeout=5) as answer:
        families = list(text_string_to_metric_families(answer.read().decode()))
    return {(s.name, *s.labels.values()) if s.labels else s.name: s.value for f in families for s in f.samples}


def wait_until(what, is_true, seconds=20):
    """The brokers hear of each other's work a moment later, so some numbers need a while."""
    deadline = time.time() + seconds
    while not (ok := is_true()) and time.time() < deadline:
        time.sleep(0.05)
    check(ok, what)


def who_leads():
    return [id for id in brokers.running if page_of(id)["acklog_leads"] == 1]


def reached_by(id):
    page = page_of(id)
    return {other for other in (1, 2, 3) if page.get(("acklog_reaches", str(other))) == 1}


if len(sys.argv) < 2:
    sys.exit(__doc__)
brokers = Brokers(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 9192)
try:
    leader = brokers.leader()
    wait_until("one of the three brokers says that it leads, and it is the one that clients are sent to", lambda: who_leads() == [leader])
    everywhere = {"bootstrap.servers": ",".join(brokers.addresses), "logger": quiet}
    admin = AdminClient(everywhere)
    admin.create_topics([NewTopic("orders", 2, 3)])["orders"].result(timeout=10)

    # A producer, which counts its own requests.
    requests = {}

    def take_stats(text):
        requests.update(Produce=sum(b["req"].get("Produce", 0) for b in json.loads(text)["brokers"].values()))

    producer = Producer({**everywhere, "statistics.interval.ms": 200, "stats_cb": take_stats, "linger.ms": 1})
    for i in range(1000):
        producer.produce("orders", f"message {i}".encode(), partition=i % 2)
        if i % 100 == 0:
            producer.flush(10)
    producer.flush(10)
    time.sleep(0.5)
    producer.poll(0)
    page = page_of(leader)
    check(page["acklog_request_seconds_count", "Produce"] == requests["Produce"] >= 10,
          f"the leader has answered {requests['Produce']} Produce requests, and that is how many the client has sent")
    for id in brokers.running:
        wait_until(f"broker {id} has 500 messages in every partition",
                   lambda: [page_of(id)["acklog_topic_messages_total", "orders", p] for p in "01"] == [500, 500])

    # A consumer that stops half way.
    consumer = Consumer({**everywhere, "group.id": 'who "reads"\\', "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe(["orders"])
    seen = 0
    while seen < 700:
        message = consumer.poll(10)
        if message is None or message.error():
            sys.exit(f"reading does not work: {message and message.error()}")
        seen += 1
    consumer.commit(asynchronous=False)
    left = {}
    for at in consumer.committed([TopicPartition("orders", p) for p in (0, 1)], timeout=10):
        left[at.partition] = consumer.get_watermark_offsets(at, timeout=10)[1] - max(0, at.offset)

    def lag_on(id):
        page = page_of(id)
        return {p: page["acklog_group_lag", 'who "reads"\\', "orders", str(p)] for p in (0, 1)}

    check(lag_on(leader) == left and sum(left.values()) == 300, f"the page says how much the consumer has left: {sum(left.values())} messages")
    check(page_of(leader)["acklog_group_members", 'who "reads"\\'] == 1, "the group has one member")

    # A share consumer: 40 messages are accepted, 30 come back, 20 are rejected. The others it keeps.
    share = ShareConsumer({**everywhere, "group.id": "jobs", "max.poll.records": 100, "share.acknowledgement.mode": "explicit"})
    share.subscribe(["orders"])
    messages = []
    while not messages:
        messages = [m for m in share.poll(1) or [] if not m.error()]
    how = [AcknowledgeType.ACCEPT] * 40 + [AcknowledgeType.RELEASE] * 30 + [AcknowledgeType.REJECT] * 20
    for message, what in zip(messages, how):
        share.acknowledge(message, what)
    share.commit_sync(10)

    def jobs(id):
        """The numbers about the share group, for both partitions together."""
        sums = {"deliveries": 0, "in_flight": 0, "lag": 0}
        for what, value in page_of(id).items():
            if what[0].startswith("acklog_share_") and what[1] == "jobs":
                name, *labels = what
                key = labels[-1] if name == "acklog_share_results_total" else name.removeprefix("acklog_share_").removesuffix("_total")
                sums[key] = sums.get(key, 0) + value
        return sums

    now = jobs(leader)
    check((now["accepted"], now["released"], now["rejected"]) == (40, 30, 20), "the page says what became of the messages of the share group")
    check(now["members"] == 1 and now["lag"] == 1000 - 60, "the share group has one member, and 940 messages left")
    share.close()
    wait_until("after the share consumer has closed, no message is out", lambda: jobs(leader)["in_flight"] == 0)
    now = jobs(leader)
    check(now["deliveries"] == sum(now[r] for r in ("accepted", "released", "rejected", "gap", "time_up", "consumer_gone")),
          f"every message that was handed out has one result ({now['deliveries']:.0f} in all, {now['consumer_gone']:.0f} of them came back because the consumer was gone)")

    # The leader is killed.
    gone = leader
    brokers.kill(gone)
    leader = brokers.leader()
    wait_until("after the leader was killed, one of the other two leads", lambda: who_leads() == [leader])
    page = page_of(leader)
    check((page["acklog_follower_up", str(gone)], page["acklog_follower_in_sync", str(gone)]) == (0, 0), "it says that the old leader is down")
    wait_until("the two that are left reach each other, and nobody else",
               lambda: all(reached_by(id) == set(brokers.running) - {id} for id in brokers.running))
    check(lag_on(leader) == left, "it knows how much the consumer has left")
    check(jobs(leader)["lag"] == 1000 - 60 and jobs(leader)["deliveries"] == 0, "it knows how much the share group has left, and it has not handed out anything itself")
    brokers.start()
    wait_until("the old leader is back, and has everything",
               lambda: (p := page_of(leader)).get(("acklog_follower_in_sync", str(gone))) == 1 and p.get(("acklog_follower_behind_changes", str(gone))) == 0)

    # The two that do not lead cannot reach each other. Nobody else notices that.
    one, other = (id for id in brokers.running if id != leader)
    wait_until("every broker reaches the two others", lambda: all(len(reached_by(id)) == 2 for id in brokers.running))
    brokers.wires[one, other].is_cut = brokers.wires[other, one].is_cut = True
    wait_until("when the connection between the two others is cut, their pages say so", lambda: (reached_by(one), reached_by(other)) == ({leader}, {leader}))
    check(reached_by(leader) == {one, other} and who_leads() == [leader], "the leader goes on, and reaches both")
    brokers.mend()
    wait_until("when it is back, every broker reaches the two others again", lambda: all(len(reached_by(id)) == 2 for id in brokers.running))
    consumer.close()
    for line in brokers.logged()[:20]:
        check(False, f"this is in the log of a broker: {line}")
finally:
    brokers.close()
sys.exit("something is wrong" if failed else 0)
