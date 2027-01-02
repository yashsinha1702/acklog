"""Breaks three brokers in one way after another, and looks which alarms ring. It has to be
the right ones, and no others. In the end it looks whether all charts have something to show.
The alarms and the charts are those in ../monitoring. So this needs the program of Prometheus
(https://prometheus.io/download/):

    go build -o acklog .                                      in the folder above
    python monitoring.py ../acklog ~/prometheus/prometheus    takes about 15 minutes

The alarms wait for minutes, so that nobody is called for something that goes away by itself.
Here Prometheus does everything six times as fast, or this would take much longer. The brokers
run at their usual speed.

Real clients work with the brokers all the time. If there is strace, a disk hangs, too.
"""
import http.server
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request

from confluent_kafka import AcknowledgeType, Consumer, Producer, ShareConsumer
from confluent_kafka.admin import AdminClient, NewTopic

from three_brokers import Brokers

FASTER = 6
SETTINGS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "monitoring")
ADDRESS = "127.0.0.1:9190"  # where Prometheus will be

failed = False
quiet = logging.getLogger("clients")  # librdkafka says that a broker is gone, and that share groups are a preview
quiet.addHandler(logging.NullHandler())
quiet.propagate = False


def check(ok, what):
    global failed
    print("OK    " if ok else "FAILED", what, flush=True)
    failed = failed or not ok


# ---- Prometheus ----


def faster(text):
    """Makes all times in one of its files shorter: 30s, [5m], 3 * 24 * 3600 and so on."""
    seconds = {"s": 1, "m": 60, "h": 3600}
    text = re.sub(r"\b(\d+)([smh])\b", lambda time: f"{int(time[1]) * seconds[time[2]] * 1000 // FASTER}ms", text)
    for other in "3 * 24 * 3600", "acklog_disk_waiting_seconds > 10":
        assert other in text or "alert:" not in text, f"the alarms do not say {other} any more"
        text = text.replace(other, f"{other} / {FASTER}")
    return text


def start_prometheus(program, pages):
    """Starts it with the real settings. Only the addresses of the pages are ours."""
    for name in "prometheus.yml", "alarms.yml":
        with open(os.path.join(SETTINGS, name)) as file:
            text = faster(file.read())
        for id, page in pages.items():
            text = text.replace(f"[broker{id}:9101]", f"[{page}]")
        if name == "prometheus.yml":
            for id in MadeUp.brokers:
                text += f"""
      - targets: [{MadeUp.address}]
        labels: {{instance: broker {id}, broker: "{id}", __metrics_path__: /{id}}}"""
        with open(os.path.join(folder, name), "w") as file:
            file.write(text)
    log = open(os.path.join(folder, "log"), "w")
    running = subprocess.Popen([os.path.expanduser(program), "--config.file", os.path.join(folder, "prometheus.yml"),
                                "--storage.tsdb.path", os.path.join(folder, "data"), "--web.listen-address", ADDRESS], stdout=log, stderr=log)
    deadline = time.time() + 20
    while time.time() < deadline and running.poll() is None:
        try:
            ringing()
            return running
        except OSError:
            time.sleep(0.1)
    running.kill()
    with open(os.path.join(folder, "log")) as log:
        sys.exit("Prometheus does not start:\n" + log.read())


def ask(query):
    """Asks Prometheus for something, and returns the results for all labels."""
    with urllib.request.urlopen(f"http://{ADDRESS}/api/v1/query?" + urllib.parse.urlencode({"query": query}), timeout=5) as answer:
        return json.load(answer)["data"]["result"]


def ringing():
    """The alarms that ring now, like "BrokerDown 2" or "GroupFallsBehind billing". Those about
    disks do not count here. The disks of the real brokers may fill up because of something else
    on this computer, and for the others there is MadeUp.rang."""
    names = set()
    for labels in (alarm["metric"] for alarm in ask('ALERTS{alertstate="firing"}')):
        about = labels.get("group") or labels.get("broker") or ""
        if labels["alertname"] == "BrokersCannotTalk":
            about = labels["instance"].removeprefix("broker ") + "-" + about
        if labels["alertname"] not in ("DiskFillsUp", "DiskAlmostFull"):
            names.add(f"{labels['alertname']} {about}".strip())
        elif int(about) in MadeUp.brokers:
            MadeUp.rang.setdefault(f"{labels['alertname']} {about}", time.time() - MadeUp.began)
    return names


def charts_without_numbers():
    """The titles of the charts that have nothing to show."""
    with open(os.path.join(SETTINGS, "grafana", "acklog.json")) as file:
        panels = json.load(file)["panels"]
    return [panel["title"] for panel in panels for chart in panel.get("targets", [])
            if not ask(chart["expr"].replace("$__rate_interval", "20s"))]


class MadeUp(http.server.BaseHTTPRequestHandler):
    """The pages of three more brokers, which do not exist. Nobody wants to have a disk filled up
    for a test, so these pages only say so. All that happens next to the other accidents."""

    brokers = 4, 5, 6
    address = "127.0.0.1:9191"
    began = None  # since when something is going on with these disks
    rang = {}  # which alarms there were about them, and after how many seconds

    def do_GET(self):
        free = 1e12
        seconds = time.time() - self.began if self.began else 0
        if self.path == "/4":
            free -= 1e9 * seconds  # it fills up
        elif self.path == "/5" and self.began:
            free = 5e8  # somebody has put something big there
        elif self.path == "/6":
            free -= 1e9 * min(seconds, 10 * 60 / FASTER)  # a lot of messages, for ten minutes
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(f"acklog_disk_free_bytes {free:.0f}\n".encode())

    def log_message(self, *_):
        pass


# ---- the clients ----

stop = False
billing_reads = True  # the consumer group does its work
mails_works = True  # the share group can finish its messages


def send():
    producer = Producer({**everywhere, "linger.ms": 5})
    while not stop:
        try:
            producer.produce("orders", b"hello")
        except BufferError:
            pass  # there is no leader right now
        producer.poll(0.02)


def read():
    consumer = None
    while not stop:
        if billing_reads and not consumer:
            consumer = Consumer({**everywhere, "group.id": "billing", "auto.offset.reset": "earliest", "auto.commit.interval.ms": 500})
            consumer.subscribe(["orders"])
        elif not billing_reads and consumer:
            consumer.close()
            consumer = None
        elif consumer:
            consumer.poll(0.1)
        else:
            time.sleep(0.1)
    if consumer:
        consumer.close()


def share():
    consumer = ShareConsumer({**everywhere, "group.id": "mails", "share.acknowledgement.mode": "explicit"})
    consumer.subscribe(["orders"])
    while not stop:
        for message in consumer.poll(0.1) or []:
            if not message.error():
                consumer.acknowledge(message, AcknowledgeType.ACCEPT if mails_works else AcknowledgeType.RELEASE)
    consumer.close()


# ---- the accidents ----


def described(alarms):
    return ", ".join(f"{name} after {seconds:.0f} s" for name, seconds in sorted(alarms.items(), key=lambda a: a[1])) or "no alarm rings"


def watch(what, *wanted, minutes=6):
    """Waits for so many of the minutes of Prometheus. In this time the wanted alarms have to
    ring, and no other ones."""
    began, rang = time.time(), {}
    while time.time() - began < minutes * 60 / FASTER:
        for name in ringing():
            rang.setdefault(name, time.time() - began)
        time.sleep(0.2)
    check(set(rang) == set(wanted), f"{what}: {described(rang)}")
    for name in set(wanted) - set(rang):
        print("       missing:", name)


def wait_until_quiet():
    """Waits until no alarm rings any more, and the clients have found the leader again and
    done everything that was left."""
    began = time.time()
    while ringing() or messages_left() > 100:
        if time.time() - began > 180:
            sys.exit(f"after three minutes these alarms still ring: {ringing()}, and there are {messages_left()} messages left")
        time.sleep(0.2)


def messages_left():
    """How many messages the groups still have to read, going by the page of the leader."""
    with urllib.request.urlopen(f"http://{brokers.pages[brokers.leader()]}/metrics", timeout=5) as answer:
        lines = answer.read().decode().splitlines()
    return sum(float(line.split()[-1]) for line in lines if line.startswith(("acklog_group_lag{", "acklog_share_lag{")))


def both_ways(a, b):
    return f"BrokersCannotTalk {a}-{b}", f"BrokersCannotTalk {b}-{a}"


def accidents():
    global billing_reads, mails_works
    watch("nothing is wrong", minutes=12)
    MadeUp.began = time.time()

    leader = brokers.leader()
    brokers.kill(leader)
    watch("the leader is killed", f"BrokerDown {leader}")
    brokers.start()
    wait_until_quiet()

    leader = brokers.leader()
    other = leader % 3 + 1
    brokers.kill(leader)
    brokers.kill(other)
    watch("two of three are killed", f"BrokerDown {leader}", f"BrokerDown {other}", "NothingCanBeStored")
    brokers.start()
    wait_until_quiet()

    leader = brokers.leader()
    brokers.freeze(leader)
    watch("the leader is frozen", f"BrokerDown {leader}")
    brokers.thaw()
    wait_until_quiet()

    leader = brokers.leader()
    a, b = (id for id in (1, 2, 3) if id != leader)
    brokers.cut(a)
    watch("another broker is cut off", *both_ways(a, b), *both_ways(a, leader), f"BrokerBehind {a}")
    brokers.mend()
    wait_until_quiet()

    leader = brokers.leader()
    a, b = (id for id in (1, 2, 3) if id != leader)
    brokers.wires[a, b].is_cut = brokers.wires[b, a].is_cut = True
    watch("two brokers that do not lead cannot reach each other", *both_ways(a, b))
    brokers.mend()
    wait_until_quiet()

    if shutil.which("strace"):
        leader = brokers.leader()
        brokers.hang(leader)
        watch("the disk of the leader hangs", f"DiskSlow {leader}", f"BrokerBehind {leader}")
        brokers.mend()
        wait_until_quiet()

        other = brokers.leader() % 3 + 1
        brokers.hang(other)
        watch("the disk of another broker hangs", f"DiskSlow {other}", f"BrokerBehind {other}")
        brokers.mend()
        wait_until_quiet()

    brokers.lose(brokers.leader() % 3 + 1)
    brokers.start()
    watch("another broker gets a new disk")

    for _ in range(5):
        brokers.kill(brokers.leader())
        brokers.leader()
        brokers.start()
        time.sleep(1)
    watch("the leader is killed five times, and is there again at once", "LeaderKeepsChanging")
    wait_until_quiet()

    billing_reads = False
    watch("nobody reads for a consumer group any more", "GroupFallsBehind billing", minutes=14)
    billing_reads = True
    wait_until_quiet()

    mails_works = False
    watch("the consumers of a share group cannot finish anything", "MessagesGivenUp mails", minutes=10)
    mails_works = True

    check(set(MadeUp.rang) == {"DiskFillsUp 4", "DiskAlmostFull 5"},
          f"meanwhile one disk fills up, one is almost full, and one gets a lot for ten minutes: {described(MadeUp.rang)}")
    empty = charts_without_numbers()
    check(not empty, f"all charts have something to show{', but not these: ' if empty else ''}{', '.join(empty)}")


if len(sys.argv) < 3:
    sys.exit(__doc__)
brokers, clients, prometheus, folder = None, [], None, tempfile.mkdtemp(prefix="acklog-monitoring-")
try:
    host, port = MadeUp.address.split(":")
    made_up = http.server.ThreadingHTTPServer((host, int(port)), MadeUp)
    threading.Thread(target=made_up.serve_forever, daemon=True).start()
    brokers = Brokers(sys.argv[1])
    everywhere = {"bootstrap.servers": ",".join(brokers.addresses), "logger": quiet, "socket.timeout.ms": 60000 // FASTER}
    brokers.leader()
    admin = AdminClient(everywhere)
    admin.create_topics([NewTopic("orders", 2, 3)])["orders"].result(timeout=10)
    for work in send, read, share:
        clients.append(threading.Thread(target=work, daemon=True))
        clients[-1].start()
    prometheus = start_prometheus(sys.argv[2], brokers.pages)
    accidents()
finally:
    stop = True
    for client in clients:
        client.join(30)  # they say goodbye to the brokers, so those have to be there still
    if prometheus:
        prometheus.kill()
        prometheus.wait()
    if brokers:
        brokers.close()
    shutil.rmtree(folder, ignore_errors=True)
sys.exit(failed)
