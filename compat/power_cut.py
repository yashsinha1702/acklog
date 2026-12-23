"""Checks that nothing is lost when the power is cut, whatever the moment.

Nobody can cut the power a few hundred times. So this script does it on paper:

  1. It runs a broker and lets real clients work with it: they create topics,
     send messages, commit offsets, and take messages as a share group. They
     note what the broker has told them, and when.
  2. Meanwhile strace records every system call of the broker that changes a
     file: every write, every sync, every file that is made, renamed or
     deleted.
  3. Then the script picks a moment and works out how the disk may look if the
     power is cut right then. What was synced is there. Of everything else,
     any part can be missing.
  4. It starts a broker on such a disk. Everything that a client was told
     before that moment has to be there. Then it picks the next moment.

A broker that does not wait for the disk (-fsync=false) may lose the last
things that it has told its clients. But what is left has to fit together: no
holes in the messages, and no committed offset for a message that is gone.

It needs Linux and strace, and the program that it is to check:

    go build -o acklog .                             in the folder above
    python power_cut.py ../acklog                    60 power cuts
    python power_cut.py ../acklog 500                500 of them
    python power_cut.py ../acklog 500 7              the same, with other random choices
    python power_cut.py ../acklog 500 7 no-fsync     a broker that does not wait for the disk
"""
import collections
import logging
import os
import random
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, Producer, ShareConsumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

if len(sys.argv) < 2 or not shutil.which("strace"):
    sys.exit(__doc__)
program = os.path.abspath(sys.argv[1])
cuts = int(sys.argv[2]) if len(sys.argv) > 2 else 60
seed = int(sys.argv[3]) if len(sys.argv) > 3 else 1
fsync = "no-fsync" not in sys.argv
port = 9292
address = f"127.0.0.1:{port}"
work = tempfile.mkdtemp(prefix="acklog-power-")
data = os.path.join(work, "data")

quiet = logging.getLogger("clients")
quiet.addHandler(logging.NullHandler())
quiet.propagate = False


# ---- a broker ----

def start_broker(folder, *trace):
    """Starts a broker and waits until it answers. Returns None if it does not start."""
    log = open(os.path.join(work, "broker.log"), "w")
    process = subprocess.Popen([*trace, program, "-addr", address, "-data", folder, "-journal-size", "1", "-group-delay", "0s", f"-fsync={str(fsync).lower()}"],
                               stdout=log, stderr=log)
    for _ in range(1000):
        if process.poll() is not None:
            return None
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return process
        except OSError:
            time.sleep(0.01)
    sys.exit("the broker does not answer")


def broker_log():
    with open(os.path.join(work, "broker.log")) as lines:
        return lines.read()


# ---- part 1: clients at work ----

told = []  # (when, what, details): everything that the broker has told a client
lock = threading.Lock()


def note(what, *details):
    with lock:
        told.append((time.time(), what, details))


def clients_at_work(seconds):
    settings = {"bootstrap.servers": address, "logger": quiet}
    admin = AdminClient(settings)
    stop = threading.Event()

    def create(name, partitions):
        admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])[name].result(timeout=10)
        note("topic", name, partitions)

    create("orders", 3)
    create("jobs", 1)

    def send(name, topic, partitions, size, idempotent):
        """Sends numbered messages, some of them one at a time and some in bigger batches."""
        choose = random.Random(name)
        producer = Producer({**settings, "enable.idempotence": idempotent, "linger.ms": 1})
        number = 0

        def confirmed(error, message):
            if not error:
                note("message", message.topic(), message.partition(), message.offset(), message.value())

        while not stop.is_set():
            for _ in range(choose.choice([1, 1, 5, 50])):
                value = f"{name} {number} ".encode() + b"x" * choose.randrange(size)
                producer.produce(topic, value=value, partition=number % partitions, on_delivery=confirmed)
                number += 1
            producer.flush(10)
            time.sleep(0.005)
        producer.flush(10)

    def read():
        """A member of a consumer group that commits all the time."""
        consumer = Consumer({**settings, "group.id": "readers", "enable.auto.commit": False, "auto.offset.reset": "earliest"})
        consumer.subscribe(["orders"])
        while not stop.is_set():
            message = consumer.poll(0.2)
            if message is None or message.error():
                continue
            try:
                for at in consumer.commit(message, asynchronous=False):
                    note("commit", at.topic, at.partition, at.offset)
            except KafkaException:
                pass  # its partitions were just given to another member
        consumer.close()

    def take():
        """A member of a share group that says for every message that it is done."""
        consumer = ShareConsumer({**settings, "group.id": "workers", "max.poll.records": 20})
        consumer.subscribe(["jobs"])
        while not stop.is_set():
            taken = [m for m in consumer.poll(0.2) or [] if not m.error()]
            if taken and set(consumer.commit_sync().values()) == {None}:
                for message in taken:
                    note("finished", message.partition(), message.offset())
        consumer.close()

    def create_more():
        number = 0
        while not stop.is_set():
            create(f"topic-{number}", 1 + number % 4)
            note_offset = Producer({**settings, "linger.ms": 0})
            note_offset.produce(f"topic-{number}", value=f"first of {number}".encode(), partition=0, on_delivery=lambda error, m: error or note(
                "message", m.topic(), m.partition(), m.offset(), m.value()))
            note_offset.flush(10)
            number += 1
            time.sleep(0.3)

    threads = [threading.Thread(target=target, args=args) for target, args in [
        (send, ("a", "orders", 3, 4000, True)), (send, ("b", "orders", 3, 4000, False)), (send, ("c", "jobs", 1, 300, True)),
        (read, ()), (take, ()), (create_more, ())]]
    for thread in threads:
        thread.start()
    time.sleep(seconds)
    stop.set()
    for thread in threads:
        thread.join()


# ---- part 2: what the broker did to the disk ----

Call = collections.namedtuple("Call", "start end name args result")


def read_trace(path):
    """Reads what strace has written: a list of system calls, in the order in which they began."""
    calls, unfinished = [], {}
    with open(path, "rb") as lines:
        for line in lines:
            parts = re.match(rb"(\d+) +(\d+\.\d+) (.*)\n", line, re.S)
            if not parts:
                continue  # the last line can be cut off
            thread, when, rest = parts[1], float(parts[2]), parts[3]
            if rest.endswith(b"<unfinished ...>"):
                unfinished[thread] = len(calls)
                calls.append((when, rest[:-len(b"<unfinished ...>")]))
                continue
            resumed = re.match(rb"<\.\.\. \w+ resumed>", rest)
            if resumed:
                place = unfinished.pop(thread)
                began, first_half = calls[place]
                calls[place] = finished_call(began, when, first_half + rest[resumed.end():])
            elif rest[:1] not in b"-+":  # not a signal, and not the end of a thread
                calls.append(finished_call(when, None, rest))
    return [call for call in calls if isinstance(call, Call) and call.result >= 0]


def finished_call(start, end, text):
    name, args, result, took = re.match(rb"(\w+)\((.*)\)\s+= (-?\d+).*?(?:<([\d.]+)>)?$", text, re.S).groups()
    return Call(start, max(start + float(took or 0), end or 0), name.decode(), args, int(result))


def unhex(text):
    return bytes.fromhex(text.replace(b"\\x", b"").decode())


class File:
    """A file or a folder, whatever its name is at the moment. It keeps everything that was done to it."""

    def __init__(self, is_folder=False):
        self.is_folder = is_folder
        self.changes = []  # (start, end, what was done)
        self.syncs = []    # (start, end)

    def at(self, moment):
        """What was done before the moment: the part that the disk has for sure, and the rest."""
        synced = max([start for start, end in self.syncs if end <= moment], default=0)
        sure = [what for _, end, what in self.changes if end <= synced]
        maybe = [what for start, end, what in self.changes if end > synced and start <= moment]
        return sure, maybe


def replay(calls):
    """Goes through the system calls and sorts them by file. Returns the folder that the data folder was made in."""
    root = File(is_folder=True)
    names = {os.path.dirname(data): root}  # path -> File, as the broker sees it
    open_files = {}       # file descriptor -> [File, position]

    def folder_of(path):
        return names.get(os.path.dirname(path))

    for call in sorted(calls, key=lambda c: c.end if c.name == "openat" else c.start):
        paths = [unhex(p).decode() for p in re.findall(rb'"((?:\\x[0-9a-f]{2})*)"', call.args)] if call.name in (
            "openat", "mkdirat", "renameat", "unlinkat") else []
        if call.name == "openat":
            path = paths[0]
            if path not in names and folder_of(path) and b"O_CREAT" in call.args:
                names[path] = File()
                folder_of(path).changes.append((call.start, call.end, ("name", os.path.basename(path), names[path])))
            if path in names:
                open_files[call.result] = [names[path], 0]
                if b"O_TRUNC" in call.args:
                    names[path].changes.append((call.start, call.end, ("cut", 0)))
            else:
                open_files.pop(call.result, None)
        elif call.name == "mkdirat" and folder_of(paths[0]):
            names[paths[0]] = File(is_folder=True)
            folder_of(paths[0]).changes.append((call.start, call.end, ("name", os.path.basename(paths[0]), names[paths[0]])))
        elif call.name == "renameat" and folder_of(paths[0]):
            names[paths[1]] = names.pop(paths[0])
            folder_of(paths[0]).changes.append((call.start, call.end, ("rename", os.path.basename(paths[0]), os.path.basename(paths[1]), names[paths[1]])))
        elif call.name == "unlinkat" and folder_of(paths[0]):
            names.pop(paths[0], None)
            folder_of(paths[0]).changes.append((call.start, call.end, ("unlink", os.path.basename(paths[0]))))
        elif call.name in ("pwrite64", "write", "fsync", "ftruncate", "close"):
            number = int(re.match(rb"\d+", call.args)[0])
            if number not in open_files:
                continue  # a connection to a client, for example
            file, position = open_files[number]
            if call.name == "close":
                del open_files[number]
            elif call.name == "fsync":
                file.syncs.append((call.start, call.end))
            elif call.name == "ftruncate":
                file.changes.append((call.start, call.end, ("cut", int(call.args.split(b",")[1]))))
            else:
                contents = unhex(re.search(rb'"((?:\\x[0-9a-f]{2})*)"', call.args)[1])
                if call.name == "pwrite64":
                    position = int(call.args.rsplit(b",", 1)[1])
                else:
                    open_files[number][1] += len(contents)
                file.changes.append((call.start, call.end, ("write", position, contents)))
    return root


def all_folders(folder):
    yield folder
    for _, _, what in folder.changes:
        if what[0] == "name" and what[2].is_folder:
            yield from all_folders(what[2])


# ---- part 3: a disk after a power cut ----

PAGE = 4096  # what a disk writes is written in pages; each of them can be there or not


def contents_after(file, moment, choose):
    """What may be in a file after a power cut at the given moment."""
    sure, maybe = file.at(moment)
    contents = bytearray()

    def write(position, piece):
        if len(contents) < position:
            contents.extend(bytes(position - len(contents)))
        contents[position:position + len(piece)] = piece

    for what in sure:
        if what[0] == "write":
            write(*what[1:])
        else:
            del contents[what[1]:]

    # Of what was not synced, any page can have made it to the disk.
    likely = choose.choice([0, 0.5, 0.9, 1])
    for what in maybe:
        if what[0] == "cut":
            if choose.random() < likely:
                del contents[what[1]:]
            continue
        _, position, piece = what
        done = 0
        while done < len(piece):
            size = min(PAGE - (position + done) % PAGE, len(piece) - done)
            if choose.random() < likely:
                write(position + done, piece[done:done + size])
            elif choose.random() < 0.3:  # the file has grown, and what should be there is not
                write(position + done, bytes(size))
            done += size
    return bytes(contents)


def names_after(folder, moment, choose):
    """Which names may be in a folder after a power cut, and for which files."""
    sure, maybe = folder.at(moment)
    names = {}
    likely = choose.choice([0, 0.5, 0.5, 1])
    for what in sure + [what for what in maybe if choose.random() < likely]:
        if what[0] == "name":
            names[what[1]] = what[2]
        elif what[0] == "rename":
            names.pop(what[1], None)
            names[what[2]] = what[3]
        else:
            names.pop(what[1], None)
    return names


def build_disk(folder, path, moment, choose):
    os.makedirs(path)
    for name, file in names_after(folder, moment, choose).items():
        if file.is_folder:
            build_disk(file, os.path.join(path, name), moment, choose)
        else:
            with open(os.path.join(path, name), "wb") as f:
                f.write(contents_after(file, moment, choose))


# ---- part 4: is everything there? ----

def problems_on(disk, moment):
    """Starts a broker on a disk, and returns what is wrong with what it has."""
    broker = start_broker(disk)
    if broker is None:
        return [f"the broker does not start: {broker_log().strip()}"]
    try:
        return list(what_is_wrong(moment))
    finally:
        broker.kill()
        broker.wait()


def what_is_wrong(moment):
    """Without fsync, things may be missing here. But they may not be wrong."""
    before = collections.defaultdict(list)
    for when, what, details in told:
        if when <= moment:
            before[what].append(details)
    settings = {"bootstrap.servers": address, "logger": quiet, "group.id": "readers"}

    topics = {name: len(topic.partitions) for name, topic in AdminClient(settings).list_topics(timeout=10).topics.items()}
    for name, partitions in before["topic"]:
        if topics.get(name) != partitions and (fsync or name in topics):
            yield f"topic {name} was created with {partitions} partitions, and now it has {topics.get(name)}"

    # Read everything that there is.
    consumer = Consumer({**settings, "enable.auto.commit": False, "enable.partition.eof": True, "auto.offset.reset": "error",
                         "fetch.wait.max.ms": 10})
    partitions = [TopicPartition(name, i, OFFSET_BEGINNING) for name, count in topics.items() for i in range(count)]
    stored, open_partitions = {}, len(partitions)
    consumer.assign(partitions)
    deadline = time.time() + 30
    while open_partitions and time.time() < deadline:
        for message in consumer.consume(5000, 0.2):
            if message.error():
                open_partitions -= 1  # the end of a partition
            else:
                stored[message.topic(), message.partition(), message.offset()] = message.value()
    if open_partitions:
        yield "the messages cannot be read to the end"
    for topic, partition, offset, value in before["message"]:
        found = stored.get((topic, partition, offset))
        if found != value and (fsync or found):
            yield f"{topic} partition {partition} offset {offset} was stored as {value[:20]}, and now it is {(found or b'gone')[:20]}"
    ends = collections.Counter((topic, partition) for topic, partition, _ in stored)
    for topic, partition, offset in stored:
        if offset >= ends[topic, partition]:
            yield f"{topic} partition {partition} has a hole: there are {ends[topic, partition]} messages, and one has offset {offset}"

    # The producers "a" and "c" number their batches, so nothing of theirs may be there twice.
    counts = collections.Counter((key[0], value) for key, value in stored.items() if value[:1] in b"ac")
    twice = [value[:20] for (_, value), count in counts.items() if count > 1]
    if twice:
        yield f"{len(twice)} messages are stored twice, such as {twice[0]}"

    # Offsets only ever grow in this group, so what was committed last counts.
    committed = {}
    for topic, partition, offset in before["commit"]:
        committed[topic, partition] = max(offset, committed.get((topic, partition), 0))
    if committed:
        for at in consumer.committed([TopicPartition(*key) for key in committed], timeout=10):
            if at.offset < committed[at.topic, at.partition] and fsync:
                yield f"offset {committed[at.topic, at.partition]} was committed for {at.topic} partition {at.partition}, and now it is {at.offset}"
            if at.offset > ends[at.topic, at.partition]:
                yield f"offset {at.offset} is committed for {at.topic} partition {at.partition}, and that ends at {ends[at.topic, at.partition]}"
    consumer.close()

    # A message that a member of the share group has finished never comes again.
    finished = set(before["finished"])
    if finished:
        member = ShareConsumer({**settings, "group.id": "workers"})
        member.subscribe(["jobs"])
        came, quiet_polls = set(), 0
        while quiet_polls < 2:
            taken = [(m.partition(), m.offset()) for m in member.poll(0.5) or [] if not m.error()]
            came.update(taken)
            quiet_polls = 0 if taken else quiet_polls + 1
        member.close()
        if came & finished and fsync:
            yield f"{len(came & finished)} messages came again that a member of the share group had finished"
        # And all others do come. For the 20 that the member had last, it may just have been waiting for the answer.
        never_came = {(partition, offset) for topic, partition, offset in stored if topic == "jobs"} - came - finished
        if len(never_came) > 20:
            yield f"{len(never_came)} messages did not come to the share group, and nobody has finished them"


# ---- all together ----

try:
    print("clients are at work, and every system call of the broker is recorded ...", flush=True)
    trace = os.path.join(work, "trace")
    broker = start_broker(data, "strace", "-f", "-o", trace, "-ttt", "-T", "-xx", "-s", "100000000", "--signal=none", "-e",
                          "trace=openat,mkdirat,renameat,unlinkat,pwrite64,write,fsync,ftruncate,close")
    started = time.time()
    clients_at_work(seconds=12)
    subprocess.run(["pkill", "-KILL", "-P", str(broker.pid)])
    broker.wait()

    calls = read_trace(trace)
    os.remove(trace)
    root = replay(calls)
    counts = collections.Counter(what for _, what, _ in told)
    syscalls = collections.Counter(call.name for call in calls)
    print(f"the clients were told: {dict(counts)}")
    print(f"the broker made {syscalls['fsync']} syncs, {syscalls['renameat']} checkpoints and {syscalls['unlinkat']} deletions")
    if syscalls["renameat"] < 3:
        sys.exit("FAILED: there were hardly any checkpoints, so this would not mean much")

    # Most of the time the broker writes to a file or waits for it. Files that
    # are made, renamed and deleted are rarer, and so are syncs of a folder. A
    # mistake would show in the middle of those, so they get two thirds of the cuts.
    choose = random.Random(seed)
    folder_syncs = [(start + end) / 2 for folder in all_folders(root) for start, end in folder.syncs]
    names = [t for folder in all_folders(root) for start, end, _ in folder.changes for t in (start, end)]
    contents = [t for call in calls if call.name in ("fsync", "pwrite64") and call.start > started for t in (call.start, call.end)]
    failed = 0
    for number in range(1, cuts + 1):
        moment = choose.choice([folder_syncs, names, contents][number % 3])
        if number % 3:
            moment += choose.choice([-1, 1]) * 10 ** choose.uniform(-6, -2)
        disk = os.path.join(work, "disk")
        build_disk(root, disk, moment, choose)
        problems = problems_on(os.path.join(disk, "data"), moment)
        shutil.rmtree(disk)
        for problem in problems[:5]:
            print(f"FAILED power cut {number}, {moment - started:.6f} seconds in: {problem}", flush=True)
        failed += bool(problems)
        if number % 50 == 0:
            print(f"{number} power cuts, {failed} of them went wrong", flush=True)
        if failed == 3:
            break  # that is enough to know
    print("OK    " if not failed else "FAILED", f"{number} power cuts, and after {failed} of them",
          "something was missing that a client was told is stored" if fsync else "what was left did not fit together")
finally:
    shutil.rmtree(work, ignore_errors=True)
sys.exit(1 if failed else 0)
