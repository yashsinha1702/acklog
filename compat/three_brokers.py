"""Starts three brokers that keep the same data, and kills and starts them on
command. The failover checks use it, and it is good for trying things out:

    go build -o acklog .                       in the folder above
    python three_brokers.py ../acklog          uses 127.0.0.1:9192 to 9194
    python three_brokers.py ../acklog 9292     other ports

The brokers show how they are doing on the ports that are ten higher, so the first one
does at http://127.0.0.1:9202/metrics.

It prints the addresses, and then it takes these commands, one per line:

    kill      kill the broker that leads, in the middle of whatever it is doing
    start     start every broker that is down
    freeze    stop the leader without killing it, so it does not notice that time goes by
    thaw      let it go on
    cut       cut the leader off from the other two; clients can still reach all three
    deafen    the leader hears nothing from the other two any more, but they still hear it
    hang      the disk of the leader does not answer any more (this needs Linux and strace)
    mend      put the network and the disk right again
    lose      kill a broker that does not lead, and delete everything that it has;
              after "start" it gets it back from the leader

At the end of the input (Ctrl-D) all of them are gone. The brokers keep their
data in a temporary folder, which is deleted then.
"""
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time


class Wire:
    """The way from one broker to another. It goes through this program, so it
    can be cut. Then everything that is sent gets lost, and nobody is told, as if
    somebody had pulled out a network cable."""

    def __init__(self, port):
        self.port = port  # where the other broker is
        self.back = None  # the wire in the other direction
        self.is_cut = False
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.address = f"127.0.0.1:{self.listener.getsockname()[1]}"
        threading.Thread(target=self.run, daemon=True).start()

    def run(self):
        while True:
            conn, _ = self.listener.accept()
            threading.Thread(target=self.connect, args=(conn,), daemon=True).start()

    def connect(self, conn):
        while self.is_cut:
            time.sleep(0.05)
        try:
            other = socket.create_connection(("127.0.0.1", self.port))
        except OSError:
            conn.close()  # the other broker is down
            return
        threading.Thread(target=self.back.carry, args=(other, conn), daemon=True).start()
        self.carry(conn, other)

    def carry(self, here, there):
        """Hands on what is sent, until one end hangs up or the wire is cut. A
        connection that was cut stays silent for good: a part of what was sent
        is missing, so the rest would make no sense."""
        there.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)  # do not keep small messages back
        try:
            while (data := here.recv(65536)) and not self.is_cut:
                there.sendall(data)
        except OSError:
            pass
        if not self.is_cut:
            for conn in here, there:
                try:
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass


class Brokers:
    """Three brokers of our own. Their IDs are 1, 2 and 3."""

    def __init__(self, program, port=9192, *flags):
        self.program = os.path.abspath(program)
        self.flags = flags
        self.ports = [port, port + 1, port + 2]
        self.addresses = [f"127.0.0.1:{p}" for p in self.ports]
        self.pages = {id: f"127.0.0.1:{self.ports[id - 1] + 10}" for id in (1, 2, 3)}  # see metrics.go
        self.wires = {(a, b): Wire(self.ports[b - 1]) for a in (1, 2, 3) for b in (1, 2, 3) if a != b}
        for (a, b), wire in self.wires.items():
            wire.back = self.wires[b, a]
        self.folder = tempfile.mkdtemp(prefix="acklog-three-")
        self.running = {}
        self.frozen = None
        self.strace = None  # the program that lets a disk hang, see hang
        self.told = {1: 0, 2: 0, 3: 0}  # how much of each broker's log logged has gone through
        self.start()

    def start(self):
        """Starts every broker that is not running, and returns their IDs."""
        down = [id for id in (1, 2, 3) if id not in self.running]
        for id in down:
            # Clients go straight to the brokers. The brokers go to each other
            # through the wires, so each of them has a list of its own.
            brokers = [self.addresses[b - 1] if b == id else self.wires[id, b].address for b in (1, 2, 3)]
            with open(os.path.join(self.folder, f"broker{id}.log"), "a") as log:
                self.running[id] = subprocess.Popen(
                    [self.program, "-id", str(id), "-brokers", ",".join(brokers), "-advertise", ",".join(self.addresses),
                     "-data", self.data(id), "-metrics", self.pages[id], *self.flags], stdout=log, stderr=log)
        return down

    def data(self, id):
        return os.path.join(self.folder, f"data{id}")

    def kill(self, id):
        broker = self.running.pop(id)
        broker.kill()
        broker.wait()

    def lose(self, id):
        """The computer of a broker is gone, and its disk with it."""
        self.kill(id)
        shutil.rmtree(self.data(id))

    def freeze(self, id):
        self.running[id].send_signal(signal.SIGSTOP)
        self.frozen = id

    def thaw(self):
        self.running[self.frozen].send_signal(signal.SIGCONT)
        self.frozen = None

    def cut(self, id):
        for between, wire in self.wires.items():
            wire.is_cut = id in between

    def deafen(self, id):
        for (_, to), wire in self.wires.items():
            wire.is_cut = to == id

    def hang(self, id):
        """Whatever the broker writes to its disk takes an hour from now on. strace
        holds up the system calls for that."""
        calls = "pwrite64,fsync,fdatasync"
        self.strace = subprocess.Popen(["strace", "-f", "-p", str(self.running[id].pid), "-o", os.devnull, "-e", f"trace={calls}",
                                        "-e", f"inject={calls}:delay_enter=3600000000"], stderr=subprocess.PIPE)
        self.strace.stderr.readline()  # it says when it has begun

    def mend(self):
        for wire in self.wires.values():
            wire.is_cut = False
        if self.strace:
            self.strace.send_signal(signal.SIGINT)
            self.strace.communicate()
            self.strace = None

    def leader(self):
        """Asks one broker after another who leads, until there is an answer."""
        deadline = time.time() + 60
        while time.time() < deadline:
            for id in self.running:
                if id != self.frozen and (leader := self.ask(id)):
                    return leader
            time.sleep(0.05)
        self.close()
        sys.exit("for a minute no broker has led")

    def ask(self, id):
        """Asks a broker who leads. This is a Metadata request, version 5, that
        names no topics. The leader is in the answer as the "controller"."""
        request = struct.pack(">hhih", 3, 5, 0, 0) + struct.pack(">ib", 0, 0)
        try:
            with socket.create_connection(("127.0.0.1", self.ports[id - 1]), timeout=5) as conn:
                conn.sendall(struct.pack(">i", len(request)) + request)
                stream = conn.makefile("rb")
                stream.read(12)  # size, correlation ID, throttle time

                def number():
                    return struct.unpack(">i", stream.read(4))[0]

                def text():
                    stream.read(max(0, struct.unpack(">h", stream.read(2))[0]))

                for _ in range(number()):
                    number(), text(), number(), text()  # a broker's ID, host, port and rack
                text()  # the name of the cluster
                leader = number()
                return leader if leader > 0 else None
        except (OSError, struct.error):
            return None  # it is down, or it was killed while it answered

    def logged(self):
        """What the brokers have logged since the last time, without what is part of
        the game."""
        usual = ("listening on", "showing how the broker is doing", "telling clients to connect", "leads (term", "does not lead any more", "cannot be reached",
                 "connected to broker", "has an empty folder", "votes from now on",
                 "connection reset by peer")  # this one is a client that did not wait for its answer
        lines = []
        for id in (1, 2, 3):
            with open(os.path.join(self.folder, f"broker{id}.log")) as log:
                new = log.readlines()[self.told[id]:]
            self.told[id] += len(new)
            lines += [f"broker {id}: {line.strip()}" for line in new if not any(u in line for u in usual)]
        return lines

    def close(self):
        self.mend()
        for id in list(self.running):
            self.kill(id)
        shutil.rmtree(self.folder, ignore_errors=True)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    brokers = Brokers(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 9192)
    try:
        print("broker", brokers.leader(), "leads, and the addresses are", ",".join(brokers.addresses), flush=True)
        for command in map(str.strip, sys.stdin):
            if command == "kill":
                leader = brokers.leader()
                brokers.kill(leader)
                print("killed", leader, flush=True)
            elif command == "start":
                print("started", *brokers.start() or ["none, all are up"], flush=True)
            elif command == "freeze":
                leader = brokers.leader()
                brokers.freeze(leader)
                print("froze", leader, flush=True)
            elif command == "thaw" and brokers.frozen:
                print("thawed", brokers.frozen, flush=True)
                brokers.thaw()
            elif command == "cut":
                leader = brokers.leader()
                brokers.cut(leader)
                print("cut off", leader, flush=True)
            elif command == "deafen":
                leader = brokers.leader()
                brokers.deafen(leader)
                print(leader, "does not hear the others", flush=True)
            elif command == "hang":
                leader = brokers.leader()
                brokers.hang(leader)
                print("the disk of", leader, "hangs", flush=True)
            elif command == "mend":
                brokers.mend()
                print("mended", flush=True)
            elif command == "lose":
                follower = next(id for id in brokers.running if id != brokers.leader())
                brokers.lose(follower)
                print("killed", follower, "and deleted its data", flush=True)
            elif command:
                print("the commands are kill, start, freeze, thaw, cut, deafen, hang, mend and lose", flush=True)
        for line in brokers.logged()[:20]:
            print(line, flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        brokers.close()
