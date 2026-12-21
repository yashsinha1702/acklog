"""A proxy that stands between Kafka clients and the broker and loses answers.

It passes on everything a client sends and everything the broker answers,
with one exception: the answer to every third Produce request is thrown away,
and the client's connection is closed. The broker has stored those messages,
but the producer never hears of it. That is what a network does when a
connection breaks at the wrong moment. The producer connects again and sends
the same messages a second time.

Clients must come through the proxy, so the broker has to send them there:

    ./acklog -advertise 127.0.0.1:9093
    python lossy_proxy.py                                  listens on 127.0.0.1:9093, passes on to 127.0.0.1:9092
    python lossy_proxy.py 127.0.0.1:9093 127.0.0.1:9092 5  the same, but loses every fifth answer

The checks retry_librdkafka.py and retry_kafka_python.py start the proxy
themselves, and retry.mjs runs this file.
"""
import queue
import socket
import struct
import sys
import threading

PRODUCE = 0  # the api key of a Produce request


class LossyProxy:
    def __init__(self, listen="127.0.0.1:9093", broker="127.0.0.1:9092", lose_every=3, quiet=False):
        self.broker = host_and_port(broker)
        self.lose_every = lose_every
        self.quiet = quiet
        self.server = socket.create_server(host_and_port(listen))

        self.lock = threading.Lock()
        self.answers = 0  # answers to Produce requests that the broker has sent so far
        self.lost = 0     # how many of them were thrown away

    def start(self):
        """Serves clients in the background."""
        threading.Thread(target=self.serve, daemon=True).start()

    def close(self):
        self.server.close()

    def serve(self):
        """Takes connections until the proxy is closed."""
        while True:
            try:
                client, _ = self.server.accept()
            except OSError:
                return  # closed
            try:
                broker = socket.create_connection(self.broker)
            except OSError:
                client.close()  # no broker to pass anything on to
                continue

            # The broker answers a connection's requests in the order they
            # came, so a queue of the requests that still get an answer says
            # which request each answer belongs to.
            unanswered = queue.Queue()
            threading.Thread(target=self.pass_on_requests, args=(client, broker, unanswered), daemon=True).start()
            threading.Thread(target=self.pass_on_answers, args=(client, broker, unanswered), daemon=True).start()

    def pass_on_requests(self, client, broker, unanswered):
        try:
            while True:
                request = read_frame(client)
                if request is None:
                    break
                api_key = struct.unpack_from(">h", request, 4)[0]
                if not (api_key == PRODUCE and acks_of(request) == 0):  # with acks 0 there is no answer
                    unanswered.put(api_key)
                broker.sendall(request)
        except OSError:
            pass
        hang_up(client, broker)

    def pass_on_answers(self, client, broker, unanswered):
        try:
            while True:
                answer = read_frame(broker)
                if answer is None:
                    break
                if unanswered.get() == PRODUCE and self.loses_this_one():
                    break  # the broker has stored the messages, and the producer will never know
                client.sendall(answer)
        except OSError:
            pass
        hang_up(client, broker)

    def loses_this_one(self):
        with self.lock:
            self.answers += 1
            if self.answers % self.lose_every != 0:
                return False
            self.lost += 1
            if not self.quiet:
                print(f"lost the answer to Produce request number {self.answers}", flush=True)
            return True


def read_frame(connection):
    """Reads one request or answer: a 4-byte size and that many bytes. Returns
    None when the other side has closed the connection."""
    size = read_exactly(connection, 4)
    if size is None:
        return None
    rest = read_exactly(connection, struct.unpack(">i", size)[0])
    if rest is None:
        return None
    return size + rest


def read_exactly(connection, count):
    data = b""
    while len(data) < count:
        more = connection.recv(count - len(data))
        if not more:
            return None
        data += more
    return data


def acks_of(produce_request):
    """Finds the "acks" field of a Produce request (versions 3 to 8)."""
    position = 12  # after the size, the api key, the version and the correlation ID
    for _ in ("client ID", "transactional ID"):  # two strings: a 2-byte length, then the text
        length = struct.unpack_from(">h", produce_request, position)[0]
        position += 2 + max(length, 0)  # a length of -1 means there is no text
    return struct.unpack_from(">h", produce_request, position)[0]


def hang_up(*connections):
    """Closes connections in a way that also wakes a thread waiting on them."""
    for connection in connections:
        try:
            connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass  # it was closed already
        connection.close()


def host_and_port(address):
    host, port = address.rsplit(":", 1)
    return host, int(port)


if __name__ == "__main__":
    listen = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9093"
    broker = sys.argv[2] if len(sys.argv) > 2 else "127.0.0.1:9092"
    lose_every = int(sys.argv[3]) if len(sys.argv) > 3 else 3

    proxy = LossyProxy(listen, broker, lose_every)
    print(f"listening on {listen}, passing on to {broker}, losing 1 in {lose_every} answers to Produce requests", flush=True)
    try:
        proxy.serve()
    except KeyboardInterrupt:
        print(f"\n{proxy.lost} of {proxy.answers} answers to Produce requests were lost")
