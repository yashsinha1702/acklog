# acklog

A message broker that speaks the Kafka protocol, written from scratch in Go.
The name is *ack* + *log*: a log where every message is acknowledged on its
own.

The goal is that a normal Kafka client can talk to it without changes. The
part I care most about is **share groups** (KIP-932), the queue mode that
Kafka added in version 4: a message is locked for one consumer, acknowledged
on its own, and delivered again if that consumer fails.

## Where it is now

**Stage 1, step 3.** A client can connect, create topics and send messages.
Topics and messages are stored on disk and are still there after a restart.
Messages cannot be read back by a client yet; that is the next step.

It answers four requests:

| Request | Versions | What the client uses it for |
|---|---|---|
| `ApiVersions` | 0 to 4 | to ask which requests the broker supports |
| `Metadata` | 4 to 6 | to ask which brokers and topics exist |
| `CreateTopics` | 2 to 4 | to create topics |
| `Produce` | 3 to 7 | to send messages |

Real clients, used without changes (checked 15 Dec 2026):

| Client | Version | Connect, create and list topics | Send messages |
|---|---|---|---|
| kafkajs (Node.js) | 2.2.4 | yes | yes |
| kafka-python | 3.0.13 | yes | yes, with `enable_idempotence=False` |
| librdkafka (C), through `confluent-kafka` for Python | 2.16.0 | yes | not yet |

Why the two gaps:

- kafka-python by default asks the broker to spot batches that were sent
  twice (an "idempotent producer"). The broker cannot do that yet, and it
  says so instead of pretending.
- librdkafka only sends messages in the current format to a broker that also
  supports `Fetch`, which is the next step.

Not supported yet. These are refused with an error, not quietly ignored:

- more than one copy of a partition (a replication factor above 1)
- choosing which broker holds which partition
- topic configs, such as how long messages are kept
- more than 1000 partitions in one topic
- transactions, and messages in the formats older than record batches

Also, a topic is never created just because a client asked about it. Kafka
can be set up to do that; here the client is told the topic is unknown.

## How messages are stored

A topic is a folder, and each of its partitions is one file:

```
data/
  orders/
    0.log
    1.log
```

A producer sends messages packed into a *record batch*. The broker checks the
batch's checksum, writes the next free offset into its header and adds the
batch to the end of the partition's file. The messages inside are never
unpacked, so compressed batches are stored compressed. This is the same
format Kafka uses in its own log files.

What the broker promises:

- **A write it confirmed is on disk.** By default it waits for the disk
  (`fsync`) before it answers the producer. Start it with `-fsync=false` to
  skip the wait: faster, but a power cut can lose the last messages.
- **A crash cannot leave half a message behind.** At startup each file is
  read from the start and every batch's checksum is checked. A piece of a
  batch at the end is cut off; the producer was never told it was stored.
  A batch with a wrong checksum is cut off too, with everything after it,
  and the broker logs how many bytes it removed.
- **A crash cannot leave half a topic behind.** A new topic's folder is built
  under a temporary name and renamed when it is complete.

## Run it

You need [Go](https://go.dev/dl/) 1.24 or newer.

```
go run .           # start the broker on 127.0.0.1:9092, storing data in ./data
go test ./...      # run the tests
```

To try it with real clients, keep the broker running and use a second
terminal.

With Node.js:

```
cd compat
npm install
node connect.mjs      # the handshake; add --debug to see the request and the response
node topics.mjs       # create a topic and read it back
node produce.mjs      # send messages and check their offsets
```

With Python:

```
cd compat
pip install -r requirements.txt
python topics_librdkafka.py
python topics_kafka_python.py
python produce_kafka_python.py
python read_log.py ../data/<topic>/0.log     # print the messages in a log file
```

`read_log.py` uses kafka-python's own decoder, so it shows the file the way a
Kafka client sees it.

## The code

| File | What it does |
|---|---|
| `main.go` | reads the `-addr` flag and starts the server |
| `server.go` | accepts connections, reads one request at a time, sends the response |
| `wire.go` | turns bytes into numbers and strings, and back, the way Kafka defines them |
| `api_versions.go` | the `ApiVersions` request and its response |
| `metadata.go` | the `Metadata` request: which brokers and topics exist |
| `create_topics.go` | the `CreateTopics` request |
| `produce.go` | the `Produce` request: storing the messages a client sends |
| `topics.go` | the topics the broker keeps, as folders on disk, and the rules for topic names |
| `log.go` | the file behind one partition: adding batches, and checking the file at startup |
| `batch.go` | the header of a record batch, the unit in which messages arrive |
| `errors.go` | the error codes sent to clients |
| `*_test.go` | the tests, next to the code they test |
| `compat/` | scripts that run real clients against the broker |

The broker uses only Go's standard library.

### What happens to one request

1. The client opens a TCP connection. `Serve` accepts it and starts
   `handleConnection` for it.
2. Every Kafka message starts with 4 bytes that say how long it is.
   `readFrame` reads those 4 bytes, then exactly that many more.
3. `handleRequest` reads the header that every request starts with: which
   operation (the "api key"), which version of it, a correlation ID, and the
   client's name.
4. The api key picks the handler, for example `handleMetadata`. The handler
   reads the rest of the request and builds the response, starting with the
   same correlation ID, so the client can match the answer to its question.
5. `writeFrame` sends the response back with its length in front, and the
   loop waits for the next request.

## Plan

Stage 1, a single broker:

- [x] answer `ApiVersions`
- [x] `Metadata` and `CreateTopics`, so clients can see topics
- [x] `Produce`: write messages to a log file on disk
- [ ] `Fetch`: read them back
- [ ] spotting batches that a producer sent twice (idempotent producers)
- [ ] a benchmark

After that:

2. share groups (KIP-932)
3. several brokers, kept in sync with Raft
4. a verification stage that reports what was tested and what was not
5. running it like a real service: metrics, dashboards, load tests
6. a queue layer on top (retries, delays, dead letters) with a TypeScript SDK
