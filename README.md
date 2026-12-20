# acklog

A message broker that speaks the Kafka protocol, written from scratch in Go.
The name is *ack* + *log*: a log where every message is acknowledged on its
own.

The goal is that a normal Kafka client can talk to it without changes. The
part I care most about is **share groups** (KIP-932), the queue mode that
Kafka added in version 4: a message is locked for one consumer, acknowledged
on its own, and delivered again if that consumer fails.

## Where it is now

**Stage 1, step 5.** A client can connect, create topics, send messages and
read them back. Topics and messages are stored on disk and are still there
after a restart. Producers that send at the same moment share the wait for
the disk, and there are benchmarks that show what that is worth.

It answers six requests:

| Request | Versions | What the client uses it for |
|---|---|---|
| `ApiVersions` | 0 to 4 | to ask which requests the broker supports |
| `Metadata` | 4 to 6 | to ask which brokers and topics exist |
| `CreateTopics` | 2 to 4 | to create topics |
| `Produce` | 3 to 7 | to send messages |
| `Fetch` | 4 to 6 | to read messages |
| `ListOffsets` | 2 to 3 | to ask where a partition starts and ends |

Real clients, used without changes (checked 20 Dec 2026):

| Client | Version | Topics | Send messages | Read messages |
|---|---|---|---|---|
| kafkajs (Node.js) | 2.2.4 | yes | yes | not yet |
| kafka-python | 3.0.13 | yes | yes, with `enable_idempotence=False` | yes, a partition at a time |
| librdkafka (C), through `confluent-kafka` for Python | 2.16.0 | yes | yes | yes, a partition at a time |

Messages sent by one client are read correctly by the others, including
compressed ones.

Why the gaps:

- **Consumer groups are missing.** In a group, the broker shares a topic's
  partitions out between the consumers and remembers how far each has read.
  kafkajs's consumer always uses a group, so it cannot read yet. The other
  two can also read a partition directly, and that works.
- **Spotting a batch that was sent twice is missing.** kafka-python asks for
  this by default (an "idempotent producer"). The broker cannot do it yet,
  and says so instead of pretending.

Not supported yet. These are refused with an error, not quietly ignored:

- more than one copy of a partition (a replication factor above 1)
- choosing which broker holds which partition
- topic configs, such as how long messages are kept
- more than 1000 partitions in one topic
- transactions, and messages in the formats older than record batches
- finding the first message written after a point in time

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
- **A consumer is only shown messages that are on disk.** A batch that is
  written but that the disk has not confirmed yet stays hidden. So a consumer
  never reads a message that a power cut then takes away.
- **A crash cannot leave half a message behind.** At startup each file is
  read from the start and every batch's checksum is checked. A piece of a
  batch at the end is cut off; the producer was never told it was stored.
  A batch with a wrong checksum is cut off too, with everything after it,
  and the broker logs how many bytes it removed. Then it waits for the disk
  once, so that everything left in the file is safe before anyone reads it.
- **A crash cannot leave half a topic behind.** A new topic's folder is built
  under a temporary name and renamed when it is complete.

### Sharing the wait for the disk

Waiting for the disk is the slow part of storing a message, so producers
share it. While one producer's batch waits for the disk, batches from other
producers are written to the file straight away, and the next sync covers all
of them at once. A producer is answered when a sync that began after its
batch was written has finished. The busier a partition is, the more batches
each sync covers. Databases do the same with their logs and call it *group
commit*.

## How messages are read

A consumer asks for a partition's messages from an offset onward. The broker
keeps a list of where every batch starts in the file, finds the batch that
holds that offset, and sends the batches from there on, byte for byte as they
are stored.

A consumer that has read everything asks again and is not answered straight
away. The broker holds the request until a producer sends something, or until
the time limit the consumer gave runs out. So a new message reaches a waiting
consumer at once, and an idle consumer does not keep the broker busy.

## How fast it is

Measured on 20 Dec 2026 on a small cloud machine: 2 CPU cores, shared by the
broker and the program that measures it, and a disk that confirms a write in
about 0.1 ms. Read these as rough numbers, and measure on your own machine
(see "Run it" below).

**Sending.** Every producer has its own connection, sends a request with 10
messages of 100 bytes, and waits for the answer before it sends the next one.
All producers send to the same partition. Messages per second, the middle of
three runs:

| | 1 producer | 8 producers | 64 producers |
|---|---|---|---|
| not waiting for the disk (`-fsync=false`) | 1,170,000 | 1,210,000 | 1,280,000 |
| waiting for the disk, one sync for every request | 82,000 | 76,000 | 75,000 |
| waiting for the disk, producers share syncs | 77,000 | 227,000 | 528,000 |

"One sync for every request" is how the broker worked before syncs were
shared, measured on that older code. More producers did not help then: they
queued up for the disk one by one. Now 64 producers get 7 times as much
through.

That disk is fast. Many disks need a millisecond or more to confirm a write,
and then sharing matters much more. The same benchmark with a pretended disk
that takes 2 ms (it waits 2 ms in place of the sync):

| | 1 producer | 8 producers | 64 producers |
|---|---|---|---|
| one sync for every request | 4,400 | 4,400 | 4,400 |
| producers share syncs | 4,400 | 17,500 | 123,000 |
| requests covered by each sync | 1 | 4 | 32 |

Each sync covers half of the producers, not all of them. The producers that
one sync answered send their next request while the next sync is already
running, so the producers take turns in two halves.

**Reading.** One consumer that asks for 1 MB at a time gets about 4,100,000
messages a second, 470 MB a second.

**With a real client.** `compat/bench_librdkafka.py` drives librdkafka from
Python, with the broker waiting for the disk:

- One producer sends a million 100-byte messages as fast as it can: about
  1,100,000 a second. The client packs thousands of messages into each
  request, so one sync covers all of them.
- Producers send one message at a time and wait for each answer. Messages per
  second, and how long half of the messages took to be confirmed:

  | | 1 producer | 8 producers | 32 producers |
  |---|---|---|---|
  | one sync for every request | 4,500, 0.20 ms | 6,600, 1.20 ms | 7,300, 4.26 ms |
  | producers share syncs | 4,900, 0.18 ms | 14,600, 0.43 ms | 27,300, 0.96 ms |

- One consumer reads everything back at 300,000 to 450,000 messages a second.
  Here the Python client is the limit, not the broker.

What these numbers leave out: more than one partition, other message sizes,
a client on another machine, and a comparison with Kafka itself.

## Run it

You need [Go](https://go.dev/dl/) 1.24 or newer.

```
go run .           # start the broker on 127.0.0.1:9092, storing data in ./data
go test ./...      # run the tests
go test -run NONE -bench . -benchtime 2s     # run the benchmarks (about half a minute)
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
node send.mjs <topic> <message>     # send one message
```

With Python:

```
cd compat
pip install -r requirements.txt
python topics_librdkafka.py
python topics_kafka_python.py
python roundtrip_librdkafka.py       # send messages and read them back
python roundtrip_kafka_python.py
python watch.py <topic>              # print a topic's messages as they arrive
python read_log.py ../data/<topic>/0.log     # print the messages in a log file
python bench_librdkafka.py           # measure sending and reading with a real client
```

To watch a message travel from one client to another, use three terminals:
the broker in the first, then

```
node send.mjs orders "first message"      # second terminal: creates the topic and sends
python watch.py orders                    # third terminal: prints the topic, then waits
node send.mjs orders "second message"     # second terminal again: it shows up in the third
```

`read_log.py` reads the file without going through the broker. It uses
kafka-python's own decoder, so it shows the file the way a Kafka client sees
it.

## The code

| File | What it does |
|---|---|
| `main.go` | reads the flags (`-addr`, `-data`, `-fsync`) and starts the server |
| `server.go` | accepts connections, reads one request at a time, sends the response |
| `wire.go` | turns bytes into numbers and strings, and back, the way Kafka defines them |
| `api_versions.go` | the `ApiVersions` request and its response |
| `metadata.go` | the `Metadata` request: which brokers and topics exist |
| `create_topics.go` | the `CreateTopics` request |
| `produce.go` | the `Produce` request: storing the messages a client sends |
| `fetch.go` | the `Fetch` request: handing messages to a consumer, or waiting for some to arrive |
| `list_offsets.go` | the `ListOffsets` request: where a partition starts and ends |
| `signal.go` | a way to wake up everyone who is waiting: consumers waiting for messages, producers waiting for the disk |
| `topics.go` | the topics the broker keeps, as folders on disk, and the rules for topic names |
| `log.go` | the file behind one partition: adding batches, sharing the wait for the disk, reading batches back, and checking the file at startup |
| `batch.go` | the header of a record batch, the unit in which messages arrive |
| `errors.go` | the error codes sent to clients |
| `*_test.go` | the tests, next to the code they test |
| `bench_test.go` | the benchmarks: how fast sending and reading are |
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
- [x] `Fetch`: read them back
- [x] benchmarks, and producers that share the wait for the disk
- [ ] consumer groups, which most consumers use to share out a topic's partitions
- [ ] spotting batches that a producer sent twice (idempotent producers)

After that:

2. share groups (KIP-932)
3. several brokers, kept in sync with Raft
4. a verification stage that reports what was tested and what was not
5. running it like a real service: metrics, dashboards, load tests
6. a queue layer on top (retries, delays, dead letters) with a TypeScript SDK
