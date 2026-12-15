# acklog

A message broker that speaks the Kafka protocol, written from scratch in Go.
The name is *ack* + *log*: a log where every message is acknowledged on its
own.

The goal is that a normal Kafka client can talk to it without changes. The
part I care most about is **share groups** (KIP-932), the queue mode that
Kafka added in version 4: a message is locked for one consumer, acknowledged
on its own, and delivered again if that consumer fails.

## Where it is now

**Stage 1, step 2.** A client can connect, create topics, and ask which
brokers and topics exist. The broker does not store messages yet, and topics
are kept in memory, so they are gone when it stops.

It answers three requests:

| Request | Versions | What the client uses it for |
|---|---|---|
| `ApiVersions` | 0 to 4 | to ask which requests the broker supports |
| `Metadata` | 4 to 6 | to ask which brokers and topics exist |
| `CreateTopics` | 2 to 4 | to create topics |

Real clients that do all of this without changes (checked 15 Dec 2026):

| Client | Version |
|---|---|
| kafkajs (Node.js) | 2.2.4 |
| librdkafka (C), through `confluent-kafka` for Python | 2.16.0 |
| kafka-python | 3.0.13 |

Not supported yet. These are refused with an error, not quietly ignored:

- more than one copy of a partition (a replication factor above 1)
- choosing which broker holds which partition
- topic configs, such as how long messages are kept
- more than 1000 partitions in one topic

Also, a topic is never created just because a client asked about it. Kafka
can be set up to do that; here the client is told the topic is unknown.

## Run it

You need [Go](https://go.dev/dl/) 1.24 or newer.

```
go run .           # start the broker on 127.0.0.1:9092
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
```

With Python:

```
cd compat
pip install -r requirements.txt
python topics_librdkafka.py
python topics_kafka_python.py
```

## The code

| File | What it does |
|---|---|
| `main.go` | reads the `-addr` flag and starts the server |
| `server.go` | accepts connections, reads one request at a time, sends the response |
| `wire.go` | turns bytes into numbers and strings, and back, the way Kafka defines them |
| `api_versions.go` | the `ApiVersions` request and its response |
| `metadata.go` | the `Metadata` request: which brokers and topics exist |
| `create_topics.go` | the `CreateTopics` request |
| `topics.go` | the list of topics the broker keeps, and the rules for topic names |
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
- [ ] `Produce`: write messages to a log file on disk
- [ ] `Fetch`: read them back
- [ ] a benchmark

After that:

2. share groups (KIP-932)
3. several brokers, kept in sync with Raft
4. a verification stage that reports what was tested and what was not
5. running it like a real service: metrics, dashboards, load tests
6. a queue layer on top (retries, delays, dead letters) with a TypeScript SDK
