# acklog

A message broker that speaks the Kafka protocol, written from scratch in Go.
The name is *ack* + *log*: a log where every message is acknowledged on its
own.

The goal is that a normal Kafka client can talk to it without changes. The
part I care most about is **share groups** (KIP-932), the queue mode that
Kafka added in version 4: a message is locked for one consumer, acknowledged
on its own, and delivered again if that consumer fails.

## Where it is now

**Stage 1, step 1.** The broker accepts TCP connections and answers one
request: `ApiVersions`. This is the first request every Kafka client sends.
It asks "which operations do you support, and in which versions?". The broker
does not store anything yet.

Real clients that connect and complete this handshake (checked 15 Dec 2026):

| Client | Version | `ApiVersions` version it sends |
|---|---|---|
| kafkajs (Node.js) | 2.2.4 | 2 |
| librdkafka (C), through `confluent-kafka` for Python | 2.16.0 | 3 |
| kafka-python | 3.0.13 | 4 |

## Run it

You need [Go](https://go.dev/dl/) 1.24 or newer.

```
go run .           # start the broker on 127.0.0.1:9092
go test ./...      # run the tests
```

To connect a real client, keep the broker running and, in a second terminal
(needs Node.js):

```
cd compat
npm install
node connect.mjs           # add --debug to see the request and the response
```

## The code

| File | What it does |
|---|---|
| `main.go` | reads the `-addr` flag and starts the server |
| `server.go` | accepts connections, reads one request at a time, sends the response |
| `wire.go` | turns bytes into numbers and strings, and back, the way Kafka defines them |
| `api_versions.go` | the `ApiVersions` request and its response |
| `*_test.go` | the tests, next to the code they test |
| `compat/` | a script that connects a real client (kafkajs) |

The broker uses only Go's standard library.

### What happens to one request

1. The client opens a TCP connection. `Serve` accepts it and starts
   `handleConnection` for it.
2. Every Kafka message starts with 4 bytes that say how long it is.
   `readFrame` reads those 4 bytes, then exactly that many more.
3. `handleRequest` reads the header that every request starts with: which
   operation (the "api key"), which version of it, a correlation ID, and the
   client's name.
4. The api key picks the handler. `handleApiVersions` builds the response,
   starting with the same correlation ID, so the client can match the answer
   to its question.
5. `writeFrame` sends the response back with its length in front, and the
   loop waits for the next request.

## Plan

Stage 1, a single broker:

- [x] answer `ApiVersions`
- [ ] `Metadata` and `CreateTopics`, so clients can see topics
- [ ] `Produce`: write messages to a log file on disk
- [ ] `Fetch`: read them back
- [ ] a benchmark

After that:

2. share groups (KIP-932)
3. several brokers, kept in sync with Raft
4. a verification stage that reports what was tested and what was not
5. running it like a real service: metrics, dashboards, load tests
6. a queue layer on top (retries, delays, dead letters) with a TypeScript SDK
