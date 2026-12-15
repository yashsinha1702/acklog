# acklog

A message broker that speaks the Kafka protocol, written from scratch in Go.
The name is *ack* + *log*: a log where every message is acknowledged on its
own.

The goal is that a normal Kafka client can talk to it without changes. The
part I care most about is **share groups** (KIP-932), the queue mode that
Kafka added in version 4: a message is locked for one consumer, acknowledged
on its own, and delivered again if that consumer fails.

## Plan

Stage 1, a single broker:

- [ ] answer `ApiVersions`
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
