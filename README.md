# acklog

A message broker that speaks the Kafka protocol, written from scratch in Go.
The name is *ack* + *log*: a log where every message is acknowledged on its
own.

The goal is that a normal Kafka client can talk to it without changes. The
part I care most about is **share groups** (KIP-932), the queue mode that
Kafka added in version 4: a message is locked for one consumer, acknowledged
on its own, and delivered again if that consumer fails.

## Where it is now

**Stage 1 is done.** A client can connect, create topics, send messages and
read them back. Topics and messages are stored on disk and are still there
after a restart. Consumers can work as a group: the broker shares a topic's
partitions out between them, shares them out again when a consumer joins or
goes away, and remembers how far the group has read. And a producer can
number its batches, so that a batch it has to send twice is stored once.

**Stage 2, share groups, is done.**

- The broker reads and writes Kafka's newer request format, every topic has
  a permanent ID, and `Metadata` tells clients those IDs. The requests of
  share groups exist only in the newer format, and they hand out and
  acknowledge messages by topic ID, so they need both.
- A consumer can join a share group, is told which partitions it may take
  messages from, stays in with heartbeats and leaves again.
- A share consumer is handed messages. Each one is locked for that consumer,
  goes to another consumer if it is not acknowledged in time, and is given
  up on after five tries. The consumer says what became of its messages when
  it asks for the next ones.
- A share consumer can also say what became of its messages without asking
  for more: when its program wants the broker's answer before it goes on,
  and when it closes. What it still holds when it closes goes to the other
  consumers at once.
- A share group carries on where it was when the broker restarts, even if
  the broker was killed in the middle of its work. What a consumer was told
  is done stays done, and what was out at that moment comes again.

**Stage 3, several brokers that keep copies of everything, is done.**

- Three brokers can keep the same data. One of them leads: it takes what the
  clients send, and copies it to the others. A client is told "stored" when
  two of the three have it on their disks.
- If the leader dies, another broker takes over within a second or two, with
  everything that a client was told is stored. The old one can come back, and
  then it follows.
- Clients find the leader by themselves. It is enough to give them the address
  of any of the brokers. When the leader dies, they go on with the next one:
  producers, consumer groups and share groups.
- A broker that was away, for a second or for a month, gets what it has missed. If
  its disk is gone, it is started with an empty folder and gets everything. Nobody
  has to wait for that, and there is nothing to do by hand.
- The same happens when the leader does not die, but cannot do its work any more:
  it is cut off from the others, or its disk does not answer.

**Stage 4, a report that says what was tested and what was not, is done.**

- A test lets clients work with three brokers and breaks something all the time. Now it
  writes down what it has checked, and what was wrong at that moment:
  [REPORT.md](REPORT.md).
- A share group works in the middle of all that. The test checks that a message is with one
  consumer at a time, that what is done stays done, that nothing is forgotten, and that
  nobody listens to a consumer that is too late.
- So does a consumer group. The test checks that a partition belongs to one member at a
  time, whichever broker leads.
- And to see whether the test is any good, it also has to work on 74 brokers that have
  something wrong with them: [BROKEN.md](BROKEN.md). It has to notice, and the report has to
  say which promise is broken.

**Stage 5, running it like a real service, is done.**

- Every broker can show how it is doing, on a page for a browser or for Prometheus: who
  leads, how far behind the others are, how long the requests and the disk take, and what
  every group still has to do.
- The test that breaks something all the time looks at these pages, too. Whatever it does to
  the brokers has to show up there. And when all is well, nothing may look wrong.
- A program sends messages at a fixed speed, and measures from outside how long clients really
  wait, also when a broker breaks down.
- That program has found the slowest part, and now it is faster. When there is a lot to do, the
  brokers tidy up their journals every few seconds, and everybody had to wait for the disk then.
  With 100,000 messages a second to three brokers, 99 of 100 were stored within 84 ms, and now
  it is 9 ms.
- There is a page with charts, and there are ten alarms for what needs somebody. I have broken
  three brokers and their clients in eleven ways, and looked whether the right alarms ring, and
  no others.

"How several brokers agree" explains how it works, what happens when something
breaks, and how all that is tested. "How fast it is" and "How long clients really wait"
have the numbers, "How a broker shows how it is doing" is about the page, the alarms and the
charts, "Run it" shows how to start all of it with one command, and the plan at the end has
the next steps.

It answers seventeen requests:

| Request | Versions | What the client uses it for |
|---|---|---|
| `ApiVersions` | 0 to 4 | to ask which requests the broker supports |
| `Metadata` | 4 to 13 | to ask which brokers and topics exist, and what ID a topic has |
| `CreateTopics` | 2 to 4 | to create topics |
| `Produce` | 3 to 7 | to send messages |
| `Fetch` | 4 to 6 | to read messages |
| `ListOffsets` | 2 to 3 | to ask where a partition starts and ends |
| `FindCoordinator` | 1 to 2 | to ask which broker looks after a consumer group |
| `JoinGroup` | 2 to 4 | to become a member of a group, and to take part in a rebalance |
| `SyncGroup` | 1 to 2 | to get its share of the partitions |
| `Heartbeat` | 1 to 2 | to tell the broker it is still there |
| `LeaveGroup` | 1 to 2 | to leave a group |
| `OffsetCommit` | 3 to 4 | to store how far the group has read |
| `OffsetFetch` | 3 to 4 | to ask how far the group has read |
| `InitProducerId` | 0 to 1 | to get the producer ID it needs for numbering its batches |
| `ShareGroupHeartbeat` | 1 | to join a share group, to stay in it, and to leave it |
| `ShareFetch` | 1 | to be handed messages as a member of a share group, and to say what became of the ones it had |
| `ShareAcknowledge` | 1 | to say what became of its messages without asking for more, and to close its share session |

Real clients, used without changes (checked 30 Dec 2026):

| Client | Version | Topics | Send messages | Read messages | Read as a group | Sent twice, stored once |
|---|---|---|---|---|---|---|
| kafkajs (Node.js) | 2.2.4 | yes | yes | only as a group | yes | yes, with `idempotent: true` |
| kafka-python | 3.0.13 | yes | yes | yes | yes | yes, by default |
| librdkafka (C), through `confluent-kafka` for Python | 2.16.0 | yes | yes | yes | yes | yes, with `enable.idempotence` |

Messages sent by one client are read correctly by the others, including
compressed ones. A librdkafka consumer and a kafka-python consumer can be
members of the same group. A kafkajs consumer cannot join them: it has its
own name for the way partitions are shared out, so it is turned away, as it
would be by Kafka.

kafka-python and librdkafka pick the newest `Metadata` version by themselves
and are told every topic's ID. kafkajs stops at version 6, which has no IDs.

All three also work with three brokers, and carry on when the leader is killed, when it
is cut off, and when its disk hangs. "How clients find the leader" has the details.

Of the three, only librdkafka has a consumer for share groups, as a preview.
With acklog it joins a group, gets its messages, acknowledges them, commits
and closes. What share groups cannot do here yet is under "Not supported
yet" below.

Not supported yet. These are refused with an error, not quietly ignored:

- choosing which brokers hold a partition
- topic configs, such as how long messages are kept
- more than 1000 partitions in one topic
- passwords and encryption: whoever can reach the port can read and write
  everything, and can also say that it is another broker (out of the box only
  programs on the same computer can reach it)
- transactions, and messages in the formats older than record batches
- finding the first message written after a point in time
- consumers that keep their place in a group across restarts (static
  members), and Kafka's newer group protocol (KIP-848)
- listing, describing and deleting groups

Share groups work for a consumer from joining to closing, and across restarts
of the broker. librdkafka's share consumer (a preview in 2.16.0) joins its
group, is handed messages, acknowledges them with its next request or with
`commit_sync` and `commit_async`, and closes its share session. What is
missing:

- Version 2 of `ShareFetch` and `ShareAcknowledge`. It lets a consumer ask
  for more time for a message and, in `ShareFetch`, choose how its limit on
  the number of messages is read.
- Looking at a share group from outside, to see how far it has got, and
  moving it to another place in its topics. Kafka has requests for both.

Where it behaves differently from Kafka:

- A topic is never created just because a client asked about it. Kafka can
  be set up to do that; here the client is told the topic is unknown.
- A new group waits 3 seconds for more consumers before it shares out the
  partitions for the first time, as Kafka does. Kafka starts that wait again
  whenever another consumer arrives during it; here it is counted once, from
  the first consumer. `-group-delay` sets the time. With a delay of 0 a
  kafka-python 3.0.13 consumer sometimes hangs when it starts (in 6 of 30
  runs of `groups_kafka_python.py`): it joins twice in quick succession and
  stops waiting for the second answer, which the broker did send. With the
  default it joins once, and 30 of 30 runs passed.
- Committed offsets are kept for good, and so is the name of every consumer
  group. Kafka forgets both a week after the last member of a group has gone.
- Any session timeout up to 30 minutes is accepted. Kafka refuses one under
  6 seconds unless it is set up otherwise.
- A producer that numbers its batches must start at sequence number 0 in
  every partition that has not heard from it. Kafka takes any number from a
  producer it has no record of, unless the partition never held a message,
  because the record may just have been deleted with the producer's old
  messages. Here nothing is deleted, so another number can only mean that
  batches went missing, and the batch is refused.
- What a partition remembers about a producer is kept for good. Kafka, unless
  it is set up otherwise, forgets a producer that has sent nothing for a day.
- A client that asks what it is allowed to do with a topic or with the
  cluster is told "not reported". The broker has no such rules. Kafka without
  such rules answers with every operation there is.
- One broker leads for everything, and looks after all groups. In Kafka every
  partition has a leader of its own, so the brokers share the work. Here the
  others only keep copies, and three brokers are not faster than one.
- Every broker has a copy of everything. A topic can be created with a smaller
  replication factor than there are brokers, and gets more copies than it asked
  for.
- When nobody leads, a broker that is asked for the leader waits up to 3 seconds
  for the next one, and then it hangs up. Kafka says right away that there is
  none, and the client has to ask again.
- With several brokers a batch can have a megabyte, which is Kafka's limit too,
  unless it is set up otherwise. A single broker takes 16 megabytes.
- The leader epoch of a partition, a count of how often its leader changed,
  is always given as -1, "not known". Clients then skip the checks they build
  on that count.
- A `Metadata` request can name a topic in a way that makes no sense: by ID
  in a version that may not use IDs yet, or by neither name nor ID. Kafka
  refuses the whole request. Here that topic gets the error and the other
  topics in the request are answered.
- In a share group every member is given every partition of its topics.
  Kafka spreads the partitions over the members, so that each one is read by
  as few members as it takes to give every member something. A message then
  waits for the members of its own partition, even while others are free.
- The members of a share group are forgotten in a restart, and when another
  broker begins to lead. They are told "unknown member" and join again. Kafka
  keeps them. For a share group that it does not have, it answers "no such
  group". Clients give up for good on that answer, so it is not used here.
- A group's name is taken by one kind of group only while it has members of
  that kind. In Kafka it stays taken until the group is deleted.
- A share group asks for a heartbeat every 5 seconds and removes a member
  after more than 45 seconds of silence. Those are Kafka's settings out of
  the box; here they cannot be changed.
- A new share group starts with the oldest message of its topics. In Kafka
  it starts with the messages that arrive after its first request, unless
  the group is set up otherwise. acklog has no settings for single groups,
  and for a queue "everything that is waiting" is the safer place to start.
- A share consumer is never handed more messages than it asked for. Kafka
  locks whole batches, so a consumer that asks for 500 messages can be
  handed several thousand. The other side of it: a batch always travels
  whole. From a big batch the consumer is sent everything and keeps a part,
  again and again until the batch is done. "How fast it is" has the numbers.
- One request takes one run of messages from a partition: the first free
  message and the free ones right behind it. Free messages further back wait
  for the next request.
- A consumer that acknowledges a message which is not locked for it gets an
  error, whichever message that is. Kafka says nothing if it is a message
  from before the point where its bookkeeping starts.
- What a request says about the messages of one partition can come in any
  order, and in more than one place in the request: it is all taken
  together. Kafka wants it sorted by offset and refuses it otherwise, and of
  a partition that a request names twice it only takes what the last place
  says.
- A message stays locked for 30 seconds and is handed out 5 times at most.
  A partition keeps track of at most 2,000 messages at a time, counted from
  the first one that is not done to the last one that was handed out. Those
  are Kafka's settings out of the box. `-lock-time` changes the first one,
  for the whole broker; the other two are fixed. Kafka can set all three for
  each group.
- A consumer gets a message only when it is written down that the message is
  out, and for which time. With several brokers, most of them have to have that
  on their disks. So every time has a number of its own, also if the broker
  crashes, or if another one takes over. Kafka writes the count when the message
  comes back, and does not count a time that was cut short by a crash. The other
  side of it: a message that is out for the fifth time when the broker goes down
  is given up on.
- `ShareFetch` answers as soon as it has one message to hand out. The least
  number of bytes that the consumer names only decides between "wait for
  something" and "answer at once".
- There is no limit on the number of share sessions. Kafka allows 2,000.

## How messages are stored

Everything that the broker stores goes into one list first: batches of
messages, new topics, who is in a consumer group, the offsets that it
commits, and what share groups do with their messages. That list is the
**journal**.

```
a batch for orders 0 ----+
a batch for orders 1 ----+--> the journal --> the disk has it --> carried out,
"I have read up to 17" --+                  (one wait for all)    then answered
```

1. A change is written at the end of the journal, which is a file.
2. The broker waits until the disk has it (`fsync`). From then on it counts. If
   there are several brokers, it counts when most of them have it on their
   disks.
3. The change is carried out. A batch gets its offset and goes into the file
   of its partition, a topic goes into the list of topics, and so on. Then
   the client gets its answer.

Every message is written twice that way, once into the journal and once into
the file of its partition. What is gained by it:

- **One wait for the disk is enough for everything.** While the disk is busy,
  more changes get in line, and the next wait covers all of them, whatever
  they are and whichever partition they are for. Before there was a journal,
  every partition waited for a file of its own.
- **Everything fits together after a crash.** It is all in one order. So there
  is no committed offset for a message that is gone, and no share group that
  remembers one.
- **It is what several brokers share.** Brokers that carry out the same list
  end up with the same data.

Databases work this way too; they call it a *write-ahead log*. So do the
replicated queues of RabbitMQ.

On disk it looks like this:

```
data/
  ~checkpoint
  ~journal-00000000000000184467
  ~vote
  orders-U0y8XYjNSeSI0zgHnZabaA/
    0.log
    1.log
```

A topic is a folder, and each of its partitions is one file. The file is made
when the partition gets its first messages. It holds the *record batches* that
producers sent, one after the other. The broker checks a batch's checksum and
writes its offset into the header. The messages inside are never unpacked, so
compressed batches are stored compressed. This is the same format that Kafka
uses in its own log files.

`~vote` says whose folder this is, and whom the broker voted for ("How several
brokers agree"). A folder from before there was such a file cannot be read any
more, and the broker says so.

### Keeping the journal short

A list that only grows would fill the disk one day. So when the journal has
become long (64 MB, or whatever `-journal-size` says), the broker makes a
**checkpoint**. It writes down how everything stands after the last change so
far: the topics, who is in the consumer groups, the committed offsets, what the
share groups have done, and how long the file of each partition is. The changes
up to there are not needed any more. The journal goes on in a new file, and once
the disk has the checkpoint and all the messages it speaks for, the old file is
deleted. If there are other brokers, the last old file stays, for one that is a
little behind. A checkpoint is also what a broker is sent that is far behind ("How a
broker catches up").

All that is done on the side, and nobody should notice it. So the disk never gets much at
once. Whenever a megabyte of messages has come together in the file of a partition, the
broker lets the disk take them (`portions.go`). When it is time for a checkpoint, there is
not much left to do. The old file of the journal is deleted a megabyte at a time, too.
"How long clients really wait" has the numbers, also those from before.

### Starting again

When the broker starts, it reads the checkpoint, reads every partition's file up
to the length it had then, and carries out the journal from that point on. Then
it is where it was. It does not matter what the end of a partition's file looks
like after a power cut, because nobody reads it: those messages come again from
the journal, and are written over it.

What the broker promises:

- **A change it confirmed is on disk**, or on most of the disks if there are
  several brokers. By default a broker waits for the disk before it answers.
  Start it with `-fsync=false` to skip the wait: faster, but a power cut can
  lose the last changes. What is left still fits together: it is how things
  were at one moment, a little earlier.
- **A consumer is only shown messages that are on disk.** So it never reads a
  message that a power cut then takes away.
- **A crash cannot leave half of anything behind.** If the journal ends with a
  piece of a change, the piece is cut off, and the broker logs how many bytes
  it removed. Whoever asked for that change was never told that it is stored.
- **Damage is not passed over in silence.** If the checkpoint or messages that
  it speaks for are damaged or missing, the broker does not start, says which
  file it is, and leaves all files as they are. A crash cannot cause that, only
  a failing disk or a person can. The one place where damage looks like the
  trace of a crash is the last file of the journal: a damaged change there is
  cut off, with everything after it.
- **If the disk fails while the broker runs, it stores nothing more.** Clients
  get an error for every change until the broker is started again. What was
  stored before can still be read. If there are other brokers, the one with the
  bad disk stops, so that its clients go to the others.

`compat/power_cut.py` checks these promises from the outside, for a single
broker. It records every system call while real clients work with it. Then it
plays "the power is cut right now" at many moments: it works out what the disk
may look like, starts a broker on that, and checks that everything that a client
was told is there.

### Topic IDs

A name is not enough to tell topics apart for good: in Kafka a topic can be
deleted and another one created under the same name. So every topic gets an
ID when it is created, 16 random bytes that no other topic has. Kafka's newer
requests say which topic they mean by its ID. Among them are the requests
that hand out and acknowledge the messages of a share group.

A topic keeps its ID for good, also across restarts. From `Metadata` version
10 on a client is told the ID of each topic, and from version 12 on it can ask
for a topic by its ID. The name of the topic's folder has the ID in it too, as
the 22 characters that Kafka prints for it. So no two topics ever share a
folder, not even "Orders" and "orders" on a computer that does not tell them
apart in file names.

librdkafka prints the same ID with `/` where Kafka prints `_`.

## How a batch that is sent twice is stored once

A producer waits for the broker to answer "stored". If the answer gets lost,
because the connection broke or the broker restarted, the producer cannot
know whether its batch arrived, so it sends the batch again. A broker that
stores whatever arrives would then hold those messages twice.

So a producer can number its batches (Kafka calls it an *idempotent
producer*):

- It asks the broker for a **producer ID**, a number that no other producer
  has or ever had.
- For each partition it counts the messages it sends. Its first batch starts
  at **sequence number** 0. If that batch holds 3 messages, the next one
  starts at 3.
- The producer ID and the sequence number are in the header of every batch.

Each partition remembers the last 5 batches of every producer. Clients that
number their batches have at most 5 requests on the way at a time, so a
batch that is sent again is always one of those. A batch that arrives is
then one of three things:

```
producer 7                                    broker
    | ---- batch: sequence numbers 0 to 2 ----> |   new: stored at offset 10
    | <----------- "stored at 10" ------------- |
    | ---- batch: sequence numbers 3 to 4 ----> |   new: stored at offset 13
    |           (lost) <-- "stored at 13" ----- |
    | ---- batch: sequence numbers 3 to 4 ----> |   seen before: nothing is written
    | <----------- "stored at 13" ------------- |
    | ---- batch: sequence numbers 7 to 8 ----> |   5 and 6 are missing: refused
```

- **It starts where the producer's last batch ended.** It is stored.
- **It has the numbers of a batch that is remembered.** It was sent twice.
  It is not written to the partition again, and the producer gets the answer
  that the first copy got.
- **Anything else.** A batch got lost on the way, or batches arrived in the
  wrong order. It is refused, and the producer sorts it out.

A producer that can no longer tell which of its batches arrived starts again
from sequence number 0. Some clients ask for a new producer ID for that.
Others keep their ID and raise their *epoch*, a counter that starts at 0 and
is also in every batch. A partition that has seen the new epoch refuses
batches from the old one.

What a partition remembers has no file of its own. The numbers are part of
the batches, so at startup the broker reads them back from the log. A batch
that arrived before a crash is still recognised after it.

Producer IDs are counted up from 0, and the count must not start again after
a restart, so it goes through the journal. To save writes, the broker reserves
a thousand IDs at a time, and after a restart it skips the ones it had
reserved but not handed out.

The checks for this (`compat/retry_*`) put a proxy between the client and
the broker that throws away one in three of the broker's answers. With
numbered batches, 300 of 300 messages are stored once, with each of the
three clients. Without them, the same losses leave 450 to 750 messages in
the partition.

Numbering does not cover everything:

- **It is per producer ID.** A producer program that is restarted gets a new ID, and
  what it then sends again is stored again. Carrying an ID across restarts is part of
  transactions, which are not supported.
- **A client can lose count.** If a batch is refused because others are missing before
  it, the client may begin to number anew, and send again what it has no answer for.
  The broker has no way to see that it has some of that already. Kafka has the same
  gap ([KIP-360](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/89068820/)
  says that messages can be stored twice then, or in another order). It should not
  happen as long as the client sends its batches in order. "How clients find the
  leader" tells how librdkafka sometimes does not.

## How messages are read

A consumer asks for a partition's messages from an offset onward. The broker
keeps a list of where every batch starts in the file, finds the batch that
holds that offset, and sends the batches from there on, byte for byte as they
are stored.

A consumer that has read everything asks again and is not answered straight
away. The broker holds the request until a producer sends something, or until
the time limit the consumer gave runs out. So a new message reaches a waiting
consumer at once, and an idle consumer does not keep the broker busy.

## How consumer groups work

A consumer group is a set of consumers that share the work of reading a
topic: each partition is read by exactly one of them. The broker's part:

- **It keeps the list of members.** A consumer joins, and from then on tells
  the broker every few seconds that it is still there. One that stays quiet
  for longer than its session timeout is removed.
- **When the list changes, the partitions are shared out again.** That is a
  rebalance. The broker does not decide who gets what. It asks every member
  to join again, picks one of them as the leader and tells it who is in the
  group. The leader works out the shares, and the broker hands each member
  its own.
- **Every rebalance gets a number, the generation.** A request that carries
  an old generation comes from a consumer that missed a rebalance. It is
  refused, and the consumer joins again. That is what stops two consumers
  from both believing a partition is theirs.
- **It remembers how far the group has read.** For each of its partitions a
  consumer commits the offset of the next message it wants. Whoever reads the
  partition next, after a rebalance or a restart, carries on from there.

A second consumer, B, joining a group that so far was only A:

```
consumer A                     broker                     consumer B
    |                             | <------- JoinGroup ------- |   B asks to join
    | ------- Heartbeat --------> |                            |
    | <-- "rebalance, join again" |                            |
    | ------- JoinGroup --------> |                            |
    | <-- "you lead; members A, B"| -- "generation 2, A leads" |
    | -- SyncGroup: A 0,1 B 2,3 > | <------- SyncGroup ------- |
    | <----- "yours: 0, 1" ------ | ----- "yours: 2, 3" -----> |
```

B's JoinGroup is not answered until A has joined again, and B's SyncGroup is
not answered until the leader's has arrived.

A group that was empty does not decide its first rebalance straight away. It
waits 3 seconds (`-group-delay`), because the consumers of one program
usually start together. Without the wait the first one would be given every
partition and would have to hand most of them back a moment later.

The committed offsets go through the journal like messages do: a commit is
confirmed when the disk has it, and it is there after a restart, and with the
next leader.

A message can be read twice. If a consumer reads it and loses the partition
before it has committed, the next owner reads it again. Kafka's consumer
groups work the same way; reading each message once, with an acknowledgement
for every single message, is what share groups are for.

### When the broker is gone for a moment

Who is in a group and who has which partitions goes through the journal, too.
So after a restart the members go on with the partitions that they have. It
is the same when another broker begins to lead.

At first I had kept the members in memory only, and they had to join again.
With one broker that only takes time. With several it is a mistake, and the
test that kills brokers found it within seconds. A consumer goes on with its
work for a while when it does not hear from the broker. But the next leader
knew nobody, and gave all partitions to whoever came first. Then two
consumers do the same work, and neither of them knows. In five minutes with
about 220 new leaders that came up 63 times.

```
before:  A works on 0 and 1  ------------------------------------->
         the leader dies --> the next one knows nobody --> B joins: "yours: 0, 1, 2, 3"

now:     A works on 0 and 1  ------------------------------------->
         the leader dies --> the next one reads "A has 0 and 1, B has 2 and 3" --> they go on
```

These are the rules now:

- **A member hears which partitions are its own when that is written down.**
  With several brokers, most of them have to have that on their disks. So
  every leader that comes after this one knows it.
- **The next leader gives every member a full session timeout.** It does not
  know when somebody was heard of last. So a member that is gone is noticed a
  little later than usual.
- **Only a broker that still leads can say "all is as it was".** A member
  that hears that after a heartbeat goes on with its partitions. An old
  leader that does not know yet that it is over would say so too, when the
  next one has given them to somebody else already. So it makes sure first
  (see "How clients find the leader").
- **What a member commits is in the journal in front of the next rebalance.**
  Otherwise it could undo what the next owner of the partition has committed
  already.

Kafka keeps its groups in much the same way. The third rule is stricter here:
Kafka answers a heartbeat without asking the other brokers.

## How share groups work

A share group is Kafka's queue. In a consumer group every partition belongs
to one member, who reads it from front to back. In a share group nobody owns
a partition: the broker hands each message to one member, keeps it locked for
that member until the member says it is done, and hands it to another member
if that never happens. So a share group can have more members than its topics
have partitions, and a slow member holds up only the messages it has taken.

### Who is in the group

A consumer does all of this with one request, `ShareGroupHeartbeat`, which it
sends every 5 seconds:

```
consumer A                                   broker
    | -- "let me in; my topic is jobs" ------> |   A is new: the group's epoch goes to 1
    | <-- "epoch 1; take jobs 0, 1 and 2" ---- |
    | -- "still here, at epoch 1" -----------> |   nothing has changed
    | <-- "epoch 1" -------------------------- |
    |                                          |   B joins: the epoch goes to 2
    | -- "still here, at epoch 1" -----------> |
    | <-- "epoch 2" -------------------------- |   A is moved on; its partitions are the same
    | -- "I am leaving" ---------------------> |   the epoch goes to 3
```

- **The broker decides who gets which partitions**, and the rule is as
  simple as it can be: every member gets every partition of the topics it
  asked for. That is what makes the group a queue: any member that is free
  can take the next message, whichever partition it is in. (In a consumer
  group one of the members works out the shares.)
- **The group has an epoch**, a count of how often something about it has
  changed: a member joined or went away, or a member's topics or partitions
  changed. A member sends the epoch it knows with every heartbeat, and the
  answer brings it up to date.
- **A member that has lost track joins again.** If it sends an epoch that is
  neither its current one nor the one before, it is turned away and starts
  from scratch. The one before is accepted because the answer that carried
  the newer one may have got lost.
- **A topic can be asked for before it exists.** The member gets nothing for
  it, and its first heartbeat after the topic was created brings the
  partitions.
- **A member that stays silent for more than 45 seconds is removed.** A
  group that nobody is left in is forgotten.
- **A group is either a share group or a consumer group.** While it has
  members of one kind, a consumer of the other kind is turned away.

The partitions come as topic IDs, so the consumer's next question is
`Metadata` by ID: "what is the topic with this ID called?"

### Handing out messages

A member asks for messages with `ShareFetch`. It does not say which offsets
it wants. It names partitions, and the broker picks messages that are free
and locks them for this member. With the same request the member says what
became of the messages it was handed before:

```
consumer                                             broker
   | -- "open a session for partition 0" ------------> |   locks offsets 0-2
   | <-- batches with offsets 0-4; 0-2 are for you --- |
   | -- "0-2 are processed" -------------------------> |   0-2 are done,
   | <-- the same batches; 3-4 are for you ----------- |   locks offsets 3-4
```

For a share group, every message of a partition is in one of three states:

```
          hand out                acknowledge: accept or reject
  free --------------> locked ---------------------------------> done
    ^                    |
    +--------------------+
     acknowledge: release,
     or the lock ran out
```

- **A free message is locked for whoever asks first.** Two members that ask
  at the same moment get different messages.
- **A member says what became of each message:** processed (accept), "give
  it to someone else" (release), or "nobody can process this" (reject). It
  can only speak for messages that are locked for it. If its lock has run
  out, the acknowledgement is refused, because another member may have the
  message by then.
- **A lock lasts 30 seconds.** A message that is not acknowledged in that
  time is free again.
- **A message is handed out five times at most.** Every time is counted, and
  the count travels with the message, so a consumer can see that it has been
  tried before. When a message comes back from its fifth time, the broker
  gives up on it: it marks it done and writes a line in its log. Otherwise a
  message that makes its consumers crash would go round for ever.
- **Every time has a number of its own.** Whatever breaks, no two consumers
  are told that they have a message for the second time, for example. A
  program can make use of that. If it writes its results somewhere, it can
  write the number, too, and never let a lower one replace a higher one. Then
  a consumer that was too slow cannot spoil the work of the next one.
- **A consumer that crashes does not hold its messages for 30 seconds.** The
  first `ShareFetch` of a member opens a share session, which remembers the
  member's partitions and belongs to the connection it was opened on. When
  that connection drops, the broker frees what was locked for the member, at
  once. The 30 seconds are for a consumer that is still connected but stuck.
- **A member with nothing to take is kept waiting**, as in `Fetch`, until a
  message arrives or comes free: another member gave it back or went away,
  or its lock ran out.
- **Messages travel in the batches they arrived in.** A batch is never taken
  apart, so an answer can carry messages that are not for this member. Next
  to the batches is the list of offsets that are, and the client skips the
  rest. The member is never promised an offset that is not in the batches it
  is sent.
- **Every share group keeps track on its own.** Two share groups on one
  topic are both handed every message.

A consumer group remembers one number per partition: how far it has read. A
share group cannot, because its messages are finished in any order. It keeps
a start offset and a list:

```
offset   ...  4 | 5       6     7       8    | 9     10  ...
          done  | locked  done  locked  free | free  free
                ^ start                      ^ the list ends here
```

Every message before the start is done. The list has the state of the
messages from the start on. The messages behind the list are free and have
never been handed out. When the first messages in the list are done, they
are dropped from it and the start moves on. The list holds 2,000 messages at
most, so a message that is stuck at the front holds up the ones far behind
it, until its lock runs out or it is given up on.

### Acknowledging without asking for more

Mostly a member says what became of its messages when it asks for the next
ones. `ShareAcknowledge` is for the times when there is no next request to
put that on:

```
consumer                                                broker
   | -- ShareFetch -------------------------------------> |   locks offsets 7-9
   | <-- batches; 7-9 are for you ----------------------- |
   | -- ShareAcknowledge: "7-8 are processed" ----------> |   7-8 are done
   | <-- "taken in" ------------------------------------- |
   | -- ShareAcknowledge: "that is all, I am closing" --> |   9 is free again,
   | <-- "taken in" ------------------------------------- |   the session is closed
```

- **A program that wants to be sure.** With the client's `commit_sync` the
  program waits for the broker's answer, which says for every partition
  whether the acknowledgements were taken in. With `commit_async` it goes
  on, and the answer comes to a callback.
- **A consumer that closes.** Its last request carries what it still has to
  say and closes its share session. Whatever is locked for it and was not
  mentioned is free again at once, for the other members of the group.
- **Closing is not acknowledging.** A share consumer usually leaves the
  acknowledging to its client: the messages of one poll are acknowledged by
  the next poll. The last poll has no next one, and closing gives its
  messages back. They are handed out once more, to another consumer. A
  program that is done with them says so before it closes, with
  `commit_sync`. This is how share consumers are meant to work: Kafka's own
  Java client describes the same. A program that acknowledges every message
  itself has nothing to add when it closes. What it has said so far travels
  with the closing request.
- **The request is part of the member's share session.** It is counted with
  the same epochs as `ShareFetch`, so a request that got lost is noticed. It
  cannot open a session, and it does not change which partitions the session
  has.
- **Every partition gets its own answer.** Something wrong in one partition
  does not hold up the others. Within one partition it is all or nothing, as
  it is in `ShareFetch`.

### After a restart

What a share group does with its messages goes through the journal as well.
Such a change has the whole state of one partition for one share group, so to
know how things stand, only the last one about a partition counts.

| When | What is written | Does the consumer wait for the disk? |
|---|---|---|
| messages are handed out | that they are locked, and how many times each of them has been handed out | yes, before it gets them |
| a member says what became of its messages | that they are done, or free again | yes, before it gets its answer |
| a lock runs out, or a member goes away | nothing | |

- **Mostly it is one wait for both.** A member says what became of its
  messages, and asks for more with the same request.
- **What a consumer was told is done stays done.** The broker answers only
  when the disk has it, so not even a power cut brings the message back
  (unless the broker runs with `-fsync=false`). Members that finish messages
  at the same moment share one wait for the disk.
- **What was out comes again.** When the broker starts, no consumer is
  connected, so no lock can be left. The messages that were locked are given
  back, by the same rules as when a consumer disconnects. That is why
  nothing has to be written when a lock ends.
- **A message that was handed out before does not look like a new one.** Its
  count goes on where it was. That is why a member has to wait until the disk
  knows that its messages are out.
- **No message goes round for ever.** One that is out every time the broker
  goes down is given up on after the fifth time, like any other.
- **If the journal cannot be written, share groups stop.** Consumers are told
  that their acknowledgements were not stored, and nobody is handed anything
  until the broker is started again. Then it goes by what is on the disk.

## How several brokers agree

All brokers keep a copy of the same journal. One of them leads, and the clients
talk to that one:

```
client            broker 1 (leads)         broker 2          broker 3
  | -- a batch ----> |                        |                 |
  |                  | -- "change 17: ..." -> |                 |
  |                  | -- "change 17: ..." ---+---------------> |
  |            (writes it down)        (writes it down)  (writes it down)
  |                  | <-- "I have 17" ------ |                 |
  | <-- "stored" --- |                        |                 |   two of three have it
  |                  | <----------------------+-- "I have 17" - |
  |                  | -- "17 counts" ------> |                 |
  |                  | -- "17 counts" --------+---------------> |   they carry it out, too
```

The rules for this are called [Raft](https://raft.github.io), and they are in
`raft.go`. They say who may add something to the journal, and from when on a
change counts:

- **One broker leads.** Only the leader adds changes to the journal, and it
  sends them to the others. To lead, a broker needs the votes of most of the
  brokers: two of three, or three of five. Time is cut into *terms*, and every
  broker has one vote per term. So there are never two leaders in one term.
- **A change counts when most of the brokers have it on their disks.** Only
  then the client is told. From then on the change cannot get lost. Whoever
  leads next needs the vote of at least one broker that has it, and a broker
  only votes for someone whose journal is at least as good as its own.
- **If the leader dies, another broker takes over.** The leader gives a sign of
  life every tenth of a second. A broker that has not heard from it for one to
  two seconds wants to lead itself. How long it waits depends on chance, so
  that not all of them want to lead at once.
- **The others are brought in line.** A broker that was away may have missed
  changes, or have some that never counted. The leader finds out from its
  answers where the two journals go separate ways, and sends it everything from
  there on. If the leader does not have all of that any more, see "How a broker
  catches up".

Two more rules are not in the short version of Raft. Kafka has both of them,
too:

- **Ask first.** Before a broker begins an election, it asks the others whether
  they would vote for it. They say no as long as they hear from a leader. (In
  Kafka this is KIP-996, "Pre-Vote".)
- **Stop when you are alone.** A leader that has not heard from most of the
  brokers for a second stops leading. Nothing that it adds could count, and
  its clients had better look for the new leader.

It is worth having both. A connection can break in one direction only: broker 1
still hears broker 2, and broker 2 does not hear broker 1 any more. So there are
64 ways in which some connections between three brokers can be broken. In 37 of
them two brokers still hear each other, and then there has to be a leader, and
changes have to count. Without the first rule that fails in 15 of the 37: there
is no leader, or it changes again and again. Without the second one there is a
leader in 42 of the 64 that goes on for ever, and nothing that it adds counts.
With both rules, all 64 are fine.

### How clients find the leader

A client is given the address of one broker or more, and it does not matter
which. It asks the first one that it can reach. A broker that does not lead
passes the question on, and gives the client the leader's own answer:

```
client                  broker 1                broker 2 (leads)
   | -- "who leads?" ----> | -- "who leads?" ----> |
   | <--- "broker 2" ----- | <--- "broker 2" ----- |
   | -- messages --------------------------------> |
```

Four requests can go to any broker: `Metadata`, `FindCoordinator`,
`CreateTopics` and `InitProducerId`. Everything else is for the leader. The
other brokers refuse it with the errors that Kafka has for that ("not the leader
of this partition", "not the coordinator of this group"), and every Kafka client
knows what to do then: ask again who leads.

When the leader dies, its clients lose their connections, and ask another
broker. For a second or two nobody leads. The broker keeps the question until
somebody does, and passes it on then. If the leader is only cut off from the
other brokers, it finds out within a second or two that it is alone, stops leading,
and hangs up on its clients. To them it looks as if it had died. It does the same if
its disk hangs (see "When the disk hangs").

The next leader knows everything that is stored: topics, messages, who is in a
consumer group, committed offsets, what share groups have done, and which
batches a producer has sent. So a batch that is sent again to the new leader is
still stored only once, and a consumer group goes on as if nothing had happened.
What it does not know is who the members of the share groups are. They are told
so, and join again.

Four things about this I only found out by trying it with real clients:

- **A broker keeps the question until there is a leader.** It could also say that
  nobody leads right now. But then every client decides for itself when to ask
  again, and that is mostly later than it has to be. In 50 kills, librdkafka's
  producer had to wait for 1.0 to 2.5 seconds, half of the times for less than
  1.4. When the brokers answered at once, it was 1.9 to 2.0 seconds, every time.
- **A broker that is down stays in the list that clients get.** I had left it out
  at first. But then librdkafka puts away what it still had for that broker, and
  can overlook who leads now, until it asks again a second later. That took away
  most of what the first point gains.
- **A broker that finds no leader for 3 seconds hangs up.** At first it said that
  nobody leads. Then the leader was cut off from the other two, which chose a new
  one, and all clients stood still for as long as that lasted: they went on
  asking the broker that they knew. When it hangs up, they try another one.
- **A broker that has just stopped leading does not keep the question at all.** It hangs
  up at once. Clients that think that it still leads send it messages right behind the
  question, and those would have to wait as well. When such a client hears of the new
  leader from somebody else, some of its messages are here and some are there. In rare
  cases librdkafka 2.16.0 then sends later ones first. (From its source, that looks like
  a race between two of its threads.) The next leader refuses them, the client begins to
  number anew, and some messages are stored twice. With slow disks that happened in 3 of
  195 cuts. Since the old leader hangs up, it has not happened in 780 more.

A fifth thing came out later, when clients of my own worked with the brokers while these
broke down. A leader that is cut off, or whose program stands still for a moment, does not
know right away that it is over. What it wants to store does not count, so that does no
harm. But three other things did:

- **It told clients old things**: how far a group had got, and where a partition ended. A
  consumer that takes over from another one would then do some of the work again. So the
  leader makes sure that it still leads before it answers one of these two questions. It
  puts an empty change into its journal, and waits until most of the brokers have it. That
  takes 0.4 ms instead of 0.1, and a consumer only asks when it starts.
- **It told the members of a consumer group that all is as it was.** The next leader may
  have given their partitions to somebody else by then. So it makes sure before it answers a
  heartbeat, too.
- **It handed out messages of a share group**, and the next leader handed out the same ones.
  So two consumers had a message, and both were told that it was the first time, for
  example. Now a consumer gets its messages only when most of the brokers have it in their
  journals that they are out. That never happens at an old leader.

One thing stays as it is, here as in Kafka: when another broker begins to lead, all locks
end. The new leader hands out the messages again, and the consumer that had them hears of
that a moment later. It can be busy with them until then. But when it says that it is done,
nobody listens to it any more.

`compat/failover_librdkafka.py`, `failover_kafka_python.py` and `failover.mjs`
check all of this with the three clients. Each starts three brokers of its own.
While the clients work, it kills the leader several times. It also cuts it off from the
other two several times, so that only clients can still reach it, and it lets its disk
hang. This is how long the clients had to wait, in two runs of each:

| | Producer | Consumer group | Share group |
|---|---|---|---|
| librdkafka 2.16.0: killed 12 times | 1.0 to 2.5 s | 1.0 to 2.5 s | 1.0 to 2.5 s |
| cut off 8 times | 1.0 to 2.1 s | 1.0 to 2.1 s | 1.2 to 1.7 s |
| does not hear the others, but they hear it, 6 times | 2.1 to 2.6 s | 1.9 to 2.6 s | 2.2 to 2.6 s |
| its disk hangs, 10 times | 1.1 to 2.2 s | 1.0 to 2.2 s | 1.0 to 2.7 s |
| kafka-python 3.0.13: killed 10 times | 1.1 to 1.7 s | 1.1 to 1.7 s | |
| cut off 6 times | 1.1 to 1.6 s | 1.1 to 1.6 s | |
| its disk hangs, 8 times | 1.2 to 1.8 s | 1.1 to 1.8 s | |
| kafkajs 2.2.4: killed 10 times | 1.2 to 2.0 s | 1.6 to 2.7 s | |
| cut off 6 times | 1.3 to 2.1 s | 1.8 to 3.1 s | |
| its disk hangs, 8 times | 1.3 to 1.9 s | 1.7 to 2.4 s | |

Every message that a client was told is stored was there in the end, once and in
order. No message that a share group had finished came again, and none was
handed out twice with the same count. The consumer groups read all messages.
With librdkafka and kafka-python their members kept their partitions every time,
and read nothing twice. A kafkajs consumer joins its group again whenever a
partition has a new leader. That is how it is made. So there the partitions were
shared out anew, and 237 of 75,645 messages were read more than once.

Consumer groups used to wait for 3 to 5 seconds. The next leader did not know
their members, and gave them 3 seconds to join again.

In two cases it takes longer, and both are up to the client:

- **The next leader was down itself a moment ago.** Clients wait before they try
  to connect to such a broker again, and longer every time. librdkafka waits for
  up to 10 seconds, unless `reconnect.backoff.max.ms` says otherwise. (In the
  check it is half a second.)
- **A kafkajs consumer whose leader stays dead.** It goes on asking the dead
  broker about its group, until it has failed often enough to start again. As
  kafkajs comes out of the box, that took 55 seconds. In that time it read the
  new messages in bursts, with pauses of 4 to 17 seconds. With a
  `maxWaitTimeInMs` of 500 it took 27 seconds. (In the check the dead broker is
  back after 5 seconds, and says that it is the wrong one.)

### How a broker catches up

The brokers keep the journal back to the checkpoint before the last one. That is
64 MB of changes or more (`-journal-size`). A broker that has missed less than that
gets the changes. One that has missed more gets a copy:

```
broker 3                                  broker 1 (leads)
   | -- "I need a copy" ------------------> |
   | <-- a checkpoint --------------------- |   "the file of orders 0 has 900 bytes"
   | -- "of orders 0 I have 700" ---------> |
   | <-- the last 200 bytes of orders 0 --- |
```

The checkpoint says how everything stands at this moment: topics, committed offsets,
what the share groups have done, and how long the file of each partition is. The
messages are not in it. But the file of a partition is the same on all brokers, up
to the end of the shorter one. So the broker only needs the rest of each file. After
a week it gets the messages of a week, and not everything there is.

- **Nobody waits for it.** The leader goes on with its work, and so does the broker
  that gets the copy. It puts the copy together on the side, and its disk gets that a
  megabyte at a time.
- **It can be interrupted.** If the connection breaks, or the leader dies, the next
  try goes on where this one has stopped, whoever leads then. (If the broker itself is
  stopped, it has to begin anew, unless it began with an empty folder.)
- **It takes the place of the old data in one step.** A broker that is killed before
  that has what it had, and one that is killed after it has the copy.
- **A damaged copy is not taken.** The broker checks every batch before it writes
  it down.

**What if the disk is gone?** Then the broker is started with an empty folder, and
gets everything in the same way. Only, it is not like the others until then. All the
rules hang on this: a broker keeps its promises, "you have my vote" and "I have
change 17". This one has forgotten what it has promised. If it voted right away, it
could help somebody to lead who does not have everything that counts. Then messages
would be gone that a client was told are stored. That is not far-fetched: with the
rules as they were before, something broke in 52 of 818 random games in which
brokers lose their disks.

So a broker with an empty folder is a *newcomer*. It is sent everything, but it does
not vote, and its copies do not count. When the leader hears of it, it adds one more
change to the journal. As soon as that change counts without the newcomer, and the
newcomer has everything up to there, whatever it may have promised does not matter
any more. From then on it is like the others. (The top of `raft.go` says why that is
enough.) Until then, both of the others are needed. If one of them goes away as well,
nobody can store anything until it is back.

`compat/failover_librdkafka.py` does this while real clients work. Three times a
broker loses its disk, and as soon as it has everything again, the leader is killed. So
the new disk is needed at once. No message was lost, and while the broker got its copy,
the producer never had to wait for longer than 0.02 seconds.

In other systems there is something to do by hand. In etcd somebody has to
[remove the member and add a new one](https://etcd.io/docs/v3.6/op-guide/runtime-configuration/).
In Kafka somebody has to
[format every new disk](https://kafka.apache.org/44/operations/kraft/), so that an empty
folder is never taken for a new cluster by mistake. If the broker is one of the
controllers, which agree in much the same way as the brokers here, somebody also has to
strike the old disk off the list of voters and add the new one (KIP-853). Here the
brokers find out by themselves. That has two consequences:

- **The very first start needs all of the brokers.** All folders are empty then, and
  if nobody votes, nothing ever begins. So the brokers tell each other which disks
  there are. When all of them say the same, and nobody has ever seen an election,
  this is the first start, and all of them may vote. If one of them is not there, the
  others wait for it: maybe it knows that they have lost their disks.
- **If most of the brokers have lost their disks, nobody leads any more.** The one
  that is left cannot know whether it has everything that a client was told is
  stored. One disk after the other can be lost, if there is enough time in between
  for the broker to get everything again. (With only two brokers, one lost disk is
  too many already. But two brokers are not worth much anyway: if one of them is
  gone, the other one cannot do anything.)

### When the disk hangs

A disk that is broken says so, and then the broker stops. But a disk can also say
nothing at all, for seconds or for minutes. Disks in the cloud do that now and then.
Whoever waits for such a disk hangs, too, and in a broker that is the goroutine that
does all the work of the journal.

The others notice. They hear nothing more from this broker, and choose a new leader
after a second or two. But the clients of the old one do not. They are still connected,
and wait for answers that do not come. So a second goroutine watches the first one, and
never touches the disk itself:

```
clients            broker 1, its disk hangs            brokers 2 and 3
   | -- messages ----> |                                      |
   |                   |  (one second without an answer       |
   |                   |   from the disk: I do not lead       |  (one to two seconds
   | <-- hangs up ---- |   any more)                          |   without a sign of life:
   |                   | <------- "I lead now" (broker 2) --- |   a new leader)
   | -- "who leads?" > |                                      |
   | <- "broker 2" --- |                                      |
   | -- messages --------------------------------------------> |
```

Broker 1 cannot write down what the others send now, so it throws it away. But it still
sees who leads, and can tell its clients. When the disk works again, it follows, and gets
what it has missed. All of that is in `hanging_disk.go`.

It only works if nobody holds a lock while the disk works. Otherwise everybody who needs
that lock waits for the disk as well.

### When something breaks

| What happens | What comes of it |
|---|---|
| A broker dies that does not lead | Clients notice nothing. When it is back, it gets what it has missed. |
| A broker loses its disk | Clients notice nothing, unless it was the leader. It is started with an empty folder, and gets everything. |
| The leader dies | One to two seconds later another broker leads, and clients go there. Everything that a client was told is stored is there. |
| The leader is cut off from the others | After a second or two it stops leading, and hangs up on whoever still waits for an answer. Nobody can say yet whether that message is stored, so the client sends it again, to the new leader. |
| Only some connections between the brokers break, or only in one direction | As long as two of the three hear each other, one of these two leads, and clients go there. If it was another one before, they have to wait for two or three seconds. |
| Two brokers cannot reach each other, and the third one leads | Clients notice nothing. But if the leader dies now, there is nobody to take its place. So the pages of the two say that they cannot reach each other. |
| The network between the brokers is thin | Clients have to wait longer, because the leader sends everything twice. With 10 Mbit/s for each broker, 4.8 Mbit/s of messages are stored. |
| Two of three are gone | Nobody leads, so nothing can be stored or read until one of them is back. Clients keep trying, and go on by themselves then. |
| The power goes out, for one broker or for all | Every broker goes on with what its disk has. That is everything that it has promised to the others, so nothing is missing that counts. |
| The disk of a broker fails | It stops. To the others it is a broker that has died. |
| The disk of a broker is full | The same. It cannot start again until there is more room, and then it gets what it has missed. But all brokers store the same, so the disks of the others are about as full. |
| The disk of the leader does not answer | After a second it stops leading, and hangs up on everyone. Within another second there is a new leader. When the disk works again, the old one follows. |
| The disk of another broker does not answer, or is slow | Clients notice nothing. |
| The disk of the leader is slow | Clients have to wait as long as this disk takes. Only if it needs a second for one sync, another broker takes over. |

The brokers talk to each other on the port that the clients use. Each of them
opens one connection to every other one, says who it is, and then only sends.
What the other one has to say comes on the connection that the other one has
opened. All that comes back on this one is a single byte now and then: your
messages arrive. If that stops, the broker makes a new connection. Two brokers that both
follow would have nothing to say to each other. So every few ticks each broker asks the
others whether they are still there. (While a long message
is on its way, that byte comes for every part of it. Otherwise the two would hear nothing
from each other in a thin network, and think that the other one is gone.) The top of
`broker_messages.go` has the format. It does not matter much if a message gets
lost: a tenth of a second later there is a new one.

What is not there yet, and what to look out for:

- **Never give a broker an old copy of its folder**, from a backup for example. It
  has forgotten its last promises, and nothing in the folder says so. An empty
  folder is fine.
- **There is no way out when most of the disks are lost.** Somebody should be able to
  say: go on with what there is. Until there is a command for that, nobody leads.
- **A leader stays the leader, even if the others would be faster.** Its disk can be a
  hundred times as slow as theirs, or its network. It only stops if it gets nothing done
  for a second.
- **Disks that are far too slow for what comes in make everybody wait.** I sent as much as I
  could to three brokers whose disks took 10 MB a second. They stored 4 to 6 MB a second. But
  there were a few new leaders, and pauses of up to 9 seconds. Nothing gets lost then.
- **A copy is sent as fast as it goes.** If the network between the brokers is slow, it
  can get in the way of what the clients send.
- **The number of brokers is fixed.** Every folder remembers whose it is, and
  how many brokers there are. So the folder of a single broker cannot become
  one of three.
- **Without waiting for the disk (`-fsync=false`)** a broker that is killed
  still loses nothing, but one whose power goes out can forget a promise.

### How this is tested

The code in `raft.go` has no network, no disk and no clock. It is told what
happens, and it says what to do. So the tests can put it into a world that they
make up, and let everything go wrong there:

1. **Stories.** For every rule there is a small one that shows what it is good
   for. Two of them are from the Raft paper: brokers whose journals went
   separate ways (figure 7), and a change that most of the brokers have and
   that still gets lost (figure 8).
2. **Random games.** Messages get lost, come late, twice or in another order,
   connections break in one direction or in both, clocks run at different
   speeds, brokers forget the changes that are in a checkpoint, they lose their
   disks, and they are killed between any two steps of their work. After every
   step the test checks that there are not two leaders in a term, that no change
   is lost that counts, and so on. Every run of the tests plays 1,000 games. A
   game that goes wrong can be played again by its number.
3. **Every situation.** Until there have been three elections, three brokers can
   get into 83,191 different situations. (If two situations differ only in the
   numbers of the brokers, for example, they count as one.) The test visits all
   of them, and checks each. Up to the fourth election there are 1,709,745, and
   that takes about two minutes. If brokers make checkpoints as well, there are
   614,879 up to the third. If one of them loses its disk, there are 783,697 up to
   the second, and if that happens twice, there are 1,468,229 up to the first.
4. **Every repair.** A leader has to bring the journals of the others in line
   with its own, and it only knows about them what their answers say, which can
   be out of date. This test goes through all pairs of short journals, through
   everything that a leader could think about the other one, and through
   everything that the two may have forgotten: 34,600 repairs.

Would the third one notice a mistake? To find out, I took out the rule that
figure 8 is about, which is half a line of code. The test found the trap on its
own, and printed the shortest way into it: 16 steps, with four elections, and
with a broker killed at just the wrong moment three times.

The rest does have a network, a disk and a clock (`journal.go`,
`journal_files.go`, `vote.go`, `cluster.go`):

5. **Round by round.** The journal works in rounds. Here the test does one after
   another by hand, and looks at the order of everything that the broker does:
   first the disk has it, then the others are told.
6. **Several brokers in one program.** They talk over real connections. The
   test cuts some of them off, loses one in five messages, stops brokers and
   starts them again, and lets a disk fail. It lets the disk hang in the middle of every
   kind of write (`hanging_disk_test.go`). It breaks some of the connections, in one or in
   both directions, and says beforehand whether there can still be a leader. It asks every
   broker for everything that a client can ask for: while one of them leads, while nobody
   does, and at the moment when the leader dies (`leader_test.go`). In the middle of a copy it
   breaks the connection, damages a byte, or stops one of the two brokers. And when
   a copy takes the place of the old data, it stops the broker at every single
   moment of that, with and without a power cut (`copy_test.go`). And while a single broker
   works, it cuts the power whenever the disk begins or ends something, about 2,000 times
   (`portions_test.go`).
7. **Brokers that are killed** (`kill_test.go`). Three brokers run as programs of their own.
   While clients work with them, they are killed, and frozen for a while, so that an old
   leader wakes up when there is a new one. There is bad weather, too: disks hang or get
   slow, connections break in one direction or in both, and what the brokers send to each
   other comes late or in small pieces. The power goes out, for one of them or for all at
   the same moment: whatever a disk had not confirmed by then is gone, or it is garbage. Now
   and then a broker loses its disk, and sometimes the leader is killed at the same moment.
   The journals are so short that a broker needs a copy as soon as it was away for a moment,
   and it is often killed again while it gets one. The clients (`kill_clients_test.go`) send
   messages and read them, create topics, take producer IDs, note how far a group has got,
   and ask for that. And a share group works through all messages (`kill_shares_test.go`).
   Its consumers are of all kinds: they finish a message or give it back, forget it, take
   too long, or are gone all of a sudden. A second share group has finished its messages
   long ago, and goes on asking for more. And a consumer group shares the partitions of
   another topic (`kill_groups_test.go`). Its members leave and join, are gone without a
   word, or are busy for so long that the group takes them for dead, and then go on as if
   nothing had happened. All of them check what they are told. And somebody reads the pages
   on which the brokers show how they are doing (`kill_pages_test.go`), and checks whether
   they are right. In the end all three brokers need to have the same messages, and every
   message that a client was told is stored has to be there, once, where the client was
   told. Every run of the tests does that for six seconds. In a run of an hour, the leader
   changed 1,784 times, the weather was bad 3,367 times, and 275 disks were lost. Brokers
   got 765 copies, after 426 tries that were interrupted. 491,874 messages were stored. None
   got lost, and none was there twice. The share groups were handed messages 594,268 times,
   and finished or gave up on every single one. In the consumer group, 4,193 times a member
   got partitions, and 1,065 times one kept them when there was a new leader.
8. **Real clients** (`compat/failover_*`), see "How clients find the leader". Once I let
   them work for 40 minutes, while something bad happened to one of the brokers every ten
   seconds. None of 587,246 messages got lost, or was there twice. And in the end the brokers
   had no more goroutines and open files than in the beginning.

Real clients found a mistake that all the others had missed. The leader was cut
off, and when it was back, the next leader was cut off. Then the two that were
left did not agree on a leader for as long as that took. A connection between
them was from the time before the first cut, and nothing got through on it any
more. The broker at one end did not notice. It heard from the other one all the
time, but on the other one's connection, which was newer. That is why brokers now
confirm what arrives, on the connection on which it has arrived. There is a test
for it with brokers in one program, too.

Three ideas for catching up sounded right to me, and were not:

- **"A broker that waits for its copy takes nothing else until it is there."** Then
  the leader dies, and the broker that has everything cannot do anything without this
  one. The random games found that, before there was any code for it but the rules.
- **"If nobody has seen anything yet, this is the very first start."** When two disks
  are lost, one after the other, everybody can say at some moment that they have
  seen nothing, and still there was an election. The test that visits every situation
  found that. That is why the brokers compare whole lists of disks.
- **"A copy only brings changes."** It can come from a term that the broker has not
  heard of. If it does not note that term, too, a leader from before that can take the
  copy for its own changes. That did not come up in 200,000 random games. The test
  that visits every situation found it at once.

When all of that worked, I tried to break it: with disks that hang or are slow, and with
networks that are thin or broken in one direction. That found more mistakes:

- **Everybody waited for one disk.** When the disk of the leader hung for 29 seconds, there
  was a new leader after two, but the clients of the old one stood still for all of the
  29. After I had changed that, consumers of share groups still did. They waited for a lock,
  and whoever had it waited for the disk.
- **A long message looked like silence.** The leader sends up to two megabytes at once. In a
  network with 10 Mbit/s that takes almost two seconds, and in that time the brokers heard
  nothing else from each other. So they chose one new leader after the other, and got
  almost nothing done: 0.4 Mbit/s. Now every part of a message that arrives is a sign of
  life, and it is 4.8 Mbit/s.
- **A leader with a slow disk noticed very late that it was cut off.** It counted the time in
  rounds of its own work, and with a slow disk a round takes long. Its clients were stuck
  with it for 5 seconds and more. Now it notices about three times as fast.
- **An old leader made its clients lose count**, see "How clients find the leader". That was
  the hardest one to find. It took hundreds of cuts until I saw it a second time.
- **A question got stuck.** A leader stopped leading, hung up on a question that another broker
  had passed on, and won the next election as well. For the other broker nothing had changed,
  so it waited until its 3 seconds were over. One test failed because of that, once in 600
  times. Now the broker asks again.

Would the tests notice a mistake? I broke the code of the last four steps on
purpose, in 520 places, one at a time. 107 of them went unnoticed at first. Now there
are tests for those, or the code turned out not to be needed and is gone. Five are
left. Four of them make no difference. With the fifth one, a consumer may hear a
little later that the leader is gone, but only if that happens in the very
microsecond in which it begins to wait.

What all this does not say: how it goes on three computers. In all of these
tests the brokers were on one, so the network between them was as good as the
test let it be.

### What was tested, and what was not

"All tests pass" does not say much, as long as nobody knows what the tests have tried. So
the one with the brokers that are killed keeps a record of what it has checked, and of what
was wrong with the brokers at that moment. From that it writes a report.
[REPORT.md](REPORT.md) is from a run of an hour. This is what it says:

- **What the broker promises.** There are twenty promises in the test. Sixteen of them are
  for clients, and the first one is: a message that a client was told is stored is there in
  the end. The other four are for somebody who looks after the brokers, see "How a broker
  shows how it is doing". The report says how often each of them was checked.
- **What was wrong meanwhile.** That 491,874 messages were stored says nothing about a
  leader that loses its disk, unless one has lost it at just that moment. So there is a
  table with a row for everything that can go wrong, and a column for every promise. If
  something has not come up, the cell says **never**.
- **What came together.** Two bad things at once are worse than one after the other. So
  every pair has a cell, too.
- **What the pages said.** It says how often something was wrong for longer than a second,
  what looked wrong on the pages then, and after how long.
- **What was not tested.** First it lists the empty cells once more, in words. In this run
  there is none. Then comes what the test cannot say anything about, for example because all
  brokers run on one computer.

If the test finds nothing, is that a good sign, or is it a bad test? To find out, it also
runs on brokers that have something wrong with them. There are 74 of them, each with another
mistake, and mostly that is a single line. A change counts as soon as one broker has it, for
example, or a consumer whose time is up still has a say, or the page says that the disk is
fine while it hangs. A list says which promises each mistake can break
(`broken_list_test.go`). Then the test runs on each of these brokers three times, for up to
five minutes, and what counts is the first thing in its report. [BROKEN.md](BROKEN.md) has
all of it, and this is the short version:

- **Does the test notice?** It noticed 68 of the 74 mistakes every time, and 6 never.
- **Does its report say what is wrong?** 204 times there was something in the report. In 203
  of them the first thing was a promise that this mistake can break, going by my list. The
  other time the report was right as well, and I had overlooked something: the page had said
  that the time of a consumer was up, and then the consumer finished its message all the
  same. So the page had to take that back.
- **Does it blame a broker that is fine?** On the broker as it is, it found nothing.

And the six that it never noticed? For one of them it takes four elections, each at just the
wrong moment, and chance does not bring that (it is the half line that figure 8 is about).
Four are about consumer groups, and the moment in which they can do harm is very short. The
last one was in the broker for a day: the disk hangs while the broker gets a copy, and the
page does not say so. The test had found that by luck. Now it lets that happen on purpose,
and since then it needs 8 to 38 seconds to notice that mistake (three tries, after BROKEN.md
was written). There are tests for single parts of the broker, and these notice all 74.

This is what came out on the way:

- **An old leader told clients old things**, see "How clients find the leader".
- **Then my correction kept clients waiting.** The leader asks its journal before it answers
  some questions. At first every broker did that, also one that knew that it does not lead.
  If its disk hung, the client had to wait for as long as that took.
- **The clients of the test were too impatient to notice that.** They waited for two seconds
  at most, and then they asked another broker. Most real clients wait for half a minute or
  longer. So there are patient ones now, too, and one more promise: a broker that cannot do
  its work hangs up.
- **The most dangerous moment came up too rarely.** Say a broker tells the others that it
  has something, and its disk does not have it yet. That only does harm if all brokers lose
  their power while their disks are slow. Once the test needed 61 seconds to find this
  mistake, and another time it had not found it after 403. Now both things happen more
  often. In five more runs it took between 25 and 223 seconds.
- **After half an hour the test failed, and that was not the fault of the brokers.** There
  were 25 MB of messages by then, and a broker that has lost its disk needs all of them. In
  this weather it was interrupted again and again. Until it has them, both of the others are
  needed, and one of those was away most of the time. So a client could not store its
  message for 30 seconds. Now the test begins anew every five minutes, with empty brokers.
- **In a share group, two consumers could have the same message.** The first storm with a
  share group in it found that after 11 seconds: a message was handed to two consumers, and
  both were told that it was the fifth time. One reason was an old leader, see "How clients
  find the leader". The other one was a crash: a consumer did not have to wait until the
  disk knew that a message was out, so the broker could forget it. In three and a half
  minutes that came up 316 times among 25,000. Now the consumer waits, and it has never come
  up again.
- **In a consumer group, two members could have the same partition.** The first storm with a
  consumer group in it found that after four seconds, see "When the broker is gone for a
  moment".
- **Once the test blamed a broker that had done nothing wrong.** After a power cut it could
  not read its own files. For every file, the test notes how much the disk has confirmed,
  and destroys the rest. But a broker can wait for the same file twice at the same time, and
  the test believed the wait that was over last, and not the one that had begun last. So it
  destroyed something that was safe. That came up once in many hours. In a test made for
  this moment it came up within two minutes, and with the correction not in 847 tries.
- **One mistake was only noticed by luck.** When I put all the old mistakes into the broker
  once more, one of them went unnoticed for five minutes: a broker without a leader that
  never hangs up. The patient clients ask it twice, but both answers had come before the
  broker could notice that it was cut off. Now they wait for a moment in between, and the
  test needs less than 40 seconds to notice that mistake (three tries).
- **The report blamed the wrong promise.** A broker had stopped by itself, and the report
  said that a client could not go on. That was true, but it did not help. Another time it
  said that two brokers did not have the same messages, and they had. For six of the
  mistakes in the list there was something wrong like that. So now it is a promise that a
  broker stays up, for example. And when a broker says that a producer has left out a
  message, the test looks whether that message is gone, or only forgotten.
- **Nobody asked for those who have nothing to do.** A broker got a copy, and what the share
  groups had done was missing in it. The test hardly ever noticed. Its share group always
  does something new, and after that every broker knows again how things are. So now there
  is a second group, which has finished its messages long ago and goes on asking. Since then
  the test notices that mistake every time.
- **An empty broker hardly ever had a chance to do harm.** A broker that has lost its disk
  may not vote before it has got everything again. If it does, that is only bad if the
  leader is gone at that very moment, and if the third broker does not have everything
  either. Now the test lets that happen on purpose, every now and then.
- **Nobody was quiet for as long as they may.** The members of the consumer group said
  something all the time, or they were quiet for so long that the group took them for dead.
  Now some of them say something only just in time.
- **Five times my list was wrong, and not the report.** I was sure that one of the mistakes
  breaks no promise at all: the broker does not take a member for alive when it fetches its
  partitions. Then the test found two members with the same partition, once in six storms. A
  member that comes late to fetch its partitions is out a moment later, somebody else gets
  them, too, and both work on them.
- **Five times the pages were right, and my idea of what they have to say was not.** A
  broker had stood still, for example. When it went on, it first answered what the leader
  had asked before that. So the leader said for a moment that this broker is up, although
  nothing could get through to it any more. The test took that for a mistake.
- **For 30 seconds nobody could store anything.** An accident has to show up on the pages if
  it goes on for long enough. So some of them last longer now. Once there was one after the
  other, without a pause. Now nothing is wrong for a moment after 20 seconds at the latest.

## How fast it is

Measured on 25 Dec 2026 on a small cloud machine: 2 CPU cores, shared by the
broker and the program that measures it, and a disk that confirms a small
write in about 0.09 ms. Read these as rough numbers, and measure on your own
machine (see "Run it" below). Every number is the middle of at least three
runs.

**Sending.** Every producer has its own connection, sends a request with 10
messages of 100 bytes, and waits for the answer before it sends the next one.
All producers send to the same partition. Messages per second:

| | 1 producer | 8 producers | 64 producers |
|---|---|---|---|
| not waiting for the disk (`-fsync=false`) | 694,000 | 1,151,000 | 1,268,000 |
| waiting for the disk | 65,000 | 236,000 | 744,000 |
| requests covered by each sync | 1 | 4 | 22 |
| waiting for a pretended disk that takes 2 ms | 4,500 | 18,100 | 135,000 |
| requests covered by each sync | 1 | 4 | 32 |

Many disks need a millisecond or more to confirm a write, so the last two
rows pretend to have one: the broker waits 2 ms in the place of the sync. Such
a disk confirms 500 writes a second at best. Without sharing syncs that would
be 5,000 messages a second, no matter how many producers there are.

Each sync covers half of the producers there, not all of them. The producers
that one sync answered send their next request while the next sync is already
running, so the producers take turns in two halves.

**What the journal is good for, and what it costs.** Before the journal, every
partition had only its own file, and its own syncs. The version just before it
(commit `e5f72f5`) was measured in turns with the first one that had it. That was on
23 Dec 2026, when the machine was only half as fast, so compare these numbers only with
each other. Messages per second, waiting for the disk:

| | without the journal | with the journal |
|---|---|---|
| 64 producers, 1 partition | 292,000 | 304,000 |
| 64 producers, 8 partitions | 54,000 | 321,000 |
| 64 producers, 64 partitions | 55,000 | 321,000 |
| 1 producer, 1 partition | 29,000 | 22,000 |
| 8 producers, 8 partitions, 1,000 messages in a batch | 2,620,000 | 1,830,000 |

One sync now covers whatever is waiting, for any partition. That makes sending
to many partitions six times as fast. It has two prices:

- **Every message is written twice**, into the journal and into the file of its
  partition. With small batches that hardly matters. With big ones the disk is
  the limit, and 200 MB a second are left of 290.
- **Every request is handed to the journal's goroutine and back.** A lone
  producer notices that, because nobody shares the trip with it. Without
  waiting for the disk it notices it most: 368,000 messages a second, where it
  was 899,000.

With a real client (see below) the difference was not larger than between two runs of the
same version, about 10 %.

**Three brokers.** Here the broker that the producers send to leads two others,
and answers when two of the three have the messages on their disks. Messages per
second:

| | 1 producer | 8 producers | 64 producers |
|---|---|---|---|
| one broker | 65,000 | 236,000 | 744,000 |
| three brokers | 42,000 | 100,000 | 353,000 |
| one broker, with a pretended disk that takes 2 ms | 4,500 | 18,100 | 135,000 |
| three brokers, each with such a disk | 4,400 | 12,500 | 88,000 |
| and a message takes 1 ms from one broker to another | 2,200 | 9,000 | 66,000 |
| and it takes 10 ms | 430 | 2,200 | 13,700 |

In the first two rows the three brokers share two processor cores and one disk,
and all of them have to do the whole work. The fourth row is closer to three
computers in one room. A lone producer hardly notices there that it waits for two
disks, because they work at the same time. The last two rows are for brokers in different
towns, or in different countries. (The way between them is pretended, like the disk.)

**Where does the time go?** If there is more than one producer, three brokers store only
two thirds of what one broker does, although their disks are just as fast. That is
because of the rounds in which the leader works. It sends the changes to the others, and
then it waits for its own disk. The others are done a moment after the leader, and by then
it has begun with the next round. So their answers have to wait until its disk is done
once more:

```
           0 ms                      2 ms                      4 ms
leader     | round 1: its disk works | round 2: its disk works | round 3: "it is stored"
the others  | their disks work        | "we have round 1"
```

You notice it most if you do not send all the time. With a hundred clients that send something
now and then, 1,000 requests a second together, half of the requests take 5.8 ms or less, and
99 in 100 take 9.4 ms or less.

It could be faster. A change counts when most of the brokers have it, and the leader does not
have to be one of them. So it could answer while its own disk is still at work. I have tried
that, in a quick and dirty way: 1.4 times as many messages, and 3.6 ms instead of 5.8. But the
rules and their tests have to know about it before it can go in here.

Over a long distance it is something else: the others get the next changes only when they have
confirmed the last ones. With 10 ms from one broker to another, that is less than 50 times a
second, however fast the disks are.

And when the leader dies? I killed it 40 times. The next message could be stored
0.9 to 1.7 seconds later, half of the times within 1.2 seconds. Real clients
need a little longer to find the next leader. "How clients find the leader" has
the numbers.

And when a broker loses its disk? There was a gigabyte of messages. 2.0 to 2.2
seconds after the broker was started with an empty folder, it had all of them again,
and voted (three tries). Clients noticed little of that: of the messages that were sent one
at a time, half were confirmed within 0.9 ms, and usually it is 0.7 ms. But one in a
hundred took 13 ms or longer, and the slowest one 0.09 seconds. That is also because all
three brokers share one disk here, and the copy is written to that one.

And a heartbeat? With several brokers the leader makes sure that it still leads before it
answers one (see "When the broker is gone for a moment"). That takes 0.4 ms instead of 0.01,
and 2.5 ms if each disk takes 2 ms. If many consumers send one at the same time, they share
the wait: with 64 of them the three brokers answer 26,000 heartbeats a second, or 8,000 with
such disks. A consumer sends one every 3 seconds.

**Reading.** One consumer that asks for 1 MB at a time gets 7,000,000 to 7,900,000
messages a second, more than 800 MB a second. The journal has no part in reading.

**With a real client.** `compat/bench_librdkafka.py` drives librdkafka from
Python, with the broker waiting for the disk:

- One producer sends a million 100-byte messages as fast as it can: about
  1,530,000 a second to one broker, and 1,120,000 to three. The client packs thousands
  of messages into each request, so one sync covers all of them.
- Producers send one message at a time and wait for each answer:

  | | 1 producer | 8 producers | 32 producers |
  |---|---|---|---|
  | one broker: messages per second | 5,200 | 19,900 | 35,800 |
  | half of them were confirmed within | 0.18 ms | 0.32 ms | 0.73 ms |
  | three brokers: messages per second | 2,900 | 8,900 | 18,400 |
  | half of them were confirmed within | 0.32 ms | 0.81 ms | 1.50 ms |

- One consumer reads everything back at 480,000 messages a second from one broker, and
  at 450,000 from the leader of three. Here the Python client is the limit, not the
  broker. (librdkafka takes a break of a whole second when it has more messages than the
  program has taken. In this check it is a millisecond, see `fetch.queue.backoff.ms`.)

**Share groups, one message at a time.** This is a share group used as a
queue of jobs. Every consumer has its own connection and one message. When it
is done with it, it says so in the same request that asks for the next one.
All of them take messages from the same partition. Messages finished per
second:

| | 1 consumer | 8 consumers | 64 consumers |
|---|---|---|---|
| not waiting for the disk (`-fsync=false`) | 56,000 | 90,000 | 86,000 |
| waiting for the disk | 7,100 | 30,400 | 55,200 |
| requests covered by each sync | 1 | 4 | 18 |
| waiting for a pretended disk that takes 2 ms | 440 | 1,800 | 13,000 |
| requests covered by each sync | 1 | 4 | 32 |

Sharing the wait is what makes this usable. A disk that takes 2 ms can
confirm 500 writes a second at best, and 64 consumers finish 13,000 messages
on it. The first row shows a limit of a different kind: without the wait, 64
consumers get no more done than 8. The state of all share groups is behind a
single lock, and they queue up for it.

These numbers are from 25 Dec. A day later I changed something: a consumer gets
a message only when it is written down that it has it (see "After a restart").
The machine was slower on that day, so I measured both versions in turns. With
up to 8 consumers there is no difference, and there is none with the disk that
takes 2 ms, or with the real client below. With 64 consumers and a fast disk it
is 14 % less. Mostly a consumer waits only once, for what it has said and for
its next messages. But now and then the two end up in different rounds of the
journal, and then it waits twice. There is one more price: if three brokers have
nothing to do, and a message comes, a consumer that waits for it has it after
0.9 ms. Before that it was 0.65 ms.

**Share groups with a real client.** `compat/bench_share_librdkafka.py` lets
one librdkafka share consumer work through 200,000 messages of 100 bytes, and
an ordinary consumer read the same messages, with the broker waiting for the
disk. Messages per second:

| Messages in a batch | The consumer takes | Share consumer | Ordinary consumer |
|---|---|---|---|
| 100 | 500 at a time | 875,000 | 1,870,000 |
| about 9,000 | 500 at a time | 157,000 | 2,040,000 |
| about 9,000 | 50 at a time | 17,900 | 2,270,000 |

The first row is what handing out one message at a time costs: the locking,
the acknowledging, and a request and a wait for the disk for every 500
messages. The other two rows show the price of never taking a batch apart. A
batch of 9,000 of these messages is a megabyte, the most the client puts into
one. A consumer that takes 500 at a time is sent that megabyte 18 times, and
one that takes 50 at a time 180 times. Kafka would lock the whole batch for
the first consumer that asks. That is fast, and it is 18 or 180 times what
the consumer asked for.

What these numbers leave out: a client or a broker on another machine, several
share consumers at once with a real client, and a comparison with Kafka itself.

## How long clients really wait

The benchmarks above are loops: send something, wait for the answer, send the next thing.
They show how much a broker can do. But they are no good for finding out how long people
have to wait. When the broker stands still for a second, the loop stands still, too, and
writes down one request that took a second. In real life nobody stops because a broker does.
At 1,000 messages a second there are a thousand that have to wait, and the loop has never
sent 999 of them. The worse a broker is, the less a loop notices.

So there is a program that sends at a fixed speed. It is in the folder `load/`, and it knows no
more about the brokers than any client does:

```
go run ./load                            # 1,000 messages a second for 30 seconds, to 127.0.0.1:9092
go run ./load -rate 50000 -time 1m       # more of them, and for longer
go run ./load -workers 10                # a share group with 10 workers takes the messages
go run ./load -brokers localhost:9092,localhost:9093,localhost:9094
```

It is known before the run when each message is due. Its clock begins to run then, even if it
cannot be sent yet, because its client is still waiting for an answer:

```
the broker         works |      stands still      | works
a loop sends     x  x  x  x----------------------->x  x  x       one had to wait
load sends       x  x  x  x----------------------->x  x  x
                             x-------------------->
                                x----------------->              everyone who came
                                   x-------------->              had to wait
                                      x----------->
```

(Gil Tene has given the mistake of the loop a name, coordinated omission. His
[wrk2](https://github.com/giltene/wrk2) does for web servers what this program does here.)

There is a line for every second, and in the end a table for all messages together. Here I have
killed the leader of three brokers in the fourth second:

```
1,000 messages a second for 10s, with 100 bytes each
from 10 clients to 1 partition of the topic load-20261231-233818.124, and from there to 1 consumer

         until messages were stored                 until a consumer had them
   time  messages      half       99%   longest    messages      half       99%   longest
     1s     1,057   1.01 ms   3.67 ms   5.97 ms       1,057   1.04 ms   3.71 ms   6.31 ms
     2s     1,001   0.91 ms   3.01 ms   4.66 ms       1,000   0.92 ms   2.98 ms   4.72 ms
     3s       998   0.86 ms   24.8 ms   32.4 ms         999   0.88 ms   24.6 ms   32.4 ms
     4s       750   0.83 ms   2.54 ms   6.27 ms         750   0.84 ms   2.57 ms   6.34 ms  EOF
     5s     1,248    477 ms    1.09 s    1.09 s       1,248    477 ms    1.09 s    1.09 s
     6s       998   0.89 ms   2.95 ms   4.26 ms         997   0.92 ms   2.92 ms   4.27 ms
     7s     1,003   0.82 ms   2.67 ms   5.41 ms       1,004   0.83 ms   2.70 ms   5.42 ms
     8s     1,001   0.80 ms   2.89 ms   7.30 ms       1,002   0.82 ms   2.81 ms   7.04 ms
     9s     1,002   0.87 ms   3.13 ms   6.09 ms       1,000   0.89 ms   3.20 ms   6.20 ms
    10s       942   0.81 ms   2.70 ms   4.99 ms         943   0.81 ms   2.73 ms   5.24 ms

all 10,000 messages                   half       90%       99%     99.9%   longest
until they were stored             0.94 ms   98.0 ms    1.01 s    1.09 s    1.09 s
until a consumer had them          0.95 ms   99.0 ms    1.01 s    1.09 s    1.09 s
the requests alone                 0.93 ms   7.75 ms   9.84 ms   32.5 ms    1.09 s

Every message was stored, and a consumer got it once.
This program woke up too late itself, by 0.34 ms half of the times, and by 4.42 ms at most. That is not counted.
```

Half of the messages were done within the time under "half", and 99 of 100 within the one
under "99%". At the end of a line is what went wrong, if something did. "EOF" means that a
broker has hung up. (In the third second it was the disk. Now and then it takes a nap of 30
ms, and on this machine all three brokers share it. Their pages say that, too.)

The last row of the table is what a loop would say. There the clock begins to run only when
a message is sent. It says that 99 of 100 messages were stored within 10 ms. In truth one in
a hundred had to wait for 1.0 seconds or longer, and one in ten for 98 ms or longer.

**When all is well.** This is how long it took until a message was stored. Every number is the
middle of five runs of 20 seconds, on the small machine from above. The brokers, the clients and
the disk are all on it.

| | half | 99% | 99.9% | the longest |
|---|---|---|---|---|
| one broker, 1,000 messages a second | 0.33 ms | 0.96 ms | 7.83 ms | 25.3 ms |
| one broker, 10,000 messages a second | 0.33 ms | 1.55 ms | 3.90 ms | 6.56 ms |
| one broker, 50,000 messages a second | 0.79 ms | 4.06 ms | 7.60 ms | 16.2 ms |
| one broker, 100,000 messages a second | 0.87 ms | 4.18 ms | 10.0 ms | 22.8 ms |
| three brokers, 1,000 messages a second | 0.59 ms | 1.98 ms | 19.9 ms | 25.8 ms |
| three brokers, 10,000 messages a second | 1.31 ms | 4.02 ms | 7.67 ms | 12.3 ms |
| three brokers, 50,000 messages a second | 1.83 ms | 7.30 ms | 31.5 ms | 40.4 ms |
| three brokers, 100,000 messages a second | 2.08 ms | 8.65 ms | 18.8 ms | 27.5 ms |

Now and then the disk takes a nap of 20 to 40 ms. It does that even when no broker is running, but
only a small program that writes something and waits for the disk, again and again. With 1,000
messages a second such a nap is the longest wait, if there is one in these 20 seconds.

A consumer that is waiting for messages has them at the same time as the sender has its answer.
A worker of a share group has to wait longer. The brokers first write down who has a message, and
only then hand it out (see "After a restart"). With 10 workers it took this long until one of
them had it:

| | half | 99% | 99.9% | the longest |
|---|---|---|---|---|
| one broker, 1,000 messages a second | 0.62 ms | 1.87 ms | 14.8 ms | 22.4 ms |
| one broker, 10,000 messages a second | 0.66 ms | 2.35 ms | 6.16 ms | 17.0 ms |
| one broker, 50,000 messages a second | 1.32 ms | 4.85 ms | 11.8 ms | 19.9 ms |
| three brokers, 1,000 messages a second | 1.15 ms | 3.16 ms | 7.52 ms | 11.5 ms |
| three brokers, 10,000 messages a second | 2.73 ms | 7.01 ms | 14.1 ms | 26.5 ms |
| three brokers, 50,000 messages a second | 3.39 ms | 8.82 ms | 13.8 ms | 21.4 ms |

**When something breaks.** Three brokers get 1,000 messages a second for 20 seconds. After 5
seconds something happens to them, and 8 seconds later it is over. Each of these ten times (on
the day before the change that comes next; it makes no difference for these):

| What happens | the longest wait | 99% | 99% of the requests alone |
|---|---|---|---|
| nothing | 9 to 37 ms | 3.50 ms | 3.31 ms |
| the leader is killed | 1.1 to 2.6 s | 1.15 s | 9.55 ms |
| the leader is cut off from the other two | 1.0 to 1.8 s | 1.11 s | 11.9 ms |
| the leader does not hear the others, but they hear it | 1.8 to 2.9 s | 1.91 s | 12.7 ms |
| the disk of the leader hangs | 1.1 to 1.7 s | 1.25 s | 11.2 ms |
| the leader stands still, for 8 seconds | 8.0 to 8.1 s | 7.89 s | 24.7 ms |
| the same, but clients wait only 2 seconds for an answer (`-timeout 2s`) | 2.0 s | 1.84 s | 10.9 ms |
| a broker that does not lead is killed | 7 to 37 ms | 3.57 ms | 3.57 ms |
| the disk of such a broker hangs | 8 to 36 ms | 3.92 ms | 3.58 ms |
| the disk of such a broker is gone, and it gets a copy of everything | 8 to 36 ms | 3.42 ms | 3.41 ms |

None of these 2,000,000 messages got lost, and none was stored twice. In ten more runs a
share group with 10 workers took the messages while the leader was killed. There the longest
wait until a worker had a message was 1.0 to 1.8 s. In 5 of the ten runs a few messages came
twice (3 at most). Their workers were done with them, but could not say so any more.

The worst thing that can happen is a leader that stands still, for example because its
computer does something else. The other two have a new leader after a second or two. But the
clients do not hear of that. They are waiting for an answer from the old one, and nobody
tells them that it will not come. So it depends on how patient they are. Kafka's own client
waits for 30 seconds (`request.timeout.ms`), and librdkafka for a whole minute
(`socket.timeout.ms`), unless somebody tells them otherwise. This program waits for 30
seconds, too, and with `-timeout 2s` it was over after 2 seconds.

**What it has found.** When I ran this program for the first time, half of the messages were
stored within a few milliseconds, as I had expected. But when three brokers got 50,000 messages a
second, one in a thousand had to wait for more than 0.1 seconds. No benchmark and no page had ever
shown that. It happened whenever the journal had become so long that the brokers made a checkpoint,
and there were two reasons:

- **The disk got the messages of 64 MB of journal at once.** Every message is written twice: to
  the journal, and then to the file of its partition. Nobody waits until the disk has it in the
  second place. So nobody had asked the disk to take it there, until a checkpoint needed all of
  them. And as long as the disk was busy with that, it did not get to the end of the journal, where
  the new messages were.
- **Then 64 MB were deleted at once:** the old file of the journal. That took another 60 ms, and I
  only saw it when the first reason was gone.

Now the disk gets both in portions of a megabyte (`portions.go`). This is what it was before, and
what it is now. I have measured both in turns, five times each for 20 seconds, and these are the
middle values. (With 10,000 messages a second or less there is no difference. The journal does not
get long enough in 20 seconds.)

| | 99% before | 99% now | 99.9% before | 99.9% now | the longest before | the longest now |
|---|---|---|---|---|---|---|
| one broker, 50,000 messages a second | 5.31 ms | 4.06 ms | 36.6 ms | 7.60 ms | 52.5 ms | 16.2 ms |
| one broker, 100,000 messages a second | 8.23 ms | 4.18 ms | 45.5 ms | 10.0 ms | 56.0 ms | 22.8 ms |
| three brokers, 50,000 messages a second | 10.0 ms | 7.30 ms | 120 ms | 31.5 ms | 140 ms | 40.4 ms |
| three brokers, 100,000 messages a second | 83.6 ms | 8.65 ms | 139 ms | 18.8 ms | 162 ms | 27.5 ms |
| one broker, 50,000 messages a second, with a share group | 5.86 ms | 4.85 ms | 35.5 ms | 11.8 ms | 50.2 ms | 19.9 ms |
| three brokers, 50,000 messages a second, with a share group | 14.8 ms | 8.82 ms | 120 ms | 13.8 ms | 139 ms | 21.4 ms |

A copy for a broker that is far behind did the same. On this machine all three brokers share a
disk, and when one of them got a copy of a gigabyte, clients had to wait for 0.29 to 0.32
seconds at the end of it. Now it is 0.04 to 0.07 seconds. The price is that the copy takes 3.4
seconds, and not 2.5.

I have tried portions between a quarter of a megabyte and eight megabytes. With eight, 99 of 100
messages take twice as long as with one, and with less than one it does not get any better. Databases
do this, too. PostgreSQL has a [setting](https://www.postgresql.org/docs/current/wal-configuration.html)
for how much comes together before the disk gets it (`checkpoint_flush_after`).

**Is it right?** A program that measures can be wrong, too. So I have tried to catch it lying:

- The tests put a gate in front of a real broker, and close it for exactly one second. Then
  everybody can calculate what the program has to say. 1,000 messages are due in this second.
  The first one waits for the whole second, the last one for no time at all, and half of them
  for longer than half a second. The program says the same, to within 0.02 seconds.
- I have sent the same messages at the same times with librdkafka, and measured that from
  Python. With 1,000 messages a second to one broker, half of them were stored within 0.50 ms,
  and 99 of 100 within 1.36 ms. In turns with that, this program said 0.41 and 1.34 ms.
  (librdkafka hands every message from one thread to another and back, and that takes a moment.)
- I have planted 20 mistakes in the program, one at a time: a clock that begins too late,
  messages that are left out, a client that forgets something. Its tests noticed every one.

What one has to know about the numbers:

- **The program has a client of its own**, and that one does not lose any time. When something
  goes wrong, it tries again after 10 ms, and it asks all brokers at once who leads. Real
  clients take longer. "How clients find the leader" says how long. They may also wait on
  purpose before they send, so that more messages fit into one request. In Kafka's own client
  that is 5 ms since version 4.0, unless `linger.ms` says otherwise.
- **It can be late itself.** Go wakes up a sleeping program up to a millisecond too late, and
  that is more than a broker needs for a message. So if a client was asleep when a message was
  due, the clock begins to run when it is awake. The last line says how late that was.
- **What is not stored in the end is in the table, too.** Such a message has been waiting until
  the program gave up, 30 seconds after the last one was due. If it were left out, the numbers
  would look best when things are worst.
- **Every run creates a topic of its own**, so it never writes into one that somebody needs. The
  topic stays there, because acklog cannot delete topics yet.
- It speaks nothing but Kafka's protocol, so it should be able to measure Kafka as well. I have
  not tried that.

## How a broker shows how it is doing

If something goes wrong at night, nobody wants to find out from the logs what it is. So a
broker can have a second address, next to the one for clients:

```
go run . -metrics localhost:9101       # and then look at http://localhost:9101/metrics
```

There it shows a page of plain text, with one number per line. This is a part of it:

```
# HELP acklog_leads Whether this broker leads.
# TYPE acklog_leads gauge
acklog_leads 1
# HELP acklog_share_lag How many messages of a partition a share group has not finished yet.
# TYPE acklog_share_lag gauge
acklog_share_lag{group="mails",topic="orders",partition="0"} 12
```

It is the format of [Prometheus](https://prometheus.io/docs/instrumenting/exposition_formats/).
That is a program that reads the pages of all brokers every few seconds, and keeps the
numbers. So one can see how they change, draw them, and be told when one looks wrong.

| What it is about | Numbers (all of them begin with `acklog_`) | What is a bad sign |
|---|---|---|
| who leads | `leads`, `leader`, `term` | nobody leads for more than a few seconds, or the term goes up again and again |
| the other brokers | `reaches`, `follower_up`, `follower_in_sync`, `follower_behind_changes`, `votes` | one of them is down or cannot be reached, or it falls further and further behind. `votes` is 0: it has a new disk, and does not have everything yet |
| the disk | `disk_sync_seconds`, `disk_waiting_seconds`, `disk_free_bytes` (only on Linux), `broken`, `journal_bytes` | `disk_waiting_seconds` grows: the disk hangs. `broken` is 1: it has failed, or it is full |
| the requests | `request_seconds` for each kind, `requests_without_leader_total`, `connections` | they take longer than usual |
| what is stored | `topic_messages_total`, `topic_bytes`, `changes_total` | one broker has less than the others, and it stays that way |
| consumer groups | `group_lag`, `group_members`, `group_generation` | the lag grows. Or the generation goes up all the time: the group shares out its partitions again and again, and does not get to work |
| share groups | `share_lag`, `share_in_flight`, `share_deliveries_total`, `share_results_total`, `share_given_up_total`, `share_members` | the lag grows. Or many results are `time_up`: the consumers are too slow. Or the broker gives up on messages |

Three more numbers are about the program: since when it runs, how much memory it uses, and
how many goroutines it has.

These are the rules for the page:

- **It is there when the rest of the broker hangs**, because that is when somebody needs it.
  So it never waits for the disk or for another broker. It only takes locks that nobody
  holds while waiting for one of these. I had the pages read all the time while the test
  let the disks hang, for up to 2.3 seconds. No page took longer than 40 ms.
- **Most of the numbers are not kept anywhere.** When somebody asks, the broker looks how
  things stand. Only what is over at once has to be counted when it happens: how long
  something took, and what became of a message.
- **Whoever does not know something says nothing.** Only the leader knows how the others are
  doing, and only the leader looks after the groups. The pages of the others do not have
  these numbers. A 0 there would be wrong.
- **Every message that is handed out has one result.** Its consumer can say that it is done
  (`accepted`), that somebody else should have it (`released`), that it is no good
  (`rejected`), or that there is no such message (`gap`). Or the consumer says nothing, and
  its time is up (`time_up`) or it is gone (`consumer_gone`). So the deliveries are all
  results together, and what is in flight. That is true at every moment, and the tests
  check it.
- **A broker counts what it has seen itself.** The counters begin at 0 when it is started,
  and those of the share groups also when it begins to lead. Prometheus knows that counters
  do that.

And this is what one has to know about the numbers:

- For about a second two brokers can say that they lead. The old one is cut off, and does
  not know yet that it is over. The one with the higher `term` is right.
- `Fetch`, `ShareFetch`, `JoinGroup` and `SyncGroup` also wait on purpose, for new messages
  or for other consumers. If they take long, that is not a bad sign.
- A request that another broker passes on to the leader is counted by both.
- A broker only finds out that its disk hangs when it wants to store something. The signs of
  life between the brokers do not need the disk. So as long as there is nothing to store,
  the page says that all is well.
- **The broker does not know how long a client has waited.** It measures from the moment when
  it has read a request until it has the answer. In a trial with the real Prometheus I killed
  the leader twice in 40 seconds. For the client, one message in a hundred took longer than
  a second. The brokers said that they had stored 99 of 100 within 2 ms, and that is true:
  the waiting was done when there was no leader that could have measured it. So somebody has
  to measure from outside, too. "How long clients really wait" is about that.

The names of all topics and groups are on the page, and there is no password. So its address
should not be open to everybody. Without `-metrics` there is no page.

### Does everything that goes wrong show up there?

If something is wrong and the page does not say so, nobody comes. And if it says every day
that something is wrong, and nothing is, nobody comes either. So the test that breaks
something all the time (see "What was tested, and what was not") has somebody in it who looks
at the pages of the three brokers, about 20 times a second, and sees nothing else of them. The
test knows what it has broken, and compares:

- If something is wrong for longer than a second, one can see that on the pages. (The clock
  of the brokers runs five times as fast in this test, so that more can happen in an hour.)
- If only one thing is wrong, nothing else looks wrong. If nothing is wrong, nothing does.
- The numbers are true. What only counts never goes down. No two pages name different leaders
  for the same term. Every message that was handed out has a result, or somebody has it right
  now. And in the end the numbers are what the clients know, and what is in the files.

This is what one sees:

| What is wrong | What the pages say |
|---|---|
| A broker was killed, or it stands still | Its page does not come. After a second the others do not reach it (`reaches`), and the leader says that it is down (`follower_up`). |
| That was the leader | For a second or two no page has a 1 at `leads`. Then another one has it. |
| Two of three are gone | No page has a 1 at `leads`, for as long as that takes. |
| A broker is cut off from the others | Nobody reaches it, and it reaches nobody. The leader says that it is down. And the broker itself does not know who leads (`leader` is -1). |
| Two brokers that follow cannot reach each other | Both say so (`reaches`). Nobody else notices anything. |
| A disk hangs | `disk_waiting_seconds` grows, and the leader says that this broker is down. Or that it does not keep up (`follower_in_sync`), if it is getting a copy at that moment. |
| A disk is slow | `disk_sync_seconds` says that every wait takes long. |
| A broker has a new disk, and does not have everything yet | It says that it may not vote (`votes`). |

Then I did most of this to three real brokers with the usual clock, three times each. The
first of these signs was there after about a second at the latest. And when it was over, it
took up to two seconds until all looked well again.

All that has found five mistakes:

- **Two brokers could not reach each other, and no page said so.** Neither of them led, so they
  had nothing to say to each other, and did not notice themselves. Everything goes on as usual
  then. But if the leader dies, nobody can take its place. Now every broker asks the others
  three times a second whether they are there.
- **A disk hung, and the page said that it did not.** A broker that gets a copy of everything
  stores it next to its usual work. If the disk hung just then, the broker still answered the
  others, so nobody took it for dead. But it did not catch up, and nobody could see why.
- **A broker with a new disk said that it may vote.** It said so until its journal had done
  something for the first time, so mostly for a moment. But if the disk hung then, it went on
  for as long as that took.
- **A broker whose disk hung believed an old leader.** That one had stood still for a while,
  and did not know that there was a new one. For a moment the page said that it leads, and
  clients that asked this broker were sent there, too.
- **The log said too early that a broker may vote again.** The page was right, but the log said
  so a moment before the disk knew it. If the broker was killed just then, it had to begin
  anew. Somebody who went by the log may have replaced the next disk by then. Then two of
  three may not vote, and nobody can ever lead again.

`compat/metrics_librdkafka.py` compares the pages of three brokers with what real clients
know, and reads them with the library of the Prometheus project. It has found a mistake, too: if
a share group had not taken anything from a partition yet, the next leader did not have that
partition on its page. There were 940 messages left, and it said 440.

### Alarms and charts

Nobody looks at these pages all day. So the folder [monitoring](monitoring) has alarms for
Prometheus, and a page with charts for [Grafana](https://grafana.com/oss/grafana/). "Run it"
shows how to start all of it, with three brokers, on your own computer.

An alarm is for when somebody has to do something. If the leader dies, another one leads after
a second or two, and nobody has to get up for that. But the broker that has died is missing,
and it does not come back by itself. So that alarm rings after a minute. These are all of them:

| Alarm | When it rings |
|---|---|
| `NothingCanBeStored` (critical) | For half a minute there has been no leader that can store anything. |
| `DiskAlmostFull` (critical) | There is less than 1 GB left. All brokers store the same, so the disks of the others are about as full. |
| `BrokerDown` | A broker does not show its page, for a minute. |
| `BrokerBehind` | A broker does not have everything that the leader has, for five minutes. |
| `BrokersCannotTalk` | Two brokers are up, and one does not reach the other, for a minute. |
| `DiskSlow` | A disk takes more than 50 ms to store something, or does not answer at all. |
| `DiskFillsUp` | If it goes on like this, the disk is full in three days. |
| `LeaderKeepsChanging` | There were five elections in ten minutes. |
| `GroupFallsBehind` | A group has not read a message that was there ten minutes ago. |
| `MessagesGivenUp` | A share group was given a message five times, and never finished it. |

The two critical ones should wake somebody up: clients cannot work, or soon they cannot. The
others are warnings, and can wait until the morning. What to do is in
[alarms.yml](monitoring/alarms.yml), and it comes with the alarm.

The page with the charts is for what comes next: what is going on, and since when? This is a
part of it. I killed the leader, and started it again after a minute and a half:

```
Leader     Brokers that may fail   Messages per second   99 of 100 stored within   Alarms
broker 3   1                       200                   2.45 ms                   none

What the brokers were doing
broker 1       [ leads          ][ down                           ][ has everything ]
broker 2       [ has everything                                                     ]
broker 3       [ has everything ][ leads                                            ]

When alarms rang
all alarms     [ quiet                                  ][ warning  ][ quiet        ]
BrokerDown 1                                             [ warning  ]
```

Below that there are charts about the messages, the groups, the disks, and the brokers among
themselves. Each broker has the same colour everywhere. The `i` next to a title says what one
sees there, and what a bad sign is.

**Do the right alarms ring?** `compat/monitoring.py` starts three brokers, real clients, and
Prometheus with these files. Then it breaks something, and waits. The right alarms have to
ring, and no others. So that this does not take hours, Prometheus does everything six times
as fast.

| What I did | Which alarms rang |
|---|---|
| nothing | none |
| killed the leader, or let it stand still | `BrokerDown` |
| killed two of three | `BrokerDown` for both, and `NothingCanBeStored` |
| cut a broker off from the others | `BrokersCannotTalk` in every direction, and `BrokerBehind` |
| cut only the connection between two that follow | `BrokersCannotTalk` in both directions |
| let a disk hang, of the leader or of another broker | `DiskSlow` and `BrokerBehind` |
| gave a broker a new disk | none |
| killed the leader five times, and started it again at once | `LeaderKeepsChanging` |
| stopped the consumers of a group | `GroupFallsBehind` |
| had a share group give back every message | `MessagesGivenUp` |
| made up a disk that fills up, and one that is almost full | `DiskFillsUp` for one, `DiskAlmostFull` for the other |
| made up a disk that gets a lot of messages, but only for ten minutes | none |

Trying it out has shown me two mistakes in my first alarms:

- **One of them cried wolf.** Two minutes after the brokers were started, and with only 200
  messages a second, Prometheus believed that all disks would be full in three days. A few
  minutes say nothing about three days. Now it looks at the last six hours and also at the
  last half hour, and it has to look bad for an hour.
- **One of them was too quiet.** A disk with less than 1 GB left was a warning, which can wait
  until the morning. By then it can be too late, and for all three brokers at once.

And these are the limits:

- **I have not seen the page in Grafana itself yet**, because I could not download it on the
  computer where I tried all this. But its settings fit the types that Grafana publishes for version
  13.4.1. Grafana's own code has turned the numbers of real brokers, while they broke down, into
  the texts and colours that I wanted. And Prometheus has an answer for every chart.
- The Prometheus in these checks was an old one, 2.34. The one in `compose.yaml` is newer.
- Prometheus only shows the alarms. To get them by mail or in a chat, it needs an
  [Alertmanager](https://prometheus.io/docs/alerting/latest/alertmanager/). `prometheus.yml`
  says where its address goes.
- If Prometheus is gone, no alarm rings. So somebody has to look after that one, too.

## Run it

You need [Go](https://go.dev/dl/) 1.24 or newer.

```
go run .           # start the broker on 127.0.0.1:9092, storing data in ./data
go run . -metrics localhost:9101     # the same, and it shows how it is doing at http://localhost:9101/metrics
go run ./load      # in a second terminal: send 1,000 messages a second, and see how long they have to wait
go test ./...      # run the tests
go test -run NONE -bench . -benchtime 2s     # run the benchmarks (about a minute)
go test -run TestRaftGames . -raft-games 100000              # play more random games (about four minutes)
go test -run TestRaftInEverySituation -v . -raft-terms 4     # visit more situations (about two minutes)
go test -run TestRaftInEverySituation -v . -raft-terms 3 -raft-checkpoints     # with checkpoints (about a minute)
go test -run TestRaftInEverySituation -v . -raft-terms 2 -raft-disks 1         # with a lost disk (about two minutes)
go test -run TestBrokersThatAreKilled -v . -kill-time 5m     # kill three brokers again and again, in bad weather, for five minutes
go test -run TestBrokersThatAreKilled -v -timeout 0 . -kill-time 1h -report REPORT.md      # the same for an hour, and write the report
go test -race -run TestBrokersThatAreKilled . -kill-time 5m      # the same for five minutes, and look for data races in the brokers
go test -run TestBrokenBrokers -v -timeout 0 . -broken 5m -broken-report BROKEN.md         # the same on 74 brokers that have a mistake in them (two or three hours)
go test -run TestRealBrokersInABrokenNetwork -v . -kill-time 1m                # 200 networks with broken connections (about two and a half minutes)
```

### Three brokers

The quickest way is [Docker](https://docs.docker.com/get-started/get-docker/). This builds the
broker, and starts three of them, with Prometheus and Grafana next to them:

```
docker compose up --build
```

Then the page with the charts is at http://localhost:3000, and the alarms are at
http://localhost:9090/alerts. Send some messages from a second terminal, kill a broker, and look
what happens. After a minute the alarm rings:

```
go run ./load -time 10m -brokers localhost:9092,localhost:9093,localhost:9094
docker compose kill broker1          # in a third terminal
docker compose up -d broker1         # starts it again
docker compose down -v               # stops everything, and deletes all messages
```

Without Docker, each broker needs a terminal, and all of them get the same list. `-id` says which
one in the list a broker is. The very first time, all three have to be there. After
that, two of them are enough:

```
go build -o acklog .
./acklog -brokers localhost:9092,localhost:9093,localhost:9094 -id 1     # first terminal
./acklog -brokers localhost:9092,localhost:9093,localhost:9094 -id 2     # second terminal
./acklog -brokers localhost:9092,localhost:9093,localhost:9094 -id 3     # third terminal
```

Their data goes into the folders `data1`, `data2` and `data3`. After a second or
two each of them says who leads, for example `broker 2 leads (term 1)`. If they should
also show how they are doing, each of them needs a `-metrics` with an address of its own.
Clients can be given the address of any broker, or better all of them, in case one is
down when the client starts:

```
node compat/send.mjs orders "is anybody there?" localhost:9094                 # fourth terminal
python compat/watch.py orders localhost:9092,localhost:9093,localhost:9094     # fifth terminal: prints it, and waits for more
```

Now stop the leader while `watch.py` is waiting, and send another message to one
of the others. `watch.py` has found the next leader, and prints it. (`send.mjs`
and `watch.py` need what is installed below.)

There is a program that does the same in one terminal. It starts three brokers, and
kills the leader when you type `kill`. It can also cut the leader off (`cut`), let its disk
hang (`hang`, which needs Linux and `strace`), or take away a broker's disk (`lose`):

```
python compat/three_brokers.py ./acklog
```

Its brokers show how they are doing at http://127.0.0.1:9202/metrics, and the same with 9203
and 9204.

Do one of these things to the leader, and then send a message from another terminal. It
takes a second or two until it is stored, and `send.mjs` says where:

```
node compat/send.mjs orders "who leads now?" localhost:9192,localhost:9193,localhost:9194
```

Or send messages all the time, and watch how long they have to wait when you do something to
the brokers:

```
go run ./load -time 10m -brokers localhost:9192,localhost:9193,localhost:9194
```

### Real clients

To try it with real clients, keep the broker running and use a second
terminal.

With Node.js:

```
cd compat
npm install
node connect.mjs      # the handshake; add --debug to see the request and the response
node topics.mjs       # create a topic and read it back
node produce.mjs      # send messages and check their offsets
node groups.mjs       # consumers in a group: join, rebalance, leave, carry on
node failover.mjs ../acklog         # starts three brokers, and kills the leader again and again (see below)
node send.mjs <topic> <message>     # send one message
```

With Python:

```
cd compat
pip install -r requirements.txt
python topics_librdkafka.py          # create a topic and read it back, with its ID
python topics_kafka_python.py
python roundtrip_librdkafka.py       # send messages and read them back
python roundtrip_kafka_python.py
python groups_librdkafka.py          # consumers in a group: join, rebalance, leave, carry on
python groups_kafka_python.py
python share_join_librdkafka.py      # a share consumer gets into a share group and out again
python share_queue_librdkafka.py     # share consumers take messages, commit and close: each message once, and again if it is not finished
python share_restart_librdkafka.py ../acklog     # kills the broker again and again while share consumers work (see below)
python power_cut.py ../acklog        # cuts the power of a broker at many moments, on paper (see below)
python failover_librdkafka.py ../acklog       # starts three brokers, and lets all kinds of things happen to them (see below)
python failover_kafka_python.py ../acklog
python metrics_librdkafka.py ../acklog        # starts three brokers, and compares their pages with what the clients know
python monitoring.py ../acklog <prometheus>   # starts three brokers and the program of Prometheus, breaks things, and looks which alarms ring
python watch.py <topic>              # print a topic's messages as they arrive
python read_log.py ../data/<topic>-<ID>/0.log     # print the messages in a log file
python bench_librdkafka.py           # measure sending and reading with a real client
python bench_share_librdkafka.py     # measure a share consumer next to an ordinary one
```

A message stays locked for its share consumer for 30 seconds, which is long
to wait for in a check. Start the broker with a shorter time, and say so,
and `share_queue_librdkafka.py` also checks that a lock runs out:

```
go run . -lock-time 3s
python share_queue_librdkafka.py 127.0.0.1:9092 3
```

`share_restart_librdkafka.py` kills the broker the hard way, so it starts one
of its own, with a data folder that it deletes at the end. The `failover` checks
start three. They take three to eight minutes, and they let disks hang only if there is
`strace`. Build the program first, with `go build -o acklog .`

`power_cut.py` starts its own brokers too, and needs Linux and `strace`. More
power cuts, other moments, and a broker that does not wait for the disk:

```
python power_cut.py ../acklog 500 7              # 500 power cuts; 7 picks other moments than 1, 2 or 3
python power_cut.py ../acklog 500 7 no-fsync
```

To see what happens when answers get lost, start the broker so that it sends
its clients through a proxy. Each check starts the proxy itself, lets it
throw away one in three of the broker's answers, and looks at what is stored:

```
go run . -advertise 127.0.0.1:9093      # tell clients to connect to the proxy's address
python retry_librdkafka.py
python retry_kafka_python.py
node retry.mjs
```

`retry.mjs` and `failover.mjs` need Python too, for the proxy and for the
brokers. They run it with the command `python3`; set the environment variable
`PYTHON` to use another one.

`-advertise` is also what a broker in a container needs, where the address
it listens on is not the one its clients can reach. While the broker runs
with it, the other checks only reach the broker when something is listening
at that address; `python lossy_proxy.py` will do. With `-brokers` it takes a
list: an address for every broker, in the same order, and the same list for all
of them. The brokers themselves go on using the addresses in `-brokers`.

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
| `main.go` | reads the flags (`-addr`, `-advertise`, `-brokers`, `-data`, `-fsync`, `-group-delay`, `-id`, `-journal-size`, `-lock-time`, `-metrics`) and starts the server |
| `server.go` | accepts connections, reads one request at a time, sends the response, says when a connection has ended, and takes in what other brokers have to say |
| `leader.go` | how clients find the broker that leads: which requests any broker takes, and passing them on to the leader |
| `wire.go` | turns bytes into numbers and strings, and back, in both of Kafka's formats, the old one and the newer "flexible" one |
| `api_versions.go` | the `ApiVersions` request and its response |
| `metadata.go` | the `Metadata` request: which brokers and topics exist, who leads, and the topics' IDs |
| `create_topics.go` | the `CreateTopics` request |
| `produce.go` | the `Produce` request: storing the messages a client sends |
| `fetch.go` | the `Fetch` request: handing messages to a consumer, or waiting for some to arrive |
| `list_offsets.go` | the `ListOffsets` request: where a partition starts and ends |
| `find_coordinator.go` | the `FindCoordinator` request: which broker looks after a group |
| `join_group.go`, `sync_group.go`, `heartbeat.go`, `leave_group.go` | the four requests a consumer sends as a member of a group |
| `groups.go` | the rules of consumer groups: who is a member, when to rebalance, who leads |
| `groups_journal.go` | what goes into the journal about consumer groups, and how a group goes on after a restart or with another leader |
| `share_group_heartbeat.go` | the `ShareGroupHeartbeat` request: the one request a consumer sends as a member of a share group |
| `share_groups.go` | the rules of share groups: who is a member, which partitions a member gets, epochs |
| `share_fetch.go` | the `ShareFetch` request: handing messages to a member of a share group, taking in what the member says about earlier ones, or waiting |
| `share_acknowledge.go` | the `ShareAcknowledge` request: a member says what became of its messages without asking for more, and closes its share session |
| `share_requests.go` | what `ShareFetch` and `ShareAcknowledge` have in common: the partitions a request names, the acknowledgements it carries, and how those are taken in |
| `share_sessions.go` | the share sessions, which remember a member's partitions and end with its connection, and the store that locks messages for members |
| `share_partitions.go` | what a share group knows about one partition: which messages are free, locked or done, and how often each was handed out |
| `share_journal.go` | what goes into the journal about share groups, and how a share group carries on after a restart or with another leader |
| `offset_commit.go`, `offset_fetch.go` | the requests that store and read back how far a group has read |
| `offsets.go` | the committed offsets of consumer groups |
| `journal.go` | the list that every change goes through. It works in rounds: send the changes to the other brokers, write them down, share the wait for the disk, and carry out in order what counts |
| `journal_files.go` | the journal on the disk: writing changes, reading them back at startup, and going on in a new file |
| `portions.go` | how the disk gets the messages that are in the files of the partitions, and how an old file of the journal is deleted: a megabyte at a time, so that nobody has to wait for that |
| `vote.go` | the small file with a broker's vote. It also says whose folder this is, and whether the broker has lost its disk |
| `hanging_disk.go` | what a broker does when its disk does not answer: it stops leading, and hangs up on everyone |
| `copy.go` | how a broker catches up that is too far behind: the leader gives it a copy, and the copy takes the place of what the broker had |
| `storage.go` | everything that is stored, held together: the kinds of changes, and how it all comes back at startup |
| `checkpoint.go` | how everything stands after a certain change, so that the journal does not grow for ever |
| `files.go` | replacing a file in one go, and making sure that the disk has a file or a folder |
| `raft.go` | the rules by which several brokers agree on one journal: who leads, and which changes count |
| `cluster.go` | the list of brokers with their addresses, and the way to each of the others |
| `broker_messages.go` | what the brokers say to each other, as bytes |
| `signal.go` | a way to wake up everyone who is waiting: consumers waiting for messages, group members waiting for a rebalance, share consumers waiting for a message to come free, clients waiting for a leader |
| `topics.go` | the topics the broker keeps, adding batches to their partitions, and the rules for topic names |
| `topic_id.go` | the permanent ID of a topic: making one up, and writing it as text |
| `log.go` | the file behind one partition: adding batches, reading them back from an offset on or for a run of offsets, checking the file at startup, and taking in what another broker sends |
| `batch.go` | the header of a record batch, the unit in which messages arrive |
| `producers.go` | what a partition remembers about each producer, to tell a batch that is sent twice from a new one |
| `init_producer_id.go` | the `InitProducerId` request: a producer asks for its ID |
| `producer_ids.go` | the count of producer IDs, so that no ID is handed out twice |
| `errors.go` | the error codes sent to clients |
| `metrics.go` | the page on which a broker shows how it is doing |
| `free_space_linux.go`, `free_space_other.go` | how much more fits on the disk |
| `*_test.go` | the tests, next to the code they test |
| `raft_test.go`, `raft_game_test.go`, `raft_every_test.go` | the tests for `raft.go`: a small story for every rule, random games, and every situation that three brokers can get into |
| `journal_round_test.go`, `cluster_test.go`, `leader_test.go`, `copy_test.go`, `hanging_disk_test.go`, `kill_test.go` | the tests with several brokers: one round after another by hand, several brokers in one program, how clients find the leader, brokers that get a copy, disks that hang, and brokers that are killed |
| `kill_clients_test.go`, `kill_shares_test.go`, `kill_groups_test.go`, `kill_pages_test.go`, `report_test.go` | the clients that work with the brokers that are killed, the share groups and the consumer group among them, somebody who looks at the pages of these brokers, and the report about what was tested |
| `broken_test.go`, `broken_list_test.go` | the same test on brokers that have a mistake in them, and the list of these mistakes |
| `monitoring_test.go` | whether the alarms and the charts only ask for numbers that are on the page |
| `bench_test.go` | the benchmarks: how fast sending, reading and share groups are |
| `monitoring/` | the alarms for Prometheus, and the page with the charts for Grafana |
| `compose.yaml`, `Dockerfile` | three brokers, Prometheus and Grafana on one computer, each in a container |
| `load/` | a program of its own that sends messages at a fixed speed, and measures how long clients wait. `load.go` is one run, `send.go`, `read.go` and `work.go` are the clients that send, that read, and that work in a share group, and `waits.go` counts |
| `compat/` | scripts that run real clients against the broker |

The broker uses only Go's standard library, and so does the program in `load/`.

### What happens to one request

1. The client opens a TCP connection. `Serve` accepts it and starts
   `handleConnection` for it.
2. Every Kafka message starts with 4 bytes that say how long it is.
   `readFrame` reads those 4 bytes, then exactly that many more.
3. `handleRequestOn` reads the header that every request starts with: which
   operation (the "api key"), which version of it, a correlation ID, and the
   client's name. The api key and the version also say which of Kafka's two
   formats the rest is in: the old one, or the newer and more compact one
   that Kafka calls flexible. The top of `wire.go` shows both side by side.
4. If another broker leads, some requests are passed on to that one, and its
   answer is the answer (`leader.go`).
5. The api key picks the handler, for example `handleMetadata`. The handler
   reads the rest of the request and builds the response, starting with the
   same correlation ID, so the client can match the answer to its question.
   If the request changes something, the handler hands the change to the
   journal and waits until it has been carried out.
6. `writeFrame` sends the response back with its length in front, and the
   loop waits for the next request.

## Plan

Stage 1, a single broker:

- [x] answer `ApiVersions`
- [x] `Metadata` and `CreateTopics`, so clients can see topics
- [x] `Produce`: write messages to a log file on disk
- [x] `Fetch`: read them back
- [x] benchmarks, and producers that share the wait for the disk
- [x] consumer groups, which most consumers use to share out a topic's partitions
- [x] spotting batches that a producer sent twice (idempotent producers)

Stage 2, share groups (KIP-932):

- [x] the newer request format, a permanent ID for every topic, and
      `Metadata` with those IDs
- [x] `ShareGroupHeartbeat`: consumers join a share group and are given
      partitions
- [x] `ShareFetch`: messages are handed out, each one locked for a consumer,
      who accepts, releases or rejects it with its next `ShareFetch`
- [x] `ShareAcknowledge`: a consumer acknowledges without asking for more
      messages, which it needs to commit and to close
- [x] what a share group has done with its messages is kept on disk, so that
      it carries on after a restart

Stage 3, several brokers that keep copies of everything. One of them leads and
talks to the clients. It copies its journal to the others, and a change counts
when most of the brokers have it. If the leader dies, another broker carries on
from the same journal:

- [x] one journal on one broker, which every change goes through
- [x] the rules of Raft on their own, without network, disk or clock: who
      leads, and which changes count
- [x] three brokers that choose a leader and copy the journal
- [x] clients find the leader, and carry on when it is killed
- [x] a broker that was away, or that has lost its disk, catches up
- [x] trying to break it: killed brokers, cut networks, slow disks, and how
      fast three brokers are

Stage 4, a report that says what was tested and what was not. Three brokers break down at
random while clients work with them, and the test writes down what it has checked:

- [x] a list of what the broker promises, a report with every promise and everything that
      was wrong, and clients that check more than messages
- [x] share groups in the same storm: a message is with one consumer at a time, also if
      an old leader does not know yet that it is over
- [x] consumer groups in the same storm: a partition belongs to one member at a time
- [x] brokers with a mistake in them: the test has to notice, and its report has to name a
      promise that is really broken

Stage 5, running it like a real service:

- [x] a page on which every broker shows how it is doing
- [x] the storm reads these pages: every accident has to show up in a number, and when all
      is well, no number may look wrong
- [x] a program that sends messages at a fixed speed, and measures from outside how long
      clients really wait
- [x] making the slowest part faster, with numbers from before and after. That was the
      checkpoint: until the disk had the messages for it, everybody had to wait
- [x] a page with charts, and an alarm for what needs somebody

After that:

6. a queue layer on top (retries, delays, dead letters) with a TypeScript SDK
