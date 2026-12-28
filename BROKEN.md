# Brokers with a mistake in them

[REPORT.md](REPORT.md) says that nothing was wrong with the broker. That can be a good sign,
and it can also be a bad test. So here is the same test on brokers that have something wrong
with them. Each one has another mistake, and most of the mistakes are a single line. The test
ran on every broker 3 times, for up to 5m each time. This page was written by a test, too, and
this is how to write it again:

```
go test -run TestBrokenBrokers -v -timeout 0 . -broken 5m -broken-report BROKEN.md
```

This one is from 28 Dec 2026, version 686fc39. Everything ran on one computer with 2 processor cores.

- **Does the test notice?** There are 57 mistakes. The test noticed 51 of them every time, 1 now
  and then, and 5 never. (Some things it only looks at in the end. Then it takes the whole 5m.)
- **Does the report say what is wrong?** For every mistake the list says beforehand which
  promises it can break. For 11 of them that is almost every promise, because the brokers do
  not agree any more about what is stored. For the others it is one or a few. The test noticed
  something 155 times. In 154 of them the first thing in its report was one of these promises.
- **Do the small tests notice, too?** That is all the other tests, the ones that look at one
  part of the broker at a time. They noticed 57 of the mistakes.
- **And if nothing is wrong?** On the broker as it is, the test noticed something in 0 of 3
  times.

|  | What is wrong with the broker | Noticed | After | The promise in the report | A small test that notices it |
|---|---|---|---|---|---|
| 1 | [a change counts as soon as one broker has it](#1-a-change-counts-as-soon-as-one-broker-has-it) | 3 of 3 times | 0.7, 4.0, 6.4 s | **stored**, **stays up** | TestWhatIsAnsweredIsOnMostOfTheDisks |
| 2 | [a broker votes for one that has less than itself](#2-a-broker-votes-for-one-that-has-less-than-itself) | 3 of 3 times | 3.1, 3.8, 8.4 s | **one at a time**, **up to date** | TestNobodyLeadsAfterALostDisk |
| 3 | [a broker does not write down whom it has voted for](#3-a-broker-does-not-write-down-whom-it-has-voted-for) | 3 of 3 times | 1.8, 8.9, 47.5 s | **one at a time** | TestWhoIsWelcome |
| 4 | [a broker votes although it has just lost its disk](#4-a-broker-votes-although-it-has-just-lost-its-disk) | 3 of 3 times | 33.7, 13.7, 5.8 s | **up to date**, **producer IDs** | TestNobodyLeadsAfterALostDisk |
| 5 | [a broker with a new disk votes before it has everything again](#5-a-broker-with-a-new-disk-votes-before-it-has-everything-again) | 3 of 3 times | 273.5, 97.1, 53.5 s | **one owner**, **one at a time**, **done is done** | TestRoundsOfANewcomer |
| 6 | [a broker with a new disk never votes again](#6-a-broker-with-a-new-disk-never-votes-again) | 3 of 3 times | 29.5, 34.6, 18.7 s | **same copies** | TestABrokerThatHasLostItsDisk |
| 7 | [a leader that nobody follows any more goes on](#7-a-leader-that-nobody-follows-any-more-goes-on) | 3 of 3 times | 26.1, 60.4, 53.9 s | **hangs up** | TestALeaderThatIsCutOff |
| 8 | [a leader counts the copies of a change from an old term](#8-a-leader-counts-the-copies-of-a-change-from-an-old-term) | 0 of 3 times |  |  | TestRaftInEverySituation |
| 9 | [a leader needs all brokers, and not only most of them](#9-a-leader-needs-all-brokers-and-not-only-most-of-them) | 3 of 3 times | 8.0, 26.1, 12.9 s | **without one**, **goes on** | TestAnotherBrokerTakesOver |
| 10 | [a broker keeps what the next leader does not have](#10-a-broker-keeps-what-the-next-leader-does-not-have) | 3 of 3 times | 59.2, 3.9, 34.2 s | **producer IDs** | TestALeaderThatIsCutOff |
| 11 | [a broker says that it has something before its disk does](#11-a-broker-says-that-it-has-something-before-its-disk-does) | 2 of 3 times | 101.3, 18.9 s | **up to date**, **stored** | TestWhatIsAnsweredIsOnMostOfTheDisks |
| 12 | [nobody waits until the disk has the journal](#12-nobody-waits-until-the-disk-has-the-journal) | 3 of 3 times | 6.1, 6.3, 8.9 s | **up to date**, **stays up** | TestWhatIsAnsweredIsOnMostOfTheDisks |
| 13 | [a checkpoint does not wait until the disk has the messages](#13-a-checkpoint-does-not-wait-until-the-disk-has-the-messages) | 3 of 3 times | 2.6, 4.5, 2.1 s | **stays up** | TestACopyIsPutInItsPlaceInOneStep |
| 14 | [a broker that follows leaves out one change in a thousand](#14-a-broker-that-follows-leaves-out-one-change-in-a-thousand) | 3 of 3 times | 19.6, 29.0, 8.3 s | **up to date**, **same copies**, **same for all** | TestABrokerThatWasAwayForTooLong |
| 15 | [nobody notices a disk that hangs](#15-nobody-notices-a-disk-that-hangs) | 3 of 3 times | 128.3, 81.7, 305.5 s | **hangs up**, (it names none) | TestTheDiskOfTheLeaderHangs |
| 16 | [a broker whose disk hangs does not hang up](#16-a-broker-whose-disk-hangs-does-not-hang-up) | 3 of 3 times | 173.4, 114.1, 51.1 s | **hangs up** | TestTheDiskOfTheLeaderHangs |
| 17 | [a broker that is too far behind gets no copy](#17-a-broker-that-is-too-far-behind-gets-no-copy) | 3 of 3 times | 16.7, 12.8, 24.8 s | **goes on**, **same copies** | TestABrokerThatWasAwayForTooLong |
| 18 | [nobody looks for messages that come in twice](#18-nobody-looks-for-messages-that-come-in-twice) | 3 of 3 times | 304.4, 305.7, 304.4 s | **once** | TestAProducerSendsItsBatchesAgainAfterARestart |
| 19 | [a broker forgets at a restart what the producers have sent](#19-a-broker-forgets-at-a-restart-what-the-producers-have-sent) | 3 of 3 times | 4.6, 7.7, 5.2 s | **stored**, **up to date** | TestABrokerThatWasAwayForTooLong |
| 20 | [every broker makes up its own ID for a topic](#20-every-broker-makes-up-its-own-id-for-a-topic) | 3 of 3 times | 0.7, 0.4, 2.3 s | **stays up** | TestSeveralBrokersKeepTheSameData |
| 21 | [a topic can be created twice](#21-a-topic-can-be-created-twice) | 3 of 3 times | 2.6, 1.1, 3.3 s | **topics** | TestSeveralBrokersKeepTheSameData |
| 22 | [the producer IDs begin anew at a restart](#22-the-producer-ids-begin-anew-at-a-restart) | 3 of 3 times | 2.9, 0.7, 5.1 s | **producer IDs** | TestABrokerThatWasAwayForTooLong |
| 23 | [a checkpoint forgets how far the consumer groups have got](#23-a-checkpoint-forgets-how-far-the-consumer-groups-have-got) | 3 of 3 times | 7.0, 3.2, 7.3 s | **up to date** | TestABrokerThatWasAwayForTooLong |
| 24 | [a leader does not make sure that it still leads](#24-a-leader-does-not-make-sure-that-it-still-leads) | 3 of 3 times | 74.6, 48.8, 33.6 s | **up to date** | TestAnOldLeaderTellsNothingOld |
| 25 | [a broker that does not lead asks its journal whether it does](#25-a-broker-that-does-not-lead-asks-its-journal-whether-it-does) | 3 of 3 times | 14.3, 47.8, 167.6 s | **hangs up** | TestTheDiskOfTheLeaderHangs |
| 26 | [a broker that finds no leader never hangs up](#26-a-broker-that-finds-no-leader-never-hangs-up) | 3 of 3 times | 131.1, 202.1, 51.5 s | **hangs up** | TestNobodyLeads |
| 27 | [a consumer gets its messages before that counts](#27-a-consumer-gets-its-messages-before-that-counts) | 3 of 3 times | 11.3, 27.7, 5.1 s | **one at a time** | TestAnOldLeaderTellsNothingOld |
| 28 | [a consumer hears that a message is done before that counts](#28-a-consumer-hears-that-a-message-is-done-before-that-counts) | 3 of 3 times | 12.2, 44.9, 4.2 s | **done is done** | TestALeaderThatIsCutOff |
| 29 | [a consumer whose time is up still has a say](#29-a-consumer-whose-time-is-up-still-has-a-say) | 3 of 3 times | 13.0, 12.7, 12.7 s | **too late** | TestShareAcknowledgeAfterTheLockRanOut |
| 30 | [everybody has a say in every message](#30-everybody-has-a-say-in-every-message) | 3 of 3 times | 4.7, 18.5, 14.5 s | **too late** | TestOnlyALockedMessageCanBeAcknowledged |
| 31 | [a message that somebody has goes out to others, too](#31-a-message-that-somebody-has-goes-out-to-others-too) | 3 of 3 times | 0.4, 0.3, 0.3 s | **one at a time** | TestAShareGroupAndTheNextLeader |
| 32 | [a message can go round for ever](#32-a-message-can-go-round-for-ever) | 3 of 3 times | 1.4, 3.4, 1.4 s | **nobody forgotten** | TestTheBrokerGivesUpOnAMessageAcrossRestarts |
| 33 | [the broker gives up on a message after four times, and says five](#33-the-broker-gives-up-on-a-message-after-four-times-and-says-five) | 3 of 3 times | 308.0, 304.7, 306.3 s | **nobody forgotten** | TestTheBrokerGivesUpOnAMessageAcrossRestarts |
| 34 | [a message that comes back is taken for done](#34-a-message-that-comes-back-is-taken-for-done) | 3 of 3 times | 305.3, 305.6, 306.4 s | **nobody forgotten** | TestAShareGroupAndTheNextLeader |
| 35 | [the list moves on past messages that somebody still has](#35-the-list-moves-on-past-messages-that-somebody-still-has) | 3 of 3 times | 0.3, 0.3, 0.4 s | **one at a time** | TestSeveralBrokersKeepTheSameData |
| 36 | [the journal does not say how often a message was out](#36-the-journal-does-not-say-how-often-a-message-was-out) | 3 of 3 times | 3.1, 0.9, 1.0 s | **one at a time** | TestAShareGroupAndTheNextLeader |
| 37 | [a checkpoint forgets what the share groups have done](#37-a-checkpoint-forgets-what-the-share-groups-have-done) | 3 of 3 times | 1.4, 4.5, 3.4 s | **one at a time** | TestABrokerThatWasAwayForTooLong |
| 38 | [a copy does not bring what the share groups have done](#38-a-copy-does-not-bring-what-the-share-groups-have-done) | 3 of 3 times | 12.8, 15.2, 22.3 s | **one at a time** | TestABrokerThatWasAwayForTooLong |
| 39 | [a broker that leads again goes on with the share groups as they were](#39-a-broker-that-leads-again-goes-on-with-the-share-groups-as-they-were) | 3 of 3 times | 77.5, 17.4, 19.3 s | **one at a time** | TestAShareGroupAndTheNextLeader |
| 40 | [the next leader does not know who is in a consumer group](#40-the-next-leader-does-not-know-who-is-in-a-consumer-group) | 3 of 3 times | 4.4, 1.2, 5.5 s | **one owner** | TestAConsumerGroupAndTheNextLeader |
| 41 | [the next leader begins to count the generations from the beginning](#41-the-next-leader-begins-to-count-the-generations-from-the-beginning) | 3 of 3 times | 8.4, 1.1, 1.1 s | **one owner** | TestTheMembersOfAGroupSurviveARestart |
| 42 | [members get no time when another broker begins to lead](#42-members-get-no-time-when-another-broker-begins-to-lead) | 3 of 3 times | 5.7, 12.4, 33.7 s | **one owner** | TestAMemberThatDoesNotComeBackAfterARestart |
| 43 | [an old leader says that all is as it was](#43-an-old-leader-says-that-all-is-as-it-was) | 0 of 3 times |  |  | TestAnOldLeaderTellsNothingOld |
| 44 | [an old leader still tells members which partitions they have](#44-an-old-leader-still-tells-members-which-partitions-they-have) | 0 of 3 times |  |  | TestAnOldLeaderTellsNothingOld |
| 45 | [members get their partitions before that counts](#45-members-get-their-partitions-before-that-counts) | 3 of 3 times | 23.1, 247.8, 74.8 s | **one owner** | TestAConsumerGroupAndTheNextLeader |
| 46 | [the partitions can be shared out twice in one generation](#46-the-partitions-can-be-shared-out-twice-in-one-generation) | 0 of 3 times |  |  | TestNobodyHasAShareBeforeTheDiskHasIt |
| 47 | [a member is out after half of its time](#47-a-member-is-out-after-half-of-its-time) | 3 of 3 times | 47.9, 19.3, 44.8 s | **one owner** | TestAMemberThatDoesNotComeBackAfterARestart |
| 48 | [a rebalance does not wait for the old members](#48-a-rebalance-does-not-wait-for-the-old-members) | 3 of 3 times | 0.3, 0.4, 1.2 s | **one owner** | TestAConsumerGroupAndTheNextLeader |
| 49 | [a rebalance waits only for a quarter of the time](#49-a-rebalance-waits-only-for-a-quarter-of-the-time) | 3 of 3 times | 46.5, 41.9, 13.8 s | **one owner** | TestTheFirstRebalanceWaitsNoLongerThanTheRebalanceTimeout |
| 50 | [a member of an old generation is told that all is as it was](#50-a-member-of-an-old-generation-is-told-that-all-is-as-it-was) | 3 of 3 times | 3.9, 78.4, 2.9 s | **one owner** | TestARebalanceDoesNotSurviveARestart |
| 51 | [a note from an old generation is taken](#51-a-note-from-an-old-generation-is-taken) | 3 of 3 times | 2.3, 26.0, 0.5 s | **one owner** | TestWhoMayCommitOffsets |
| 52 | [a note from somebody who is out is taken](#52-a-note-from-somebody-who-is-out-is-taken) | 3 of 3 times | 2.2, 6.5, 8.2 s | **one owner** | TestACommitIsInFrontOfTheNextRebalance |
| 53 | [every member gets the partitions of the first one](#53-every-member-gets-the-partitions-of-the-first-one) | 3 of 3 times | 0.8, 0.4, 7.0 s | **one owner** | TestTheMembersOfAGroupSurviveARestart |
| 54 | [a checkpoint forgets who is in the consumer groups](#54-a-checkpoint-forgets-who-is-in-the-consumer-groups) | 3 of 3 times | 1.2, 4.2, 8.8 s | **one owner** | TestABrokerThatWasAwayForTooLong |
| 55 | [a copy does not say who is in the consumer groups](#55-a-copy-does-not-say-who-is-in-the-consumer-groups) | 3 of 3 times | 7.8, 28.6, 26.2 s | **one owner** | TestABrokerThatHasLostItsDisk |
| 56 | [a broker that leads again goes on with the members that it knew](#56-a-broker-that-leads-again-goes-on-with-the-members-that-it-knew) | 3 of 3 times | 28.8, 60.1, 53.2 s | **one owner** | TestAMemberThatDoesNotComeBackAfterARestart |
| 57 | [a member that fetches its partitions is not taken for alive](#57-a-member-that-fetches-its-partitions-is-not-taken-for-alive) | 0 of 3 times |  |  | TestFetchingAShareCountsAsAHeartbeat |

## One by one

### 1. A change counts as soon as one broker has it

If that one is gone, so is the change, and a client was told that it is stored. It can break almost every promise.

```diff
raft.go:
- number := have[len(have)-r.most()]
+ number := have[len(have)-1]
```

- after 0.7 seconds the report says: **stored:** message 42 of client 3 is gone, and the client was told that it is stored
- after 4.0 seconds the report says: **stays up:** broker 3 has given up: panic: broker 3 is to replace change 1015, and everything up to 1015 counts
- after 6.4 seconds the report says: **stays up:** broker 1 has given up: panic: broker 1 is to replace change 1721, and everything up to 1726 counts

### 2. A broker votes for one that has less than itself

Then a broker can lead that does not have everything that counts, and the others throw away what it does not have. It can break almost every promise.

```diff
raft.go:
- if !goodEnough {
+ if false && !goodEnough {
```

- after 3.1 seconds the report says: **one at a time:** the message at offset 119 of partition 0 was handed out for time number 4, and after that for number 2
- after 3.8 seconds the report says: **up to date:** the group has got at 51 or later, and broker 3 says 9
- after 8.4 seconds the report says: **one at a time:** the message at offset 359 of partition 0 was handed to share consumer 3 and to share consumer 3, and both times that was number 4

### 3. A broker does not write down whom it has voted for

After a restart it votes a second time, so two brokers can win the same election. It can break almost every promise.

```diff
raft.go:
- r.term != r.savedTerm || r.votedFor != r.savedVote || r.newcomer != r.savedNewcomer
+ r.newcomer != r.savedNewcomer
```

- after 1.8 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to share consumer 2 and to share consumer 0, and both times that was number 1
- after 8.9 seconds the report says: **one at a time:** the message at offset 110 of partition 0 was handed to share consumer 2 and to share consumer 2, and both times that was number 3
- after 47.5 seconds the report says: **one at a time:** the message at offset 1392 of partition 0 was handed to share consumer 2 and to share consumer 0, and both times that was number 3

### 4. A broker votes although it has just lost its disk

It has lost what it had promised to keep. With its vote somebody can win who does not have that either. It can break almost every promise.

```diff
raft.go:
- if r.newcomer {
- 		return false // maybe its vote is gone already
+ if false && r.newcomer {
+ 		return false // maybe its vote is gone already
```

- after 33.7 seconds the report says: **up to date:** partition 0 ends at 1678 or later, and broker 2 says 1673
- after 13.7 seconds the report says: **producer IDs:** the ID 8000 was given out twice
- after 5.8 seconds the report says: **up to date:** partition 0 ends at 420 or later, and broker 1 says 417

### 5. A broker with a new disk votes before it has everything again

It waits until a leader has heard of it, but not until it has got what it had promised to keep. It can break almost every promise.

```diff
raft.go:
- if r.newcomer && request.newcomer == disk && min(r.committed, r.savedEntries) >= request.enough {
+ if r.newcomer && request.newcomer == disk {
```

- after 273.5 seconds the report says: **one owner:** member 2 has got partition 3 in time number 1, and member 3 had got it in time number 110 before
- after 97.1 seconds the report says: **one at a time:** the message at offset 3279 of partition 0 was handed to share consumer 1 and to share consumer 0, and both times that was number 5
- after 53.5 seconds the report says: **done is done:** the message at offset 1554 of partition 0 was finished, and share consumer 3 was handed it again

### 6. A broker with a new disk never votes again

It has everything, but it cannot stand in for another one any more. It can break: **same copies**, **without one**, **goes on**.

```diff
raft.go:
- if r.newcomer && request.newcomer == disk && min(r.committed, r.savedEntries) >= request.enough {
+ if false && r.newcomer && request.newcomer == disk && min(r.committed, r.savedEntries) >= request.enough {
```

- after 29.5 seconds the report says: **same copies:** nothing was wrong for 10 seconds, and a broker that had lost its disk did not vote again
- after 34.6 seconds the report says: **same copies:** nothing was wrong for 10 seconds, and a broker that had lost its disk did not vote again
- after 18.7 seconds the report says: **same copies:** nothing was wrong for 10 seconds, and a broker that had lost its disk did not vote again

### 7. A leader that nobody follows any more goes on

Its clients wait for answers that never come, and do not look for the next leader. It can break: **hangs up**, **without one**.

```diff
raft.go:
- if inTouch < r.most() {
+ if false && inTouch < r.most() {
```

- after 26.1 seconds the report says: **hangs up:** the leader is cut off, and somebody who asked it to note how far a group has got has waited for 5 seconds
- after 60.4 seconds the report says: **hangs up:** the leader is cut off, and somebody who asked it how far a group has got has waited for 5 seconds
- after 53.9 seconds the report says: **hangs up:** the leader is cut off, and somebody who asked it for messages of a share group has waited for 5 seconds

### 8. A leader counts the copies of a change from an old term

Most of the brokers have it, and it can be replaced all the same. That is figure 8 in the paper about Raft, and it takes four elections, each at the wrong moment. It can break almost every promise.

```diff
raft.go:
- if number > r.committed && r.termOf(number) == r.term {
+ if number > r.committed {
```


### 9. A leader needs all brokers, and not only most of them

When one of them is gone, nobody can store anything. When one has lost its disk, it stays like that, because this one does not vote before it has got everything from a leader. It can break: **without one**, **goes on**, **same copies**.

```diff
raft.go:
- return brokers/2 + 1
+ return brokers
```

- after 8.0 seconds the report says: **without one:** producer 0 could not go on for 5 seconds. What was wrong: the leader is killed
- after 26.1 seconds the report says: **goes on:** producer 0 could not go on for 5 seconds. What was wrong: nothing
- after 12.9 seconds the report says: **goes on:** producer 0 could not go on for 5 seconds. What was wrong: nothing

### 10. A broker keeps what the next leader does not have

From then on its journal is different from all others, and nobody knows. It can break almost every promise.

```diff
raft.go:
- if e.number <= r.last() && r.termOf(e.number) == e.term {
+ if e.number <= r.last() {
```

- after 59.2 seconds the report says: **producer IDs:** the ID 29000 was given out twice
- after 3.9 seconds the report says: **producer IDs:** the ID 2000 was given out twice
- after 34.2 seconds the report says: **producer IDs:** the ID 18000 was given out twice

### 11. A broker says that it has something before its disk does

The leader counts it, then the power goes out, and it is gone. It can break almost every promise.

```diff
journal.go:
- for _, m := range j.raft.takeRequests() {
+ for _, m := range append(j.raft.takeRequests(), j.raft.takeAnswers()...) {
```

- after 101.3 seconds the report says: **up to date:** partition 0 ends at 7116 or later, and broker 3 says 7115
- after 18.9 seconds the report says: **stored:** message 1193 of client 0 is gone, and the client was told that it is stored

### 12. Nobody waits until the disk has the journal

All is well until the power goes out. It can break almost every promise.

```diff
journal_files.go:
- if !f.syncWrites || !f.unsafe {
+ if true || !f.syncWrites || !f.unsafe {
```

- after 6.1 seconds the report says: **up to date:** the group has got at 169 or later, and broker 2 says 168
- after 6.3 seconds the report says: **stays up:** broker 3 has given up: 2026/12/28 16:11:40 the broker has stopped by itself: opening the data folder: /tmp/TestBrokersThatAreKilled2925473907/001/data3/~journal-00000000000000006029 ends with change 6536, and the next file starts with change 7732: the disk has damaged the journal. If the broker ran with -fsync=false and the power was cut, start it with -fsync=false once more: it then goes on without the changes that are lost
- after 8.9 seconds the report says: **up to date:** partition 0 ends at 2292 or later, and broker 2 says 2291

### 13. A checkpoint does not wait until the disk has the messages

It says how long the files with the messages are. After a power cut they are shorter, and the broker cannot start. It can break: **stays up**.

```diff
log.go:
- file, somethingNew := l.file, l.unsafe
+ file, somethingNew := l.file, false
```

- after 2.6 seconds the report says: **stays up:** broker 1 cannot read its own checkpoint any more: /tmp/TestBrokersThatAreKilled2730228637/001/data1/old-orders-go7CaXWBRPmrpCxrgQnTDA/0.log: stored messages are damaged: the batch at offset 0, position 0 of the file: the checksum does not match: the batch was damaged on the way
- after 4.5 seconds the report says: **stays up:** broker 2 cannot read its own checkpoint any more: /tmp/TestBrokersThatAreKilled3013738726/001/data2/old-orders-4oBA9LHqQsCAbVIUMljwuQ/0.log: stored messages are damaged: the batch at offset 0, position 0 of the file: the checksum does not match: the batch was damaged on the way
- after 2.1 seconds the report says: **stays up:** broker 2 cannot read its own checkpoint any more: /tmp/TestBrokersThatAreKilled3351217176/001/data2/old-orders-7oMZZtd6Qn2gpudHp8A72w/0.log: stored messages are damaged: the file has 76 bytes, and it should have 136

### 14. A broker that follows leaves out one change in a thousand

It does not have the same as the others any more, and one day it leads. It can break almost every promise.

```diff
journal.go:
- result, err = j.carryOut(e.change)
+ if j.raft.role == leading || e.number%1000 != 0 { result, err = j.carryOut(e.change) }
```

- after 19.6 seconds the report says: **up to date:** partition 1 ends at 1668 or later, and broker 2 says 1545
- after 29.0 seconds the report says: **same copies:** nothing was wrong for 10 seconds, and broker 1 did not have the same as broker 3 in partition 0
- after 8.3 seconds the report says: **same for all:** broker 2 has something else at offset 341 of partition 1 than was read there before

### 15. Nobody notices a disk that hangs

The other brokers choose a new leader. But the clients of the old one keep waiting for it. It can break: **hangs up**, **without one**.

```diff
hanging_disk.go:
- if ticks == electionTicks {
+ if ticks == -1 {
```

- after 128.3 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it for messages of a share group has waited for 5 seconds
- after 81.7 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it for messages of a share group has waited for 5 seconds
- after 305.5 seconds the report says: this never came up, so the test does not mean much: a broker noticed that its disk hangs

### 16. A broker whose disk hangs does not hang up

It knows that it cannot answer, and its clients do not. It can break: **hangs up**, **without one**.

```diff
hanging_disk.go:
- s.hangUp()
```

- after 173.4 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it where a partition ends has waited for 5 seconds
- after 114.1 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it for messages of a share group has waited for 5 seconds
- after 51.1 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it to note how far a group has got has waited for 5 seconds

### 17. A broker that is too far behind gets no copy

What it needs next has been thrown away everywhere. So it never gets on, and it is as good as gone. It can break: **same copies**, **without one**, **goes on**.

```diff
copy.go:
- if !needsCopy {
+ if true || !needsCopy {
```

- after 16.7 seconds the report says: **goes on:** producer 0 could not go on for 5 seconds. What was wrong: nothing
- after 12.8 seconds the report says: **goes on:** producer 0 could not go on for 5 seconds. What was wrong: nothing
- after 24.8 seconds the report says: **same copies:** nothing was wrong for 10 seconds, and broker 2 did not have the same as broker 3 in partition 0

### 18. Nobody looks for messages that come in twice

A producer that gets no answer sends its message again. Then it is there twice. It can break: **once**.

```diff
log.go:
- found := l.producers.findRepeat(info); found {
+ found := l.producers.findRepeat(info); false && found {
log.go:
- if err := l.producers.check(info); err != nil {
+ if err := l.producers.check(info); false && err != nil {
```

- after 304.4 seconds the report says: **once:** the message that was stored at offset 130 of partition 0 is there 2 times
- after 305.7 seconds the report says: **once:** the message that was stored at offset 37 of partition 0 is there 2 times
- after 304.4 seconds the report says: **once:** the message that was stored at offset 53 of partition 0 is there 2 times

### 19. A broker forgets at a restart what the producers have sent

It takes the next message of a producer for one that is out of order, and leaves it out. The others store it, so this broker does not have the same as they do any more. It can break almost every promise.

```diff
log.go:
- l.producers.remember(info, l.nextOffset)
+ if isNew { l.producers.remember(info, l.nextOffset) }
```

- after 4.6 seconds the report says: **stored:** message 188 of client 3 is gone, and the client was told that it is stored
- after 7.7 seconds the report says: **stored:** message 167 of client 1 is gone, and the client was told that it is stored
- after 5.2 seconds the report says: **up to date:** partition 1 ends at 240 or later, and broker 3 says 156

### 20. Every broker makes up its own ID for a topic

The next leader has never heard of the IDs that clients and share groups go by. It can break: **topics**, **stays up**, **goes on**.

```diff
topics.go:
- t := &topic{name: name, id: id}
+ t := &topic{name: name, id: newTopicID()}; _ = id
```

- after 0.7 seconds the report says: **stays up:** broker 2 has given up: 2026/12/28 15:58:47 the broker cannot store anything until it is started again: there is a batch for partition 0 of the topic with the ID krWAPsgPQCGvx6xabXUn9Q, and no such partition
- after 0.4 seconds the report says: **stays up:** broker 1 has given up: 2026/12/28 15:59:18 the broker cannot store anything until it is started again: there is a batch for partition 0 of the topic with the ID tFn2hS1ITsqjhFQwoqH3DQ, and no such partition
- after 2.3 seconds the report says: **stays up:** broker 1 has given up: 2026/12/28 15:59:49 the broker cannot store anything until it is started again: there is a batch for partition 0 of the topic with the ID 8k9QdJGyQMmv8HKHH0gdPQ, and no such partition

### 21. A topic can be created twice

The second one takes the place of the first, and has none of its messages. It can break: **topics**.

```diff
topics.go:
- if _, exists := s.get(name); exists {
- 		err = errTopicExists
+ if _, exists := s.get(name); false && exists {
+ 		err = errTopicExists
topics.go:
- if _, exists := s.get(name); exists {
- 		// Two clients
+ if _, exists := s.get(name); false && exists {
+ 		// Two clients
```

- after 2.6 seconds the report says: **topics:** topic-42 was there, and it could be created again
- after 1.1 seconds the report says: **topics:** topic-19 was there, and it could be created again
- after 3.3 seconds the report says: **topics:** topic-57 was there, and it could be created again

### 22. The producer IDs begin anew at a restart

Two producers get the same ID, and the broker takes the messages of one for repeats of the other. It can break: **producer IDs**.

```diff
producer_ids.go:
- fields.int64(ids.reserved)
+ fields.int64(0)
```

- after 2.9 seconds the report says: **producer IDs:** the ID 1000 was given out twice
- after 0.7 seconds the report says: **producer IDs:** the ID 0 was given out twice
- after 5.1 seconds the report says: **producer IDs:** the ID 1001 was given out twice

### 23. A checkpoint forgets how far the consumer groups have got

After a restart they begin at the beginning. It can break: **up to date**.

```diff
checkpoint.go:
- st.offsets.writeTo(&fields)
+ (&offsetStore{}).writeTo(&fields)
```

- after 7.0 seconds the report says: **up to date:** a member asked how far its group has got in partition 1, and heard 0. It has to be between 51 and 52
- after 3.2 seconds the report says: **up to date:** the group has got at 33 or later, and broker 3 says 0
- after 7.3 seconds the report says: **up to date:** a member asked how far its group has got in partition 2, and heard 0. It has to be between 50 and 50

### 24. A leader does not make sure that it still leads

An old leader says how things were before the next one began. It can break: **up to date**, **one owner**.

```diff
leader.go:
- if !s.leads() || len(s.cluster.links) == 0 {
+ if true {
```

- after 74.6 seconds the report says: **up to date:** partition 1 ends at 4864 or later, and broker 2 says 4737
- after 48.8 seconds the report says: **up to date:** the group has got at 742 or later, and broker 2 says 693
- after 33.6 seconds the report says: **up to date:** partition 0 ends at 2047 or later, and broker 3 says 1914

### 25. A broker that does not lead asks its journal whether it does

If its disk hangs, the answer never comes, and somebody is waiting for it. It can break: **hangs up**, **without one**.

```diff
leader.go:
- if !s.leads() || len(s.cluster.links) == 0 {
+ if len(s.cluster.links) == 0 {
```

- after 14.3 seconds the report says: **hangs up:** another broker has a disk that hangs, and somebody who asked it where a partition ends has waited for 5 seconds
- after 47.8 seconds the report says: **hangs up:** another broker has a disk that hangs, and somebody who asked it where a partition ends has waited for 5 seconds
- after 167.6 seconds the report says: **hangs up:** another broker has a disk that hangs, and somebody who asked it how far a group has got has waited for 5 seconds

### 26. A broker that finds no leader never hangs up

Its clients wait with it, and do not ask another broker. It can break: **hangs up**, **without one**.

```diff
leader.go:
- timeIsUp := time.After(s.maxLeaderWait)
+ timeIsUp := time.After(time.Hour)
leader.go:
- if s.storage.journal.hasJustLed(s.maxLeaderWait) {
+ if false && s.storage.journal.hasJustLed(s.maxLeaderWait) {
```

- after 131.1 seconds the report says: **hangs up:** the leader is cut off, and somebody who asked it for a producer ID has waited for 5 seconds
- after 202.1 seconds the report says: **hangs up:** another broker is cut off, and somebody who asked it who leads has waited for 5 seconds
- after 51.5 seconds the report says: **hangs up:** another broker is cut off, and somebody who asked it who leads has waited for 5 seconds

### 27. A consumer gets its messages before that counts

If the leader is gone then, the next one hands them out as if nobody had them. It can break: **one at a time**.

```diff
share_fetch.go:
- if _, err := piece.change.wait(); err != nil {
+ if err := error(nil); err != nil {
```

- after 11.3 seconds the report says: **one at a time:** the message at offset 79 of partition 0 was handed to share consumer 2 and to share consumer 2, and both times that was number 3
- after 27.7 seconds the report says: **one at a time:** the message at offset 799 of partition 0 was handed to share consumer 2 and to share consumer 2, and both times that was number 5
- after 5.1 seconds the report says: **one at a time:** the message at offset 186 of partition 0 was handed to share consumer 3 and to share consumer 3, and both times that was number 2

### 28. A consumer hears that a message is done before that counts

If the leader is gone then, the next one hands it out again. It can break: **done is done**.

```diff
share_requests.go:
- if p.change == nil {
+ if true || p.change == nil {
```

- after 12.2 seconds the report says: **done is done:** the message at offset 570 of partition 0 was finished, and share consumer 0 was handed it again
- after 44.9 seconds the report says: **done is done:** the message at offset 1786 of partition 0 was finished, and share consumer 0 was handed it again
- after 4.2 seconds the report says: **done is done:** the message at offset 132 of partition 0 was finished, and share consumer 3 was handed it again

### 29. A consumer whose time is up still has a say

The message is not its own any more, and it can finish it all the same. It can break: **too late**.

```diff
share_sessions.go:
- p.unlockExpired(st.now())
- 	errorCode := p.acknowledge(member, acks)
+ errorCode := p.acknowledge(member, acks)
```

- after 13.0 seconds the report says: **too late:** share consumer 1 did not have the message at offset 359 of partition 0 any more, and the broker has taken what it said about it
- after 12.7 seconds the report says: **too late:** share consumer 0 did not have the message at offset 255 of partition 0 any more, and the broker has taken what it said about it
- after 12.7 seconds the report says: **too late:** share consumer 2 did not have the message at offset 171 of partition 1 any more, and the broker has taken what it said about it

### 30. Everybody has a say in every message

One consumer finishes what another one is still working on, or is just getting. It can break: **too late**, **one at a time**, **done is done**.

```diff
share_partitions.go:
- if m.state != messageLocked || m.owner != member {
+ if m.state != messageLocked {
```

- after 4.7 seconds the report says: **too late:** share consumer 2 did not have the message at offset 131 of partition 1 any more, and the broker has taken what it said about it
- after 18.5 seconds the report says: **too late:** share consumer 1 did not have the message at offset 319 of partition 0 any more, and the broker has taken what it said about it
- after 14.5 seconds the report says: **too late:** share consumer 2 did not have the message at offset 110 of partition 0 any more, and the broker has taken what it said about it

### 31. A message that somebody has goes out to others, too

The same work is done twice at the same time. It can break: **one at a time**.

```diff
share_partitions.go:
- return i >= len(p.messages) || p.messages[i].state == messageFree
+ return i >= len(p.messages) || p.messages[i].state != messageDone
```

- after 0.4 seconds the report says: **one at a time:** share consumer 0 had the message at offset 0 of partition 1, and the broker says that it does not
- after 0.3 seconds the report says: **one at a time:** share consumer 3 had the message at offset 0 of partition 0, and the broker says that it does not
- after 0.3 seconds the report says: **one at a time:** share consumer 0 had the message at offset 0 of partition 0, and the broker says that it does not

### 32. A message can go round for ever

One that nobody can finish keeps everybody busy. It can break: **nobody forgotten**.

```diff
share_partitions.go:
- if m.deliveries >= maxDeliveries {
+ if false && m.deliveries >= maxDeliveries {
```

- after 1.4 seconds the report says: **nobody forgotten:** the message at offset 39 of partition 1 was handed out 6 times
- after 3.4 seconds the report says: **nobody forgotten:** the message at offset 79 of partition 1 was handed out 6 times
- after 1.4 seconds the report says: **nobody forgotten:** the message at offset 21 of partition 0 was handed out 6 times

### 33. The broker gives up on a message after four times, and says five

The last consumer that could have finished it never gets it. It can break: **nobody forgotten**.

```diff
share_partitions.go:
- if m.deliveries >= maxDeliveries {
+ if m.deliveries >= maxDeliveries-1 {
```

- after 308.0 seconds the report says: **nobody forgotten:** the broker gave up on 570 messages after five times, it says, and only 0 of them were handed out for the fifth time
- after 304.7 seconds the report says: **nobody forgotten:** the broker gave up on 666 messages after five times, it says, and only 0 of them were handed out for the fifth time
- after 306.3 seconds the report says: **nobody forgotten:** the broker gave up on 740 messages after five times, it says, and only 0 of them were handed out for the fifth time

### 34. A message that comes back is taken for done

Nobody has finished it, and nobody gets it any more. It can break: **nobody forgotten**.

```diff
share_partitions.go:
- *m = sharedMessage{state: messageFree, deliveries: m.deliveries}
+ *m = sharedMessage{state: messageDone}
```

- after 305.3 seconds the report says: **nobody forgotten:** the message at offset 6 of partition 0 was handed out for the last time 305.1 seconds ago, for time number 1. Nobody has finished it, and nobody gets it any more
- after 305.6 seconds the report says: **nobody forgotten:** nobody was ever handed the message at offset 0 of partition 0
- after 306.4 seconds the report says: **nobody forgotten:** the message at offset 8 of partition 0 was handed out for the last time 306.1 seconds ago, for time number 1. Nobody has finished it, and nobody gets it any more

### 35. The list moves on past messages that somebody still has

The broker does not know them any more. It does not listen to the consumers that have them. It can break: **one at a time**, **nobody forgotten**.

```diff
share_partitions.go:
- for done < len(p.messages) && p.messages[done].state == messageDone {
+ for done < len(p.messages) && p.messages[done].state != messageFree {
```

- after 0.3 seconds the report says: **one at a time:** the one that looks for old jobs had the message at offset 0 of partition 0, and the broker says that it does not
- after 0.3 seconds the report says: **one at a time:** share consumer 3 had the message at offset 0 of partition 1, and the broker says that it does not
- after 0.4 seconds the report says: **one at a time:** the one that looks for old jobs had the message at offset 0 of partition 0, and the broker says that it does not

### 36. The journal does not say how often a message was out

The next leader begins to count from the beginning. It can break: **one at a time**, **nobody forgotten**.

```diff
share_journal.go:
- fields.int16(run.deliveries)
+ fields.int16(0)
```

- after 3.1 seconds the report says: **one at a time:** the message at offset 239 of partition 0 was handed out for time number 5, and after that for number 1
- after 0.9 seconds the report says: **one at a time:** the message at offset 4 of partition 0 was handed to share consumer 3 and to share consumer 1, and both times that was number 1
- after 1.0 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to share consumer 2 and to share consumer 0, and both times that was number 1

### 37. A checkpoint forgets what the share groups have done

After a restart everything goes out again, also what is done. It can break: **done is done**, **one at a time**, **nobody forgotten**.

```diff
checkpoint.go:
- st.shares.writeTo(&fields)
+ (&shareStore{}).writeTo(&fields)
```

- after 1.4 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1
- after 4.5 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1
- after 3.4 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1

### 38. A copy does not bring what the share groups have done

If the broker that got the copy leads, everything goes out again. It can break: **done is done**, **one at a time**, **nobody forgotten**.

```diff
copy.go:
- st.shares.readFrom(fields)
+ (&shareStore{stored: make(map[sharedPartitionKey][]byte)}).readFrom(fields)
```

- after 12.8 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1
- after 15.2 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1
- after 22.3 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1

### 39. A broker that leads again goes on with the share groups as they were

It does not know what has happened while another one led. It can break: **done is done**, **one at a time**, **nobody forgotten**.

```diff
share_journal.go:
- st.partitions = partitions
+ if len(st.partitions) == 0 { st.partitions = partitions }
```

- after 77.5 seconds the report says: **one at a time:** the message at offset 2714 of partition 0 was handed to share consumer 0 and to share consumer 0, and both times that was number 3
- after 17.4 seconds the report says: **one at a time:** the message at offset 599 of partition 0 was handed to share consumer 3 and to share consumer 2, and both times that was number 5
- after 19.3 seconds the report says: **one at a time:** the message at offset 274 of partition 0 was handed to share consumer 0 and to share consumer 0, and both times that was number 2

### 40. The next leader does not know who is in a consumer group

It gives everything to whoever comes first, and the old members are still working. It can break: **one owner**.

```diff
groups_journal.go:
- s.groups = groups
+ s.groups = make(map[string]*group)
```

- after 4.4 seconds the report says: **one owner:** member 3 has got partition 2 in time number 2, and member 0 had got it in time number 2 before
- after 1.2 seconds the report says: **one owner:** member 3 has got partition 0 in time number 2, and member 1 had got it in time number 2 before
- after 5.5 seconds the report says: **one owner:** member 1 has got partition 1 in time number 1, and member 1 had got it in time number 2 before

### 41. The next leader begins to count the generations from the beginning

Then there are two with the same number, and nobody can tell an old member from a new one. It can break: **one owner**.

```diff
groups_journal.go:
- g.generation = fields.int32()
+ g.generation = min(1, fields.int32())
```

- after 8.4 seconds the report says: **one owner:** member 3 has got the partitions of another member, or from another time: {"Member":"test-27f3b588-061f-9e73-0853-8bc630cf428a","Generation":3,"Partitions":[4]}, and it is test-27f3b588-061f-9e73-0853-8bc630cf428a in time number 1
- after 1.1 seconds the report says: **one owner:** member 3 has got the partitions of another member, or from another time: {"Member":"test-0be793d3-c60e-1edc-4a7a-5ac6a4d6da0e","Generation":2,"Partitions":[3]}, and it is test-0be793d3-c60e-1edc-4a7a-5ac6a4d6da0e in time number 1
- after 1.1 seconds the report says: **one owner:** member 2 has got the partitions of another member, or from another time: {"Member":"test-35fba86b-9f05-99a0-8298-3aba31133c3e","Generation":2,"Partitions":[2]}, and it is test-35fba86b-9f05-99a0-8298-3aba31133c3e in time number 1

### 42. Members get no time when another broker begins to lead

They are out before they could say a word, and still rely on their partitions. It can break: **one owner**.

```diff
groups_journal.go:
- for _, g := range groups {
+ for _, g := range map[string]*group{} {
```

- after 5.7 seconds the report says: **one owner:** member 3 has got partition 2, and member 2 can still rely on it for 153.289964ms
- after 12.4 seconds the report says: **one owner:** member 3 has got partition 3, and member 0 can still rely on it for 213.092499ms
- after 33.7 seconds the report says: **one owner:** member 3 has got partition 4, and member 0 can still rely on it for 200.360231ms

### 43. An old leader says that all is as it was

A member goes on, and the next leader gives its partitions to somebody else. The moment for that is short, because the next one gives every member a full session timeout first. It can break: **one owner**.

```diff
heartbeat.go:
- if !s.stillLeads() {
+ if !s.leads() {
```


### 44. An old leader still tells members which partitions they have

The next one may give them to others. The moment for that is short, because it gives every member a full session timeout first. It can break: **one owner**.

```diff
sync_group.go:
- if !s.stillLeads() {
+ if !s.leads() {
```


### 45. Members get their partitions before that counts

If the leader is gone then, the next one knows nothing of that, and shares them out differently. It can break: **one owner**.

```diff
groups_journal.go:
- _, err := change.wait()
+ _, err := change, error(nil)
sync_group.go:
- if !s.stillLeads() {
+ if !s.leads() {
```

- after 23.1 seconds the report says: **one owner:** member 3 has got partition 1 in time number 12, and member 2 had got it in time number 12 before
- after 247.8 seconds the report says: **one owner:** member 3 has got partition 2 in time number 110, and member 2 had got it in time number 111 before
- after 74.8 seconds the report says: **one owner:** member 2 has got partition 2 in time number 39, and member 0 had got it in time number 40 before

### 46. The partitions can be shared out twice in one generation

The second list takes the place of the first one before that counts. If the leader is gone then, the next one goes by the first list, and some members by the second. It can break: **one owner**.

```diff
groups_journal.go:
- g.sharedOut = true
```


### 47. A member is out after half of its time

It still relies on its partitions when somebody else gets them. It can break: **one owner**.

```diff
groups.go:
- now.After(m.heartbeatDue)
+ now.After(m.heartbeatDue.Add(-m.sessionTimeout/2))
```

- after 47.9 seconds the report says: **one owner:** member 2 has got partition 1, and member 0 can still rely on it for 26.30033ms
- after 19.3 seconds the report says: **one owner:** member 2 has got partition 3, and member 0 can still rely on it for 15.21592ms
- after 44.8 seconds the report says: **one owner:** member 1 has got partition 2, and member 0 can still rely on it for 180.677447ms

### 48. A rebalance does not wait for the old members

Their partitions go to others while they are still working on them. It can break: **one owner**.

```diff
groups.go:
- if !m.joining {
- 			return
+ if false && !m.joining {
+ 			return
```

- after 0.3 seconds the report says: **one owner:** member 0 has got partition 3, and member 1 can still rely on it for 476.333338ms
- after 0.4 seconds the report says: **one owner:** member 0 has got partition 1, and member 1 can still rely on it for 473.53231ms
- after 1.2 seconds the report says: **one owner:** member 0 has got partition 1, and member 3 can still rely on it for 470.025493ms

### 49. A rebalance waits only for a quarter of the time

A member that is a little slow is out, and still relies on its partitions. It can break: **one owner**.

```diff
groups.go:
- g.state = groupJoining
- 	g.deadline = s.now().Add(g.rebalanceTimeout())
+ g.state = groupJoining
+ 	g.deadline = s.now().Add(g.rebalanceTimeout() / 4)
```

- after 46.5 seconds the report says: **one owner:** member 2 has got partition 3, and member 1 can still rely on it for 209.248576ms
- after 41.9 seconds the report says: **one owner:** member 2 has got partition 3, and member 1 can still rely on it for 184.577258ms
- after 13.8 seconds the report says: **one owner:** member 3 has got partition 4, and member 2 can still rely on it for 129.58849ms

### 50. A member of an old generation is told that all is as it was

It goes on with partitions that belong to others now. It can break: **one owner**.

```diff
groups.go:
- if generation != g.generation {
+ if false && generation != g.generation {
```

- after 3.9 seconds the report says: **one owner:** member 2 has sent something in time number 3, and was heard in time number 4
- after 78.4 seconds the report says: **one owner:** member 3 has sent something in time number 34, and was heard in time number 35
- after 2.9 seconds the report says: **one owner:** member 2 has sent something in time number 2, and was heard in time number 3

### 51. A note from an old generation is taken

It can undo what the next owner of the partition has noted. It can break: **one owner**, **up to date**.

```diff
groups.go:
- case generation != g.generation:
+ case false:
```

- after 2.3 seconds the report says: **one owner:** member 0 has sent something in time number 1, and was heard in time number 2
- after 26.0 seconds the report says: **one owner:** member 2 has sent something in time number 17, and was heard in time number 18
- after 0.5 seconds the report says: **one owner:** member 3 has sent something in time number 1, and was heard in time number 2

### 52. A note from somebody who is out is taken

It can undo what the next owner of the partition has noted. It can break: **one owner**, **up to date**.

```diff
groups.go:
- return errorUnknownMemberID
- 	case generation != g.generation:
+ return errorNone
+ 	case generation != g.generation:
```

- after 2.2 seconds the report says: **one owner:** member 3 could note how far it has got in partition 1, and member 0 has had its partition 0 for 117.129083ms
- after 6.5 seconds the report says: **one owner:** member 0 could note how far it has got in partition 4, and member 2 has had its partition 4 for 141.748312ms
- after 8.2 seconds the report says: **one owner:** member 1 could note how far it has got in partition 4, and member 2 has had its partition 4 for 1.086545267s

### 53. Every member gets the partitions of the first one

All of them do the same work, and the rest is left. It can break: **one owner**.

```diff
groups.go:
- return m.assignment, errorNone, nil
+ return g.members[g.leader].assignment, errorNone, nil
```

- after 0.8 seconds the report says: **one owner:** member 1 has got the partitions of another member, or from another time: {"Member":"test-a6472032-93fc-ceb7-6868-11a5b5928dda","Generation":3,"Partitions":[2,1]}, and it is test-1c2c613d-f3ea-dcae-e875-0036754c0cf6 in time number 3
- after 0.4 seconds the report says: **one owner:** member 2 has got the partitions of another member, or from another time: {"Member":"test-0c98c425-d8e2-7cf8-15c5-22c409305cc7","Generation":2,"Partitions":[2,4]}, and it is test-56f18830-7e65-508e-5039-7ab381e38ee1 in time number 2
- after 7.0 seconds the report says: **one owner:** member 3 has got the partitions of another member, or from another time: {"Member":"test-ff0195af-d8b6-de65-2cc0-62743d20a40e","Generation":2,"Partitions":[4,3]}, and it is test-b8b2ae4e-746d-9296-08fd-000db00b5460 in time number 2

### 54. A checkpoint forgets who is in the consumer groups

After a restart the broker knows nobody, and gives everything to whoever comes first. It can break: **one owner**.

```diff
checkpoint.go:
- st.groups.writeTo(&fields)
+ (&groupStore{}).writeTo(&fields)
```

- after 1.2 seconds the report says: **one owner:** member 0 has got partition 1 in time number 1, and member 1 had got it in time number 2 before
- after 4.2 seconds the report says: **one owner:** member 0 has got partition 3 in time number 1, and member 3 had got it in time number 3 before
- after 8.8 seconds the report says: **one owner:** member 1 has got partition 0 in time number 1, and member 1 had got it in time number 6 before

### 55. A copy does not say who is in the consumer groups

If the broker that got the copy leads, it knows nobody. It can break: **one owner**.

```diff
copy.go:
- st.groups.readFrom(fields)
+ (&groupStore{stored: make(map[string][]byte)}).readFrom(fields)
```

- after 7.8 seconds the report says: **one owner:** member 3 has got partition 3 in time number 1, and member 2 had got it in time number 8 before
- after 28.6 seconds the report says: **one owner:** member 2 has got partition 2 in time number 1, and member 2 had got it in time number 8 before
- after 26.2 seconds the report says: **one owner:** member 3 has got partition 4 in time number 1, and member 0 had got it in time number 14 before

### 56. A broker that leads again goes on with the members that it knew

Another one has led, and has shared out the partitions anew. It can break: **one owner**.

```diff
groups_journal.go:
- s.groups = groups
+ if len(s.groups) == 0 { s.groups = groups }
```

- after 28.8 seconds the report says: **one owner:** member 0 has got partition 4 in time number 18, and member 2 had got it in time number 20 before
- after 60.1 seconds the report says: **one owner:** member 2 has got partition 1 in time number 43, and member 2 had got it in time number 44 before
- after 53.2 seconds the report says: **one owner:** member 1 has got partition 2 in time number 29, and member 3 had got it in time number 30 before

### 57. A member that fetches its partitions is not taken for alive

If it comes late to fetch them, its time is up soon after that. Then somebody else gets them, and it still relies on them. It can break: **one owner**.

```diff
groups.go:
- m.heartbeatDue = s.now().Add(m.sessionTimeout) // this shows that the member is alive, like a heartbeat
```

