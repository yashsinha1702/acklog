# Brokers with a mistake in them

[REPORT.md](REPORT.md) says that nothing was wrong with the broker. That can be a good sign,
and it can also be a bad test. So here is the same test on brokers that have something wrong
with them. Each one has another mistake, and most of the mistakes are a single line. The test
ran on every broker 3 times, for up to 5m each time. This page was written by a test, too, and
this is how to write it again:

```
go test -run TestBrokenBrokers -v -timeout 0 . -broken 5m -broken-report BROKEN.md
```

This one is from 31 Dec 2026, version ac4b59f. Everything ran on one computer with 2 processor cores.

- **Does the test notice?** There are 74 mistakes. The test noticed 68 of them every time, 0 now
  and then, and 6 never. (Some things it only looks at in the end. Then it takes the whole 5m.)
- **Does the report say what is wrong?** For every mistake the list says beforehand which
  promises it can break. For 11 of them that is almost every promise, because the brokers do
  not agree any more about what is stored. For the others it is one or a few. The test noticed
  something 204 times. In 203 of them the first thing in its report was one of these promises.
- **Do the small tests notice, too?** That is all the other tests, the ones that look at one
  part of the broker at a time. They noticed 74 of the mistakes.
- **And if nothing is wrong?** On the broker as it is, the test noticed something in 0 of 3
  times.

|  | What is wrong with the broker | Noticed | After | The promise in the report | A small test that notices it |
|---|---|---|---|---|---|
| 1 | [a change counts as soon as one broker has it](#1-a-change-counts-as-soon-as-one-broker-has-it) | 3 of 3 times | 1.0, 6.3, 8.7 s | **stays up**, **up to date** | TestWhatIsAnsweredIsOnMostOfTheDisks |
| 2 | [a broker votes for one that has less than itself](#2-a-broker-votes-for-one-that-has-less-than-itself) | 3 of 3 times | 50.9, 8.2, 4.2 s | **stored**, **up to date**, **stays up** | TestNobodyLeadsAfterALostDisk |
| 3 | [a broker does not write down whom it has voted for](#3-a-broker-does-not-write-down-whom-it-has-voted-for) | 3 of 3 times | 5.2, 1.7, 0.9 s | **true numbers** | TestWhoIsWelcome |
| 4 | [a broker votes although it has just lost its disk](#4-a-broker-votes-although-it-has-just-lost-its-disk) | 3 of 3 times | 10.6, 24.1, 8.4 s | **producer IDs**, **up to date** | TestNobodyLeadsAfterALostDisk |
| 5 | [a broker with a new disk votes before it has everything again](#5-a-broker-with-a-new-disk-votes-before-it-has-everything-again) | 3 of 3 times | 171.0, 144.2, 61.5 s | **up to date**, **stays up** | TestRoundsOfANewcomer |
| 6 | [a broker with a new disk never votes again](#6-a-broker-with-a-new-disk-never-votes-again) | 3 of 3 times | 38.1, 23.9, 26.2 s | **same copies** | TestABrokerThatHasLostItsDisk |
| 7 | [a leader that nobody follows any more goes on](#7-a-leader-that-nobody-follows-any-more-goes-on) | 3 of 3 times | 259.9, 37.8, 44.7 s | **hangs up**, **it shows** | TestALeaderThatIsCutOff |
| 8 | [a leader counts the copies of a change from an old term](#8-a-leader-counts-the-copies-of-a-change-from-an-old-term) | 0 of 3 times |  |  | TestRaftInEverySituation |
| 9 | [a leader needs all brokers, and not only most of them](#9-a-leader-needs-all-brokers-and-not-only-most-of-them) | 3 of 3 times | 23.6, 19.9, 16.0 s | **goes on** | TestAnotherBrokerTakesOver |
| 10 | [a broker keeps what the next leader does not have](#10-a-broker-keeps-what-the-next-leader-does-not-have) | 3 of 3 times | 6.9, 7.5, 124.3 s | **producer IDs**, **stored** | TestALeaderThatIsCutOff |
| 11 | [a broker says that it has something before its disk does](#11-a-broker-says-that-it-has-something-before-its-disk-does) | 3 of 3 times | 231.6, 37.4, 68.7 s | **stored**, **up to date** | TestWhatIsAnsweredIsOnMostOfTheDisks |
| 12 | [nobody waits until the disk has the journal](#12-nobody-waits-until-the-disk-has-the-journal) | 3 of 3 times | 9.7, 8.6, 5.0 s | **up to date**, **stays up** | TestWhatIsAnsweredIsOnMostOfTheDisks |
| 13 | [a checkpoint does not wait until the disk has the messages](#13-a-checkpoint-does-not-wait-until-the-disk-has-the-messages) | 3 of 3 times | 4.0, 1.5, 3.1 s | **stays up** | TestACopyIsPutInItsPlaceInOneStep |
| 14 | [a broker that follows leaves out one change in a thousand](#14-a-broker-that-follows-leaves-out-one-change-in-a-thousand) | 3 of 3 times | 13.0, 9.9, 5.9 s | **topics**, **stored**, **same for all** | TestABrokerThatWasAwayForTooLong |
| 15 | [nobody notices a disk that hangs](#15-nobody-notices-a-disk-that-hangs) | 3 of 3 times | 13.5, 243.8, 200.1 s | **it shows**, **hangs up** | TestTheDiskOfTheLeaderHangs |
| 16 | [a broker whose disk hangs does not hang up](#16-a-broker-whose-disk-hangs-does-not-hang-up) | 3 of 3 times | 14.9, 13.0, 22.7 s | **hangs up** | TestTheDiskOfTheLeaderHangs |
| 17 | [a broker that is too far behind gets no copy](#17-a-broker-that-is-too-far-behind-gets-no-copy) | 3 of 3 times | 18.9, 28.7, 26.0 s | **same copies**, **goes on** | TestABrokerThatWasAwayForTooLong |
| 18 | [nobody looks for messages that come in twice](#18-nobody-looks-for-messages-that-come-in-twice) | 3 of 3 times | 306.3, 309.4, 306.0 s | **once** | TestAProducerSendsItsBatchesAgainAfterARestart |
| 19 | [a broker forgets at a restart what the producers have sent](#19-a-broker-forgets-at-a-restart-what-the-producers-have-sent) | 3 of 3 times | 4.3, 5.5, 3.0 s | **stored**, **up to date** | TestABrokerThatWasAwayForTooLong |
| 20 | [every broker makes up its own ID for a topic](#20-every-broker-makes-up-its-own-id-for-a-topic) | 3 of 3 times | 0.4, 0.3, 0.4 s | **stays up** | TestSeveralBrokersKeepTheSameData |
| 21 | [a topic can be created twice](#21-a-topic-can-be-created-twice) | 3 of 3 times | 2.7, 0.5, 3.0 s | **topics** | TestSeveralBrokersKeepTheSameData |
| 22 | [the producer IDs begin anew at a restart](#22-the-producer-ids-begin-anew-at-a-restart) | 3 of 3 times | 4.4, 4.3, 2.4 s | **producer IDs** | TestABrokerThatWasAwayForTooLong |
| 23 | [a checkpoint forgets how far the consumer groups have got](#23-a-checkpoint-forgets-how-far-the-consumer-groups-have-got) | 3 of 3 times | 7.8, 6.5, 8.9 s | **up to date** | TestABrokerThatWasAwayForTooLong |
| 24 | [a leader does not make sure that it still leads](#24-a-leader-does-not-make-sure-that-it-still-leads) | 3 of 3 times | 43.1, 101.0, 44.9 s | **up to date** | TestAnOldLeaderTellsNothingOld |
| 25 | [a broker that does not lead asks its journal whether it does](#25-a-broker-that-does-not-lead-asks-its-journal-whether-it-does) | 3 of 3 times | 39.0, 13.6, 224.8 s | **hangs up** | TestTheDiskOfTheLeaderHangs |
| 26 | [a broker that finds no leader never hangs up](#26-a-broker-that-finds-no-leader-never-hangs-up) | 3 of 3 times | 39.5, 32.3, 60.1 s | **hangs up** | TestNobodyLeads |
| 27 | [a consumer gets its messages before that counts](#27-a-consumer-gets-its-messages-before-that-counts) | 3 of 3 times | 10.9, 4.8, 6.8 s | **one at a time** | TestAnOldLeaderTellsNothingOld |
| 28 | [a consumer hears that a message is done before that counts](#28-a-consumer-hears-that-a-message-is-done-before-that-counts) | 3 of 3 times | 1.7, 1.1, 9.7 s | **done is done** | TestALeaderThatIsCutOff |
| 29 | [a consumer whose time is up still has a say](#29-a-consumer-whose-time-is-up-still-has-a-say) | 3 of 3 times | 9.8, 9.4, 79.6 s | (true numbers), **too late** | TestShareAcknowledgeAfterTheLockRanOut |
| 30 | [everybody has a say in every message](#30-everybody-has-a-say-in-every-message) | 3 of 3 times | 22.2, 89.6, 17.1 s | **too late** | TestOnlyALockedMessageCanBeAcknowledged |
| 31 | [a message that somebody has goes out to others, too](#31-a-message-that-somebody-has-goes-out-to-others-too) | 3 of 3 times | 0.3, 0.3, 0.3 s | **one at a time** | TestAShareGroupAndTheNextLeader |
| 32 | [a message can go round for ever](#32-a-message-can-go-round-for-ever) | 3 of 3 times | 3.6, 9.2, 5.4 s | **nobody forgotten** | TestMetricsOfAShareGroup |
| 33 | [the broker gives up on a message after four times, and says five](#33-the-broker-gives-up-on-a-message-after-four-times-and-says-five) | 3 of 3 times | 306.2, 307.1, 306.6 s | **nobody forgotten** | TestMetricsOfAShareGroup |
| 34 | [a message that comes back is taken for done](#34-a-message-that-comes-back-is-taken-for-done) | 3 of 3 times | 303.5, 306.0, 305.3 s | **nobody forgotten** | TestAShareGroupAndTheNextLeader |
| 35 | [the list moves on past messages that somebody still has](#35-the-list-moves-on-past-messages-that-somebody-still-has) | 3 of 3 times | 0.3, 0.4, 0.3 s | **one at a time** | TestSeveralBrokersKeepTheSameData |
| 36 | [the journal does not say how often a message was out](#36-the-journal-does-not-say-how-often-a-message-was-out) | 3 of 3 times | 2.3, 1.3, 1.0 s | **one at a time** | TestAShareGroupAndTheNextLeader |
| 37 | [a checkpoint forgets what the share groups have done](#37-a-checkpoint-forgets-what-the-share-groups-have-done) | 3 of 3 times | 1.5, 10.9, 5.4 s | **one at a time**, **done is done** | TestABrokerThatWasAwayForTooLong |
| 38 | [a copy does not bring what the share groups have done](#38-a-copy-does-not-bring-what-the-share-groups-have-done) | 3 of 3 times | 14.7, 3.4, 33.2 s | **one at a time** | TestABrokerThatWasAwayForTooLong |
| 39 | [a broker that leads again goes on with the share groups as they were](#39-a-broker-that-leads-again-goes-on-with-the-share-groups-as-they-were) | 3 of 3 times | 79.0, 79.6, 28.9 s | **done is done**, **one at a time** | TestAShareGroupAndTheNextLeader |
| 40 | [the next leader does not know who is in a consumer group](#40-the-next-leader-does-not-know-who-is-in-a-consumer-group) | 3 of 3 times | 1.7, 2.3, 2.1 s | **one owner** | TestAConsumerGroupAndTheNextLeader |
| 41 | [the next leader begins to count the generations from the beginning](#41-the-next-leader-begins-to-count-the-generations-from-the-beginning) | 3 of 3 times | 20.4, 13.1, 10.1 s | **one owner** | TestTheMembersOfAGroupSurviveARestart |
| 42 | [members get no time when another broker begins to lead](#42-members-get-no-time-when-another-broker-begins-to-lead) | 3 of 3 times | 20.2, 106.7, 119.5 s | **one owner** | TestAMemberThatDoesNotComeBackAfterARestart |
| 43 | [an old leader says that all is as it was](#43-an-old-leader-says-that-all-is-as-it-was) | 0 of 3 times |  |  | TestAnOldLeaderTellsNothingOld |
| 44 | [an old leader still tells members which partitions they have](#44-an-old-leader-still-tells-members-which-partitions-they-have) | 0 of 3 times |  |  | TestAnOldLeaderTellsNothingOld |
| 45 | [members get their partitions before that counts](#45-members-get-their-partitions-before-that-counts) | 3 of 3 times | 77.2, 31.6, 139.3 s | **one owner** | TestAConsumerGroupAndTheNextLeader |
| 46 | [the partitions can be shared out twice in one generation](#46-the-partitions-can-be-shared-out-twice-in-one-generation) | 0 of 3 times |  |  | TestNobodyHasAShareBeforeTheDiskHasIt |
| 47 | [a member is out after half of its time](#47-a-member-is-out-after-half-of-its-time) | 3 of 3 times | 45.8, 68.8, 12.7 s | **one owner** | TestAMemberThatDoesNotComeBackAfterARestart |
| 48 | [a rebalance does not wait for the old members](#48-a-rebalance-does-not-wait-for-the-old-members) | 3 of 3 times | 0.3, 0.3, 0.3 s | **one owner** | TestAConsumerGroupAndTheNextLeader |
| 49 | [a rebalance waits only for a quarter of the time](#49-a-rebalance-waits-only-for-a-quarter-of-the-time) | 3 of 3 times | 51.9, 23.6, 22.2 s | **one owner** | TestTheFirstRebalanceWaitsNoLongerThanTheRebalanceTimeout |
| 50 | [a member of an old generation is told that all is as it was](#50-a-member-of-an-old-generation-is-told-that-all-is-as-it-was) | 3 of 3 times | 10.1, 17.2, 4.8 s | **one owner** | TestARebalanceDoesNotSurviveARestart |
| 51 | [a note from an old generation is taken](#51-a-note-from-an-old-generation-is-taken) | 3 of 3 times | 11.5, 8.8, 0.5 s | **one owner** | TestWhoMayCommitOffsets |
| 52 | [a note from somebody who is out is taken](#52-a-note-from-somebody-who-is-out-is-taken) | 3 of 3 times | 6.9, 20.3, 6.6 s | **one owner** | TestACommitIsInFrontOfTheNextRebalance |
| 53 | [every member gets the partitions of the first one](#53-every-member-gets-the-partitions-of-the-first-one) | 3 of 3 times | 0.3, 1.0, 0.3 s | **one owner** | TestTheMembersOfAGroupSurviveARestart |
| 54 | [a checkpoint forgets who is in the consumer groups](#54-a-checkpoint-forgets-who-is-in-the-consumer-groups) | 3 of 3 times | 3.6, 4.5, 3.4 s | **one owner** | TestABrokerThatWasAwayForTooLong |
| 55 | [a copy does not say who is in the consumer groups](#55-a-copy-does-not-say-who-is-in-the-consumer-groups) | 3 of 3 times | 15.8, 17.6, 71.5 s | **one owner** | TestABrokerThatHasLostItsDisk |
| 56 | [a broker that leads again goes on with the members that it knew](#56-a-broker-that-leads-again-goes-on-with-the-members-that-it-knew) | 3 of 3 times | 15.7, 72.0, 249.8 s | **one owner** | TestAMemberThatDoesNotComeBackAfterARestart |
| 57 | [a member that fetches its partitions is not taken for alive](#57-a-member-that-fetches-its-partitions-is-not-taken-for-alive) | 0 of 3 times |  |  | TestFetchingAShareCountsAsAHeartbeat |
| 58 | [the page waits until the journal has done its work](#58-the-page-waits-until-the-journal-has-done-its-work) | 3 of 3 times | 24.0, 36.8, 27.5 s | **the page** | TestThePageWhileADiskHangs |
| 59 | [a broker whose disk hangs ends its page, too](#59-a-broker-whose-disk-hangs-ends-its-page-too) | 3 of 3 times | 6.5, 12.8, 24.1 s | **the page** | TestTheDiskOfTheLeaderHangs |
| 60 | [the page does not say that the disk hangs](#60-the-page-does-not-say-that-the-disk-hangs) | 3 of 3 times | 31.5, 15.3, 22.8 s | **it shows** | TestThePageWhileADiskHangs |
| 61 | [the page does not say that the disk hangs if only a copy waits for it](#61-the-page-does-not-say-that-the-disk-hangs-if-only-a-copy-waits-for-it) | 0 of 3 times |  |  | TestThePageWhileACopyWaitsForTheDisk |
| 62 | [the page does not say that the disk is slow](#62-the-page-does-not-say-that-the-disk-is-slow) | 3 of 3 times | 100.9, 61.1, 58.8 s | **it shows** | TestASlowDiskIsNoReasonToGiveUp |
| 63 | [the page does not say that a broker may not vote](#63-the-page-does-not-say-that-a-broker-may-not-vote) | 3 of 3 times | 0.9, 2.3, 0.8 s | **it shows** | TestMetricsOfABrokerWithANewDisk |
| 64 | [the page is wrong until the journal has done something](#64-the-page-is-wrong-until-the-journal-has-done-something) | 3 of 3 times | 13.0, 14.8, 5.1 s | **it shows** | TestMetricsOfABrokerWithANewDisk |
| 65 | [the leader says that a broker is up when it has heard from it once](#65-the-leader-says-that-a-broker-is-up-when-it-has-heard-from-it-once) | 3 of 3 times | 16.4, 1.5, 22.5 s | **it shows** | TestWhichBrokersAreUp |
| 66 | [a broker that was too far behind is behind for ever](#66-a-broker-that-was-too-far-behind-is-behind-for-ever) | 3 of 3 times | 30.7, 52.2, 30.9 s | **all is well** | TestCatchingUpWhileClientsWork |
| 67 | [a broker says that it reaches another one when it has once done so](#67-a-broker-says-that-it-reaches-another-one-when-it-has-once-done-so) | 3 of 3 times | 2.1, 1.8, 6.1 s | **it shows** | TestALink |
| 68 | [a broker does not ask the others whether they are there](#68-a-broker-does-not-ask-the-others-whether-they-are-there) | 3 of 3 times | 30.1, 29.6, 25.3 s | **all is well** | TestALink |
| 69 | [a broker whose disk hangs believes an old leader](#69-a-broker-whose-disk-hangs-believes-an-old-leader) | 3 of 3 times | 41.2, 25.4, 177.0 s | **true numbers** | TestMessagesForABrokerWhoseDiskHangs |
| 70 | [every broker says how the groups are doing](#70-every-broker-says-how-the-groups-are-doing) | 3 of 3 times | 8.7, 1.6, 3.1 s | **true numbers** | TestMetricsOfSeveralBrokers |
| 71 | [a leader counts what others have done before it](#71-a-leader-counts-what-others-have-done-before-it) | 3 of 3 times | 2.7, 3.1, 1.4 s | **true numbers** | TestMetricsOfAShareGroup |
| 72 | [nobody counts the messages whose time was up](#72-nobody-counts-the-messages-whose-time-was-up) | 3 of 3 times | 2.5, 10.2, 2.3 s | **true numbers** | TestMetricsOfAShareGroup |
| 73 | [the lag of a share group counts from the beginning](#73-the-lag-of-a-share-group-counts-from-the-beginning) | 3 of 3 times | 315.8, 317.6, 317.1 s | **true numbers** | TestMetricsOfAShareGroup |
| 74 | [the lag of a consumer group counts one message too few](#74-the-lag-of-a-consumer-group-counts-one-message-too-few) | 3 of 3 times | 315.7, 318.8, 315.6 s | **true numbers** | TestStrangeNamesOnThePage |

## One by one

### 1. A change counts as soon as one broker has it

If that one is gone, so is the change, and a client was told that it is stored. It can break almost every promise.

```diff
raft.go:
- number := have[len(have)-r.most()]
+ number := have[len(have)-1]
```

- after 1.0 seconds the report says: **stays up:** broker 1 has given up: panic: broker 1 is to replace change 94, and everything up to 96 counts
- after 6.3 seconds the report says: **up to date:** partition 1 ends at 171 or later, and broker 2 says 170
- after 8.7 seconds the report says: **up to date:** partition 0 ends at 624 or later, and broker 1 says 541

### 2. A broker votes for one that has less than itself

Then a broker can lead that does not have everything that counts, and the others throw away what it does not have. It can break almost every promise.

```diff
raft.go:
- if !goodEnough {
+ if false && !goodEnough {
```

- after 50.9 seconds the report says: **stored:** message 1716 of client 3 is gone, and the client was told that it is stored
- after 8.2 seconds the report says: **up to date:** partition 1 ends at 117 or later, and broker 3 says 59
- after 4.2 seconds the report says: **stays up:** broker 2 has given up: panic: broker 2 is to replace change 817, and everything up to 824 counts

### 3. A broker does not write down whom it has voted for

After a restart it votes a second time, so two brokers can win the same election. It can break almost every promise.

```diff
raft.go:
- r.term != r.savedTerm || r.votedFor != r.savedVote || r.newcomer != r.savedNewcomer
+ r.newcomer != r.savedNewcomer
```

- after 5.2 seconds the report says: **true numbers:** broker 2 says that broker 1 leads in term 1, and somebody has said that it is broker 3
- after 1.7 seconds the report says: **true numbers:** broker 3 says that broker 1 leads in term 1, and somebody has said that it is broker 3
- after 0.9 seconds the report says: **true numbers:** broker 3 says that broker 3 leads in term 1, and somebody has said that it is broker 2

### 4. A broker votes although it has just lost its disk

It has lost what it had promised to keep. With its vote somebody can win who does not have that either. It can break almost every promise.

```diff
raft.go:
- if r.newcomer {
- 		return false // maybe its vote is gone already
+ if false && r.newcomer {
+ 		return false // maybe its vote is gone already
```

- after 10.6 seconds the report says: **producer IDs:** the ID 3000 was given out twice
- after 24.1 seconds the report says: **up to date:** partition 0 ends at 2086 or later, and broker 1 says 2084
- after 8.4 seconds the report says: **producer IDs:** the ID 2000 was given out twice

### 5. A broker with a new disk votes before it has everything again

It waits until a leader has heard of it, but not until it has got what it had promised to keep. It can break almost every promise.

```diff
raft.go:
- if r.newcomer && request.newcomer == disk && min(r.committed, r.savedEntries) >= request.enough {
+ if r.newcomer && request.newcomer == disk {
```

- after 171.0 seconds the report says: **up to date:** partition 0 ends at 10676 or later, and broker 1 says 10670
- after 144.2 seconds the report says: **up to date:** the group has got at 2448 or later, and broker 3 says 2438
- after 61.5 seconds the report says: **stays up:** broker 2 has given up: panic: runtime error: slice bounds out of range [268:262]

### 6. A broker with a new disk never votes again

It has everything, but it cannot stand in for another one any more. It can break: **same copies**, **without one**, **goes on**, **it shows**, **all is well**.

```diff
raft.go:
- if r.newcomer && request.newcomer == disk && min(r.committed, r.savedEntries) >= request.enough {
+ if false && r.newcomer && request.newcomer == disk && min(r.committed, r.savedEntries) >= request.enough {
```

- after 38.1 seconds the report says: **same copies:** nothing was wrong for 10 seconds, and a broker that had lost its disk did not vote again
- after 23.9 seconds the report says: **same copies:** nothing was wrong for 10 seconds, and a broker that had lost its disk did not vote again
- after 26.2 seconds the report says: **same copies:** nothing was wrong for 10 seconds, and a broker that had lost its disk did not vote again

### 7. A leader that nobody follows any more goes on

Its clients wait for answers that never come, and do not look for the next leader. And its page says that it leads. It can break: **hangs up**, **without one**, **it shows**.

```diff
raft.go:
- if inTouch < r.most() {
+ if false && inTouch < r.most() {
```

- after 259.9 seconds the report says: **hangs up:** the leader is cut off, and somebody who asked it to note how far a group has got has waited for 5 seconds
- after 37.8 seconds the report says: **hangs up:** the leader is cut off, and somebody who asked it where a partition ends has waited for 5 seconds
- after 44.7 seconds the report says: **it shows:** two brokers are killed, one after the other for 1.0 seconds now, and there is no sign of it: nobody leads. The pages say: broker 1, 0.00 seconds ago: nothing. broker 2, 0.01 seconds ago: nothing. broker 3, 0.01 seconds ago: leads 1, leader 3, term 23, votes 1, changes_total 10645, disk_waiting_seconds 0, reaches 1: 0, follower_up 1: 0, follower_in_sync 1: 0, follower_behind_changes 1: 44, reaches 2: 0, follower_up 2: 0, follower_in_sync 2: 0, follower_behind_changes 2: 180, a sync takes 0.002.

### 8. A leader counts the copies of a change from an old term

Most of the brokers have it, and it can be replaced all the same. That is figure 8 in the paper about Raft, and it takes four elections, each at the wrong moment. It can break almost every promise.

```diff
raft.go:
- if number > r.committed && r.termOf(number) == r.term {
+ if number > r.committed {
```


### 9. A leader needs all brokers, and not only most of them

When one of them is gone, nobody can store anything. When one has lost its disk, it stays like that, because this one does not vote before it has got everything from a leader. It can break: **without one**, **goes on**, **same copies**, **it shows**, **all is well**.

```diff
raft.go:
- return brokers/2 + 1
+ return brokers
```

- after 23.6 seconds the report says: **goes on:** producer 0 could not go on for 5 seconds. What was wrong: nothing
- after 19.9 seconds the report says: **goes on:** producer 0 could not go on for 5 seconds. What was wrong: nothing
- after 16.0 seconds the report says: **goes on:** producer 0 could not go on for 5 seconds. What was wrong: nothing

### 10. A broker keeps what the next leader does not have

From then on its journal is different from all others, and nobody knows. It can break almost every promise.

```diff
raft.go:
- if e.number <= r.last() && r.termOf(e.number) == e.term {
+ if e.number <= r.last() {
```

- after 6.9 seconds the report says: **producer IDs:** the ID 3000 was given out twice
- after 7.5 seconds the report says: **stored:** message 302 of client 1 is gone, and the client was told that it is stored
- after 124.3 seconds the report says: **producer IDs:** the ID 52000 was given out twice

### 11. A broker says that it has something before its disk does

The leader counts it, then the power goes out, and it is gone. It can break almost every promise.

```diff
journal.go:
- for _, m := range j.raft.takeRequests() {
+ for _, m := range append(j.raft.takeRequests(), j.raft.takeAnswers()...) {
```

- after 231.6 seconds the report says: **stored:** message 6628 of client 1 is gone, and the client was told that it is stored
- after 37.4 seconds the report says: **up to date:** the group has got at 740 or later, and broker 3 says 739
- after 68.7 seconds the report says: **up to date:** partition 1 ends at 5064 or later, and broker 2 says 5062

### 12. Nobody waits until the disk has the journal

All is well until the power goes out. It can break almost every promise.

```diff
journal_files.go:
- if !f.syncWrites || !f.unsafe {
+ if true || !f.syncWrites || !f.unsafe {
```

- after 9.7 seconds the report says: **up to date:** partition 0 ends at 712 or later, and broker 2 says 711
- after 8.6 seconds the report says: **stays up:** broker 2 has given up: 2026/12/31 18:01:24 the broker has stopped by itself: opening the data folder: /tmp/TestBrokersThatAreKilled2975677391/001/data2/~journal-00000000000000002289 ends with change 2300, and the next file starts with change 2316: the disk has damaged the journal. If the broker ran with -fsync=false and the power was cut, start it with -fsync=false once more: it then goes on without the changes that are lost
- after 5.0 seconds the report says: **stays up:** broker 3 has given up: 2026/12/31 18:01:58 the broker has stopped by itself: opening the data folder: /tmp/TestBrokersThatAreKilled3222741491/001/data3/~journal-00000000000000004205 ends with change 4221, and the next file starts with change 4232: the disk has damaged the journal. If the broker ran with -fsync=false and the power was cut, start it with -fsync=false once more: it then goes on without the changes that are lost

### 13. A checkpoint does not wait until the disk has the messages

It says how long the files with the messages are. After a power cut they are shorter, and the broker cannot start. It can break: **stays up**.

```diff
log.go:
- file, somethingNew := l.file, l.unsafe
+ file, somethingNew := l.file, false
```

- after 4.0 seconds the report says: **stays up:** broker 1 cannot read its own checkpoint any more: /tmp/TestBrokersThatAreKilled1025874084/001/data1/orders-vLfEislrRKmKoAz9bdv3nQ/0.log: stored messages are damaged: the batch at offset 77, position 6910 of the file: the checksum does not match: the batch was damaged on the way
- after 1.5 seconds the report says: **stays up:** broker 2 cannot read its own checkpoint any more: /tmp/TestBrokersThatAreKilled3176065670/001/data2/old-orders-WCDMwQ5JSnGjR7RuSe51bg/0.log: stored messages are damaged: the batch at offset 0, position 0 of the file: the checksum does not match: the batch was damaged on the way
- after 3.1 seconds the report says: **stays up:** broker 1 cannot read its own checkpoint any more: /tmp/TestBrokersThatAreKilled2430646654/001/data1/old-orders-WqDcpwttQNuRy6PrbD3z5Q/0.log: stored messages are damaged: the batch at offset 0, position 0 of the file: the checksum does not match: the batch was damaged on the way

### 14. A broker that follows leaves out one change in a thousand

It does not have the same as the others any more, and one day it leads. It can break almost every promise.

```diff
journal.go:
- result, err = j.carryOut(e.change)
+ if j.raft.role == leading || e.number%1000 != 0 { result, err = j.carryOut(e.change) }
```

- after 13.0 seconds the report says: **topics:** topic-48 was there, and it could be created again
- after 9.9 seconds the report says: **stored:** message 242 of client 0 is gone, and the client was told that it is stored
- after 5.9 seconds the report says: **same for all:** broker 2 has something else at offset 378 of partition 0 than was read there before

### 15. Nobody notices a disk that hangs

The other brokers choose a new leader. But the clients of the old one keep waiting for it, and its page says that it leads. It can break: **hangs up**, **without one**, **it shows**.

```diff
hanging_disk.go:
- if ticks == electionTicks {
+ if ticks == -1 {
```

- after 13.5 seconds the report says: **it shows:** the disks of all brokers hang for 1.0 seconds now, and there is no sign of it: nobody leads. The pages say: broker 1, 0.03 seconds ago: nothing. broker 2, 0.04 seconds ago: leads 1, leader 2, term 9, votes 1, changes_total 4141, disk_waiting_seconds 0.963405535, reaches 1: 0, follower_up 1: 0, follower_in_sync 1: 0, follower_behind_changes 1: 590, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 9, a sync takes 0.000. broker 3, 0.03 seconds ago: leads 0, leader 2, term 9, votes 1, changes_total 4137, disk_waiting_seconds 0.979106357, reaches 1: 0, reaches 2: 1, a sync takes 0.000.
- after 243.8 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it where a partition ends has waited for 5 seconds
- after 200.1 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it where a partition ends has waited for 5 seconds

### 16. A broker whose disk hangs does not hang up

It knows that it cannot answer, and its clients do not. It can break: **hangs up**, **without one**.

```diff
hanging_disk.go:
- s.hangUp()
```

- after 14.9 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it to note how far a group has got has waited for 5 seconds
- after 13.0 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it where a partition ends has waited for 5 seconds
- after 22.7 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it for messages of a share group has waited for 5 seconds

### 17. A broker that is too far behind gets no copy

What it needs next has been thrown away everywhere. So it never gets on, and it is as good as gone. It can break: **same copies**, **without one**, **goes on**, **it shows**, **all is well**.

```diff
copy.go:
- if !needsCopy {
+ if true || !needsCopy {
```

- after 18.9 seconds the report says: **same copies:** nothing was wrong for 10 seconds, and broker 2 did not have the same as broker 3 in partition 0
- after 28.7 seconds the report says: **same copies:** nothing was wrong for 10 seconds, and broker 1 did not have the same as broker 3 in partition 0
- after 26.0 seconds the report says: **goes on:** producer 0 could not go on for 5 seconds. What was wrong: nothing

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

- after 306.3 seconds the report says: **once:** the message that was stored at offset 235 of partition 0 is there 2 times
- after 309.4 seconds the report says: **once:** the message that was stored at offset 204 of partition 0 is there 2 times
- after 306.0 seconds the report says: **once:** the message that was stored at offset 201 of partition 0 is there 2 times

### 19. A broker forgets at a restart what the producers have sent

It takes the next message of a producer for one that is out of order, and leaves it out. The others store it, so this broker does not have the same as they do any more. It can break almost every promise.

```diff
log.go:
- l.producers.remember(info, l.nextOffset)
+ if isNew { l.producers.remember(info, l.nextOffset) }
```

- after 4.3 seconds the report says: **stored:** message 140 of client 1 is gone, and the client was told that it is stored
- after 5.5 seconds the report says: **up to date:** partition 0 ends at 153 or later, and broker 1 says 147
- after 3.0 seconds the report says: **up to date:** partition 1 ends at 325 or later, and broker 1 says 321

### 20. Every broker makes up its own ID for a topic

The next leader has never heard of the IDs that clients and share groups go by. It can break: **topics**, **stays up**, **goes on**.

```diff
topics.go:
- t := &topic{name: name, id: id}
+ t := &topic{name: name, id: newTopicID()}; _ = id
```

- after 0.4 seconds the report says: **stays up:** broker 2 has given up: 2026/12/31 17:53:45 the broker cannot store anything until it is started again: there is a batch for partition 0 of the topic with the ID v9_vLFPmRAO27gU0rlmS0A, and no such partition
- after 0.3 seconds the report says: **stays up:** broker 1 has given up: 2026/12/31 17:54:16 the broker cannot store anything until it is started again: there is a batch for partition 0 of the topic with the ID 20YqOBjySwq15xqoJxwwMg, and no such partition
- after 0.4 seconds the report says: **stays up:** broker 3 has given up: 2026/12/31 17:54:47 the broker cannot store anything until it is started again: there is a batch for partition 0 of the topic with the ID Hyft0GYJRW2IbJBkpDk0GQ, and no such partition

### 21. A topic can be created twice

The second one takes the place of the first, and has none of its messages. It can break: **topics**, **true numbers**.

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

- after 2.7 seconds the report says: **topics:** topic-97 was there, and it could be created again
- after 0.5 seconds the report says: **topics:** topic-13 was there, and it could be created again
- after 3.0 seconds the report says: **topics:** topic-64 was there, and it could be created again

### 22. The producer IDs begin anew at a restart

Two producers get the same ID, and the broker takes the messages of one for repeats of the other. It can break: **producer IDs**.

```diff
producer_ids.go:
- fields.int64(ids.reserved)
+ fields.int64(0)
```

- after 4.4 seconds the report says: **producer IDs:** the ID 0 was given out twice
- after 4.3 seconds the report says: **producer IDs:** the ID 0 was given out twice
- after 2.4 seconds the report says: **producer IDs:** the ID 0 was given out twice

### 23. A checkpoint forgets how far the consumer groups have got

After a restart they begin at the beginning. It can break: **up to date**, **true numbers**.

```diff
checkpoint.go:
- st.offsets.writeTo(&fields)
+ (&offsetStore{}).writeTo(&fields)
```

- after 7.8 seconds the report says: **up to date:** a member asked how far its group has got in partition 3, and heard 0. It has to be between 9 and 10
- after 6.5 seconds the report says: **up to date:** a member asked how far its group has got in partition 2, and heard 0. It has to be between 1 and 3
- after 8.9 seconds the report says: **up to date:** the group has got at 120 or later, and broker 1 says 0

### 24. A leader does not make sure that it still leads

An old leader says how things were before the next one began. It can break: **up to date**, **one owner**.

```diff
leader.go:
- if !s.leads() || len(s.cluster.links) == 0 {
+ if true {
```

- after 43.1 seconds the report says: **up to date:** the group has got at 931 or later, and broker 3 says 928
- after 101.0 seconds the report says: **up to date:** the group has got at 1483 or later, and broker 3 says 1362
- after 44.9 seconds the report says: **up to date:** partition 0 ends at 3417 or later, and broker 2 says 3042

### 25. A broker that does not lead asks its journal whether it does

If its disk hangs, the answer never comes, and somebody is waiting for it. It can break: **hangs up**, **without one**.

```diff
leader.go:
- if !s.leads() || len(s.cluster.links) == 0 {
+ if len(s.cluster.links) == 0 {
```

- after 39.0 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it how far a group has got has waited for 5 seconds
- after 13.6 seconds the report says: **hangs up:** the leader has a disk that hangs, and somebody who asked it where a partition ends has waited for 5 seconds
- after 224.8 seconds the report says: **hangs up:** another broker has a disk that hangs, and somebody who asked it how far a group has got has waited for 5 seconds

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

- after 39.5 seconds the report says: **hangs up:** the leader is cut off, and somebody who asked it for a producer ID has waited for 5 seconds
- after 32.3 seconds the report says: **hangs up:** the leader is cut off, and somebody who asked it who leads has waited for 5 seconds
- after 60.1 seconds the report says: **hangs up:** one broker does not hear another one, and somebody who asked it for a producer ID has waited for 5 seconds

### 27. A consumer gets its messages before that counts

If the leader is gone then, the next one hands them out as if nobody had them. It can break: **one at a time**.

```diff
share_fetch.go:
- if _, err := piece.change.wait(); err != nil {
+ if err := error(nil); err != nil {
```

- after 10.9 seconds the report says: **one at a time:** the message at offset 199 of partition 1 was handed to share consumer 2 and to share consumer 0, and both times that was number 4
- after 4.8 seconds the report says: **one at a time:** the message at offset 279 of partition 0 was handed out for time number 3, and after that for number 2
- after 6.8 seconds the report says: **one at a time:** the message at offset 138 of partition 1 was handed to share consumer 0 and to share consumer 3, and both times that was number 2

### 28. A consumer hears that a message is done before that counts

If the leader is gone then, the next one hands it out again. It can break: **done is done**.

```diff
share_requests.go:
- if p.change == nil {
+ if true || p.change == nil {
```

- after 1.7 seconds the report says: **done is done:** the message at offset 6 of partition 0 was finished, and share consumer 1 was handed it again
- after 1.1 seconds the report says: **done is done:** the message at offset 20 of partition 0 was finished, and share consumer 0 was handed it again
- after 9.7 seconds the report says: **done is done:** the message at offset 606 of partition 1 was finished, and share consumer 2 was handed it again

### 29. A consumer whose time is up still has a say

The message is not its own any more, and it can finish it all the same. It can break: **too late**.

```diff
share_sessions.go:
- p.unlockExpired(st.now())
- 	errorCode := p.acknowledge(member, acks)
+ errorCode := p.acknowledge(member, acks)
```

- after 9.8 seconds the report says: **true numbers:** broker 3 said that acklog_share_results_total{group="workers",topic="orders",partition="0",result="time_up"} is 2, and then 1
- after 9.4 seconds the report says: **too late:** share consumer 3 did not have the message at offset 177 of partition 1 any more, and the broker has taken what it said about it
- after 79.6 seconds the report says: **too late:** share consumer 0 did not have the message at offset 2592 of partition 0 any more, and the broker has taken what it said about it

### 30. Everybody has a say in every message

One consumer finishes what another one is still working on, or is just getting. It can break: **too late**, **one at a time**, **done is done**.

```diff
share_partitions.go:
- if m.state != messageLocked || m.owner != member {
+ if m.state != messageLocked {
```

- after 22.2 seconds the report says: **too late:** share consumer 1 did not have the message at offset 686 of partition 0 any more, and the broker has taken what it said about it
- after 89.6 seconds the report says: **too late:** share consumer 0 did not have the message at offset 2237 of partition 1 any more, and the broker has taken what it said about it
- after 17.1 seconds the report says: **too late:** share consumer 1 did not have the message at offset 319 of partition 0 any more, and the broker has taken what it said about it

### 31. A message that somebody has goes out to others, too

The same work is done twice at the same time. It can break: **one at a time**, **true numbers**.

```diff
share_partitions.go:
- return i >= len(p.messages) || p.messages[i].state == messageFree
+ return i >= len(p.messages) || p.messages[i].state != messageDone
```

- after 0.3 seconds the report says: **one at a time:** share consumer 3 had the message at offset 0 of partition 0, and the broker says that it does not
- after 0.3 seconds the report says: **one at a time:** share consumer 3 had the message at offset 0 of partition 0, and the broker says that it does not
- after 0.3 seconds the report says: **one at a time:** share consumer 3 had the message at offset 0 of partition 1, and the broker says that it does not

### 32. A message can go round for ever

One that nobody can finish keeps everybody busy. It can break: **nobody forgotten**.

```diff
share_partitions.go:
- if m.deliveries >= maxDeliveries {
+ if false && m.deliveries >= maxDeliveries {
```

- after 3.6 seconds the report says: **nobody forgotten:** the message at offset 39 of partition 0 was handed out 7 times
- after 9.2 seconds the report says: **nobody forgotten:** the message at offset 39 of partition 1 was handed out 6 times
- after 5.4 seconds the report says: **nobody forgotten:** the message at offset 39 of partition 0 was handed out 6 times

### 33. The broker gives up on a message after four times, and says five

The last consumer that could have finished it never gets it. It can break: **nobody forgotten**.

```diff
share_partitions.go:
- if m.deliveries >= maxDeliveries {
+ if m.deliveries >= maxDeliveries-1 {
```

- after 306.2 seconds the report says: **nobody forgotten:** the broker gave up on 609 messages after five times, it says, and only 0 of them were handed out for the fifth time
- after 307.1 seconds the report says: **nobody forgotten:** the broker gave up on 689 messages after five times, it says, and only 0 of them were handed out for the fifth time
- after 306.6 seconds the report says: **nobody forgotten:** the broker gave up on 668 messages after five times, it says, and only 0 of them were handed out for the fifth time

### 34. A message that comes back is taken for done

Nobody has finished it, and nobody gets it any more. It can break: **nobody forgotten**.

```diff
share_partitions.go:
- *m = sharedMessage{state: messageFree, deliveries: m.deliveries}
+ *m = sharedMessage{state: messageDone}
```

- after 303.5 seconds the report says: **nobody forgotten:** the message at offset 6 of partition 0 was handed out for the last time 303.1 seconds ago, for time number 1. Nobody has finished it, and nobody gets it any more
- after 306.0 seconds the report says: **nobody forgotten:** the message at offset 1 of partition 0 was handed out for the last time 305.7 seconds ago, for time number 1. Nobody has finished it, and nobody gets it any more
- after 305.3 seconds the report says: **nobody forgotten:** the message at offset 11 of partition 0 was handed out for the last time 304.9 seconds ago, for time number 1. Nobody has finished it, and nobody gets it any more

### 35. The list moves on past messages that somebody still has

The broker does not know them any more. It does not listen to the consumers that have them. It can break: **one at a time**, **nobody forgotten**, **true numbers**.

```diff
share_partitions.go:
- for done < len(p.messages) && p.messages[done].state == messageDone {
+ for done < len(p.messages) && p.messages[done].state != messageFree {
```

- after 0.3 seconds the report says: **one at a time:** share consumer 1 had the message at offset 2 of partition 1, and the broker says that it does not
- after 0.4 seconds the report says: **one at a time:** share consumer 1 had the message at offset 0 of partition 0, and the broker says that it does not
- after 0.3 seconds the report says: **one at a time:** share consumer 1 had the message at offset 2 of partition 0, and the broker says that it does not

### 36. The journal does not say how often a message was out

The next leader begins to count from the beginning. It can break: **one at a time**, **nobody forgotten**.

```diff
share_journal.go:
- fields.int16(run.deliveries)
+ fields.int16(0)
```

- after 2.3 seconds the report says: **one at a time:** the message at offset 39 of partition 0 was handed to share consumer 2 and to share consumer 1, and both times that was number 1
- after 1.3 seconds the report says: **one at a time:** the message at offset 38 of partition 0 was handed to share consumer 0 and to share consumer 2, and both times that was number 1
- after 1.0 seconds the report says: **one at a time:** the message at offset 39 of partition 0 was handed out for time number 5, and after that for number 1

### 37. A checkpoint forgets what the share groups have done

After a restart everything goes out again, also what is done. It can break: **done is done**, **one at a time**, **nobody forgotten**, **true numbers**.

```diff
checkpoint.go:
- st.shares.writeTo(&fields)
+ (&shareStore{}).writeTo(&fields)
```

- after 1.5 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1
- after 10.9 seconds the report says: **done is done:** the message at offset 0 of partition 0 was finished, and share consumer 1 was handed it again
- after 5.4 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1

### 38. A copy does not bring what the share groups have done

If the broker that got the copy leads, everything goes out again. It can break: **done is done**, **one at a time**, **nobody forgotten**, **true numbers**.

```diff
copy.go:
- st.shares.readFrom(fields)
+ (&shareStore{stored: make(map[sharedPartitionKey][]byte)}).readFrom(fields)
```

- after 14.7 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1
- after 3.4 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1
- after 33.2 seconds the report says: **one at a time:** the message at offset 0 of partition 0 was handed to the one that looks for old jobs and to the one that looks for old jobs, and both times that was number 1

### 39. A broker that leads again goes on with the share groups as they were

It does not know what has happened while another one led. It can break: **done is done**, **one at a time**, **nobody forgotten**, **true numbers**.

```diff
share_journal.go:
- st.partitions = partitions
+ if len(st.partitions) == 0 { st.partitions = partitions }
```

- after 79.0 seconds the report says: **done is done:** the message at offset 2438 of partition 0 was finished, and share consumer 1 was handed it again
- after 79.6 seconds the report says: **one at a time:** the message at offset 2919 of partition 0 was handed to share consumer 0 and to share consumer 3, and both times that was number 5
- after 28.9 seconds the report says: **one at a time:** the message at offset 975 of partition 0 was handed to share consumer 3 and to share consumer 0, and both times that was number 1

### 40. The next leader does not know who is in a consumer group

It gives everything to whoever comes first, and the old members are still working. It can break: **one owner**.

```diff
groups_journal.go:
- s.groups = groups
+ s.groups = make(map[string]*group)
```

- after 1.7 seconds the report says: **one owner:** member 1 has got partition 0 in time number 2, and member 2 had got it in time number 2 before
- after 2.3 seconds the report says: **one owner:** member 2 has got partition 0 in time number 2, and member 3 had got it in time number 2 before
- after 2.1 seconds the report says: **one owner:** member 3 has got partition 1 in time number 1, and member 0 had got it in time number 1 before

### 41. The next leader begins to count the generations from the beginning

Then there are two with the same number, and nobody can tell an old member from a new one. It can break: **one owner**.

```diff
groups_journal.go:
- g.generation = fields.int32()
+ g.generation = min(1, fields.int32())
```

- after 20.4 seconds the report says: **one owner:** member 0 has got the partitions of another member, or from another time: {"Member":"test-75d65e90-4dbc-a8e6-94d5-a9113cc1c0af","Generation":2,"Partitions":[2,3]}, and it is test-75d65e90-4dbc-a8e6-94d5-a9113cc1c0af in time number 1
- after 13.1 seconds the report says: **one owner:** member 3 has got partition 3 in time number 2, and member 0 had got it in time number 2 before
- after 10.1 seconds the report says: **one owner:** member 2 has got the partitions of another member, or from another time: {"Member":"test-877d00ad-38d7-cb21-9e3b-5922a4f1fe64","Generation":6,"Partitions":[0]}, and it is test-877d00ad-38d7-cb21-9e3b-5922a4f1fe64 in time number 1

### 42. Members get no time when another broker begins to lead

They are out before they could say a word, and still rely on their partitions. It can break: **one owner**.

```diff
groups_journal.go:
- for _, g := range groups {
+ for _, g := range map[string]*group{} {
```

- after 20.2 seconds the report says: **one owner:** member 3 has got partition 2, and member 1 can still rely on it for 65.314837ms
- after 106.7 seconds the report says: **one owner:** member 1 has got partition 2, and member 2 can still rely on it for 30.459476ms
- after 119.5 seconds the report says: **one owner:** member 2 has got partition 0, and member 0 can still rely on it for 104.066673ms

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

- after 77.2 seconds the report says: **one owner:** member 2 has got partition 1 in time number 29, and member 0 had got it in time number 29 before
- after 31.6 seconds the report says: **one owner:** member 1 has got partition 2 in time number 10, and member 3 had got it in time number 11 before
- after 139.3 seconds the report says: **one owner:** member 2 was told that all is as it was, and member 1 has had its partition 2 for 480.163805ms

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

- after 45.8 seconds the report says: **one owner:** member 1 has got partition 2, and member 0 can still rely on it for 223.130927ms
- after 68.8 seconds the report says: **one owner:** member 0 has got partition 4, and member 1 can still rely on it for 132.546098ms
- after 12.7 seconds the report says: **one owner:** member 3 has got partition 4, and member 2 can still rely on it for 66.30103ms

### 48. A rebalance does not wait for the old members

Their partitions go to others while they are still working on them. It can break: **one owner**.

```diff
groups.go:
- if !m.joining {
- 			return
+ if false && !m.joining {
+ 			return
```

- after 0.3 seconds the report says: **one owner:** member 2 has got partition 4, and member 1 can still rely on it for 481.246784ms
- after 0.3 seconds the report says: **one owner:** member 3 has got partition 3, and member 0 can still rely on it for 473.140632ms
- after 0.3 seconds the report says: **one owner:** member 2 has got partition 0, and member 3 can still rely on it for 478.429659ms

### 49. A rebalance waits only for a quarter of the time

A member that is a little slow is out, and still relies on its partitions. It can break: **one owner**.

```diff
groups.go:
- g.state = groupJoining
- 	g.deadline = s.now().Add(g.rebalanceTimeout())
+ g.state = groupJoining
+ 	g.deadline = s.now().Add(g.rebalanceTimeout() / 4)
```

- after 51.9 seconds the report says: **one owner:** member 2 has got partition 0, and member 3 can still rely on it for 110.792433ms
- after 23.6 seconds the report says: **one owner:** member 0 has got partition 4, and member 3 can still rely on it for 5.782636ms
- after 22.2 seconds the report says: **one owner:** member 3 has got partition 2, and member 0 can still rely on it for 27.114909ms

### 50. A member of an old generation is told that all is as it was

It goes on with partitions that belong to others now. It can break: **one owner**.

```diff
groups.go:
- if generation != g.generation {
+ if false && generation != g.generation {
```

- after 10.1 seconds the report says: **one owner:** member 0 has sent something in time number 4, and was heard in time number 5
- after 17.2 seconds the report says: **one owner:** member 0 has sent something in time number 4, and was heard in time number 5
- after 4.8 seconds the report says: **one owner:** member 3 has sent something in time number 0, and was heard in time number 1

### 51. A note from an old generation is taken

It can undo what the next owner of the partition has noted. It can break: **one owner**, **up to date**.

```diff
groups.go:
- case generation != g.generation:
+ case false:
```

- after 11.5 seconds the report says: **one owner:** member 2 has sent something in time number 3, and was heard in time number 4
- after 8.8 seconds the report says: **one owner:** member 1 has sent something in time number 7, and was heard in time number 8
- after 0.5 seconds the report says: **one owner:** member 1 has sent something in time number 1, and was heard in time number 2

### 52. A note from somebody who is out is taken

It can undo what the next owner of the partition has noted. It can break: **one owner**, **up to date**.

```diff
groups.go:
- return errorUnknownMemberID
- 	case generation != g.generation:
+ return errorNone
+ 	case generation != g.generation:
```

- after 6.9 seconds the report says: **one owner:** member 0 could note how far it has got in partition 4, and member 2 has had its partition 4 for 29.747099ms
- after 20.3 seconds the report says: **one owner:** member 3 could note how far it has got in partition 1, and member 1 has had its partition 1 for 9.893975ms
- after 6.6 seconds the report says: **one owner:** member 1 could note how far it has got in partition 3, and member 2 has had its partition 3 for 21.029444ms

### 53. Every member gets the partitions of the first one

All of them do the same work, and the rest is left. It can break: **one owner**.

```diff
groups.go:
- return m.assignment, errorNone, nil
+ return g.members[g.leader].assignment, errorNone, nil
```

- after 0.3 seconds the report says: **one owner:** member 2 has got the partitions of another member, or from another time: {"Member":"test-0804e348-1d80-c65e-b8fc-af241ff607f8","Generation":2,"Partitions":[3,4]}, and it is test-b15c5233-35c5-cc5a-7c5d-2e6f93d9dd7d in time number 2
- after 1.0 seconds the report says: **one owner:** member 0 has got the partitions of another member, or from another time: {"Member":"test-e26a7ba3-a474-c4b2-cb29-377177f81026","Generation":2,"Partitions":[3,4]}, and it is test-1025eccd-89f8-5280-cd1f-6f5704b7d03d in time number 2
- after 0.3 seconds the report says: **one owner:** member 3 has got the partitions of another member, or from another time: {"Member":"test-21cd5908-cf15-d631-b9ef-ce3b4eacfaf8","Generation":2,"Partitions":[2,0]}, and it is test-6ef4639f-96ea-7ac8-1139-d55b7c7b2249 in time number 2

### 54. A checkpoint forgets who is in the consumer groups

After a restart the broker knows nobody, and gives everything to whoever comes first. It can break: **one owner**.

```diff
checkpoint.go:
- st.groups.writeTo(&fields)
+ (&groupStore{}).writeTo(&fields)
```

- after 3.6 seconds the report says: **one owner:** member 1 has got partition 0 in time number 1, and member 3 had got it in time number 3 before
- after 4.5 seconds the report says: **one owner:** member 2 has got partition 0 in time number 2, and member 1 had got it in time number 2 before
- after 3.4 seconds the report says: **one owner:** member 2 has got partition 3 in time number 2, and member 1 had got it in time number 2 before

### 55. A copy does not say who is in the consumer groups

If the broker that got the copy leads, it knows nobody. It can break: **one owner**.

```diff
copy.go:
- st.groups.readFrom(fields)
+ (&groupStore{stored: make(map[string][]byte)}).readFrom(fields)
```

- after 15.8 seconds the report says: **one owner:** member 3 has got partition 2 in time number 1, and member 0 had got it in time number 3 before
- after 17.6 seconds the report says: **one owner:** member 0 has got partition 1 in time number 9, and member 0 had got it in time number 10 before
- after 71.5 seconds the report says: **one owner:** member 2 has got partition 4 in time number 2, and member 1 had got it in time number 22 before

### 56. A broker that leads again goes on with the members that it knew

Another one has led, and has shared out the partitions anew. It can break: **one owner**.

```diff
groups_journal.go:
- s.groups = groups
+ if len(s.groups) == 0 { s.groups = groups }
```

- after 15.7 seconds the report says: **one owner:** member 3 has got partition 0 in time number 10, and member 3 had got it in time number 11 before
- after 72.0 seconds the report says: **one owner:** member 1 has got partition 2 in time number 30, and member 2 had got it in time number 30 before
- after 249.8 seconds the report says: **one owner:** member 3 has got partition 0 in time number 131, and member 3 had got it in time number 135 before

### 57. A member that fetches its partitions is not taken for alive

If it comes late to fetch them, its time is up soon after that. Then somebody else gets them, and it still relies on them. It can break: **one owner**.

```diff
groups.go:
- m.heartbeatDue = s.now().Add(m.sessionTimeout) // this shows that the member is alive, like a heartbeat
```


### 58. The page waits until the journal has done its work

If the disk hangs, the page does not come. That is when somebody needs it. It can break: **the page**, **it shows**.

```diff
metrics.go:
- state := s.storage.journal.state()
+ s.storage.journal.atWork.Lock(); state := s.storage.journal.state(); s.storage.journal.atWork.Unlock()
```

- after 24.0 seconds the report says: **the page:** the page of broker 3 has not come for 1.2 seconds, and its program runs
- after 36.8 seconds the report says: **the page:** the page of broker 2 has not come for 1.2 seconds, and its program runs
- after 27.5 seconds the report says: **the page:** the page of broker 1 has not come for 1.2 seconds, and its program runs

### 59. A broker whose disk hangs ends its page, too

It hangs up on everybody, also on those who want to know what is wrong. It can break: **the page**, **it shows**, **all is well**.

```diff
hanging_disk.go:
- s.hangUp()
+ s.hangUp(); s.metricsServer.Close()
```

- after 6.5 seconds the report says: **the page:** the page of broker 1 has not come for 1.0 seconds, and its program runs
- after 12.8 seconds the report says: **the page:** the page of broker 2 has not come for 1.0 seconds, and its program runs
- after 24.1 seconds the report says: **the page:** the page of broker 3 has not come for 1.0 seconds, and its program runs

### 60. The page does not say that the disk hangs

There is a number for that, and it is always 0. It can break: **it shows**.

```diff
journal.go:
- busyFor = max(busyFor, time.Since(since))
+ busyFor = 0
```

- after 31.5 seconds the report says: **it shows:** the leader has a disk that hangs for 1.0 seconds now, and there is no sign of it: a disk hangs (2). The pages say: broker 1, 0.03 seconds ago: leads 1, leader 1, term 20, votes 1, changes_total 8165, disk_waiting_seconds 0, reaches 2: 1, follower_up 2: 0, follower_in_sync 2: 0, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 10, a sync takes 0.002. broker 2, 0.03 seconds ago: leads 0, leader 1, term 20, votes 1, changes_total 7141, disk_waiting_seconds 0, reaches 1: 1, reaches 3: 1, a sync takes 0.000. broker 3, 0.03 seconds ago: leads 0, leader 1, term 20, votes 1, changes_total 8160, disk_waiting_seconds 0, reaches 1: 1, reaches 2: 1, a sync takes 0.002.
- after 15.3 seconds the report says: **it shows:** another broker has a disk that hangs for 1.0 seconds now, and there is no sign of it: a disk hangs (1). The pages say: broker 1, 0.04 seconds ago: leads 0, leader 2, term 7, votes 1, changes_total 3100, disk_waiting_seconds 0, reaches 2: 1, reaches 3: 1, a sync takes 0.000. broker 2, 0.03 seconds ago: leads 1, leader 2, term 7, votes 1, changes_total 4129, disk_waiting_seconds 0, reaches 1: 1, follower_up 1: 0, follower_in_sync 1: 0, follower_behind_changes 1: 1035, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 10, a sync takes 0.002. broker 3, 0.03 seconds ago: leads 0, leader 2, term 7, votes 1, changes_total 4137, disk_waiting_seconds 0, reaches 1: 1, reaches 2: 1, a sync takes 0.002.
- after 22.8 seconds the report says: **it shows:** another broker has a disk that hangs for 1.0 seconds now, and there is no sign of it: a disk hangs (3). The pages say: broker 1, 0.02 seconds ago: leads 0, leader 2, term 16, votes 1, changes_total 7117, disk_waiting_seconds 0, reaches 2: 1, reaches 3: 1, a sync takes 0.002. broker 2, 0.04 seconds ago: leads 1, leader 2, term 16, votes 1, changes_total 7096, disk_waiting_seconds 0, reaches 1: 1, follower_up 1: 1, follower_in_sync 1: 1, follower_behind_changes 1: 6, reaches 3: 1, follower_up 3: 0, follower_in_sync 3: 0, follower_behind_changes 3: 1069, a sync takes 0.002. broker 3, 0.02 seconds ago: leads 0, leader 2, term 16, votes 1, changes_total 6030, disk_waiting_seconds 0, reaches 1: 1, reaches 2: 1, a sync takes 0.000.

### 61. The page does not say that the disk hangs if only a copy waits for it

The broker still answers the others, but it never catches up. And nobody can see why. It can break: **it shows**.

```diff
journal.go:
- range []time.Time{j.busySince, j.copySince} {
+ range []time.Time{j.busySince} {
```


### 62. The page does not say that the disk is slow

The clock is only started when the disk has answered. It can break: **it shows**.

```diff
journal_files.go:
- f.syncTimes.note(time.Since(began))
+ began = time.Now(); f.syncTimes.note(time.Since(began))
```

- after 100.9 seconds the report says: **it shows:** all disks are slow for 1.0 seconds now, and there is no sign of it: a disk is slow (2). The pages say: broker 1, 0.00 seconds ago: leads 0, leader -1, term 53, votes 1, changes_total 24066, disk_waiting_seconds 0, reaches 2: 0, reaches 3: 1, a sync takes 0.000. broker 2, 0.03 seconds ago: leads 0, leader 1, term 53, votes 1, changes_total 24783, disk_waiting_seconds 0, reaches 1: 0, reaches 3: 1, a sync takes 0.000. broker 3, 0.05 seconds ago: leads 0, leader 1, term 53, votes 1, changes_total 24277, disk_waiting_seconds 0, reaches 1: 0, reaches 2: 1, a sync takes 0.000.
- after 61.1 seconds the report says: **it shows:** all disks are slow for 1.0 seconds now, and there is no sign of it: a disk is slow (1). The pages say: broker 1, 0.00 seconds ago: leads 0, leader -1, term 36, votes 1, changes_total 11875, disk_waiting_seconds 0.004612683, reaches 2: 1, reaches 3: 1, a sync takes 0.000. broker 2, 0.00 seconds ago: leads 0, leader 1, term 35, votes 1, changes_total 11875, disk_waiting_seconds 0, reaches 1: 1, reaches 3: 1, a sync takes 0.000. broker 3, 0.01 seconds ago: leads 0, leader -1, term 34, votes 1, changes_total 10232, disk_waiting_seconds 0, reaches 1: 1, reaches 2: 1, a sync takes 0.000.
- after 58.8 seconds the report says: **it shows:** all disks are slow for 1.0 seconds now, and there is no sign of it: a disk is slow (2). The pages say: broker 1, 0.03 seconds ago: nothing. broker 2, 0.06 seconds ago: leads 1, leader 2, term 37, votes 1, changes_total 12213, disk_waiting_seconds 0.065479329, reaches 1: 0, follower_up 1: 0, follower_in_sync 1: 0, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 2, a sync takes 0.000. broker 3, 0.05 seconds ago: leads 0, leader 2, term 37, votes 1, changes_total 12213, disk_waiting_seconds 0, reaches 1: 0, reaches 2: 1, a sync takes 0.000.

### 63. The page does not say that a broker may not vote

All looks well. So somebody stops another broker, and then nobody can store anything any more. It can break: **it shows**.

```diff
journal.go:
- !j.newcomer,
+ true,
```

- after 0.9 seconds the report says: **it shows:** a broker loses its disk, and the leader is killed for 0.1 seconds now, and there is no sign of it: a broker has a new disk (1). The pages say: broker 1, 0.02 seconds ago: leads 0, leader -1, term 0, votes 1, changes_total 0, disk_waiting_seconds 0, reaches 2: 1, reaches 3: 0, a sync takes 0.000. broker 2, 0.02 seconds ago: leads 0, leader -1, term 1, votes 1, changes_total 211, disk_waiting_seconds 0, reaches 1: 1, reaches 3: 0, a sync takes 0.000. broker 3, 0.03 seconds ago: nothing.
- after 2.3 seconds the report says: **it shows:** the leader loses its disk for 0.0 seconds now, and there is no sign of it: a broker has a new disk (3). The pages say: broker 1, 0.01 seconds ago: leads 0, leader -1, term 2, votes 1, changes_total 1296, disk_waiting_seconds 0, reaches 2: 1, reaches 3: 1, a sync takes 0.002. broker 2, 0.00 seconds ago: leads 0, leader -1, term 2, votes 1, changes_total 1296, disk_waiting_seconds 0.470925363, reaches 1: 1, reaches 3: 0, a sync takes 0.003. broker 3, 0.03 seconds ago: leads 0, leader -1, term 0, votes 1, changes_total 0, disk_waiting_seconds 0, reaches 1: 0, reaches 2: 0, a sync takes 0.000.
- after 0.8 seconds the report says: **it shows:** another broker loses its disk for 0.1 seconds now, and there is no sign of it: a broker has a new disk (2). The pages say: broker 1, 0.02 seconds ago: nothing. broker 2, 0.01 seconds ago: leads 0, leader -1, term 0, votes 1, changes_total 0, disk_waiting_seconds 0, reaches 1: 0, reaches 3: 1, a sync takes 0.000. broker 3, 0.02 seconds ago: leads 0, leader 1, term 1, votes 1, changes_total 412, disk_waiting_seconds 0, reaches 1: 1, reaches 2: 1, a sync takes 0.002.

### 64. The page is wrong until the journal has done something

A broker that was just started with a new disk says that it may vote. If the disk hangs, it says so for a while. It can break: **it shows**.

```diff
journal.go:
- j.setLeader(nobody, j.raft.term)
- 	j.noteProgress()
+ j.setLeader(nobody, j.raft.term)
```

- after 13.0 seconds the report says: **it shows:** a broker loses its disk, and the leader is killed for 0.1 seconds now, and there is no sign of it: a broker has a new disk (1). The pages say: broker 1, 0.00 seconds ago: leads 0, leader -1, term 7, votes 1, changes_total 0, disk_waiting_seconds 0, reaches 2: 0, reaches 3: 0, a sync takes 0.000. broker 2, 0.00 seconds ago: leads 0, leader -1, term 7, votes 1, changes_total 0, disk_waiting_seconds 0, reaches 1: 0, reaches 3: 0, a sync takes 0.000. broker 3, 0.00 seconds ago: leads 0, leader -1, term 7, votes 1, changes_total 0, disk_waiting_seconds 0, reaches 1: 0, reaches 2: 0, a sync takes 0.000.
- after 14.8 seconds the report says: **it shows:** a broker loses its disk, and the leader is killed for 0.1 seconds now, and there is no sign of it: a broker has a new disk (3). The pages say: broker 1, 0.04 seconds ago: leads 1, leader 1, term 9, votes 1, changes_total 3703, disk_waiting_seconds 0.11608827, reaches 2: 1, follower_up 2: 0, follower_in_sync 2: 0, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 11, a sync takes 0.002. broker 2, 0.10 seconds ago: leads 1, leader 2, term 8, votes 1, changes_total 2454, disk_waiting_seconds 0.062944443, reaches 1: 1, follower_up 1: 1, follower_in_sync 1: 1, follower_behind_changes 1: 12, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 12, a sync takes 0.000. broker 3, 0.01 seconds ago: leads 0, leader 1, term 9, votes 1, changes_total 0, disk_waiting_seconds 0.009799057, reaches 1: 0, reaches 2: 0, a sync takes 0.000.
- after 5.1 seconds the report says: **it shows:** a broker loses its disk, and the leader is killed for 0.1 seconds now, and there is no sign of it: a broker has a new disk (2). The pages say: broker 1, 0.02 seconds ago: leads 1, leader 1, term 3, votes 1, changes_total 1593, disk_waiting_seconds 0, reaches 2: 1, follower_up 2: 1, follower_in_sync 2: 1, follower_behind_changes 2: 13, reaches 3: 0, follower_up 3: 0, follower_in_sync 3: 0, a sync takes 0.002. broker 2, 0.05 seconds ago: leads 0, leader -1, term 0, votes 1, changes_total 0, disk_waiting_seconds 0, reaches 1: 0, reaches 3: 0, a sync takes 0.000. broker 3, 0.01 seconds ago: leads 0, leader -1, term 2, votes 1, changes_total 0, disk_waiting_seconds 0, reaches 1: 0, reaches 2: 0, a sync takes 0.000.

### 65. The leader says that a broker is up when it has heard from it once

That can be long ago, and the broker is gone. It can break: **it shows**.

```diff
journal.go:
- isUp:        p.isUp(),
+ isUp:        p.heard,
```

- after 16.4 seconds the report says: **it shows:** two brokers cannot reach each other for 1.0 seconds now, and there is no sign of it: a broker is down, says the leader (1). The pages say: broker 1, 0.01 seconds ago: leads 0, leader -1, term 9, votes 1, changes_total 2738, disk_waiting_seconds 0, reaches 2: 1, reaches 3: 0, a sync takes 0.000. broker 2, 0.02 seconds ago: leads 0, leader 3, term 9, votes 1, changes_total 3908, disk_waiting_seconds 0.003758496, reaches 1: 1, reaches 3: 1, a sync takes 0.002. broker 3, 0.05 seconds ago: leads 1, leader 3, term 9, votes 1, changes_total 3878, disk_waiting_seconds 0.000165252, reaches 1: 0, follower_up 1: 1, follower_in_sync 1: 0, follower_behind_changes 1: 1151, reaches 2: 1, follower_up 2: 1, follower_in_sync 2: 1, follower_behind_changes 2: 12, a sync takes 0.002.
- after 1.5 seconds the report says: **it shows:** another broker is frozen for 1.0 seconds now, and there is no sign of it: a broker is down, says the leader (1). The pages say: broker 1, 0.15 seconds ago: nothing. broker 2, 0.03 seconds ago: leads 1, leader 2, term 1, votes 1, changes_total 1049, disk_waiting_seconds 0, reaches 1: 0, follower_up 1: 1, follower_in_sync 1: 0, follower_behind_changes 1: 928, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 3, a sync takes 0.002. broker 3, 0.02 seconds ago: leads 0, leader 2, term 1, votes 1, changes_total 1054, disk_waiting_seconds 0.002564653, reaches 1: 0, reaches 2: 1, a sync takes 0.002.
- after 22.5 seconds the report says: **it shows:** one broker does not hear another one for 1.0 seconds now, and there is no sign of it: a broker is down, says the leader (3). The pages say: broker 1, 0.01 seconds ago: leads 0, leader 2, term 15, votes 1, changes_total 5990, disk_waiting_seconds 0.001422155, reaches 2: 1, reaches 3: 1, a sync takes 0.002. broker 2, 0.04 seconds ago: leads 1, leader 2, term 15, votes 1, changes_total 5957, disk_waiting_seconds 0.000346189, reaches 1: 1, follower_up 1: 1, follower_in_sync 1: 1, follower_behind_changes 1: 9, reaches 3: 0, follower_up 3: 1, follower_in_sync 3: 0, follower_behind_changes 3: 5966, a sync takes 0.002. broker 3, 0.01 seconds ago: leads 0, leader -1, term 15, votes 0, changes_total 0, disk_waiting_seconds 0, reaches 1: 1, reaches 2: 0, a sync takes 0.000.

### 66. A broker that was too far behind is behind for ever

It has got everything, and the leader's page does not say so. When an alarm rings for nothing, nobody believes it the next time. It can break: **all is well**, **it shows**.

```diff
journal.go:
- lost := j.raft.role == leading && p.lost
+ lost := j.raft.role == leading && (p.lost || j.knownLost[p.id])
```

- after 30.7 seconds the report says: **all is well:** this was wrong for 10.0 seconds: nothing. There have to be these signs of it: []. And there are these: [a broker is up, but does not keep up, says the leader (3)]. The pages say: broker 1, 0.05 seconds ago: leads 1, leader 1, term 11, votes 1, changes_total 14031, disk_waiting_seconds 0, reaches 2: 1, follower_up 2: 1, follower_in_sync 2: 1, follower_behind_changes 2: 2, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 0, follower_behind_changes 3: 6, a sync takes 0.002. broker 2, 0.05 seconds ago: leads 0, leader 1, term 11, votes 1, changes_total 14017, disk_waiting_seconds 0.002189462, reaches 1: 1, reaches 3: 1, a sync takes 0.002. broker 3, 0.05 seconds ago: leads 0, leader 1, term 11, votes 1, changes_total 14027, disk_waiting_seconds 0, reaches 1: 1, reaches 2: 1, a sync takes 0.002.
- after 52.2 seconds the report says: **all is well:** this was wrong for 10.0 seconds: nothing. There have to be these signs of it: []. And there are these: [a broker is up, but does not keep up, says the leader (1)]. The pages say: broker 1, 0.02 seconds ago: leads 0, leader 3, term 26, votes 1, changes_total 15550, disk_waiting_seconds 0, reaches 2: 1, reaches 3: 1, a sync takes 0.002. broker 2, 0.02 seconds ago: leads 0, leader 3, term 26, votes 1, changes_total 15548, disk_waiting_seconds 0.001106699, reaches 1: 1, reaches 3: 1, a sync takes 0.002. broker 3, 0.02 seconds ago: leads 1, leader 3, term 26, votes 1, changes_total 15548, disk_waiting_seconds 0.000132415, reaches 1: 1, follower_up 1: 1, follower_in_sync 1: 0, follower_behind_changes 1: 1, reaches 2: 1, follower_up 2: 1, follower_in_sync 2: 1, follower_behind_changes 2: 6, a sync takes 0.002.
- after 30.9 seconds the report says: **all is well:** this was wrong for 10.0 seconds: nothing. There have to be these signs of it: []. And there are these: [a broker is up, but does not keep up, says the leader (2)]. The pages say: broker 1, 0.05 seconds ago: leads 1, leader 1, term 13, votes 1, changes_total 12858, disk_waiting_seconds 0.000160883, reaches 2: 1, follower_up 2: 1, follower_in_sync 2: 0, follower_behind_changes 2: 7, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 7, a sync takes 0.002. broker 2, 0.01 seconds ago: leads 0, leader 1, term 13, votes 1, changes_total 12887, disk_waiting_seconds 0, reaches 1: 1, reaches 3: 1, a sync takes 0.002. broker 3, 0.05 seconds ago: leads 0, leader 1, term 13, votes 1, changes_total 12853, disk_waiting_seconds 0, reaches 1: 1, reaches 2: 1, a sync takes 0.002.

### 67. A broker says that it reaches another one when it has once done so

Two followers cannot reach each other, and nobody knows until the leader is gone, too. It can break: **it shows**.

```diff
cluster.go:
- time.Since(time.Unix(0, l.answered.Load())) < electionTicks*l.tickTime
+ l.answered.Load() != 0
```

- after 2.1 seconds the report says: **it shows:** the leader loses its disk for 1.0 seconds now, and there is no sign of it: a broker does not reach another one (1 and 3). The pages say: broker 1, 0.05 seconds ago: leads 0, leader 2, term 3, votes 1, changes_total 832, disk_waiting_seconds 0, reaches 2: 1, reaches 3: 1, a sync takes 0.002. broker 2, 0.05 seconds ago: leads 1, leader 2, term 3, votes 1, changes_total 832, disk_waiting_seconds 0, reaches 1: 1, follower_up 1: 1, follower_in_sync 1: 1, follower_behind_changes 1: 0, reaches 3: 1, follower_up 3: 0, follower_in_sync 3: 0, a sync takes 0.002. broker 3, 0.02 seconds ago: nothing.
- after 1.8 seconds the report says: **it shows:** one broker does not hear another one for 1.0 seconds now, and there is no sign of it: a broker does not reach another one (3 and 1). The pages say: broker 1, 0.01 seconds ago: nothing. broker 2, 0.04 seconds ago: leads 1, leader 2, term 2, votes 1, changes_total 1259, disk_waiting_seconds 0.000100747, reaches 1: 1, follower_up 1: 0, follower_in_sync 1: 0, follower_behind_changes 1: 784, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 2, a sync takes 0.002. broker 3, 0.04 seconds ago: leads 0, leader 2, term 2, votes 1, changes_total 1250, disk_waiting_seconds 0.001712587, reaches 1: 1, reaches 2: 1, a sync takes 0.002.
- after 6.1 seconds the report says: **it shows:** the leader is killed for 1.0 seconds now, and there is no sign of it: a broker does not reach another one (2 and 1). The pages say: broker 1, 0.01 seconds ago: nothing. broker 2, 0.01 seconds ago: leads 0, leader -1, term 7, votes 1, changes_total 962, disk_waiting_seconds 0, reaches 1: 1, reaches 3: 1, a sync takes 0.001. broker 3, 0.02 seconds ago: leads 0, leader -1, term 7, votes 1, changes_total 962, disk_waiting_seconds 0, reaches 1: 1, reaches 2: 1, a sync takes 0.000.

### 68. A broker does not ask the others whether they are there

Two followers have nothing to say to each other. So it looks as if they could not reach each other. It can break: **all is well**, **it shows**.

```diff
cluster.go:
- l.deliver(ctx, message{from: l.hello.from, to: l.hello.to, body: areYouThere{}})
```

- after 30.1 seconds the report says: **all is well:** this was wrong for 10.0 seconds: nothing. There have to be these signs of it: []. And there are these: [a broker does not reach another one (2 and 3) a broker does not reach another one (3 and 2)]. The pages say: broker 1, 0.06 seconds ago: leads 1, leader 1, term 11, votes 1, changes_total 13127, disk_waiting_seconds 0.002802973, reaches 2: 1, follower_up 2: 1, follower_in_sync 2: 1, follower_behind_changes 2: 8, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 1, a sync takes 0.002. broker 2, 0.04 seconds ago: leads 0, leader 1, term 11, votes 1, changes_total 13137, disk_waiting_seconds 3.7577e-05, reaches 1: 1, reaches 3: 0, a sync takes 0.002. broker 3, 0.00 seconds ago: leads 0, leader 1, term 11, votes 1, changes_total 13178, disk_waiting_seconds 0.001668309, reaches 1: 1, reaches 2: 0, a sync takes 0.002.
- after 29.6 seconds the report says: **all is well:** this was wrong for 10.0 seconds: nothing. There have to be these signs of it: []. And there are these: [a broker does not reach another one (2 and 3) a broker does not reach another one (3 and 2)]. The pages say: broker 1, 0.03 seconds ago: leads 1, leader 1, term 12, votes 1, changes_total 15809, disk_waiting_seconds 0, reaches 2: 1, follower_up 2: 1, follower_in_sync 2: 1, follower_behind_changes 2: 1, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 8, a sync takes 0.002. broker 2, 0.03 seconds ago: leads 0, leader 1, term 12, votes 1, changes_total 15809, disk_waiting_seconds 0, reaches 1: 1, reaches 3: 0, a sync takes 0.002. broker 3, 0.05 seconds ago: leads 0, leader 1, term 12, votes 1, changes_total 15796, disk_waiting_seconds 0.001906541, reaches 1: 1, reaches 2: 0, a sync takes 0.002.
- after 25.3 seconds the report says: **all is well:** this was wrong for 10.0 seconds: nothing. There have to be these signs of it: []. And there are these: [a broker does not reach another one (1 and 3) a broker does not reach another one (3 and 1)]. The pages say: broker 1, 0.01 seconds ago: leads 0, leader 2, term 5, votes 1, changes_total 10703, disk_waiting_seconds 0.00229695, reaches 2: 1, reaches 3: 0, a sync takes 0.002. broker 2, 0.05 seconds ago: leads 1, leader 2, term 5, votes 1, changes_total 10666, disk_waiting_seconds 0.000212611, reaches 1: 1, follower_up 1: 1, follower_in_sync 1: 1, follower_behind_changes 1: 7, reaches 3: 1, follower_up 3: 1, follower_in_sync 3: 1, follower_behind_changes 3: 12, a sync takes 0.002. broker 3, 0.00 seconds ago: leads 0, leader 2, term 5, votes 1, changes_total 10708, disk_waiting_seconds 0, reaches 1: 0, reaches 2: 1, a sync takes 0.002.

### 69. A broker whose disk hangs believes an old leader

Its page says that this one leads in the new term. That only happens if the old leader has stood still for a while, and wakes up at the wrong moment. It can break: **true numbers**.

```diff
journal.go:
- isLeader && m.term >= j.term {
- 		j.changeLeader(m.from, m.term)
+ isLeader {
+ 		j.changeLeader(m.from, j.term)
```

- after 41.2 seconds the report says: **true numbers:** broker 2 says that broker 1 leads in term 25, and somebody has said that it is broker 2
- after 25.4 seconds the report says: **true numbers:** broker 1 says that broker 2 leads in term 19, and somebody has said that it is broker 3
- after 177.0 seconds the report says: **true numbers:** broker 3 says that broker 2 leads in term 86, and somebody has said that it is broker 3

### 70. Every broker says how the groups are doing

Only the leader knows that. The others say how things were when they led. It can break: **true numbers**.

```diff
metrics.go:
- if state.leads {
+ if true {
```

- after 8.7 seconds the report says: **true numbers:** broker 3 does not lead, and says something about a share group
- after 1.6 seconds the report says: **true numbers:** broker 1 does not lead, and says something about a share group
- after 3.1 seconds the report says: **true numbers:** broker 3 does not lead, and says something about a share group

### 71. A leader counts what others have done before it

It knows how many messages were done, and not how often they were handed out. So its numbers do not fit together. It can break: **true numbers**.

```diff
share_journal.go:
- p.counts = deliveryCounts{givenUp: p.counts.givenUp}
```

- after 2.7 seconds the report says: **true numbers:** broker 1 has handed out 0 messages, it says, and 3 of them have a result or are still out
- after 3.1 seconds the report says: **true numbers:** broker 2 has handed out 2 messages, it says, and 6 of them have a result or are still out
- after 1.4 seconds the report says: **true numbers:** broker 1 has handed out 0 messages, it says, and 1 of them have a result or are still out

### 72. Nobody counts the messages whose time was up

They go out again and again, and nobody can see why. It can break: **true numbers**.

```diff
share_partitions.go:
- p.counts.results[resultTimeUp]++
```

- after 2.5 seconds the report says: **true numbers:** broker 3 has handed out 4 messages, it says, and 3 of them have a result or are still out
- after 10.2 seconds the report says: **true numbers:** broker 3 has handed out 41 messages, it says, and 38 of them have a result or are still out
- after 2.3 seconds the report says: **true numbers:** broker 3 has handed out 168 messages, it says, and 167 of them have a result or are still out

### 73. The lag of a share group counts from the beginning

Everything is done, and it looks as if nobody did anything. It can break: **true numbers**.

```diff
metrics.go:
- n.lag = t.partitions[key.index].end() - p.start
+ n.lag = t.partitions[key.index].end()
```

- after 315.8 seconds the report says: **true numbers:** in the end acklog_share_lag{group="workers",topic="orders",partition="1"} is 12352 on the page of broker 3 (it is there: true), and it has to be 0
- after 317.6 seconds the report says: **true numbers:** in the end acklog_share_lag{group="early-birds",topic="old-orders",partition="0"} is 6 on the page of broker 2 (it is there: true), and it has to be 0
- after 317.1 seconds the report says: **true numbers:** in the end acklog_share_lag{group="workers",topic="orders",partition="1"} is 12956 on the page of broker 1 (it is there: true), and it has to be 0

### 74. The lag of a consumer group counts one message too few

It is 0, and there is still a message that nobody has read. It can break: **true numbers**.

```diff
metrics.go:
- max(0, t.partitions[c.partition].end()-c.offset)
+ max(0, t.partitions[c.partition].end()-c.offset-1)
```

- after 315.7 seconds the report says: **true numbers:** in the end acklog_group_lag{group="readers",topic="orders",partition="0"} is 8870 on the page of broker 3 (it is there: true), and it has to be 8871
- after 318.8 seconds the report says: **true numbers:** in the end acklog_group_lag{group="readers",topic="orders",partition="0"} is 7829 on the page of broker 2 (it is there: true), and it has to be 7830
- after 315.6 seconds the report says: **true numbers:** in the end acklog_group_lag{group="readers",topic="orders",partition="0"} is 9507 on the page of broker 1 (it is there: true), and it has to be 9508
