# What was tested, and what was not

A test has written this. It lets three brokers run while clients work with them, breaks
something all the time, and checks what the broker promises to its clients. This is how to
write it again:

```
go test -run TestBrokersThatAreKilled -v -timeout 0 . -kill-time 1h -report REPORT.md
```

This one is from 26 Dec 2026, version a5b8106. The test went on for 1h, and every 5m it began anew with empty brokers.
Everything ran on one computer with 2 processor cores (linux, go1.24.7).

## The promises

None of the promises was broken.

|  | What the broker promises | How often it was checked |
|---|---|---|
| **stored** | A message that a client was told is stored is there in the end, in the place that the client was told, and behind the older messages of the same producer. | 424,063 |
| **once** | A producer that numbers its messages can send one again when it gets no answer. It is stored once. | 7,695 |
| **same for all** | What a client has read in some place is still there in the end. Nobody has seen anything else there, whichever broker they asked. | 94,999 |
| **topics** | A topic that a client was told is created stays, and keeps its ID. | 41,390 |
| **producer IDs** | No two producers get the same ID. | 96,146 |
| **up to date** | Whoever asks how far a consumer group has got, or where a partition ends, gets an answer that knows about everything that was stored before. | 170,775 |
| **goes on** | When nothing is wrong any more, every client can go on within 5 seconds. | 2,781 |
| **without one** | Two of three brokers are enough. When one of them is killed, stands still, is cut off, or its disk hangs, every client can go on within 5 seconds, while that one is still out of order. | 2,781 |
| **hangs up** | A broker that is cut off, or whose disk hangs, does not keep anybody waiting. Whoever asks it for something gets an answer within 5 seconds, or it hangs up, so that they look for another broker. | 1,480 |
| **same copies** | When nothing is wrong any more, every broker has all messages within 10 seconds, and they are the same everywhere. That goes for one that was away or has lost its disk, too. | 1,926 |
| **one at a time** | In a share group, a message is locked for one consumer at a time. | **never** |
| **done is done** | When a consumer of a share group was told that its message is done, nobody in that group gets the message again. | **never** |
| **nobody forgotten** | A share group hands out every message until a consumer is done with it, or it was out five times. | **never** |
| **too late** | When a consumer has lost the lock of a message, it has no say in what becomes of it. | **never** |
| **one owner** | In a consumer group, a partition belongs to one member at a time. | **never** |

The brokers in this test count the time five times as fast as usual, so elections are faster, too.
This is how long a client had to wait at most:

- **goes on:** 1.6 seconds
- **without one:** 2.3 seconds
- **hangs up:** 0.6 seconds

## What was wrong meanwhile

This is how often every promise was checked while something was wrong. It counts if that was
between the client's question and its answer, or a tenth of a second later. If several things
were wrong at once, a check counts for all of them. The last four promises can only be checked
when nothing is wrong, or only one thing.

| What was wrong | How often | stored | once | same for all | topics | producer IDs | up to date | goes on | without one | hangs up | same copies |
|---|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 805 | 34,619 | 2,850 | 7,155 | 3,704 | 7,813 | 14,898 | - | 630 | - | - |
| another broker is killed | 552 | 34,221 | 1,664 | 9,449 | 4,330 | 9,727 | 15,315 | - | 171 | - | - |
| two brokers are killed, one after the other | 442 | 24,498 | 1,845 | 7,655 | 3,581 | 7,824 | 11,033 | - | - | - | - |
| the leader is frozen | 862 | 71,095 | 2,837 | 11,612 | 4,657 | 10,960 | 16,263 | - | 486 | - | - |
| another broker is frozen | 494 | 53,495 | 1,535 | 9,384 | 3,666 | 7,882 | 12,682 | - | 162 | - | - |
| the leader loses its power | 517 | 19,406 | 1,953 | 4,303 | 2,252 | 4,597 | 8,348 | - | - | - | - |
| another broker loses its power | 325 | 17,430 | 1,005 | 5,545 | 2,418 | 5,625 | 8,012 | - | - | - | - |
| all brokers lose their power | 1,307 | 21,394 | 3,252 | 4,413 | 2,838 | 5,379 | 8,418 | - | - | - | - |
| the leader loses its disk | 251 | 13,858 | 1,119 | 2,989 | 1,451 | 3,144 | 5,729 | - | - | - | - |
| another broker loses its disk | 138 | 9,174 | 489 | 2,922 | 1,227 | 2,668 | 3,922 | - | - | - | - |
| the leader has a disk that hangs | 657 | 33,001 | 2,468 | 10,548 | 4,620 | 10,453 | 11,223 | - | 468 | 520 | - |
| another broker has a disk that hangs | 182 | 12,398 | 677 | 2,353 | 1,144 | 2,505 | 4,826 | - | 207 | 230 | - |
| the disks of all brokers hang | 265 | 5,504 | 1,001 | 2,519 | 1,142 | 2,434 | 1,691 | - | - | - | - |
| all disks are slow | 1,123 | 24,689 | 3,103 | 16,523 | 7,316 | 15,891 | 10,024 | - | - | - | - |
| the leader is cut off | 457 | 25,321 | 1,924 | 6,441 | 2,566 | 5,510 | 10,161 | - | 513 | 570 | - |
| another broker is cut off | 131 | 19,867 | 518 | 2,786 | 1,058 | 2,284 | 7,638 | - | 144 | 160 | - |
| two brokers cannot reach each other | 552 | 44,546 | 1,948 | 7,929 | 3,535 | 7,549 | 17,075 | - | - | - | - |
| one broker does not hear another one | 531 | 39,533 | 1,897 | 7,083 | 3,207 | 7,080 | 15,749 | - | - | - | - |
| many connections are broken | 520 | 24,882 | 1,787 | 5,247 | 2,503 | 4,850 | 10,106 | - | - | - | - |
| nothing |  | 74,988 | 18 | 12,631 | 7,609 | 18,527 | 39,521 | 2,781 | - | - | 1,926 |

## What came together

Two bad things at once are worse than one after the other. This is how often something was
done to a broker (on the left) in what weather (at the top).

| What was wrong | How often | the leader has a disk that hangs | another broker has a disk that hangs | the disks of all brokers hang | all disks are slow | the leader is cut off | another broker is cut off | two brokers cannot reach each other | one broker does not hear another one | many connections are broken |
|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 805 | 125 | 30 | 47 | 246 | 80 | 35 | 111 | 100 | 93 |
| another broker is killed | 552 | 90 | 24 | 46 | 168 | 56 | 9 | 73 | 64 | 64 |
| two brokers are killed, one after the other | 442 | 115 | 38 | 58 | 199 | 82 | 16 | 98 | 100 | 92 |
| the leader is frozen | 862 | 167 | 42 | 84 | 309 | 122 | 44 | 149 | 139 | 157 |
| another broker is frozen | 494 | 95 | 32 | 47 | 174 | 66 | 18 | 78 | 93 | 95 |
| the leader loses its power | 517 | 84 | 17 | 41 | 138 | 49 | 17 | 80 | 74 | 67 |
| another broker loses its power | 325 | 43 | 15 | 17 | 87 | 37 | 4 | 45 | 38 | 45 |
| all brokers lose their power | 1,307 | 127 | 39 | 52 | 267 | 101 | 28 | 144 | 117 | 127 |
| the leader loses its disk | 251 | 34 | 10 | 19 | 74 | 33 | 9 | 29 | 35 | 36 |
| another broker loses its disk | 138 | 22 | 6 | 7 | 47 | 18 | 6 | 17 | 19 | 17 |

## What came up

| What has to happen now and then, or the test does not mean much | How often |
|---|---|
| another broker began to lead | 3,029 |
| a client got no answer | 36,961 |
| a client was told that this broker does not lead | 225,418 |
| a message was sent more than once | 7,695 |
| a file lost its end in a power cut, because the disk had not confirmed it | 7,055 |
| a broker noticed that its disk hangs | 587 |
| a broker got a copy of everything | 945 |
| a broker did not get its copy to the end, and had to try again | 610 |

## What was not tested

These promises are not part of this test yet:

- **one at a time:** nobody has checked this while brokers break down at random. It is tested with one broker.
- **done is done:** nobody has checked this while brokers break down at random. It is tested with one broker that is killed, and with librdkafka and a few dozen breakdowns.
- **nobody forgotten:** nobody has checked this while brokers break down at random. It is tested with one broker that is killed, and with librdkafka and a few dozen breakdowns.
- **too late:** nobody has checked this while brokers break down at random. It is tested with one broker.
- **one owner:** nobody has checked this while brokers break down at random. It is tested with one broker, and with three real clients.

Everything else in the tables above came up at least once.

And this is what the test cannot say anything about:

- **Three computers.** All brokers ran on one. They had the same clock, and the network between them was as good as the test let it be.
- **A real power cut.** The test takes away what the pretended disk had not confirmed. A real disk may have surprises of its own.
- **A disk that lies.** Here a disk hangs, is slow, or is gone. It never forgets what it has confirmed, and it never changes anything by itself.
- **Real clients.** These are clients of the test, and each of them waits for one answer before it sends the next message. `compat/failover_*` breaks brokers while three real clients work with them, but only a few dozen times.
- **Big messages, and a lot of them.** The messages have about 25 bytes, and in the end all of them fit into the memory many times.
- **Two versions at the same time**, as when brokers get a new version one by one.
- **Other numbers of brokers** than three.
- **Accidents that need many steps in the right order.** Some mistakes in a broker only do harm if one thing after another goes wrong, each at just the wrong moment. This test only sees what chance brings. The rules by which the brokers agree have tests of their own, and those go through every order (`raft_every_test.go`).
- **Somebody who means harm.** There are no passwords.
