# What was tested, and what was not

A test has written this. It lets three brokers run while clients work with them, breaks
something all the time, and checks what the broker promises to its clients. This is how to
write it again:

```
go test -run TestBrokersThatAreKilled -v -timeout 0 . -kill-time 1h -report REPORT.md
```

This one is from 26 Dec 2026, version 22b3759. The test went on for 1h, and every 5m it began anew with empty brokers.
Everything ran on one computer with 2 processor cores (linux, go1.24.7).

## The promises

None of the promises was broken.

|  | What the broker promises | How often it was checked |
|---|---|---|
| **stored** | A message that a client was told is stored is there in the end, in the place that the client was told, and behind the older messages of the same producer. | 450,702 |
| **once** | A producer that numbers its messages can send one again when it gets no answer. It is stored once. | 6,602 |
| **same for all** | What a client has read in some place is still there in the end. Nobody has seen anything else there, whichever broker they asked. | 256,739 |
| **topics** | A topic that a client was told is created stays, and keeps its ID. | 41,332 |
| **producer IDs** | No two producers get the same ID. | 96,742 |
| **up to date** | Whoever asks how far a consumer group has got, or where a partition ends, gets an answer that knows about everything that was stored before. | 181,650 |
| **one at a time** | In a share group, a message is locked for one consumer at a time, until that one is done with it, gives it back, takes too long or is gone, or until another broker begins to lead. Every time that it is handed out has a number of its own: the first time, the second time, and so on. | 554,660 |
| **done is done** | When a consumer of a share group was told that its message is done, nobody in that group gets the message again. | 438,622 |
| **nobody forgotten** | A share group hands out every message until a consumer is done with it, or it was out five times. It is never handed out a sixth time. | 450,702 |
| **too late** | When a consumer has lost the lock of a message, it has no say in what becomes of it. | 6,125 |
| **one owner** | In a consumer group, a partition belongs to one member at a time. A member has it until it gives it back, or hears that something has changed, or cannot reach the group for as long as its session timeout. After that it cannot note any more how far the group has got. And whenever the partitions are shared out, that has a higher number than before. | 136,921 |
| **goes on** | When nothing is wrong any more, every client can go on within 5 seconds. | 4,454 |
| **without one** | Two of three brokers are enough. When one of them is killed, stands still, is cut off, or its disk hangs, every client can go on within 5 seconds, while that one is still out of order. | 4,454 |
| **hangs up** | A broker that is cut off, or whose disk hangs, does not keep anybody waiting. Whoever asks it for something gets an answer within 5 seconds, or it hangs up, so that they look for another broker. | 1,608 |
| **same copies** | When nothing is wrong any more, every broker has all messages within 10 seconds, and they are the same everywhere. That goes for one that was away or has lost its disk, too. | 1,644 |

The brokers in this test count the time five times as fast as usual, so elections are faster, too.
This is how long a client had to wait at most:

- **goes on:** 2.1 seconds
- **without one:** 3.3 seconds
- **hangs up:** 0.6 seconds

## What was wrong meanwhile

This is how often every promise was checked while something was wrong. It counts if that was
between the client's question and its answer, or a tenth of a second later. If several things
were wrong at once, a check counts for all of them. The last four promises can only be checked
when nothing is wrong, or only one thing.

| What was wrong | How often | stored | once | same for all | topics | producer IDs | up to date | one at a time | done is done | nobody forgotten | too late | one owner | goes on | without one | hangs up | same copies |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 691 | 32,981 | 2,378 | 19,705 | 3,496 | 7,563 | 14,811 | 30,753 | 21,007 | 29,386 | 371 | 10,250 | - | 731 | - | - |
| another broker is killed | 430 | 23,167 | 1,290 | 15,609 | 3,175 | 7,237 | 11,248 | 22,218 | 15,751 | 21,566 | 484 | 6,892 | - | 238 | - | - |
| two brokers are killed, one after the other | 334 | 16,178 | 1,466 | 13,306 | 2,919 | 6,422 | 8,211 | 18,256 | 12,428 | 17,114 | 110 | 3,810 | - | - | - | - |
| the leader is frozen | 663 | 86,100 | 2,508 | 40,567 | 5,465 | 12,358 | 20,146 | 66,658 | 47,058 | 56,452 | 1,280 | 26,983 | - | 935 | - | - |
| another broker is frozen | 463 | 56,119 | 1,597 | 28,757 | 4,356 | 9,659 | 12,930 | 47,254 | 33,841 | 40,531 | 935 | 16,418 | - | 272 | - | - |
| the leader loses its power | 413 | 12,059 | 1,494 | 7,341 | 1,541 | 3,087 | 5,447 | 11,665 | 7,767 | 13,185 | 69 | 2,643 | - | - | - | - |
| another broker loses its power | 267 | 15,824 | 840 | 10,240 | 2,106 | 4,868 | 7,438 | 14,382 | 10,216 | 14,061 | 219 | 3,671 | - | - | - | - |
| all brokers lose their power | 1,038 | 15,238 | 2,615 | 8,467 | 2,136 | 4,072 | 6,349 | 12,999 | 9,141 | 18,027 | 143 | 3,326 | - | - | - | - |
| the leader loses its disk | 197 | 8,999 | 894 | 6,353 | 1,073 | 2,375 | 4,167 | 10,162 | 6,924 | 10,456 | 29 | 1,984 | - | - | - | - |
| another broker loses its disk | 118 | 9,324 | 380 | 6,610 | 1,091 | 2,533 | 4,028 | 9,347 | 6,877 | 8,869 | 199 | 2,354 | - | - | - | - |
| the leader has a disk that hangs | 648 | 42,920 | 2,336 | 27,557 | 5,016 | 11,287 | 16,068 | 40,651 | 28,600 | 36,907 | 462 | 12,913 | - | 816 | 576 | - |
| another broker has a disk that hangs | 175 | 14,623 | 631 | 7,606 | 1,325 | 3,053 | 5,596 | 11,670 | 8,624 | 11,239 | 243 | 4,472 | - | 238 | 168 | - |
| the disks of all brokers hang | 239 | 4,957 | 867 | 3,923 | 1,148 | 2,198 | 1,674 | 4,130 | 2,961 | 6,409 | 86 | 1,084 | - | - | - | - |
| all disks are slow | 1,058 | 22,872 | 2,757 | 24,520 | 6,696 | 14,513 | 9,684 | 24,397 | 16,202 | 27,108 | 909 | 6,920 | - | - | - | - |
| the leader is cut off | 465 | 38,768 | 1,758 | 21,934 | 3,131 | 7,166 | 15,134 | 33,800 | 24,246 | 30,635 | 497 | 12,674 | - | 986 | 696 | - |
| another broker is cut off | 131 | 20,595 | 437 | 9,409 | 1,090 | 2,711 | 7,912 | 15,412 | 11,311 | 13,523 | 460 | 6,135 | - | 238 | 168 | - |
| two brokers cannot reach each other | 491 | 35,181 | 1,650 | 18,235 | 2,826 | 6,290 | 13,598 | 31,087 | 22,046 | 28,941 | 553 | 8,907 | - | - | - | - |
| one broker does not hear another one | 486 | 33,048 | 1,640 | 17,848 | 2,792 | 5,807 | 12,973 | 30,630 | 22,025 | 28,301 | 395 | 7,546 | - | - | - | - |
| many connections are broken | 474 | 24,237 | 1,617 | 13,295 | 2,211 | 4,570 | 9,189 | 21,382 | 15,278 | 21,860 | 399 | 5,915 | - | - | - | - |
| nothing |  | 94,557 | 13 | 48,674 | 8,590 | 20,646 | 48,518 | 232,939 | 210,449 | 207,891 | 1,106 | 28,611 | 4,454 | - | - | 1,644 |

## What came together

Two bad things at once are worse than one after the other. This is how often something was
done to a broker (on the left) in what weather (at the top).

| What was wrong | How often | the leader has a disk that hangs | another broker has a disk that hangs | the disks of all brokers hang | all disks are slow | the leader is cut off | another broker is cut off | two brokers cannot reach each other | one broker does not hear another one | many connections are broken |
|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 691 | 124 | 23 | 37 | 198 | 83 | 24 | 94 | 94 | 97 |
| another broker is killed | 430 | 66 | 15 | 33 | 124 | 40 | 12 | 58 | 59 | 55 |
| two brokers are killed, one after the other | 334 | 90 | 25 | 36 | 151 | 69 | 12 | 68 | 72 | 59 |
| the leader is frozen | 663 | 177 | 44 | 75 | 287 | 118 | 45 | 144 | 160 | 130 |
| another broker is frozen | 463 | 117 | 41 | 53 | 208 | 82 | 20 | 97 | 93 | 108 |
| the leader loses its power | 413 | 64 | 20 | 36 | 112 | 46 | 12 | 71 | 42 | 63 |
| another broker loses its power | 267 | 45 | 13 | 23 | 81 | 28 | 5 | 46 | 34 | 33 |
| all brokers lose their power | 1,038 | 127 | 48 | 42 | 198 | 87 | 22 | 127 | 97 | 103 |
| the leader loses its disk | 197 | 31 | 13 | 19 | 56 | 18 | 5 | 22 | 26 | 30 |
| another broker loses its disk | 118 | 15 | 5 | 8 | 35 | 10 | 5 | 15 | 16 | 15 |

## What came up

| What has to happen now and then, or the test does not mean much | How often |
|---|---|
| another broker began to lead | 2,613 |
| a client got no answer | 32,665 |
| a client was told that this broker does not lead | 189,231 |
| a message was sent more than once | 6,602 |
| a file lost its end in a power cut, because the disk had not confirmed it | 5,176 |
| a broker noticed that its disk hangs | 596 |
| a broker got a copy of everything | 988 |
| a broker did not get its copy to the end, and had to try again | 495 |
| a message was handed out for the fifth time | 7,949 |
| a message was given up on after five times | 7,578 |
| a consumer was too late, and nobody listened to it any more | 6,125 |
| a consumer was gone, with messages in its hands | 2,155 |
| the partitions of a consumer group were shared out, and a member has got its own ones | 4,147 |
| another broker began to lead, and a member of a consumer group kept its partitions | 1,729 |
| a member left its group, or was gone without a word | 352 |
| a member was too late, and had lost its partitions | 1,082 |

## What was not tested

Everything in the tables above came up at least once.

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
