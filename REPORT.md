# What was tested, and what was not

A test has written this. It lets three brokers run while clients work with them, breaks
something all the time, and checks what the broker promises to its clients. This is how to
write it again:

```
go test -run TestBrokersThatAreKilled -v -timeout 0 . -kill-time 1h -report REPORT.md
```

This one is from 26 Dec 2026, version 35c4b32. The test went on for 1h, and every 5m it began anew with empty brokers.
Everything ran on one computer with 2 processor cores (linux, go1.24.7).

## The promises

None of the promises was broken.

|  | What the broker promises | How often it was checked |
|---|---|---|
| **stored** | A message that a client was told is stored is there in the end, in the place that the client was told, and behind the older messages of the same producer. | 473,445 |
| **once** | A producer that numbers its messages can send one again when it gets no answer. It is stored once. | 7,089 |
| **same for all** | What a client has read in some place is still there in the end. Nobody has seen anything else there, whichever broker they asked. | 272,348 |
| **topics** | A topic that a client was told is created stays, and keeps its ID. | 44,881 |
| **producer IDs** | No two producers get the same ID. | 102,549 |
| **up to date** | Whoever asks how far a consumer group has got, or where a partition ends, gets an answer that knows about everything that was stored before. | 190,140 |
| **one at a time** | In a share group, a message is locked for one consumer at a time, until that one is done with it, gives it back, takes too long or is gone, or until another broker begins to lead. Every time that it is handed out has a number of its own: the first time, the second time, and so on. | 584,163 |
| **done is done** | When a consumer of a share group was told that its message is done, nobody in that group gets the message again. | 460,719 |
| **nobody forgotten** | A share group hands out every message until a consumer is done with it, or it was out five times. It is never handed out a sixth time. | 473,445 |
| **too late** | When a consumer has lost the lock of a message, it has no say in what becomes of it. | 5,885 |
| **goes on** | When nothing is wrong any more, every client can go on within 5 seconds. | 3,874 |
| **without one** | Two of three brokers are enough. When one of them is killed, stands still, is cut off, or its disk hangs, every client can go on within 5 seconds, while that one is still out of order. | 3,874 |
| **hangs up** | A broker that is cut off, or whose disk hangs, does not keep anybody waiting. Whoever asks it for something gets an answer within 5 seconds, or it hangs up, so that they look for another broker. | 1,764 |
| **same copies** | When nothing is wrong any more, every broker has all messages within 10 seconds, and they are the same everywhere. That goes for one that was away or has lost its disk, too. | 1,860 |
| **one owner** | In a consumer group, a partition belongs to one member at a time. | **never** |

The brokers in this test count the time five times as fast as usual, so elections are faster, too.
This is how long a client had to wait at most:

- **goes on:** 2.2 seconds
- **without one:** 3.0 seconds
- **hangs up:** 0.6 seconds

## What was wrong meanwhile

This is how often every promise was checked while something was wrong. It counts if that was
between the client's question and its answer, or a tenth of a second later. If several things
were wrong at once, a check counts for all of them. The last four promises can only be checked
when nothing is wrong, or only one thing.

| What was wrong | How often | stored | once | same for all | topics | producer IDs | up to date | one at a time | done is done | nobody forgotten | too late | goes on | without one | hangs up | same copies |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 743 | 36,566 | 2,598 | 20,880 | 3,783 | 7,937 | 15,088 | 33,325 | 22,882 | 31,834 | 269 | - | 611 | - | - |
| another broker is killed | 512 | 33,280 | 1,461 | 21,125 | 4,185 | 9,368 | 15,099 | 31,084 | 22,254 | 29,139 | 485 | - | 286 | - | - |
| two brokers are killed, one after the other | 394 | 19,792 | 1,709 | 15,695 | 3,323 | 7,209 | 9,405 | 22,268 | 15,044 | 20,758 | 174 | - | - | - | - |
| the leader is frozen | 787 | 71,800 | 2,659 | 36,901 | 5,279 | 10,454 | 16,731 | 62,118 | 43,620 | 54,224 | 1,124 | - | 819 | - | - |
| another broker is frozen | 490 | 59,146 | 1,503 | 28,773 | 4,171 | 9,683 | 13,588 | 49,420 | 36,074 | 42,814 | 942 | - | 247 | - | - |
| the leader loses its power | 448 | 12,123 | 1,574 | 8,021 | 1,640 | 3,447 | 5,585 | 12,771 | 8,664 | 14,660 | 88 | - | - | - | - |
| another broker loses its power | 321 | 18,351 | 998 | 12,751 | 2,465 | 5,424 | 8,598 | 17,837 | 12,828 | 17,670 | 272 | - | - | - | - |
| all brokers lose their power | 1,256 | 18,949 | 3,016 | 10,685 | 2,693 | 5,009 | 7,751 | 16,665 | 11,511 | 22,196 | 186 | - | - | - | - |
| the leader loses its disk | 248 | 11,136 | 1,101 | 7,107 | 1,289 | 2,769 | 5,045 | 11,591 | 7,753 | 12,020 | 37 | - | - | - | - |
| another broker loses its disk | 116 | 8,132 | 424 | 5,355 | 1,117 | 2,526 | 3,633 | 6,849 | 4,914 | 6,914 | 96 | - | - | - | - |
| the leader has a disk that hangs | 674 | 45,920 | 2,416 | 30,005 | 5,571 | 12,378 | 16,918 | 41,913 | 29,514 | 38,216 | 592 | - | 715 | 660 | - |
| another broker has a disk that hangs | 200 | 18,825 | 679 | 9,655 | 1,574 | 3,678 | 7,017 | 15,656 | 11,382 | 14,430 | 348 | - | 169 | 156 | - |
| the disks of all brokers hang | 248 | 5,780 | 868 | 4,316 | 1,159 | 2,532 | 2,066 | 4,949 | 3,736 | 6,915 | 119 | - | - | - | - |
| all disks are slow | 1,066 | 23,843 | 2,940 | 25,327 | 7,183 | 15,294 | 10,101 | 25,090 | 16,766 | 28,525 | 717 | - | - | - | - |
| the leader is cut off | 439 | 38,839 | 1,723 | 22,542 | 3,350 | 7,229 | 15,247 | 36,586 | 25,855 | 32,321 | 452 | - | 832 | 768 | - |
| another broker is cut off | 122 | 22,985 | 432 | 11,329 | 1,202 | 2,737 | 8,916 | 19,244 | 14,291 | 16,447 | 481 | - | 195 | 180 | - |
| two brokers cannot reach each other | 472 | 34,748 | 1,682 | 17,568 | 2,901 | 6,176 | 13,868 | 28,835 | 20,317 | 26,986 | 400 | - | - | - | - |
| one broker does not hear another one | 486 | 39,040 | 1,669 | 21,231 | 3,311 | 7,237 | 15,222 | 35,071 | 25,262 | 32,018 | 479 | - | - | - | - |
| many connections are broken | 503 | 25,098 | 1,732 | 14,232 | 2,450 | 4,907 | 9,584 | 23,853 | 17,043 | 23,993 | 368 | - | - | - | - |
| nothing |  | 96,460 | 8 | 47,921 | 8,954 | 21,341 | 48,143 | 233,903 | 212,125 | 209,255 | 840 | 3,874 | - | - | 1,860 |

## What came together

Two bad things at once are worse than one after the other. This is how often something was
done to a broker (on the left) in what weather (at the top).

| What was wrong | How often | the leader has a disk that hangs | another broker has a disk that hangs | the disks of all brokers hang | all disks are slow | the leader is cut off | another broker is cut off | two brokers cannot reach each other | one broker does not hear another one | many connections are broken |
|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 743 | 145 | 41 | 50 | 213 | 72 | 23 | 88 | 90 | 113 |
| another broker is killed | 512 | 86 | 22 | 49 | 137 | 49 | 23 | 72 | 68 | 71 |
| two brokers are killed, one after the other | 394 | 108 | 32 | 43 | 183 | 80 | 22 | 70 | 84 | 82 |
| the leader is frozen | 787 | 184 | 50 | 62 | 262 | 118 | 35 | 131 | 148 | 129 |
| another broker is frozen | 490 | 99 | 38 | 34 | 192 | 59 | 18 | 82 | 98 | 79 |
| the leader loses its power | 448 | 80 | 31 | 25 | 126 | 46 | 10 | 60 | 58 | 71 |
| another broker loses its power | 321 | 53 | 21 | 32 | 86 | 31 | 11 | 42 | 53 | 45 |
| all brokers lose their power | 1,256 | 145 | 45 | 49 | 247 | 87 | 19 | 119 | 126 | 142 |
| the leader loses its disk | 248 | 42 | 12 | 14 | 68 | 23 | 8 | 39 | 35 | 36 |
| another broker loses its disk | 116 | 20 | 7 | 12 | 40 | 9 | 3 | 17 | 11 | 17 |

## What came up

| What has to happen now and then, or the test does not mean much | How often |
|---|---|
| another broker began to lead | 2,806 |
| a client got no answer | 34,731 |
| a client was told that this broker does not lead | 212,202 |
| a message was sent more than once | 7,089 |
| a file lost its end in a power cut, because the disk had not confirmed it | 6,219 |
| a broker noticed that its disk hangs | 596 |
| a broker got a copy of everything | 1,040 |
| a broker did not get its copy to the end, and had to try again | 593 |
| a message was handed out for the fifth time | 8,477 |
| a message was given up on after five times | 8,065 |
| a consumer was too late, and nobody listened to it any more | 5,885 |
| a consumer was gone, with messages in its hands | 2,314 |

## What was not tested

These promises are not part of this test yet:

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
