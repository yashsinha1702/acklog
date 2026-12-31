# What was tested, and what was not

A test has written this. It lets three brokers run while clients work with them, breaks
something all the time, and checks what the broker promises. This is how to write it again:

```
go test -run TestBrokersThatAreKilled -v -timeout 0 . -kill-time 1h -report REPORT.md
```

This one is from 31 Dec 2026, version ac4b59f. The test went on for 1h, and every 5m it began anew with empty brokers.
Everything ran on one computer with 2 processor cores (linux, go1.24.7).

## The promises

None of the promises was broken.

|  | What the broker promises | How often it was checked |
|---|---|---|
| **stored** | A message that a client was told is stored is there in the end, in the place that the client was told, and behind the older messages of the same producer. | 361,465 |
| **once** | A producer that numbers its messages can send one again when it gets no answer. It is stored once, and the broker does not lose count. | 4,807 |
| **same for all** | What a client has read in some place is still there in the end. Nobody has seen anything else there, whichever broker they asked. | 207,929 |
| **topics** | A topic that a client was told is created stays, and keeps its ID. | 35,336 |
| **producer IDs** | No two producers get the same ID. | 80,046 |
| **up to date** | Whoever asks how far a consumer group has got, or where a partition ends, gets an answer that knows about everything that was stored before. | 155,847 |
| **one at a time** | In a share group, a message is locked for one consumer at a time, until that one is done with it, gives it back, takes too long or is gone, or until another broker begins to lead. Every time that it is handed out has a number of its own: the first time, the second time, and so on. | 450,892 |
| **done is done** | When a consumer of a share group was told that its message is done, nobody in that group gets the message again. | 351,131 |
| **nobody forgotten** | A share group hands out every message until a consumer is done with it, or it was out five times. It is never handed out a sixth time. | 361,465 |
| **too late** | When a consumer has lost the lock of a message, it has no say in what becomes of it. | 6,418 |
| **one owner** | In a consumer group, a partition belongs to one member at a time. A member has it until it gives it back, or hears that something has changed, or cannot reach the group for as long as its session timeout. After that it cannot note any more how far the group has got. And whenever the partitions are shared out, that has a higher number than before. | 116,827 |
| **stays up** | A broker does not stop by itself. After a crash or a power cut it starts again, with what its disk has. | 5,252 |
| **goes on** | When nothing is wrong any more, every client can go on within 5 seconds. | 4,086 |
| **without one** | Two of three brokers are enough. When one of them is killed, stands still, is cut off, or its disk hangs, every client can go on within 5 seconds, while that one is still out of order. The same goes for two brokers that cannot reach each other. | 4,086 |
| **hangs up** | A broker that cannot reach another one, or whose disk hangs, does not keep anybody waiting. Whoever asks it for something gets an answer within 5 seconds, or it hangs up, so that they look for another broker. | 1,716 |
| **same copies** | When nothing is wrong any more, every broker has all messages within 10 seconds, and they are the same everywhere. That goes for one that was away or has lost its disk, too. And it votes again then. | 1,673 |
| **the page** | A broker shows a page with numbers that say how it is doing. As long as its program runs, the page comes within a second, whatever is wrong with the broker. | 144,123 |
| **it shows** | What is wrong with a broker for longer than a second can be seen on the pages. If only one thing is wrong, nothing else looks wrong there. | 4,383 |
| **all is well** | When nothing is wrong any more, nothing looks wrong on the pages after 10 seconds. | 227 |
| **true numbers** | The numbers on the pages fit together, and in the end they are what the clients know. | 139,310 |

The brokers in this test count the time five times as fast as usual, so elections are faster, too.
This is how long a client had to wait at most:

- **goes on:** 1.8 seconds
- **without one:** 2.6 seconds
- **hangs up:** 0.6 seconds

## What was wrong meanwhile

This is how often every promise was checked while something was wrong. It counts if that was
between the client's question and its answer, or a tenth of a second later. If several things
were wrong at once, a check counts for all of them. Some promises can only be checked when
nothing is wrong, or only one thing. For the rest of the time they have a "-".

| What was wrong | How often | stored | once | same for all | topics | producer IDs | up to date | one at a time | done is done | nobody forgotten | too late | one owner | stays up | goes on | without one | hangs up | same copies | the page | it shows | all is well | true numbers |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 451 | 25,796 | 1,556 | 15,090 | 2,844 | 5,999 | 11,780 | 26,409 | 18,624 | 24,511 | 408 | 8,314 | 1,702 | - | 558 | - | - | 12,032 | 466 | - | 12,663 |
| another broker is killed | 319 | 22,053 | 1,018 | 15,555 | 3,142 | 7,319 | 11,138 | 23,623 | 17,253 | 21,453 | 421 | 6,362 | 1,264 | - | 126 | - | - | 8,128 | 289 | - | 8,514 |
| two brokers are killed, one after the other | 283 | 23,642 | 1,268 | 15,168 | 3,426 | 7,663 | 11,813 | 23,404 | 16,308 | 20,734 | 309 | 6,324 | 1,518 | - | - | - | - | 15,870 | 718 | - | 15,965 |
| the leader is frozen | 531 | 49,141 | 1,813 | 24,450 | 3,295 | 7,479 | 12,889 | 44,203 | 31,264 | 38,425 | 812 | 16,750 | 1,403 | - | 684 | - | - | 25,511 | 1,198 | - | 26,221 |
| another broker is frozen | 316 | 43,544 | 1,044 | 21,789 | 3,323 | 6,723 | 10,529 | 37,874 | 27,368 | 32,287 | 928 | 12,485 | 960 | - | 144 | - | - | 13,433 | 650 | - | 13,798 |
| the leader loses its power | 299 | 12,229 | 1,136 | 7,502 | 1,569 | 3,325 | 5,556 | 11,299 | 7,755 | 12,034 | 102 | 2,975 | 1,185 | - | - | - | - | 8,095 | 286 | - | 8,505 |
| another broker loses its power | 198 | 13,773 | 686 | 10,007 | 2,147 | 4,901 | 7,191 | 15,730 | 11,575 | 14,524 | 281 | 3,220 | 833 | - | - | - | - | 4,953 | 149 | - | 5,226 |
| all brokers lose their power | 767 | 8,904 | 1,886 | 5,009 | 1,394 | 2,518 | 3,719 | 8,205 | 5,758 | 12,312 | 142 | 1,819 | 3,758 | - | - | - | - | 4,166 | 227 | - | 3,885 |
| the leader loses its disk | 147 | 9,706 | 668 | 7,016 | 1,305 | 2,686 | 4,657 | 11,869 | 8,236 | 10,993 | 119 | 2,776 | 616 | - | - | - | - | 3,495 | 212 | - | 3,702 |
| another broker loses its disk | 65 | 5,999 | 213 | 3,842 | 763 | 1,736 | 2,934 | 6,222 | 4,572 | 5,688 | 82 | 1,781 | 284 | - | - | - | - | 1,678 | 106 | - | 1,772 |
| a broker loses its disk, and the leader is killed | 84 | 2,112 | 375 | 1,362 | 334 | 727 | 842 | 1,800 | 1,266 | 2,618 | 31 | 531 | 452 | - | - | - | - | 3,069 | 139 | - | 3,100 |
| the leader has a disk that hangs | 494 | 34,556 | 1,700 | 22,417 | 4,106 | 9,281 | 14,101 | 35,414 | 25,288 | 31,970 | 517 | 11,220 | 1,486 | - | 810 | 540 | - | 15,031 | 802 | - | 15,584 |
| another broker has a disk that hangs | 204 | 19,226 | 690 | 9,687 | 1,695 | 3,781 | 7,524 | 17,777 | 13,017 | 16,000 | 374 | 5,260 | 780 | - | 144 | 96 | - | 6,231 | 336 | - | 6,438 |
| the disks of all brokers hang | 193 | 2,634 | 652 | 1,871 | 635 | 1,287 | 926 | 1,868 | 1,354 | 3,843 | 110 | 603 | 679 | - | - | - | - | 4,921 | 342 | - | 5,147 |
| all disks are slow | 822 | 14,717 | 2,074 | 18,432 | 5,737 | 12,667 | 7,159 | 18,377 | 12,152 | 20,497 | 655 | 5,147 | 2,301 | - | - | - | - | 23,873 | 1,346 | - | 24,496 |
| the leader is cut off | 349 | 21,132 | 1,295 | 12,197 | 1,981 | 4,118 | 8,681 | 20,046 | 14,226 | 19,069 | 304 | 6,573 | 1,182 | - | 450 | 300 | - | 10,957 | 664 | - | 11,308 |
| another broker is cut off | 98 | 10,577 | 335 | 5,235 | 698 | 1,483 | 4,464 | 8,845 | 6,475 | 8,023 | 246 | 2,919 | 395 | - | 72 | 48 | - | 3,413 | 232 | - | 3,490 |
| two brokers cannot reach each other | 436 | 46,567 | 1,371 | 23,378 | 3,316 | 6,775 | 19,174 | 42,493 | 30,671 | 37,046 | 1,016 | 14,934 | 1,423 | - | 612 | 408 | - | 13,993 | 821 | - | 14,362 |
| one broker does not hear another one | 449 | 51,306 | 1,464 | 25,420 | 3,714 | 7,791 | 20,596 | 45,028 | 32,603 | 38,906 | 1,010 | 15,162 | 1,501 | - | 486 | 324 | - | 14,096 | 866 | - | 14,474 |
| many connections are broken | 396 | 23,130 | 1,264 | 12,703 | 2,186 | 4,500 | 9,412 | 21,673 | 15,612 | 20,816 | 436 | 6,056 | 1,322 | - | - | - | - | 12,769 | 837 | - | 13,058 |
| nothing |  | 64,367 | 12 | 32,686 | 6,535 | 15,288 | 34,403 | 158,202 | 141,263 | 139,845 | 939 | 21,156 | - | 4,086 | - | - | 1,673 | 15,743 | - | 227 | 13,291 |

## What the pages said

Every broker shows on a page how it is doing. Somebody looked at the three pages about 20
times a second, and saw nothing else of the brokers. This is how often an accident went on for
longer than a second, and in how many of these cases something looked wrong because of it. A
broker shows no page as long as its program does not run, for example.

| What went on for longer than a second | How often | a broker shows no page | nobody leads | a broker does not know who leads | a broker is down, says the leader | a broker is up, but does not keep up, says the leader | a broker does not reach another one | a disk hangs | a disk is slow | a broker has a new disk |
|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 98 | 98 | 1 |  | 38 |  | 98 |  |  |  |
| another broker is killed | 58 | 58 |  |  | 11 |  | 58 |  |  |  |
| two brokers are killed, one after the other | 147 | 147 | 27 |  | 39 |  | 146 |  |  |  |
| the leader is frozen | 290 | 290 | 1 |  | 92 |  | 290 |  |  |  |
| another broker is frozen | 143 | 143 |  |  | 60 |  | 143 |  |  |  |
| the leader loses its power | 62 | 62 |  |  | 17 |  | 62 |  |  |  |
| another broker loses its power | 31 | 31 |  |  | 12 |  | 31 |  |  |  |
| all brokers lose their power | 33 | 33 | 33 |  |  |  |  |  |  |  |
| the leader loses its disk | 147 | 21 |  |  | 9 |  | 21 |  |  | 147 |
| another broker loses its disk | 65 | 12 |  |  | 5 |  | 12 |  |  | 65 |
| a broker loses its disk, and the leader is killed | 84 | 18 |  |  |  |  | 18 |  |  | 84 |
| the leader has a disk that hangs | 22 |  | 3 |  | 20 |  |  | 7 |  |  |
| another broker has a disk that hangs | 12 |  | 2 |  | 6 |  |  | 9 |  |  |
| the disks of all brokers hang | 8 |  | 5 |  |  |  |  | 6 |  |  |
| all disks are slow | 78 |  |  |  |  |  |  |  | 78 |  |
| the leader is cut off | 40 |  |  | 3 | 19 |  | 40 |  |  |  |
| another broker is cut off | 17 |  |  | 6 | 7 |  | 17 |  |  |  |
| two brokers cannot reach each other | 48 |  |  | 10 | 14 |  | 48 |  |  |  |
| one broker does not hear another one | 46 |  |  | 11 | 23 |  | 46 |  |  |  |
| many connections are broken | 50 |  |  | 2 | 5 |  | 50 |  |  |  |

This is how somebody could tell, and after how long:

| What looked wrong | What the pages said | Half of the times after | At most after |
|---|---|---|---|
| a broker shows no page | nothing, it does not come | 0.1 seconds | 0.4 seconds |
| nobody leads | `acklog_leads` is 1 nowhere | 0.0 seconds | 0.3 seconds |
| a broker does not know who leads | `acklog_leader` is -1, or it is not the one that leads | 0.3 seconds | 0.4 seconds |
| a broker is down, says the leader | `acklog_follower_up` is 0 | 0.3 seconds | 2.1 seconds |
| a broker does not reach another one | `acklog_reaches` is 0 | 0.2 seconds | 1.8 seconds |
| a disk hangs | `acklog_disk_waiting_seconds` is longer than ten ticks | 0.3 seconds | 0.3 seconds |
| a disk is slow | `acklog_disk_sync_seconds` says that one wait takes 27 ms or longer, on average | 0.6 seconds | 1.7 seconds |
| a broker has a new disk | `acklog_votes` is 0 | 0.1 seconds | 1.0 seconds |

Remember that the brokers count the time five times as fast here. Nothing may look wrong without
a reason, either. When only one thing was wrong, **it shows** has checked that. And when nothing
was, **all is well** has.

## What came together

Two bad things at once are worse than one after the other. This is how often something was
done to a broker (on the left) in what weather (at the top).

| What was wrong | How often | the leader has a disk that hangs | another broker has a disk that hangs | the disks of all brokers hang | all disks are slow | the leader is cut off | another broker is cut off | two brokers cannot reach each other | one broker does not hear another one | many connections are broken |
|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 451 | 70 | 38 | 35 | 143 | 56 | 17 | 74 | 67 | 63 |
| another broker is killed | 319 | 59 | 21 | 21 | 107 | 42 | 11 | 53 | 53 | 33 |
| two brokers are killed, one after the other | 283 | 92 | 31 | 43 | 137 | 58 | 15 | 71 | 77 | 80 |
| the leader is frozen | 531 | 115 | 49 | 53 | 217 | 81 | 31 | 102 | 107 | 113 |
| another broker is frozen | 316 | 40 | 38 | 30 | 131 | 54 | 19 | 68 | 73 | 60 |
| the leader loses its power | 299 | 54 | 24 | 24 | 97 | 36 | 14 | 46 | 43 | 49 |
| another broker loses its power | 198 | 40 | 16 | 17 | 61 | 28 | 7 | 22 | 38 | 33 |
| all brokers lose their power | 767 | 82 | 47 | 34 | 188 | 73 | 26 | 98 | 100 | 87 |
| the leader loses its disk | 147 | 27 | 6 | 15 | 48 | 18 | 3 | 19 | 29 | 21 |
| another broker loses its disk | 65 | 12 | 4 | **never** | 21 | 8 | 2 | 10 | 17 | 9 |
| a broker loses its disk, and the leader is killed | 84 | 16 | 11 | 9 | 29 | 11 | 4 | 14 | 20 | 15 |

## What came up

| What has to happen now and then, or the test does not mean much | How often |
|---|---|
| another broker began to lead | 1,848 |
| a client got no answer | 32,350 |
| a client was told that this broker does not lead | 135,128 |
| a message was sent more than once | 4,807 |
| a file lost its end in a power cut, because the disk had not confirmed it | 3,961 |
| a broker noticed that its disk hangs | 480 |
| a broker got a copy of everything | 751 |
| a broker did not get its copy to the end, and had to try again | 399 |
| a message was handed out for the fifth time | 6,962 |
| a message was given up on after five times | 6,670 |
| a consumer was too late, and nobody listened to it any more | 6,418 |
| a consumer was gone, with messages in its hands | 1,924 |
| a share group was done with everything, and asked again | 756 |
| the partitions of a consumer group were shared out, and a member has got its own ones | 3,799 |
| another broker began to lead, and a member of a consumer group kept its partitions | 1,181 |
| a member left its group, or was gone without a word | 379 |
| a member was too late, and had lost its partitions | 900 |

## What was not tested

This is part of the test, but it did not come up this time:

- These two never came together: another broker loses its disk, and the disks of all brokers hang.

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
