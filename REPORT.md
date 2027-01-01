# What was tested, and what was not

A test has written this. It lets three brokers run while clients work with them, breaks
something all the time, and checks what the broker promises. This is how to write it again:

```
go test -run TestBrokersThatAreKilled -v -timeout 0 . -kill-time 1h -report REPORT.md
```

This one is from 1 Jan 2027, version bc0a0bc. The test went on for 1h, and every 5m it began anew with empty brokers.
Everything ran on one computer with 2 processor cores (linux, go1.24.7).

## The promises

None of the promises was broken.

|  | What the broker promises | How often it was checked |
|---|---|---|
| **stored** | A message that a client was told is stored is there in the end, in the place that the client was told, and behind the older messages of the same producer. | 491,874 |
| **once** | A producer that numbers its messages can send one again when it gets no answer. It is stored once, and the broker does not lose count. | 4,664 |
| **same for all** | What a client has read in some place is still there in the end. Nobody has seen anything else there, whichever broker they asked. | 267,764 |
| **topics** | A topic that a client was told is created stays, and keeps its ID. | 42,268 |
| **producer IDs** | No two producers get the same ID. | 97,489 |
| **up to date** | Whoever asks how far a consumer group has got, or where a partition ends, gets an answer that knows about everything that was stored before. | 201,765 |
| **one at a time** | In a share group, a message is locked for one consumer at a time, until that one is done with it, gives it back, takes too long or is gone, or until another broker begins to lead. Every time that it is handed out has a number of its own: the first time, the second time, and so on. | 594,268 |
| **done is done** | When a consumer of a share group was told that its message is done, nobody in that group gets the message again. | 480,723 |
| **nobody forgotten** | A share group hands out every message until a consumer is done with it, or it was out five times. It is never handed out a sixth time. | 491,874 |
| **too late** | When a consumer has lost the lock of a message, it has no say in what becomes of it. | 7,872 |
| **one owner** | In a consumer group, a partition belongs to one member at a time. A member has it until it gives it back, or hears that something has changed, or cannot reach the group for as long as its session timeout. After that it cannot note any more how far the group has got. And whenever the partitions are shared out, that has a higher number than before. | 136,357 |
| **stays up** | A broker does not stop by itself. After a crash or a power cut it starts again, with what its disk has. | 5,048 |
| **goes on** | When nothing is wrong any more, every client can go on within 5 seconds. | 4,158 |
| **without one** | Two of three brokers are enough. When one of them is killed, stands still, is cut off, or its disk hangs, every client can go on within 5 seconds, while that one is still out of order. The same goes for two brokers that cannot reach each other. | 4,158 |
| **hangs up** | A broker that cannot reach another one, or whose disk hangs, does not keep anybody waiting. Whoever asks it for something gets an answer within 5 seconds, or it hangs up, so that they look for another broker. | 1,824 |
| **same copies** | When nothing is wrong any more, every broker has all messages within 10 seconds, and they are the same everywhere. That goes for one that was away or has lost its disk, too. And it votes again then. | 1,701 |
| **the page** | A broker shows a page with numbers that say how it is doing. As long as its program runs, the page comes within a second, whatever is wrong with the broker. | 151,522 |
| **it shows** | What is wrong with a broker for longer than a second can be seen on the pages. If only one thing is wrong, nothing else looks wrong there. | 4,540 |
| **all is well** | When nothing is wrong any more, nothing looks wrong on the pages after 10 seconds. | 231 |
| **true numbers** | The numbers on the pages fit together, and in the end they are what the clients know. | 146,943 |

The brokers in this test count the time five times as fast as usual, so elections are faster, too.
This is how long a client had to wait at most:

- **goes on:** 1.9 seconds
- **without one:** 2.7 seconds
- **hangs up:** 0.6 seconds

## What was wrong meanwhile

This is how often every promise was checked while something was wrong. It counts if that was
between the client's question and its answer, or a tenth of a second later. If several things
were wrong at once, a check counts for all of them. Some promises can only be checked when
nothing is wrong, or only one thing. For the rest of the time they have a "-".

| What was wrong | How often | stored | once | same for all | topics | producer IDs | up to date | one at a time | done is done | nobody forgotten | too late | one owner | stays up | goes on | without one | hangs up | same copies | the page | it shows | all is well | true numbers |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 414 | 28,758 | 1,490 | 16,375 | 2,773 | 6,109 | 12,159 | 25,354 | 17,559 | 23,162 | 246 | 7,932 | 1,541 | - | 630 | - | - | 11,777 | 418 | - | 12,344 |
| another broker is killed | 350 | 29,682 | 1,002 | 18,857 | 3,944 | 8,997 | 14,252 | 24,699 | 17,567 | 22,195 | 633 | 7,224 | 1,369 | - | 144 | - | - | 9,165 | 339 | - | 9,611 |
| two brokers are killed, one after the other | 238 | 21,874 | 1,000 | 15,162 | 2,941 | 6,588 | 10,042 | 20,990 | 15,027 | 18,822 | 328 | 3,609 | 1,236 | - | - | - | - | 14,096 | 669 | - | 14,201 |
| the leader is frozen | 436 | 45,934 | 1,582 | 21,371 | 3,070 | 6,065 | 10,675 | 33,896 | 23,939 | 30,051 | 633 | 13,669 | 1,293 | - | 468 | - | - | 21,196 | 1,004 | - | 21,815 |
| another broker is frozen | 329 | 53,008 | 1,045 | 24,846 | 3,300 | 6,800 | 11,399 | 41,903 | 30,447 | 35,199 | 934 | 14,087 | 950 | - | 180 | - | - | 14,884 | 700 | - | 15,300 |
| the leader loses its power | 301 | 10,197 | 1,059 | 6,967 | 1,352 | 2,777 | 4,544 | 10,784 | 7,448 | 11,497 | 68 | 2,415 | 1,219 | - | - | - | - | 7,818 | 245 | - | 8,209 |
| another broker loses its power | 198 | 16,131 | 674 | 10,414 | 2,199 | 5,001 | 7,332 | 13,942 | 10,028 | 12,958 | 300 | 3,535 | 829 | - | - | - | - | 5,389 | 204 | - | 5,624 |
| all brokers lose their power | 735 | 11,045 | 1,822 | 5,814 | 1,535 | 2,930 | 4,475 | 8,280 | 5,845 | 12,295 | 191 | 1,950 | 3,603 | - | - | - | - | 4,066 | 257 | - | 3,804 |
| the leader loses its disk | 119 | 49,504 | 639 | 27,029 | 4,349 | 10,065 | 22,544 | 42,415 | 31,112 | 34,273 | 865 | 11,065 | 535 | - | - | - | - | 8,895 | 390 | - | 9,081 |
| another broker loses its disk | 72 | 25,794 | 297 | 14,920 | 2,470 | 5,866 | 11,949 | 21,097 | 15,650 | 17,341 | 530 | 6,393 | 335 | - | - | - | - | 4,739 | 208 | - | 4,825 |
| a broker loses its disk, and the leader is killed | 84 | 2,049 | 358 | 1,441 | 322 | 616 | 779 | 1,933 | 1,344 | 2,710 | 54 | 468 | 455 | - | - | - | - | 3,074 | 154 | - | 3,111 |
| the leader has a disk that hangs | 452 | 36,083 | 1,583 | 22,349 | 3,786 | 8,648 | 13,653 | 31,193 | 22,475 | 28,569 | 434 | 10,508 | 1,414 | - | 720 | 480 | - | 14,472 | 850 | - | 14,966 |
| another broker has a disk that hangs | 277 | 77,049 | 960 | 38,407 | 5,989 | 13,737 | 32,399 | 61,563 | 45,576 | 50,591 | 1,308 | 18,416 | 939 | - | 216 | 144 | - | 12,923 | 577 | - | 13,239 |
| the disks of all brokers hang | 218 | 4,464 | 757 | 3,442 | 988 | 2,077 | 1,563 | 3,099 | 2,226 | 4,988 | 122 | 952 | 782 | - | - | - | - | 5,520 | 382 | - | 5,779 |
| all disks are slow | 806 | 18,097 | 1,962 | 23,356 | 6,698 | 14,338 | 8,430 | 18,968 | 12,556 | 21,048 | 925 | 5,458 | 2,221 | - | - | - | - | 24,075 | 1,372 | - | 24,727 |
| the leader is cut off | 331 | 29,371 | 1,241 | 15,860 | 2,224 | 4,861 | 11,006 | 24,063 | 17,353 | 22,232 | 442 | 8,417 | 1,099 | - | 522 | 348 | - | 11,852 | 729 | - | 12,189 |
| another broker is cut off | 93 | 13,235 | 315 | 6,366 | 876 | 1,685 | 5,726 | 11,278 | 8,397 | 9,989 | 222 | 3,932 | 361 | - | 126 | 84 | - | 3,454 | 237 | - | 3,534 |
| two brokers cannot reach each other | 411 | 57,515 | 1,348 | 27,147 | 3,744 | 8,545 | 22,290 | 43,975 | 32,075 | 37,968 | 979 | 15,035 | 1,345 | - | 522 | 348 | - | 14,284 | 826 | - | 14,627 |
| one broker does not hear another one | 396 | 64,257 | 1,228 | 29,902 | 3,803 | 8,360 | 24,382 | 50,766 | 37,167 | 43,084 | 1,100 | 16,869 | 1,261 | - | 630 | 420 | - | 14,334 | 839 | - | 14,698 |
| many connections are broken | 383 | 27,434 | 1,196 | 14,584 | 2,136 | 5,115 | 10,374 | 22,806 | 16,526 | 21,869 | 492 | 6,109 | 1,353 | - | - | - | - | 12,254 | 792 | - | 12,517 |
| nothing |  | 89,000 | 10 | 44,105 | 7,608 | 18,325 | 43,705 | 255,471 | 235,707 | 233,828 | 1,078 | 26,567 | - | 4,158 | - | - | 1,701 | 17,160 | - | 231 | 14,788 |

## What the pages said

Every broker shows on a page how it is doing. Somebody looked at the three pages about 20
times a second, and saw nothing else of the brokers. This is how often an accident went on for
longer than a second, and in how many of these cases something looked wrong because of it. A
broker shows no page as long as its program does not run, for example.

| What went on for longer than a second | How often | a broker shows no page | nobody leads | a broker does not know who leads | a broker is down, says the leader | a broker is up, but does not keep up, says the leader | a broker does not reach another one | a disk hangs | a disk is slow | a broker has a new disk |
|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 87 | 87 |  |  | 25 |  | 87 |  |  |  |
| another broker is killed | 65 | 65 |  |  | 25 |  | 65 |  |  |  |
| two brokers are killed, one after the other | 133 | 133 | 37 |  | 31 |  | 133 |  |  |  |
| the leader is frozen | 245 | 245 | 1 |  | 67 |  | 244 |  |  |  |
| another broker is frozen | 162 | 162 |  |  | 59 |  | 161 |  |  |  |
| the leader loses its power | 55 | 55 | 1 |  | 9 |  | 55 |  |  |  |
| another broker loses its power | 41 | 41 | 1 |  | 7 |  | 40 |  |  |  |
| all brokers lose their power | 46 | 46 | 46 |  |  |  |  |  |  |  |
| the leader loses its disk | 119 | 36 | 1 |  | 16 |  | 36 |  |  | 119 |
| another broker loses its disk | 71 | 23 | 2 |  | 8 |  | 22 |  |  | 70 |
| a broker loses its disk, and the leader is killed | 84 | 15 |  |  |  |  | 15 |  |  | 84 |
| the leader has a disk that hangs | 24 |  | 3 |  | 21 |  |  | 14 |  |  |
| another broker has a disk that hangs | 75 |  |  |  | 2 | 73 |  | 73 |  |  |
| the disks of all brokers hang | 9 |  | 5 |  |  |  |  | 9 |  |  |
| all disks are slow | 68 |  |  |  |  |  |  |  | 68 |  |
| the leader is cut off | 51 |  |  | 4 | 18 |  | 51 |  |  |  |
| another broker is cut off | 19 |  |  | 9 | 9 |  | 19 |  |  |  |
| two brokers cannot reach each other | 54 |  |  | 6 | 14 |  | 54 |  |  |  |
| one broker does not hear another one | 58 |  |  | 16 | 29 |  | 58 |  |  |  |
| many connections are broken | 50 |  |  |  | 6 |  | 50 |  |  |  |

This is how somebody could tell, and after how long:

| What looked wrong | What the pages said | Half of the times after | At most after |
|---|---|---|---|
| a broker shows no page | nothing, it does not come | 0.1 seconds | 0.3 seconds |
| nobody leads | `acklog_leads` is 1 nowhere | 0.0 seconds | 0.3 seconds |
| a broker does not know who leads | `acklog_leader` is -1, or it is not the one that leads | 0.3 seconds | 0.4 seconds |
| a broker is down, says the leader | `acklog_follower_up` is 0 | 0.3 seconds | 2.0 seconds |
| a broker is up, but does not keep up, says the leader | `acklog_follower_in_sync` is 0, and `acklog_follower_up` is 1 | 0.1 seconds | 0.2 seconds |
| a broker does not reach another one | `acklog_reaches` is 0 | 0.2 seconds | 1.7 seconds |
| a disk hangs | `acklog_disk_waiting_seconds` is longer than ten ticks | 0.2 seconds | 0.3 seconds |
| a disk is slow | `acklog_disk_sync_seconds` says that one wait takes 27 ms or longer, on average | 0.6 seconds | 1.6 seconds |
| a broker has a new disk | `acklog_votes` is 0 | 0.1 seconds | 1.7 seconds |

Remember that the brokers count the time five times as fast here. Nothing may look wrong without
a reason, either. When only one thing was wrong, **it shows** has checked that. And when nothing
was, **all is well** has.

## What came together

Two bad things at once are worse than one after the other. This is how often something was
done to a broker (on the left) in what weather (at the top).

| What was wrong | How often | the leader has a disk that hangs | another broker has a disk that hangs | the disks of all brokers hang | all disks are slow | the leader is cut off | another broker is cut off | two brokers cannot reach each other | one broker does not hear another one | many connections are broken |
|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 414 | 75 | 30 | 47 | 115 | 56 | 16 | 68 | 62 | 57 |
| another broker is killed | 350 | 45 | 34 | 22 | 111 | 32 | 14 | 61 | 52 | 58 |
| two brokers are killed, one after the other | 238 | 71 | 41 | 37 | 118 | 51 | 23 | 70 | 60 | 74 |
| the leader is frozen | 436 | 109 | 38 | 55 | 158 | 81 | 12 | 84 | 78 | 91 |
| another broker is frozen | 329 | 45 | 52 | 34 | 129 | 57 | 17 | 65 | 77 | 77 |
| the leader loses its power | 301 | 50 | 26 | 26 | 95 | 43 | 9 | 43 | 48 | 49 |
| another broker loses its power | 198 | 27 | 19 | 22 | 60 | 18 | 6 | 31 | 40 | 22 |
| all brokers lose their power | 735 | 94 | 44 | 35 | 191 | 61 | 25 | 94 | 82 | 98 |
| the leader loses its disk | 119 | 26 | 55 | 12 | 43 | 17 | 3 | 28 | 17 | 26 |
| another broker loses its disk | 72 | 14 | 23 | 9 | 29 | 9 | 3 | 17 | 9 | 14 |
| a broker loses its disk, and the leader is killed | 84 | 19 | 10 | 11 | 26 | 12 | 3 | 17 | 15 | 19 |

## What came up

| What has to happen now and then, or the test does not mean much | How often |
|---|---|
| another broker began to lead | 1,784 |
| a client got no answer | 30,734 |
| a client was told that this broker does not lead | 171,597 |
| a message was sent more than once | 4,664 |
| a file lost its end in a power cut, because the disk had not confirmed it | 3,949 |
| a broker noticed that its disk hangs | 467 |
| a broker got a copy of everything | 765 |
| a broker did not get its copy to the end, and had to try again | 426 |
| a message was handed out for the fifth time | 8,064 |
| a message was given up on after five times | 7,786 |
| a consumer was too late, and nobody listened to it any more | 7,872 |
| a consumer was gone, with messages in its hands | 2,218 |
| a share group was done with everything, and asked again | 893 |
| the partitions of a consumer group were shared out, and a member has got its own ones | 4,193 |
| another broker began to lead, and a member of a consumer group kept its partitions | 1,065 |
| a member left its group, or was gone without a word | 413 |
| a member was too late, and had lost its partitions | 983 |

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
