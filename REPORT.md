# What was tested, and what was not

A test has written this. It lets three brokers run while clients work with them, breaks
something all the time, and checks what the broker promises to its clients. This is how to
write it again:

```
go test -run TestBrokersThatAreKilled -v -timeout 0 . -kill-time 1h -report REPORT.md
```

This one is from 28 Dec 2026, version 260b349. The test went on for 1h, and every 5m it began anew with empty brokers.
Everything ran on one computer with 2 processor cores (linux, go1.24.7).

## The promises

None of the promises was broken.

|  | What the broker promises | How often it was checked |
|---|---|---|
| **stored** | A message that a client was told is stored is there in the end, in the place that the client was told, and behind the older messages of the same producer. | 335,438 |
| **once** | A producer that numbers its messages can send one again when it gets no answer. It is stored once, and the broker does not lose count. | 5,804 |
| **same for all** | What a client has read in some place is still there in the end. Nobody has seen anything else there, whichever broker they asked. | 203,896 |
| **topics** | A topic that a client was told is created stays, and keeps its ID. | 35,420 |
| **producer IDs** | No two producers get the same ID. | 80,835 |
| **up to date** | Whoever asks how far a consumer group has got, or where a partition ends, gets an answer that knows about everything that was stored before. | 145,969 |
| **one at a time** | In a share group, a message is locked for one consumer at a time, until that one is done with it, gives it back, takes too long or is gone, or until another broker begins to lead. Every time that it is handed out has a number of its own: the first time, the second time, and so on. | 424,944 |
| **done is done** | When a consumer of a share group was told that its message is done, nobody in that group gets the message again. | 324,877 |
| **nobody forgotten** | A share group hands out every message until a consumer is done with it, or it was out five times. It is never handed out a sixth time. | 335,438 |
| **too late** | When a consumer has lost the lock of a message, it has no say in what becomes of it. | 4,791 |
| **one owner** | In a consumer group, a partition belongs to one member at a time. A member has it until it gives it back, or hears that something has changed, or cannot reach the group for as long as its session timeout. After that it cannot note any more how far the group has got. And whenever the partitions are shared out, that has a higher number than before. | 114,023 |
| **stays up** | A broker does not stop by itself. After a crash or a power cut it starts again, with what its disk has. | 6,744 |
| **goes on** | When nothing is wrong any more, every client can go on within 5 seconds. | 4,464 |
| **without one** | Two of three brokers are enough. When one of them is killed, stands still, is cut off, or its disk hangs, every client can go on within 5 seconds, while that one is still out of order. | 4,464 |
| **hangs up** | A broker that is cut off, or whose disk hangs, does not keep anybody waiting. Whoever asks it for something gets an answer within 5 seconds, or it hangs up, so that they look for another broker. | 1,404 |
| **same copies** | When nothing is wrong any more, every broker has all messages within 10 seconds, and they are the same everywhere. That goes for one that was away or has lost its disk, too. And it votes again then. | 1,820 |

The brokers in this test count the time five times as fast as usual, so elections are faster, too.
This is how long a client had to wait at most:

- **goes on:** 1.7 seconds
- **without one:** 3.1 seconds
- **hangs up:** 0.6 seconds

## What was wrong meanwhile

This is how often every promise was checked while something was wrong. It counts if that was
between the client's question and its answer, or a tenth of a second later. If several things
were wrong at once, a check counts for all of them. The last four promises can only be checked
when nothing is wrong, or only one thing.

| What was wrong | How often | stored | once | same for all | topics | producer IDs | up to date | one at a time | done is done | nobody forgotten | too late | one owner | stays up | goes on | without one | hangs up | same copies |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 614 | 25,172 | 1,941 | 15,010 | 2,860 | 5,950 | 11,430 | 26,703 | 18,641 | 25,452 | 265 | 8,557 | 2,190 | - | 756 | - | - |
| another broker is killed | 425 | 22,546 | 1,260 | 15,432 | 3,159 | 7,088 | 11,139 | 24,541 | 17,895 | 23,584 | 323 | 6,637 | 1,667 | - | 306 | - | - |
| two brokers are killed, one after the other | 339 | 12,549 | 1,358 | 9,983 | 2,356 | 5,108 | 6,817 | 15,544 | 10,456 | 15,152 | 104 | 2,900 | 1,704 | - | - | - | - |
| the leader is frozen | 640 | 56,901 | 2,206 | 26,771 | 4,242 | 8,491 | 14,297 | 44,903 | 31,432 | 39,195 | 1,014 | 20,947 | 1,656 | - | 936 | - | - |
| another broker is frozen | 398 | 46,432 | 1,375 | 24,153 | 3,516 | 8,436 | 11,324 | 43,599 | 31,672 | 37,276 | 846 | 14,145 | 1,160 | - | 360 | - | - |
| the leader loses its power | 429 | 8,086 | 1,441 | 5,634 | 1,329 | 2,541 | 4,105 | 9,749 | 6,315 | 11,332 | 32 | 1,808 | 1,628 | - | - | - | - |
| another broker loses its power | 284 | 13,859 | 896 | 10,054 | 2,154 | 4,903 | 7,051 | 14,803 | 10,708 | 14,607 | 181 | 3,863 | 1,148 | - | - | - | - |
| all brokers lose their power | 1,008 | 11,424 | 2,400 | 6,412 | 1,910 | 3,429 | 4,896 | 11,204 | 7,837 | 16,095 | 106 | 2,361 | 4,876 | - | - | - | - |
| the leader loses its disk | 165 | 6,175 | 696 | 3,972 | 817 | 1,789 | 3,002 | 7,166 | 4,906 | 7,508 | 46 | 1,782 | 711 | - | - | - | - |
| another broker loses its disk | 93 | 5,403 | 317 | 3,542 | 747 | 1,738 | 2,661 | 4,598 | 3,224 | 4,690 | 92 | 1,501 | 399 | - | - | - | - |
| a broker loses its disk, and the leader is killed | 126 | 2,324 | 512 | 1,315 | 360 | 702 | 1,053 | 2,151 | 1,555 | 3,473 | 18 | 660 | 675 | - | - | - | - |
| the leader has a disk that hangs | 654 | 28,525 | 2,055 | 19,358 | 4,065 | 8,980 | 11,330 | 30,344 | 21,451 | 28,951 | 346 | 9,503 | 2,036 | - | 792 | 528 | - |
| another broker has a disk that hangs | 165 | 10,073 | 570 | 5,935 | 1,072 | 2,320 | 4,278 | 10,592 | 7,683 | 10,324 | 163 | 2,979 | 623 | - | 180 | 120 | - |
| the disks of all brokers hang | 253 | 4,561 | 896 | 2,875 | 993 | 2,203 | 1,485 | 3,400 | 2,443 | 5,689 | 79 | 1,080 | 936 | - | - | - | - |
| all disks are slow | 1,035 | 16,494 | 2,461 | 18,268 | 5,598 | 11,561 | 7,190 | 20,258 | 13,831 | 23,268 | 719 | 5,232 | 2,924 | - | - | - | - |
| the leader is cut off | 451 | 27,120 | 1,561 | 16,577 | 2,664 | 5,473 | 11,295 | 27,745 | 19,682 | 25,591 | 287 | 9,815 | 1,477 | - | 936 | 624 | - |
| another broker is cut off | 128 | 13,866 | 472 | 6,439 | 848 | 1,831 | 5,663 | 11,847 | 8,829 | 10,859 | 313 | 4,235 | 486 | - | 198 | 132 | - |
| two brokers cannot reach each other | 494 | 24,297 | 1,534 | 13,601 | 2,467 | 5,404 | 10,375 | 24,430 | 17,353 | 23,487 | 314 | 6,529 | 1,654 | - | - | - | - |
| one broker does not hear another one | 541 | 28,451 | 1,715 | 17,214 | 2,806 | 6,105 | 12,274 | 30,711 | 22,077 | 28,670 | 400 | 7,834 | 1,803 | - | - | - | - |
| many connections are broken | 529 | 18,831 | 1,628 | 10,629 | 2,139 | 4,398 | 8,196 | 17,447 | 12,351 | 18,691 | 303 | 5,161 | 1,730 | - | - | - | - |
| nothing |  | 70,778 | 4 | 40,723 | 7,485 | 17,481 | 38,832 | 152,921 | 131,825 | 129,656 | 945 | 25,066 | - | 4,464 | - | - | 1,820 |

## What came together

Two bad things at once are worse than one after the other. This is how often something was
done to a broker (on the left) in what weather (at the top).

| What was wrong | How often | the leader has a disk that hangs | another broker has a disk that hangs | the disks of all brokers hang | all disks are slow | the leader is cut off | another broker is cut off | two brokers cannot reach each other | one broker does not hear another one | many connections are broken |
|---|---|---|---|---|---|---|---|---|---|---|
| the leader is killed | 614 | 109 | 30 | 45 | 173 | 71 | 11 | 69 | 101 | 90 |
| another broker is killed | 425 | 73 | 16 | 29 | 111 | 54 | 11 | 54 | 55 | 55 |
| two brokers are killed, one after the other | 339 | 75 | 29 | 35 | 154 | 53 | 22 | 80 | 69 | 80 |
| the leader is frozen | 640 | 156 | 36 | 77 | 280 | 120 | 33 | 128 | 147 | 157 |
| another broker is frozen | 398 | 96 | 33 | 45 | 168 | 66 | 26 | 97 | 99 | 83 |
| the leader loses its power | 429 | 78 | 19 | 24 | 124 | 54 | 12 | 60 | 54 | 69 |
| another broker loses its power | 284 | 48 | 7 | 22 | 85 | 26 | 5 | 36 | 43 | 42 |
| all brokers lose their power | 1,008 | 135 | 31 | 54 | 210 | 79 | 29 | 103 | 117 | 102 |
| the leader loses its disk | 165 | 31 | 6 | 16 | 44 | 13 | 4 | 22 | 28 | 28 |
| another broker loses its disk | 93 | 15 | 2 | 9 | 25 | 12 | **never** | 12 | 15 | 7 |
| a broker loses its disk, and the leader is killed | 126 | 23 | 9 | 9 | 35 | 15 | 6 | 20 | 23 | 24 |

## What came up

| What has to happen now and then, or the test does not mean much | How often |
|---|---|
| another broker began to lead | 2,388 |
| a client got no answer | 32,331 |
| a client was told that this broker does not lead | 138,394 |
| a message was sent more than once | 5,804 |
| a file lost its end in a power cut, because the disk had not confirmed it | 5,216 |
| a broker noticed that its disk hangs | 563 |
| a broker got a copy of everything | 889 |
| a broker did not get its copy to the end, and had to try again | 497 |
| a message was handed out for the fifth time | 6,889 |
| a message was given up on after five times | 6,604 |
| a consumer was too late, and nobody listened to it any more | 4,791 |
| a consumer was gone, with messages in its hands | 1,874 |
| a share group was done with everything, and asked again | 652 |
| the partitions of a consumer group were shared out, and a member has got its own ones | 3,627 |
| another broker began to lead, and a member of a consumer group kept its partitions | 1,497 |
| a member left its group, or was gone without a word | 303 |
| a member was too late, and had lost its partitions | 990 |

## What was not tested

This is part of the test, but it did not come up this time:

- These two never came together: another broker loses its disk, and another broker is cut off.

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
