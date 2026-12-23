package main

import (
	"log"
	"slices"
	"time"
)

// A share group hands out the messages of a partition one at a time (see
// share_groups.go). This file is the bookkeeping behind that: for one share
// group and one partition, which messages are still to be done.
//
// A message is in one of three states:
//
//	free    Nobody has it. It goes to the next member that asks.
//	locked  A member has it. The member has a fixed time to say what became
//	        of it. If it does not, the message is free again.
//	done    Finished. It is never handed out again.
//
//	          hand out                acknowledge: accept or reject
//	  free --------------> locked ---------------------------------> done
//	    ^                    |
//	    +--------------------+
//	     acknowledge: release,
//	     or the lock ran out
//
// A message that keeps coming back is not handed out for ever. Every hand-out
// is counted, and when a message comes back from its fifth, the broker gives
// up on it and marks it done. Otherwise one message that makes its consumers
// crash would go round and round.
//
// # Keeping track
//
// A consumer group remembers one number per partition: the offset it has read
// up to. That is not enough here, because messages are finished in any order.
// Message 7 can be done while message 5 is still locked.
//
// So a shared partition keeps a start offset and a list. Every message before
// the start is done. The list has the state of the messages from the start
// on, one entry per message. The messages after the end of the list are free
// and have never been handed out. When the first messages in the list are
// done, they are dropped from it and the start moves forward.
//
//	offset   ...  4 | 5       6     7       8    | 9     10  ...
//	          done  | locked  done  locked  free | free  free
//	                ^ start                      ^ the list ends here
//
// The list cannot grow past a fixed length. A message that is stuck at the
// front holds up the messages far behind it, but not for long: its lock runs
// out, and after five hand-outs it is given up on.
//
// The state of every shared partition is also kept on disk, so that a share
// group carries on where it was when the broker restarts (share_journal.go).

// Kafka's numbers for shared partitions, as it comes out of the box.
const (
	shareLockTime     = 30 * time.Second // how long a member has to acknowledge a message
	maxDeliveries     = 5                // how often a message is handed out before the broker gives up on it
	maxMessagesInPlay = 2000             // how long the list of one partition can get
)

// messageState is the state of a message in a shared partition. These numbers
// are also in the file on disk, so they have to stay what they are.
type messageState int8

const (
	messageFree   messageState = 0
	messageLocked messageState = 1
	messageDone   messageState = 2
)

// sharedMessage is what a shared partition knows about one message.
type sharedMessage struct {
	state       messageState
	deliveries  int16     // how many times it has been handed out so far
	owner       string    // while it is locked: the member that has it
	lockedUntil time.Time // while it is locked: when the lock runs out
}

// sharedPartition is the state of one partition for one share group.
type sharedPartition struct {
	name string // for the log, like: share group "billing", topic "orders" partition 0

	start    int64           // every message before this offset is done
	messages []sharedMessage // messages[i] is the message at offset start+i
}

// lockedRange is a run of messages that was handed to a member in one go:
// the offsets first to last.
type lockedRange struct {
	first, last int64
	deliveries  int16 // how many times these messages have been handed out, this time included
}

// freeRun finds the next messages to hand out: the first message that is
// free, and the free messages that follow it without a gap, up to limit of
// them. logEnd is the offset after the last message in the log.
func (p *sharedPartition) freeRun(logEnd int64, limit int) (first, last int64, found bool) {
	// How many messages there are to look at, counted from the start. Not
	// more than the log has, and not more than the list may hold.
	inPlay := int(min(logEnd-p.start, maxMessagesInPlay))

	i := 0
	for i < inPlay && !p.isFree(i) {
		i++
	}
	if i >= inPlay || limit <= 0 {
		return 0, 0, false
	}

	j := i
	for j+1 < inPlay && j+1-i < limit && p.isFree(j+1) {
		j++
	}
	return p.start + int64(i), p.start + int64(j), true
}

// hasFree says whether the partition has a message that could be handed out
// right now.
func (p *sharedPartition) hasFree(logEnd int64) bool {
	_, _, found := p.freeRun(logEnd, 1)
	return found
}

// isFree says whether the message that is i places after the start is free.
// Messages after the end of the list are: they have never been handed out.
func (p *sharedPartition) isFree(i int) bool {
	return i >= len(p.messages) || p.messages[i].state == messageFree
}

// lock hands the messages from offset first to offset last to a member, who
// has them until the given time. The messages have to be free; freeRun finds
// such a run.
//
// It returns what it handed out. Messages next to each other that have been
// handed out equally often are reported as one range.
func (p *sharedPartition) lock(member string, first, last int64, until time.Time) []lockedRange {
	// The list grows to take in messages that are handed out for the first
	// time.
	for p.start+int64(len(p.messages)) <= last {
		p.messages = append(p.messages, sharedMessage{})
	}

	var ranges []lockedRange
	for offset := first; offset <= last; offset++ {
		m := &p.messages[offset-p.start]
		m.state, m.owner, m.lockedUntil = messageLocked, member, until
		m.deliveries++

		n := len(ranges)
		if n > 0 && ranges[n-1].deliveries == m.deliveries {
			ranges[n-1].last = offset
		} else {
			ranges = append(ranges, lockedRange{first: offset, last: offset, deliveries: m.deliveries})
		}
	}
	return ranges
}

// What a member can say became of a message it was handed. The numbers are
// Kafka's.
const (
	ackGap     int8 = 0 // "there is no message at this offset": done
	ackAccept  int8 = 1 // "I have processed it": done
	ackRelease int8 = 2 // "I will not process it, give it to someone else": free again
	ackReject  int8 = 3 // "it cannot be processed, by anyone": done
)

// acknowledgement is what a member says about the messages from offset first
// to offset last.
type acknowledgement struct {
	first, last int64

	// Either one entry that holds for every message in the range, or one
	// entry per message.
	types []int8
}

// acknowledge takes in what a member says about messages it was handed. It
// takes all of it or, if anything is wrong, none of it, and then it returns
// the error.
//
// A member can only speak for messages that are locked for it right now. If
// its lock has run out, the message is no longer its to acknowledge: another
// member may have it already.
func (p *sharedPartition) acknowledge(member string, acks []acknowledgement) int16 {
	// The changes are made on a copy of the list. If something turns out to
	// be wrong halfway through, the real list has not been touched.
	messages := slices.Clone(p.messages)
	var givenUp []int64

	for _, ack := range acks {
		count := ack.last - ack.first + 1
		if ack.first < 0 || count <= 0 || (len(ack.types) != 1 && int64(len(ack.types)) != count) {
			return errorInvalidRequest
		}
		if ack.first < p.start || ack.last >= p.start+int64(len(messages)) {
			// Done long ago, or never handed out.
			return errorInvalidRecordState
		}

		for offset := ack.first; offset <= ack.last; offset++ {
			m := &messages[offset-p.start]
			if m.state != messageLocked || m.owner != member {
				return errorInvalidRecordState
			}

			what := ack.types[0]
			if len(ack.types) > 1 {
				what = ack.types[offset-ack.first]
			}
			switch what {
			case ackAccept, ackReject, ackGap:
				*m = sharedMessage{state: messageDone}
			case ackRelease:
				if !giveBack(m) {
					givenUp = append(givenUp, offset)
				}
			default:
				return errorInvalidRequest
			}
		}
	}

	p.messages = messages
	p.dropDone()
	for _, offset := range givenUp {
		p.logGivenUp(offset)
	}
	return errorNone
}

// unlockExpired gives back the messages whose lock has run out.
func (p *sharedPartition) unlockExpired(now time.Time) {
	for i := range p.messages {
		m := &p.messages[i]
		if m.state == messageLocked && !now.Before(m.lockedUntil) {
			if !giveBack(m) {
				p.logGivenUp(p.start + int64(i))
			}
		}
	}
	p.dropDone()
}

// unlockAll gives back every message that is locked for a member. It is what
// happens when the member's share session ends.
func (p *sharedPartition) unlockAll(member string) {
	for i := range p.messages {
		m := &p.messages[i]
		if m.state == messageLocked && m.owner == member {
			if !giveBack(m) {
				p.logGivenUp(p.start + int64(i))
			}
		}
	}
	p.dropDone()
}

// giveBack takes a message away from the member it is locked for. Normally
// the message is free again, and giveBack returns true. But if it has been
// handed out as often as is allowed, it is given up on: it is marked done,
// and giveBack returns false.
func giveBack(m *sharedMessage) (freeAgain bool) {
	if m.deliveries >= maxDeliveries {
		*m = sharedMessage{state: messageDone}
		return false
	}
	*m = sharedMessage{state: messageFree, deliveries: m.deliveries}
	return true
}

// logGivenUp writes down that a message was given up on. Nobody will ever be
// handed it again, so this line is the only trace it leaves.
func (p *sharedPartition) logGivenUp(offset int64) {
	log.Printf("%s: giving up on the message at offset %d: it was handed out %d times and never finished",
		p.name, offset, maxDeliveries)
}

// dropDone drops the messages at the front of the list that are done, and
// moves the start past them.
func (p *sharedPartition) dropDone() {
	done := 0
	for done < len(p.messages) && p.messages[done].state == messageDone {
		done++
	}
	p.messages = p.messages[done:]
	p.start += int64(done)
}

// cutOffAt forgets what is known about the messages from an offset on: the
// offset where the log ends. It returns whether there was anything to forget.
func (p *sharedPartition) cutOffAt(logEnd int64) bool {
	if p.start+int64(len(p.messages)) <= logEnd {
		return false
	}
	if p.start >= logEnd {
		p.start, p.messages = logEnd, nil
	} else {
		p.messages = p.messages[:logEnd-p.start]
	}
	return true
}

// nextUnlock returns when the first lock in the partition runs out. If no
// message is locked, anyLocked is false.
func (p *sharedPartition) nextUnlock() (when time.Time, anyLocked bool) {
	for _, m := range p.messages {
		if m.state == messageLocked && (!anyLocked || m.lockedUntil.Before(when)) {
			when, anyLocked = m.lockedUntil, true
		}
	}
	return when, anyLocked
}
