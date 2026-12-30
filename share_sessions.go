package main

import (
	"fmt"
	"math"
	"slices"
	"sync"
	"time"
)

// A consumer in a share group asks for messages again and again, with a
// ShareFetch request (share_fetch.go). To save it from listing its partitions
// every time, its first request opens a share session: "these are my
// partitions". The broker remembers them, and later requests only say what
// has changed.
//
// The requests of a session are numbered. That number is the session's
// epoch: 0 for the request that opens the session, then 1, 2, 3 and so on.
// The broker only takes the number it expects next, so a request that went
// missing or arrived twice does not go unnoticed. Epoch -1 closes the
// session.
//
// A session belongs to the connection it was opened on. When the connection
// ends, the session ends with it, and whatever was locked for its member is
// free again at once. So the messages of a consumer that crashed do not wait
// for their locks to run out: the broker sees the connection drop. The locks
// are for a consumer that is still connected but stuck.
//
// This file has the sessions, and the store that holds them together with
// the state of the shared partitions (share_partitions.go). The sessions are
// kept in memory only: when the broker stops, every connection ends, and the
// sessions end with them. The state of the partitions is also kept on disk
// (share_journal.go).

// connectionID tells the connections to the broker apart. The server numbers
// them from 1.
type connectionID uint64

// Two epochs of a share session have a meaning of their own.
const (
	openSessionEpoch  int32 = 0  // "open a session for me"
	closeSessionEpoch int32 = -1 // "this is my last request"
)

// topicPartition names one partition of a topic.
type topicPartition struct {
	topic *topic
	index int32
}

func (at topicPartition) log() *partitionLog {
	return at.topic.partitions[at.index]
}

// shareSession is the share session of one member of a share group.
type shareSession struct {
	connection connectionID     // the connection it was opened on
	epoch      int32            // the number that the next request has to carry
	partitions []topicPartition // where the member takes messages from
}

// add puts partitions into the session. Those that it has already are left
// where they are.
func (session *shareSession) add(partitions []topicPartition) {
	if len(partitions) == 0 {
		return
	}
	has := make(map[topicPartition]bool)
	for _, at := range session.partitions {
		has[at] = true
	}
	for _, at := range partitions {
		if !has[at] {
			has[at] = true
			session.partitions = append(session.partitions, at)
		}
	}
}

// forget takes partitions out of the session.
func (session *shareSession) forget(partitions []topicPartition) {
	if len(partitions) == 0 {
		return
	}
	gone := make(map[topicPartition]bool)
	for _, at := range partitions {
		gone[at] = true
	}
	session.partitions = slices.DeleteFunc(session.partitions, func(at topicPartition) bool {
		return gone[at]
	})
}

// A member has one share session in each of its groups.
type sessionKey struct {
	group, member string
}

// Every share group has a state of its own for each partition it takes
// messages from.
type sharedPartitionKey struct {
	group string
	topic topicID
	index int32
}

func keyFor(group string, at topicPartition) sharedPartitionKey {
	return sharedPartitionKey{group: group, topic: at.topic.id, index: at.index}
}

// shareStore keeps what the broker knows about handing out messages to share
// groups: the share sessions, and the state of every shared partition.
type shareStore struct {
	journal *journal

	mu         sync.Mutex
	term       int64 // the term that the partitions are from, see journal.addIn
	sessions   map[sessionKey]*shareSession
	partitions map[sharedPartitionKey]*sharedPartition

	// What the journal says about each of the partitions, in the form it has
	// there (share_journal.go). Only the journal's goroutine uses this.
	stored map[sharedPartitionKey][]byte

	// A consumer that found nothing to take waits here. It is woken up when
	// a partition that had no message to hand out has one again.
	freed *signal

	lockTime time.Duration    // how long a message stays locked; shorter in tests
	now      func() time.Time // the clock; tests put their own in its place
}

func newShareStore(j *journal) *shareStore {
	return &shareStore{
		journal:    j,
		sessions:   make(map[sessionKey]*shareSession),
		partitions: make(map[sharedPartitionKey]*sharedPartition),
		stored:     make(map[sharedPartitionKey][]byte),
		freed:      newSignal(),
		lockTime:   shareLockTime,
		now:        time.Now,
	}
}

// enter is where every ShareFetch request starts. It checks the request's
// epoch against the share session of its member and brings the session up to
// date: epoch 0 opens a session, and every later request can add partitions
// to it and take partitions out.
//
// It returns the partitions to take messages from, in the order in which to
// go through them. If the request is refused, it returns an error code and a
// message for the consumer instead.
func (st *shareStore) enter(connection connectionID, group, member string, epoch int32,
	hasAcknowledgements bool, add, forget []topicPartition) ([]topicPartition, int16, string) {

	st.mu.Lock()
	defer st.mu.Unlock()

	key := sessionKey{group, member}
	if epoch == openSessionEpoch {
		if hasAcknowledgements {
			return nil, errorInvalidRequest, "the request that opens a share session cannot acknowledge anything"
		}
		// If the member still had a session, this one takes its place. What
		// is locked for the member stays locked: it may be working on those
		// messages, and can acknowledge them in the new session.
		session := &shareSession{connection: connection, epoch: nextSessionEpoch(epoch)}
		st.sessions[key] = session
		session.add(add)
		return inTurn(session.partitions, epoch), errorNone, ""
	}

	session, errorCode, message := st.expected(key, epoch)
	if errorCode != errorNone || epoch == closeSessionEpoch {
		// Nothing is handed out to a request that closes its session. The
		// session itself is ended by leave, once the request's
		// acknowledgements have been taken in.
		return nil, errorCode, message
	}
	session.add(add)
	session.forget(forget)
	return inTurn(session.partitions, epoch), errorNone, ""
}

// enterToAcknowledge is where every ShareAcknowledge request starts. Its
// epoch is checked against the share session like that of a ShareFetch
// request, with one difference: it cannot open a session. A session is a
// list of partitions to take messages from, and a request that only
// acknowledges takes none.
func (st *shareStore) enterToAcknowledge(group, member string, epoch int32) (int16, string) {
	st.mu.Lock()
	defer st.mu.Unlock()

	if epoch == openSessionEpoch {
		return errorInvalidShareSessionEpoch, "a share session is opened by asking for messages, not by acknowledging"
	}
	_, errorCode, message := st.expected(sessionKey{group, member}, epoch)
	return errorCode, message
}

// expected checks that a request is the one that the share session of its
// member expects next, and moves the session on to the request after it. The
// request that closes a session is always expected.
func (st *shareStore) expected(key sessionKey, epoch int32) (*shareSession, int16, string) {
	session := st.sessions[key]
	switch {
	case session == nil:
		return nil, errorShareSessionNotFound, "the member has no share session (any more); open one with epoch 0"

	case epoch == closeSessionEpoch:
		// The session is about to end, so there is no request after this one
		// to move it on to.

	case epoch != session.epoch:
		return nil, errorInvalidShareSessionEpoch,
			fmt.Sprintf("the share session expects epoch %d next, and the request has %d", session.epoch, epoch)

	default:
		session.epoch = nextSessionEpoch(epoch)
	}
	return session, errorNone, ""
}

// nextSessionEpoch returns the number that follows an epoch. After the
// largest number there is, the count starts again at 1, because 0 means
// "open a session".
func nextSessionEpoch(epoch int32) int32 {
	if epoch == math.MaxInt32 {
		return 1
	}
	return epoch + 1
}

// inTurn returns the partitions of a session in the order in which a request
// goes through them. The first one has the best chance: once the consumer's
// limits are reached, the partitions after it give nothing. So every request
// starts one partition further on than the request before it.
func inTurn(partitions []topicPartition, epoch int32) []topicPartition {
	if len(partitions) == 0 {
		return nil
	}
	first := int(epoch) % len(partitions)
	return slices.Concat(partitions[first:], partitions[:first])
}

// leave ends the share session of a member.
func (st *shareStore) leave(group, member string) {
	st.mu.Lock()
	defer st.mu.Unlock()

	st.endSession(sessionKey{group, member})
}

// connectionClosed ends the share sessions that were opened on a connection.
func (st *shareStore) connectionClosed(connection connectionID) {
	st.mu.Lock()
	defer st.mu.Unlock()

	for key, session := range st.sessions {
		if session.connection == connection {
			st.endSession(key)
		}
	}
}

// endSession ends a share session. What is still locked for its member in
// the partitions of the session is given back.
func (st *shareStore) endSession(key sessionKey) {
	session := st.sessions[key]
	if session == nil {
		return
	}
	delete(st.sessions, key)

	for _, at := range session.partitions {
		p := st.partitionFor(key.group, at)
		logEnd := at.log().end()
		hadFree := p.hasFree(logEnd)

		p.unlockExpired(st.now())
		p.unlockAll(key.member)
		st.wakeIfFreed(p, logEnd, hadFree)
	}
}

// partitionFor returns the state of a partition for a share group. The first
// time it is asked for, there is none yet, and it is made: nothing handed
// out, starting with the first message in the log.
func (st *shareStore) partitionFor(group string, at topicPartition) *sharedPartition {
	key := keyFor(group, at)
	p := st.partitions[key]
	if p == nil {
		p = &sharedPartition{name: sharedPartitionName(group, at)}
		st.partitions[key] = p
	}
	return p
}

// wakeIfFreed wakes the consumers that are waiting, if a partition that had
// no message to hand out has one now.
//
// Looking at the change from "none" to "some" is enough. While a partition
// has a free message, no consumer is waiting for one from it: it would have
// taken that message.
func (st *shareStore) wakeIfFreed(p *sharedPartition, logEnd int64, hadFree bool) {
	if !hadFree && p.hasFree(logEnd) {
		st.freed.announce()
	}
}

// acknowledge takes in what a member says about messages of one partition
// that it was handed. It returns an error code if they were not taken.
//
// If they were taken, the member may not be told yet that all is well. The
// caller first has to wait for the change that acknowledge returns: the new
// state of the partition, on its way through the journal.
func (st *shareStore) acknowledge(group, member string, at topicPartition, acks []acknowledgement) (*pendingChange, int16) {
	st.mu.Lock()
	defer st.mu.Unlock()

	if err := st.journal.ready(); err != nil {
		return nil, notStored(err, errorNotLeader)
	}

	p := st.partitionFor(group, at)
	logEnd := at.log().end()
	hadFree := p.hasFree(logEnd)

	// A lock that has run out is not there any more, even if nobody has
	// looked at the partition since.
	p.unlockExpired(st.now())
	errorCode := p.acknowledge(member, acks)
	st.wakeIfFreed(p, logEnd, hadFree)
	if errorCode != errorNone {
		return nil, errorCode
	}
	return st.journal.addIn(st.term, shareChange(keyFor(group, at), p)), errorNone
}

// handedOut is what a member was handed from one partition.
type handedOut struct {
	at         topicPartition
	start, end int64          // where the record batches with the messages are in the log file
	ranges     []lockedRange  // which messages in those batches are locked for the member
	change     *pendingChange // that they are locked, on its way through the journal
}

// handOut locks free messages for a member: at most maxRecords of them, in
// record batches of at most maxBytes, from the partitions in the order given.
//
// The member may not have them yet. The caller first has to wait for the changes
// that say that they are locked (see share_journal.go).
//
// If there was nothing to hand out, unlockIn says how long it is until the
// first lock in these partitions runs out, and with it the next chance of
// there being something. It is 0 if nothing is locked.
//
// An error means that the journal does not take changes. Then nothing is handed
// out: what becomes of the messages could not be written down either.
func (st *shareStore) handOut(group, member string, partitions []topicPartition, maxRecords, maxBytes int) (pieces []handedOut, unlockIn time.Duration, err error) {
	st.mu.Lock()
	defer st.mu.Unlock()

	if err := st.journal.ready(); err != nil {
		return nil, 0, err
	}

	now := st.now()
	var nextUnlock time.Time

	for _, at := range partitions {
		p := st.partitionFor(group, at)
		logEnd := at.log().end()
		hadFree := p.hasFree(logEnd)
		p.unlockExpired(now)

		if first, last, found := p.freeRun(logEnd, maxRecords); found {
			// The first batch of an answer is sent even if it is over the
			// byte limit. After that the limit is strict. Fetch has the
			// same rule.
			start, end, covered := at.log().span(first, last, maxBytes, len(pieces) == 0)

			// Only messages whose batches made it into the answer are
			// locked. A consumer that is promised an offset and does not
			// find it in the batches takes it for a message that no longer
			// exists, and says so. The message would be marked done unread.
			last = min(last, covered)
			if last >= first {
				ranges := p.lock(member, first, last, now.Add(st.lockTime))
				change := st.journal.addIn(st.term, shareChange(keyFor(group, at), p))
				pieces = append(pieces, handedOut{at, start, end, ranges, change})
				maxRecords -= int(last - first + 1)
				maxBytes -= int(end - start)
			}
		}

		st.wakeIfFreed(p, logEnd, hadFree)
		if when, anyLocked := p.nextUnlock(); anyLocked && (nextUnlock.IsZero() || when.Before(nextUnlock)) {
			nextUnlock = when
		}
	}

	if nextUnlock.IsZero() {
		return pieces, 0, nil
	}
	return pieces, nextUnlock.Sub(now), nil
}
