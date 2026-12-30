package main

import (
	"bytes"
	"fmt"
)

// What a share group has done with its messages has to survive a restart of
// the broker. Otherwise the group would be handed everything once more. So
// every change to a shared partition (share_partitions.go) also goes through
// the journal (journal.go).
//
// The change has the whole state of one partition for one share group, and not
// just what is different now. So to know how things stand, only the last
// change of a partition counts. Its fields:
//
//	bytes  what
//	...    group name (a 4-byte length, then the text)
//	16     topic ID
//	4      partition
//	8      start offset: every message before it is done
//	4      how many runs follow
//
// Then come the messages from the start offset on. Messages in a row that are
// in the same state are one run:
//
//	1      the state: 0 free, 1 locked, 2 done
//	2      how many times each of them has been handed out
//	4      how many messages there are in the run
//
// The messages after the last run are free, and have never been handed out.
//
// # When it is written
//
// When messages are handed out. The consumer gets them only when the change counts. So
// every leader after this one knows that they were out, and how often, and the next
// time gets the next number. And a broker that has been replaced and does not know it yet
// cannot hand out anything, because its changes do not count. The new leader may be
// handing out the same messages.
//
// When a consumer says what became of its messages. It hears that this was taken in only
// when the change counts. From that moment on the message is done for good, whatever
// happens to the broker.
//
// Mostly a consumer does both with one request: it says what became of the last messages,
// and asks for more. Then it waits only once, for both.
//
// Nothing is written when a lock ends by itself, because its time ran out or
// because its consumer went away. The journal goes on saying that the message
// is locked. That does no harm, because of what happens at the next start.
//
// # Taking over
//
// With several brokers, only the leader hands out messages. The others just
// take note of what the journal says. When one of them begins to lead, it goes
// on from there. It is the same when a single broker starts.
//
// There are no consumers yet at that moment, so nobody can have a lock.
// Whatever the journal says is locked is given back, by the same rules as when
// a consumer disconnects: the message is free again, or given up on if that was
// the fifth time.
//
// # When the disk fails
//
// If the journal cannot be written, share groups stop. No acknowledgement is
// taken in and no message is handed out, until the broker is started again.
// What counts then is what the disk has, not what this broker had in memory.

// shareChange makes the change for the journal that has the state of a
// partition as it is now.
//
// Whoever calls this holds the lock of the share store, and adds the change to
// the journal before letting go of the lock. That way the changes are in the
// journal in the order in which they happened.
func shareChange(key sharedPartitionKey, p *sharedPartition) []byte {
	var change writer
	change.int8(changeShare)
	writePartitionKey(&change, key)
	p.writeTo(&change)
	return change.buf
}

// carryOut takes note of what the journal says about a partition.
//
// There is nothing to change in the partition that the store works with: it is
// where the change says already, or further. The note is for the next
// checkpoint, and for whoever takes over.
//
// It is a copy. The change may be a small part of a long message from another
// broker, and all of that would stay in memory for as long as the note does.
func (st *shareStore) carryOut(fields *reader) {
	key := readPartitionKey(fields)
	st.stored[key] = bytes.Clone(fields.buf) // the rest of the change
}

// writeTo writes the notes into a checkpoint.
func (st *shareStore) writeTo(fields *writer) {
	fields.arrayLength(len(st.stored))
	for key, state := range st.stored {
		writePartitionKey(fields, key)
		fields.bytes(state)
	}
}

// readFrom reads the notes back from a checkpoint. If there are some already, they
// are older, and these take their place.
func (st *shareStore) readFrom(fields *reader) {
	count := fields.arrayLength()
	for i := 0; i < count && fields.err == nil; i++ {
		key := readPartitionKey(fields)
		st.stored[key] = bytes.Clone(fields.bytes())
	}
}

// readStored returns how the journal says that the partitions stand.
func (st *shareStore) readStored(topics *topicStore) (map[sharedPartitionKey]*sharedPartition, error) {
	partitions := make(map[sharedPartitionKey]*sharedPartition)
	for key, state := range st.stored {
		t, found := topics.getByID(key.topic)
		if !found || int(key.index) >= len(t.partitions) {
			return nil, fmt.Errorf("share group %q has messages from a partition that does not exist", key.group)
		}
		fields := &reader{buf: state}
		p := readSharedPartition(fields)
		if fields.err != nil {
			return nil, fmt.Errorf("reading what share group %q has done: %w", key.group, fields.err)
		}
		p.name = sharedPartitionName(key.group, topicPartition{topic: t, index: key.index})
		partitions[key] = p
	}
	return partitions, nil
}

// takeOver makes the store go on where the journal ends.
//
// If this broker has led before, it still has what it knew back then. That is
// out of date, and so are the share sessions from that time.
func (st *shareStore) takeOver(term int64, topics *topicStore) error {
	partitions, err := st.readStored(topics)
	if err != nil {
		return err
	}
	st.mu.Lock()
	defer st.mu.Unlock()

	for _, p := range partitions {
		// The journal does not say until when a message is locked, so to
		// unlockExpired all of these locks ran out long ago.
		p.unlockExpired(st.now())
		p.counts = deliveryCounts{givenUp: p.counts.givenUp} // the rest is what other leaders did
	}
	st.term = term
	st.partitions = partitions
	st.sessions = make(map[sessionKey]*shareSession)
	return nil
}

// sharedPartitionName names a partition for one share group, for the log.
func sharedPartitionName(group string, at topicPartition) string {
	return fmt.Sprintf("share group %q, topic %q partition %d", group, at.topic.name, at.index)
}

func writePartitionKey(fields *writer, key sharedPartitionKey) {
	fields.bytes([]byte(key.group))
	fields.uuid(key.topic)
	fields.int32(key.index)
}

func readPartitionKey(fields *reader) sharedPartitionKey {
	return sharedPartitionKey{group: string(fields.bytes()), topic: fields.uuid(), index: fields.int32()}
}

// writeTo writes the state of a partition: its start offset, and the runs.
func (p *sharedPartition) writeTo(fields *writer) {
	fields.int64(p.start)
	runs := p.runs()
	fields.arrayLength(len(runs))
	for _, run := range runs {
		fields.int8(int8(run.state))
		fields.int16(run.deliveries)
		fields.int32(run.length)
	}
}

// readSharedPartition reads the state of a partition back.
func readSharedPartition(fields *reader) *sharedPartition {
	p := &sharedPartition{start: fields.int64()}
	runCount := fields.arrayLength()
	for i := 0; i < runCount && fields.err == nil; i++ {
		m := sharedMessage{state: messageState(fields.int8()), deliveries: fields.int16()}
		length := fields.int32()
		for j := int32(0); j < length; j++ {
			p.messages = append(p.messages, m)
		}
	}
	return p
}

// messageRun is a number of messages in a row that are in the same state.
type messageRun struct {
	state      messageState
	deliveries int16
	length     int32
}

// runs sums up the list of a partition. The list can have 2,000 messages in
// it, but mostly it is a few runs.
func (p *sharedPartition) runs() []messageRun {
	var runs []messageRun
	for _, m := range p.messages {
		n := len(runs)
		if n > 0 && runs[n-1].state == m.state && runs[n-1].deliveries == m.deliveries {
			runs[n-1].length++
		} else {
			runs = append(runs, messageRun{state: m.state, deliveries: m.deliveries, length: 1})
		}
	}
	return runs
}
