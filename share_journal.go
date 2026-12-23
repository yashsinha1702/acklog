package main

import (
	"fmt"
	"log"
	"time"
)

// What a share group has done with its messages has to survive a restart of
// the broker. Otherwise the group would be handed everything once more. So
// the state of every shared partition (share_partitions.go) is also kept in a
// state file (state_file.go), a file next to the topic folders:
//
//	data/
//	  orders/
//	    0.log
//	  ~shares
//
// An entry has the whole state of one partition for one share group. Its
// fields:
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
// When messages are handed out. This is for the count: a message that has
// been handed out must never look like a new one. But nobody waits for the
// disk here. If the broker crashes, the entry is there. Only a power cut can
// take away the last few, and then those messages are handed out again with
// a count that is too low.
//
// When a consumer says what became of its messages. Here the broker does wait
// for the disk, and only then tells the consumer that this was taken in. From
// that moment on the message is done for good, whatever happens to the broker.
//
// Nothing is written when a lock ends by itself, because its time ran out or
// because its consumer went away. The state file goes on saying that the message
// is locked. That does no harm, because of what happens at the next start.
//
// # Starting again
//
// When the broker starts, there are no consumers yet, so nobody can have a
// lock. Whatever the state file says is locked is given back, by the same rules
// as when a consumer disconnects: the message is free again, or given up on
// if that was the fifth time.
//
// # When the disk fails
//
// If the state file cannot be written, share groups stop. No acknowledgement is
// taken in and no message is handed out, until the broker is started again.
// What counts then is what the disk has, not what this broker had in memory.

const sharesFileName = "~shares"

// openShareStore makes a share store that carries on where the state file at path
// ends. If there is no state file yet, no share group has done anything yet.
func openShareStore(path string, topics *topicStore, syncWrites bool) (*shareStore, error) {
	st := &shareStore{
		sessions:   make(map[sessionKey]*shareSession),
		partitions: make(map[sharedPartitionKey]*sharedPartition),
		freed:      newSignal(),
		lockTime:   shareLockTime,
		now:        time.Now,
	}

	f, err := openStateFile(path, syncWrites, st.load, st.everything)
	if err != nil {
		return nil, err
	}
	st.state = f
	if err := st.carryOn(topics); err != nil {
		f.close()
		return nil, err
	}
	return st, nil
}

// load takes in one entry of the state file.
func (st *shareStore) load(fields *reader) {
	key, p := readSharedPartition(fields)
	if fields.err == nil {
		st.partitions[key] = p
	}
}

// everything returns a state file entry for every partition that a share group
// has been handed messages from.
func (st *shareStore) everything() []byte {
	var entries []byte
	for key, p := range st.partitions {
		if p.start == 0 && len(p.messages) == 0 {
			continue // somebody asked for messages, and there were none yet
		}
		entries = append(entries, encodeSharedPartition(key, p)...)
	}
	return entries
}

// carryOn gets the partitions that were loaded from the state file ready for use.
func (st *shareStore) carryOn(topics *topicStore) error {
	for key, p := range st.partitions {
		t, found := topics.getByID(key.topic)
		if !found || int(key.index) >= len(t.partitions) {
			// The folder of the topic is not there. What we know stays in the
			// state file, in case the folder comes back.
			continue
		}
		at := topicPartition{topic: t, index: key.index}
		p.name = sharedPartitionName(key.group, at)

		// The log can be shorter than it was, if a power cut took away the end
		// of it (see -fsync) or if the end was damaged. New messages will get
		// the offsets of the lost ones, and those must be handed out. This has
		// to be written down right now. At the next start the log may have
		// grown past the old end, and nothing would look wrong any more.
		logEnd := at.log().end()
		if p.cutOffAt(logEnd) {
			log.Printf("%s: the group has been handed messages from offset %d on that are not in the log any more", p.name, logEnd)
			if err := st.state.add(encodeSharedPartition(key, p)); err != nil {
				return err
			}
		}

		// The state file does not say until when a message is locked, so to
		// unlockExpired all of these locks ran out long ago.
		p.unlockExpired(st.now())
	}
	return st.state.makeSafe()
}

func (st *shareStore) close() {
	st.state.close()
}

// sharedPartitionName names a partition for one share group, for the log.
func sharedPartitionName(group string, at topicPartition) string {
	return fmt.Sprintf("share group %q, topic %q partition %d", group, at.topic.name, at.index)
}

// encodeSharedPartition builds the state file entry for the state of a partition.
func encodeSharedPartition(key sharedPartitionKey, p *sharedPartition) []byte {
	var fields writer
	fields.bytes([]byte(key.group))
	fields.uuid(key.topic)
	fields.int32(key.index)
	fields.int64(p.start)

	runs := p.runs()
	fields.arrayLength(len(runs))
	for _, run := range runs {
		fields.int8(int8(run.state))
		fields.int16(run.deliveries)
		fields.int32(run.length)
	}
	return encodeEntry(fields.buf)
}

// readSharedPartition reads the fields of a state file entry.
func readSharedPartition(fields *reader) (sharedPartitionKey, *sharedPartition) {
	key := sharedPartitionKey{group: string(fields.bytes()), topic: fields.uuid(), index: fields.int32()}
	p := &sharedPartition{start: fields.int64()}

	runCount := fields.arrayLength()
	for i := 0; i < runCount && fields.err == nil; i++ {
		m := sharedMessage{state: messageState(fields.int8()), deliveries: fields.int16()}
		length := fields.int32()
		for j := int32(0); j < length; j++ {
			p.messages = append(p.messages, m)
		}
	}
	return key, p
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
