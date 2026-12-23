package main

import (
	"fmt"
	"path/filepath"
)

// storage is everything that the broker keeps on its disk: the topics with
// their messages, the committed offsets, what share groups have done, and the
// count of producer IDs. It is all kept in memory too, except for the
// messages.
//
// Reading is simple: whoever wants to know something asks topics, offsets or
// shares. Changing something goes through the journal (journal.go), which
// calls carryOut when the disk has the change.
type storage struct {
	dir     string
	journal *journal

	topics      *topicStore
	offsets     *offsetStore // how far each consumer group has read
	shares      *shareStore  // which messages each share group has handed out
	producerIDs *producerIDs // the IDs for producers that number their batches
}

// The kinds of changes. A change starts with one of these numbers. They are in
// the files on disk, so they have to stay what they are.
const (
	changeNewTopic    int8 = 1 // a topic is created (topics.go)
	changeBatch       int8 = 2 // a batch of messages is added to a partition (topics.go)
	changeOffsets     int8 = 3 // a consumer group commits offsets (offsets.go)
	changeShare       int8 = 4 // a share group did something with the messages of a partition (share_journal.go)
	changeProducerIDs int8 = 5 // more producer IDs are reserved (producer_ids.go)
)

// openStorage opens the data folder, and brings everything back to where it
// was when the broker stopped. The folder is created if it does not exist yet.
//
// With syncWrites the broker waits for the disk to confirm every change before
// it tells a client that the change is made.
func openStorage(dir string, syncWrites bool) (*storage, error) {
	if err := makeDir(dir); err != nil {
		return nil, err
	}

	j := newJournal(dir, syncWrites)
	st := &storage{
		dir:         dir,
		journal:     j,
		topics:      newTopicStore(dir, j),
		offsets:     newOffsetStore(j),
		shares:      newShareStore(j),
		producerIDs: &producerIDs{journal: j},
	}
	j.carryOut = st.carryOut
	j.takeCheckpoint = st.takeCheckpoint

	if err := st.load(); err != nil {
		st.topics.close()
		if j.file != nil {
			j.file.Close()
		}
		return nil, err
	}
	go j.run()
	return st, nil
}

// load reads the last checkpoint, and carries out the changes that came after
// it.
//
// If something is wrong with the files, load returns an error, and the broker
// does not start. The files are then still as they were, for whoever wants to
// rescue something. That is why cutting off what is not needed comes last.
func (st *storage) load() error {
	if err := st.checkFolder(); err != nil {
		return err
	}
	checkpoint, err := st.loadCheckpoint()
	if err != nil {
		return err
	}
	if err := st.journal.open(checkpoint); err != nil {
		return err
	}
	if err := st.shares.carryOn(st.topics); err != nil {
		return err
	}
	return st.topics.cutOff()
}

// checkFolder refuses a data folder that an older version of acklog has left
// behind. There was no journal then, and the files were kept in another way.
// To this version the folder would look like an empty one.
func (st *storage) checkFolder() error {
	if exists(st.checkpointPath()) {
		return nil
	}
	if files, err := st.journal.files(); err != nil || len(files) > 0 {
		return err
	}
	logs, err := filepath.Glob(filepath.Join(st.dir, "*", partitionFile(0)))
	if err != nil || len(logs) == 0 {
		return err
	}
	return fmt.Errorf("the folder %q has messages in it (%s), but no journal and no checkpoint. "+
		"Either those files were deleted, or the folder is from an older version of acklog, which this version cannot read. "+
		"Start with another folder", st.dir, logs[0])
}

// carryOut does what a change says. Changes come one after another, in the
// order in which they are in the journal.
//
// What comes of a change may only depend on the change and on those before it.
// It may not depend on the time, on chance or on what this broker happens to
// be doing. Otherwise the same journal would give something else after a
// restart, or on another broker.
//
// The error is for a change that this broker could not carry out, for example
// because its disk is full.
func (st *storage) carryOut(change []byte) (outcome, error) {
	fields := &reader{buf: change}
	var result outcome
	var err error

	switch kind := fields.int8(); kind {
	case changeNewTopic:
		result = st.topics.carryOutNewTopic(fields)
	case changeBatch:
		result, err = st.topics.carryOutBatch(fields)
	case changeOffsets:
		st.offsets.carryOut(fields)
	case changeShare:
		st.shares.carryOut(fields)
	case changeProducerIDs:
		result = st.producerIDs.carryOut()
	default:
		err = fmt.Errorf("this version of acklog does not know changes of kind %d", kind)
	}
	if err == nil {
		err = fields.err // the change ended before all its fields were read
	}
	return result, err
}

// close finishes what is still to be stored, and closes the files.
func (st *storage) close() {
	st.journal.close()
	st.topics.close()
}
