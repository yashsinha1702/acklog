package main

import (
	"fmt"
	"path/filepath"
)

// storage is everything that the broker keeps on its disk: the topics with
// their messages, the committed offsets, what share groups have done, who is in
// a consumer group, and the count of producer IDs. It is all kept in memory too,
// except for the messages.
//
// Reading is simple: whoever wants to know something asks topics, offsets,
// shares or groups. Changing something goes through the journal (journal.go), which
// calls carryOut when the disk has the change.
type storage struct {
	dir     string
	journal *journal

	topics      *topicStore
	offsets     *offsetStore // how far each consumer group has read
	shares      *shareStore  // which messages each share group has handed out
	groups      *groupStore  // who is in each group, and who has which partitions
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
	changeGroup       int8 = 6 // a consumer group has shared out its partitions, or nobody is in it any more (groups_journal.go)
)

// openStorage opens the data folder, and brings everything back to where it
// was when the broker stopped. The folder is created if it does not exist yet.
//
// With syncWrites the broker waits for the disk to confirm every change before
// it tells a client that the change is made.
//
// all is the list of brokers that keep the same journal, and which one this is.
func openStorage(dir string, syncWrites bool, all *cluster) (*storage, error) {
	if err := makeDir(dir); err != nil {
		return nil, err
	}

	files := newJournalFiles(dir, syncWrites)
	if len(all.others()) > 0 {
		files.keepOld = 1
	}
	j := newJournal(files, newVoteFile(dir, all.id, all.size()))
	j.send, j.tickTime, j.maxChange = all.send, all.tickTime, all.maxBatch()+maxOtherFields
	topics := newTopicStore(dir, j)
	st := &storage{
		dir:         dir,
		journal:     j,
		topics:      topics,
		offsets:     newOffsetStore(j),
		shares:      newShareStore(j),
		groups:      newGroupStore(j, topics.get),
		producerIDs: &producerIDs{journal: j},
	}
	j.carryOut = st.carryOut
	j.takeOver = st.takeOver
	j.takeCheckpoint = st.takeCheckpoint

	err := st.load(all.others())
	if err == nil {
		err = j.start()
	}
	if err != nil {
		st.topics.close()
		j.files.close()
		return nil, err
	}
	return st, nil
}

// load reads the last checkpoint and the journal, and carries out the changes
// after the checkpoint that are known to count.
//
// If something is wrong with the files, load returns an error, and the broker
// does not start. The files are then still as they were, for whoever wants to
// rescue something. That is why cutting off what is not needed comes last.
func (st *storage) load(others []int32) error {
	if err := st.checkFolder(); err != nil {
		return err
	}
	checkpoint, err := st.loadCheckpoint()
	if err != nil {
		return err
	}
	if err := st.journal.open(others, checkpoint); err != nil {
		return err
	}
	if _, err := st.shares.readStored(st.topics); err != nil {
		return err // this is only to see whether it works
	}
	if _, err := st.groups.readStored(); err != nil {
		return err // and so is this
	}
	if err := st.topics.cutOff(); err != nil {
		return err
	}
	return st.journal.files.tidyUp(checkpoint.number)
}

// checkFolder refuses a data folder that an older version of acklog has left
// behind. To this version it would look damaged, or like an empty one. Every
// folder that this version can read has a vote in it (vote.go).
func (st *storage) checkFolder() error {
	if exists(st.journal.vote.path) {
		return nil
	}
	found, err := filepath.Glob(filepath.Join(st.dir, "*", partitionFile(0)))
	if err != nil {
		return err
	}
	files, err := st.journal.files.list()
	if err != nil {
		return err
	}
	if len(files) > 0 {
		found = append(found, st.journal.files.pathOf(files[0]))
	}
	if exists(st.checkpointPath()) {
		found = append(found, st.checkpointPath())
	}
	if len(found) == 0 {
		return nil // it is a new folder
	}
	return fmt.Errorf("the folder %q has something in it already (%s), but no file %s. "+
		"Either that file was deleted, or the folder is from an older version of acklog, which this version cannot read. "+
		"Start with another folder", st.dir, found[0], voteFileName)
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
	case changeGroup:
		st.groups.carryOut(fields)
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

// takeOver is called when this broker begins to lead. Until then another one
// has talked to the clients, and all that this one has is what the journal says.
func (st *storage) takeOver(term int64) error {
	if err := st.shares.takeOver(term, st.topics); err != nil {
		return err
	}
	return st.groups.takeOver(term)
}

// close finishes what is still to be stored, and closes the files.
func (st *storage) close() {
	st.journal.close()
	st.topics.close()
}
