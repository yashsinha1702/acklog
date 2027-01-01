package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// A checkpoint says how everything stands after a certain change. With it the
// broker does not need the journal up to that change any more (journal.go).
//
// The messages themselves are not in it. They are in the files of their
// partitions, and the checkpoint only says how long each file is. So a
// checkpoint is small, however many messages there are.
//
// # At the start
//
// The broker begins with the checkpoint, and reads every partition's file up to
// the length that the checkpoint gives. Then it carries out the journal from the
// next change on. The messages behind that length are all in the journal, so
// they are written once more, over what is in the file.
//
// That sounds wasteful, and it is what makes this simple. Nobody waited for the
// disk when those messages were written, so after a power cut there can be
// anything in that part of the file: the messages, a part of them, or zeroes.
// It does not matter, because nobody reads it. What is left of it behind the
// last message is cut off at the end.
//
// # On disk
//
// The checkpoint is one file, "~checkpoint", with one entry in it, which looks
// like an entry of the journal (journal_files.go). Its number and its term are
// those of the last change that is in the checkpoint. Where the journal has
// the change, there are these fields:
//
//	bytes  what
//	...    how many producer IDs are reserved (producer_ids.go)
//	...    the topics, and how long the file of each partition is (topics.go)
//	...    the committed offsets (offsets.go)
//	...    what the share groups have done (share_journal.go)
//	...    who is in the consumer groups (groups_journal.go)

const checkpointFileName = "~checkpoint"

func (st *storage) checkpointPath() string {
	return filepath.Join(st.dir, checkpointFileName)
}

// takeCheckpoint notes how everything stands after the change with the given
// number and term. The function that it returns stores the note on the disk.
func (st *storage) takeCheckpoint(number, term int64) (store func() error) {
	checkpoint := st.noteEverything(number, term)
	return func() error {
		// The checkpoint will say that the messages up to here are in the
		// files of their partitions. So the disk has to have them first. It
		// has most of them already (portions.go).
		if err := st.topics.makeAllSafe(); err != nil {
			return err
		}
		return st.storeCheckpoint(checkpoint)
	}
}

// noteEverything returns the entry that says how everything stands now, after the
// change with the given number and term.
func (st *storage) noteEverything(number, term int64) entry {
	var fields writer
	st.producerIDs.writeTo(&fields)
	st.topics.writeTo(&fields)
	st.offsets.writeTo(&fields)
	st.shares.writeTo(&fields)
	st.groups.writeTo(&fields)
	return entry{number: number, term: term, change: fields.buf}
}

func (st *storage) storeCheckpoint(checkpoint entry) error {
	return replaceFile(st.checkpointPath(), appendEntry(nil, checkpoint), true)
}

// loadCheckpoint brings everything back to where it was at the last
// checkpoint. It returns the last change that is in it, without what is in that
// change: only its number and its term. If there is no checkpoint yet, both
// are 0.
func (st *storage) loadCheckpoint() (last entry, err error) {
	path := st.checkpointPath()
	checkpoint, err := readOnlyEntry(path)
	if errors.Is(err, os.ErrNotExist) {
		return entry{}, nil
	}
	if err != nil {
		return entry{}, fmt.Errorf("%w, so the broker cannot know what is stored", err)
	}

	fields := &reader{buf: checkpoint.change}
	st.producerIDs.readFrom(fields)
	if err := st.topics.readFrom(fields); err != nil {
		return entry{}, err
	}
	st.offsets.readFrom(fields)
	st.shares.readFrom(fields)
	st.groups.readFrom(fields)
	if fields.err != nil {
		return entry{}, fmt.Errorf("%s: %w", path, fields.err)
	}
	return entry{number: checkpoint.number, term: checkpoint.term}, nil
}
