package main

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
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
// like an entry of the journal. Its fields:
//
//	bytes  what
//	8      the number of the last change that is in it
//	...    how many producer IDs are reserved (producer_ids.go)
//	...    the topics, and how long the file of each partition is (topics.go)
//	...    the committed offsets (offsets.go)
//	...    what the share groups have done (share_journal.go)

const checkpointFileName = "~checkpoint"

func (st *storage) checkpointPath() string {
	return filepath.Join(st.dir, checkpointFileName)
}

// takeCheckpoint notes how everything stands after the change with the given
// number. The function that it returns stores the note on the disk.
func (st *storage) takeCheckpoint(number int64) (store func() error) {
	var fields writer
	fields.int64(number)
	st.producerIDs.writeTo(&fields)
	st.topics.writeTo(&fields)
	st.offsets.writeTo(&fields)
	st.shares.writeTo(&fields)

	return func() error {
		// The checkpoint will say that the messages up to here are in the
		// files of their partitions. So the disk has to have them first.
		if err := st.topics.makeSafe(); err != nil {
			return err
		}
		return replaceFile(st.checkpointPath(), appendEntry(nil, fields.buf, crc32.Checksum(fields.buf, crc32c)))
	}
}

// loadCheckpoint brings everything back to where it was at the last
// checkpoint. It returns the number of the last change that is in it, or 0 if
// there is no checkpoint yet.
func (st *storage) loadCheckpoint() (number int64, err error) {
	path := st.checkpointPath()
	contents, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	// A checkpoint is never half written (see replaceFile). So if it is not
	// whole, the disk has damaged it, and nobody knows how things stood.
	entry, err := readEntry(bytes.NewReader(contents), int64(len(contents)))
	if err != nil || len(entry)+entryHeaderSize != len(contents) {
		return 0, fmt.Errorf("%s is damaged, so the broker cannot know what is stored", path)
	}

	fields := &reader{buf: entry}
	number = fields.int64()
	st.producerIDs.readFrom(fields)
	if err := st.topics.readFrom(fields); err != nil {
		return 0, err
	}
	st.offsets.readFrom(fields)
	st.shares.readFrom(fields)
	if fields.err != nil {
		return 0, fmt.Errorf("%s: %w", path, fields.err)
	}
	return number, nil
}
