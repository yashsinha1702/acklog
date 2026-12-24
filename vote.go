package main

// A broker has to remember two things about elections: the newest term that it
// has heard of, and whom it gave its vote in that term. Otherwise it could be
// killed, forget that it has voted, and vote again (raft.go). They are in a
// small file of their own:
//
//	data/
//	  ~vote
//
// The file also says whose folder this is. A broker must never be started with
// the data of another one, because it would have to keep promises that it
// knows nothing about. And the number of brokers must not change: with 3 of
// them, 2 are most of them, and with 5 they are not.
//
// There is one entry in the file, which looks like an entry of the journal
// (journal_files.go). Its number is 0, and its term is the newest term that
// the broker has heard of. Where the journal has the change, there are these
// fields:
//
//	bytes  what
//	4      the version of the data folder; this one is 1
//	4      the ID of the broker
//	4      how many brokers there are
//	4      whom it voted for, or -1 if it has not voted in this term

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const (
	voteFileName = "~vote"

	// folderVersion changes when the files in the data folder change in a way
	// that an older version of acklog cannot read, or a newer one.
	folderVersion int32 = 1
)

// voteFile is the file with the vote of one broker.
type voteFile struct {
	path    string
	id      int32
	brokers int32 // how many there are
}

func newVoteFile(dir string, id, brokers int32) *voteFile {
	return &voteFile{path: filepath.Join(dir, voteFileName), id: id, brokers: brokers}
}

// store writes down the newest term, and whom the broker voted for in it.
func (f *voteFile) store(term int64, votedFor int32) error {
	var fields writer
	fields.int32(folderVersion)
	fields.int32(f.id)
	fields.int32(f.brokers)
	fields.int32(votedFor)
	return replaceFile(f.path, appendEntry(nil, entry{term: term, change: fields.buf}), true)
}

// load reads the file. When the broker is started for the first time there is
// none, and load makes one.
func (f *voteFile) load() (term int64, votedFor int32, err error) {
	e, err := readOnlyEntry(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nobody, f.store(0, nobody)
	}
	if err != nil {
		return 0, 0, fmt.Errorf("%w, so the broker cannot know what it has promised to the others", err)
	}

	fields := &reader{buf: e.change}
	if version := fields.int32(); version != folderVersion {
		return 0, 0, fmt.Errorf("%s: the folder is from another version of acklog. It has version %d, and this one reads version %d", f.path, version, folderVersion)
	}
	id, brokers := fields.int32(), fields.int32()
	if id != f.id || brokers != f.brokers {
		return 0, 0, fmt.Errorf("%s: the folder belongs to broker %d of %d, and this is broker %d of %d", f.path, id, brokers, f.id, f.brokers)
	}
	votedFor = fields.int32()
	return e.term, votedFor, fields.err
}
