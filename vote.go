package main

// A broker has to remember two things about elections: the newest term that it
// has heard of, and whom it gave its vote in that term. Otherwise it could be
// killed, forget that it has voted, and vote again (raft.go). They are in a
// small file of their own:
//
//	data/
//	  ~vote
//
// And what if the whole folder is lost? A broker that is started with an empty
// one cannot tell that from a new one. So if there are other brokers that may
// know better, it notes in this file that it is a newcomer. What that means is in
// raft.go.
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
//	4      the version of the data folder; this one is 2
//	4      the ID of the broker
//	4      how many brokers there are
//	4      whom it voted for, or -1 if it has not voted in this term
//	8      the number of the disk, which is a random one
//	1      1 if the broker is a newcomer, or 0
//
// In version 1 the last two were missing. Such a folder can still be read. Its
// broker is not a newcomer, and its disk gets a number then.

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
)

const (
	voteFileName = "~vote"

	// folderVersion changes when the files in the data folder change in a way
	// that an older version of acklog cannot read, or a newer one.
	folderVersion int32 = 2
)

// voteFile is the file with the vote of one broker.
type voteFile struct {
	path    string
	id      int32
	brokers int32 // how many there are
	disk    int64 // the number of the disk, once load has read it
}

func newVoteFile(dir string, id, brokers int32) *voteFile {
	return &voteFile{path: filepath.Join(dir, voteFileName), id: id, brokers: brokers}
}

// store writes down the newest term, whom the broker voted for in it, and whether
// it is a newcomer.
func (f *voteFile) store(term int64, votedFor int32, newcomer bool) error {
	var fields writer
	fields.int32(folderVersion)
	fields.int32(f.id)
	fields.int32(f.brokers)
	fields.int32(votedFor)
	fields.int64(f.disk)
	fields.bool(newcomer)
	return replaceFile(f.path, appendEntry(nil, entry{term: term, change: fields.buf}), true)
}

// load reads the file. When the broker is started with an empty folder there is
// none, and load makes one. What it returns has no journal in it yet.
func (f *voteFile) load() (remembered, error) {
	f.disk = 1 + rand.Int64N(math.MaxInt64) // unless it has a number already
	e, err := readOnlyEntry(f.path)
	if errors.Is(err, os.ErrNotExist) {
		disk := remembered{votedFor: nobody, disk: f.disk, newcomer: f.brokers > 1}
		return disk, f.store(disk.term, disk.votedFor, disk.newcomer)
	}
	if err != nil {
		return remembered{}, fmt.Errorf("%w, so the broker cannot know what it has promised to the others", err)
	}

	fields := &reader{buf: e.change}
	version := fields.int32()
	if version < 1 || version > folderVersion {
		return remembered{}, fmt.Errorf("%s: the folder is from another version of acklog. It has version %d, and this one reads versions up to %d", f.path, version, folderVersion)
	}
	id, brokers := fields.int32(), fields.int32()
	if id != f.id || brokers != f.brokers {
		return remembered{}, fmt.Errorf("%s: the folder belongs to broker %d of %d, and this is broker %d of %d", f.path, id, brokers, f.id, f.brokers)
	}
	disk := remembered{term: e.term, votedFor: fields.int32()}
	if version >= 2 {
		f.disk, disk.newcomer = fields.int64(), fields.bool()
	}
	disk.disk = f.disk
	return disk, fields.err
}
