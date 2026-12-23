package main

import (
	"fmt"
	"hash/crc32"
	"log"
	"os"
	"path/filepath"
	"sync"
)

// The broker has more to remember than messages. For every consumer group it
// remembers how far the group has read (offsets.go), and for every share
// group which messages are done (share_journal.go). It works with what it has
// in memory, and it keeps a copy in a file, so that a restart does not lose
// it. That file is a journal.
//
// A journal is a list of entries. An entry says how things stand with one
// partition for one group. When that changes, an entry with the new state is
// added at the end, and nothing that is already in the file is touched. To
// read a journal, go through it from the start. Of all the entries about the
// same thing, the last one counts.
//
// One entry:
//
//	bytes  what
//	4      how many bytes follow
//	4      checksum (CRC-32C) of the fields below
//	...    the fields; what they are is up to the owner of the journal
//
// Old entries pile up, because a change only adds. So when a journal has
// grown long, the broker starts it again with only the entries that count.

// tidyJournalAbove is how many bytes a journal may have before it is worth
// starting it again.
const tidyJournalAbove = 4 * 1024 * 1024

// journal is an open journal. It has one owner, for example the offset store.
//
// The owner has a lock of its own, and holds it while it changes something
// and calls add. That way the entries are in the file in the order in which
// the changes happened.
type journal struct {
	path        string
	syncWrites  bool                 // whether to wait for the disk at all, see makeSafe
	waitForDisk func(*os.File) error // syncs the file; tests put their own in its place

	// everything asks the owner for the entries that say how all things stand
	// now. It is called from add, so the owner's lock is held.
	everything func() []byte

	// The journal is started again when it is longer than tidyAbove bytes,
	// and also four times as long as it was after the last time.
	tidyAbove int64
	tidySize  int64

	mu     sync.Mutex // guards the fields below; always taken after the owner's lock
	file   *os.File
	size   int64 // how many bytes the file holds
	broken error // set when a write or a sync failed, see fail

	// The writes are counted, and the disk has confirmed the first "safe" of
	// them. (Positions in the file would not do: they change when the journal
	// is started again.)
	written int64
	safe    int64

	// One goroutine at a time waits for the disk, for itself and for everyone
	// whose entries are already written. See makeSafe.
	syncing      bool
	syncFinished *signal
}

// openJournal opens the journal at path. If there is none yet, it starts an
// empty one. It hands the fields of every entry to read, from the oldest entry
// to the newest.
func openJournal(path string, syncWrites bool, read func(fields *reader), everything func() []byte) (*journal, error) {
	os.Remove(path + unfinishedSuffix) // left over if the broker stopped while it started the journal again

	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	j := &journal{
		path:         path,
		syncWrites:   syncWrites,
		waitForDisk:  (*os.File).Sync,
		everything:   everything,
		tidyAbove:    tidyJournalAbove,
		file:         file,
		syncFinished: newSignal(),
	}
	if err := j.load(read); err != nil {
		j.file.Close()
		return nil, err
	}
	return j, nil
}

// load reads the file from the start, entry by entry.
//
// If the broker stopped in the middle of writing, the file ends with a piece
// of an entry. That piece is cut off: no client was told that the change was
// stored. An entry with a wrong checksum is cut off too, together with
// everything after it, because its length may be wrong as well.
func (j *journal) load(read func(fields *reader)) error {
	contents, err := os.ReadFile(j.path)
	if err != nil {
		return err
	}

	for {
		fields, used := decodeEntry(contents[j.size:])
		if used == 0 {
			break
		}
		read(fields)
		if fields.err != nil {
			break // not the fields that the owner expects
		}
		j.size += int64(used)
	}

	if j.size < int64(len(contents)) {
		log.Printf("%s: the bytes after position %d are not a valid entry, removing the last %d bytes",
			j.path, j.size, int64(len(contents))-j.size)
		if err := j.file.Truncate(j.size); err != nil {
			return err
		}
	}

	// As with the message logs: make sure the disk has everything we found
	// before anyone is told about it. And if the file is new, make sure that
	// its folder knows about it.
	if err := j.file.Sync(); err != nil {
		return err
	}
	if j.syncWrites {
		if err := syncDir(filepath.Dir(j.path)); err != nil {
			return err
		}
	}

	// Now is a good moment to drop the entries that newer ones have replaced.
	if current := j.everything(); int64(len(current)) < j.size {
		j.tidy(current)
	}
	j.tidySize = j.size
	return j.broken
}

// add writes entries to the end of the journal. When it returns, they are
// there if the broker crashes. They are there after a power cut only if
// makeSafe has been called as well.
func (j *journal) add(entries []byte) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	// This comes before the new entries are written, and not after. The owner
	// may be waiting for them to be stored before it changes its own state,
	// and then everything does not have them yet.
	if j.broken == nil && j.size > j.tidyAbove && j.size > 4*j.tidySize {
		j.tidy(j.everything())
	}
	if j.broken != nil {
		return j.broken
	}

	if _, err := j.file.WriteAt(entries, j.size); err != nil {
		return j.fail(err)
	}
	j.size += int64(len(entries))
	j.written++
	return nil
}

// makeSafe returns once the disk has everything that was added so far. Only
// then may a client be told that its change is stored.
//
// Waiting for the disk is slow, so it is shared, as in a partition's log (see
// makeSafe in log.go): while one goroutine waits for the disk, others go on
// adding entries, and then a single sync covers all of those at once. For
// this to work, the owner calls makeSafe without holding its own lock.
func (j *journal) makeSafe() error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if !j.syncWrites {
		return j.broken // we were told not to wait for the disk
	}

	upTo := j.written
	for j.safe < upTo {
		if j.broken != nil {
			return j.broken
		}

		if j.syncing {
			// Someone else is waiting for the disk. Their sync may have begun
			// before our entries were written, so it may not cover them. Wait
			// for it to finish, then look again.
			j.waitForSync()
			continue
		}

		// Nobody is syncing, so we do it, for everything written so far.
		j.syncing = true
		file, covered := j.file, j.written

		j.mu.Unlock() // let others add entries while we wait for the disk
		err := j.waitForDisk(file)
		j.mu.Lock()

		j.syncing = false
		if err != nil {
			j.fail(err)
		} else {
			j.safe = covered
		}
		j.syncFinished.announce()
	}
	return nil
}

// waitForSync waits until the sync that is running has finished. The caller
// holds the mutex, and has it again when waitForSync returns.
func (j *journal) waitForSync() {
	finished := j.syncFinished.wait()
	j.mu.Unlock()
	<-finished
	j.mu.Lock()
}

// tidy starts the journal again with only the given entries. If that does not
// work out, it goes on with the file it has, which is only longer than it
// needs to be. The caller holds the mutex.
func (j *journal) tidy(entries []byte) {
	if err := j.startAgain(entries); err != nil && j.broken == nil {
		log.Printf("%s: could not drop old entries: %v", j.path, err)
		j.tidySize = j.size / 2 // so that the next try is when the file is twice as long
	}
}

// startAgain replaces the file with one that holds only the given entries.
//
// The new file is built under another name and then renamed over the old one.
// A rename happens in one step, so whenever the broker stops there is one
// whole file: the old one or the new one.
func (j *journal) startAgain(entries []byte) error {
	for j.syncing {
		j.waitForSync() // a sync of the old file is running, so it cannot be closed yet
	}

	unfinished := j.path + unfinishedSuffix
	if err := writeAndSync(unfinished, entries); err != nil {
		os.Remove(unfinished)
		return err // the old file has not been touched
	}

	// A file that is open cannot be replaced on every operating system, so
	// the old one is closed first and the new one opened afterwards.
	j.file.Close()
	renameErr := os.Rename(unfinished, j.path)
	file, err := os.OpenFile(j.path, os.O_RDWR, 0o644)
	if err != nil {
		return j.fail(err)
	}
	j.file = file
	if renameErr != nil {
		os.Remove(unfinished)
		return renameErr // we are back on the old file, which is whole
	}

	j.size, j.tidySize = int64(len(entries)), int64(len(entries))
	if j.syncWrites {
		if err := syncDir(filepath.Dir(j.path)); err != nil {
			return j.fail(err)
		}
	}
	j.safe = j.written // the new file has it all, and the disk has the new file
	return nil
}

// fail records that writing went wrong. We no longer know what the end of the
// file looks like, so the journal takes no more entries. When the broker
// restarts, load checks the file and cuts off anything that is not a whole
// entry.
func (j *journal) fail(err error) error {
	if j.broken == nil {
		j.broken = fmt.Errorf("%s: writing failed, nothing more is stored in it until the broker restarts: %w", j.path, err)
		log.Print(j.broken)
	}
	return j.broken
}

// check returns what is wrong with the journal, or nil if it can be written.
func (j *journal) check() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.broken
}

func (j *journal) close() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.file.Close()
}

// writeAndSync creates a file with the given contents and waits for the disk
// to confirm them.
func writeAndSync(path string, contents []byte) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	_, err = file.Write(contents)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	return err
}

// encodeEntry makes an entry out of its fields.
func encodeEntry(fields []byte) []byte {
	var entry writer
	entry.int32(int32(4 + len(fields))) // the checksum and the fields
	entry.int32(int32(crc32.Checksum(fields, crc32c)))
	return append(entry.buf, fields...)
}

// decodeEntry reads the entry at the start of data. It returns the entry's
// fields, and how many bytes the whole entry takes. That is 0 if the bytes are
// not a whole, undamaged entry.
//
// An owner that finds more bytes than it has fields for leaves them alone. So
// a later version of the broker can add fields without this one taking its
// entries for damage.
func decodeEntry(data []byte) (fields *reader, used int) {
	r := &reader{buf: data}
	length := int(r.int32())
	if r.err != nil || length < 4 || length > len(r.buf) {
		return nil, 0
	}

	fields = &reader{buf: r.buf[:length]}
	checksum := uint32(fields.int32())
	if crc32.Checksum(fields.buf, crc32c) != checksum {
		return nil, 0
	}
	return fields, 4 + length
}
