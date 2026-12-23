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
// it. That file is a state file.
//
// A state file is a list of entries. An entry says how things stand with one
// partition for one group. When that changes, an entry with the new state is
// added at the end, and nothing that is already in the file is touched. To
// read a state file, go through it from the start. Of all the entries about the
// same thing, the last one counts.
//
// One entry:
//
//	bytes  what
//	4      how many bytes follow
//	4      checksum (CRC-32C) of the fields below
//	...    the fields; what they are is up to the owner of the state file
//
// Old entries pile up, because a change only adds. So when a state file has
// grown long, the broker starts it again with only the entries that count.

// tidyStateFileAbove is how many bytes a state file may have before it is worth
// starting it again.
const tidyStateFileAbove = 4 * 1024 * 1024

// stateFile is an open state file. It has one owner, for example the offset
// store.
//
// The owner has a lock of its own, and holds it while it changes something
// and calls add. That way the entries are in the file in the order in which
// the changes happened.
type stateFile struct {
	path        string
	syncWrites  bool                 // whether to wait for the disk at all, see makeSafe
	waitForDisk func(*os.File) error // syncs the file; tests put their own in its place

	// everything asks the owner for the entries that say how all things stand
	// now. It is called from add, so the owner's lock is held.
	everything func() []byte

	// The state file is started again when it is longer than tidyAbove bytes,
	// and also four times as long as it was after the last time.
	tidyAbove int64
	tidySize  int64

	mu     sync.Mutex // guards the fields below; always taken after the owner's lock
	file   *os.File
	size   int64 // how many bytes the file holds
	broken error // set when a write or a sync failed, see fail

	// The writes are counted, and the disk has confirmed the first "safe" of
	// them. (Positions in the file would not do: they change when the state file
	// is started again.)
	written int64
	safe    int64

	// One goroutine at a time waits for the disk, for itself and for everyone
	// whose entries are already written. See makeSafe.
	syncing      bool
	syncFinished *signal
}

// openStateFile opens the state file at path. If there is none yet, it starts an
// empty one. It hands the fields of every entry to read, from the oldest entry
// to the newest.
func openStateFile(path string, syncWrites bool, read func(fields *reader), everything func() []byte) (*stateFile, error) {
	os.Remove(path + unfinishedSuffix) // left over if the broker stopped while it started the state file again

	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	f := &stateFile{
		path:         path,
		syncWrites:   syncWrites,
		waitForDisk:  (*os.File).Sync,
		everything:   everything,
		tidyAbove:    tidyStateFileAbove,
		file:         file,
		syncFinished: newSignal(),
	}
	if err := f.load(read); err != nil {
		f.file.Close()
		return nil, err
	}
	return f, nil
}

// load reads the file from the start, entry by entry.
//
// If the broker stopped in the middle of writing, the file ends with a piece
// of an entry. That piece is cut off: no client was told that the change was
// stored. An entry with a wrong checksum is cut off too, together with
// everything after it, because its length may be wrong as well.
func (f *stateFile) load(read func(fields *reader)) error {
	contents, err := os.ReadFile(f.path)
	if err != nil {
		return err
	}

	for {
		fields, used := decodeEntry(contents[f.size:])
		if used == 0 {
			break
		}
		read(fields)
		if fields.err != nil {
			break // not the fields that the owner expects
		}
		f.size += int64(used)
	}

	if f.size < int64(len(contents)) {
		log.Printf("%s: the bytes after position %d are not a valid entry, removing the last %d bytes",
			f.path, f.size, int64(len(contents))-f.size)
		if err := f.file.Truncate(f.size); err != nil {
			return err
		}
	}

	// As with the message logs: make sure the disk has everything we found
	// before anyone is told about it. And if the file is new, make sure that
	// its folder knows about it.
	if err := f.file.Sync(); err != nil {
		return err
	}
	if f.syncWrites {
		if err := syncDir(filepath.Dir(f.path)); err != nil {
			return err
		}
	}

	// Now is a good moment to drop the entries that newer ones have replaced.
	if current := f.everything(); int64(len(current)) < f.size {
		f.tidy(current)
	}
	f.tidySize = f.size
	return f.broken
}

// add writes entries to the end of the state file. When it returns, they are
// there if the broker crashes. They are there after a power cut only if
// makeSafe has been called as well.
func (f *stateFile) add(entries []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	// This comes before the new entries are written, and not after. The owner
	// may be waiting for them to be stored before it changes its own state,
	// and then everything does not have them yet.
	if f.broken == nil && f.size > f.tidyAbove && f.size > 4*f.tidySize {
		f.tidy(f.everything())
	}
	if f.broken != nil {
		return f.broken
	}

	if _, err := f.file.WriteAt(entries, f.size); err != nil {
		return f.fail(err)
	}
	f.size += int64(len(entries))
	f.written++
	return nil
}

// makeSafe returns once the disk has everything that was added so far. Only
// then may a client be told that its change is stored.
//
// Waiting for the disk is slow, so it is shared, as in a partition's log (see
// makeSafe in log.go): while one goroutine waits for the disk, others go on
// adding entries, and then a single sync covers all of those at once. For
// this to work, the owner calls makeSafe without holding its own lock.
func (f *stateFile) makeSafe() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if !f.syncWrites {
		return f.broken // we were told not to wait for the disk
	}

	upTo := f.written
	for f.safe < upTo {
		if f.broken != nil {
			return f.broken
		}

		if f.syncing {
			// Someone else is waiting for the disk. Their sync may have begun
			// before our entries were written, so it may not cover them. Wait
			// for it to finish, then look again.
			f.waitForSync()
			continue
		}

		// Nobody is syncing, so we do it, for everything written so far.
		f.syncing = true
		file, covered := f.file, f.written

		f.mu.Unlock() // let others add entries while we wait for the disk
		err := f.waitForDisk(file)
		f.mu.Lock()

		f.syncing = false
		if err != nil {
			f.fail(err)
		} else {
			f.safe = covered
		}
		f.syncFinished.announce()
	}
	return nil
}

// waitForSync waits until the sync that is running has finished. The caller
// holds the mutex, and has it again when waitForSync returns.
func (f *stateFile) waitForSync() {
	finished := f.syncFinished.wait()
	f.mu.Unlock()
	<-finished
	f.mu.Lock()
}

// tidy starts the state file again with only the given entries. If that does not
// work out, it goes on with the file it has, which is only longer than it
// needs to be. The caller holds the mutex.
func (f *stateFile) tidy(entries []byte) {
	if err := f.startAgain(entries); err != nil && f.broken == nil {
		log.Printf("%s: could not drop old entries: %v", f.path, err)
		f.tidySize = f.size / 2 // so that the next try is when the file is twice as long
	}
}

// startAgain replaces the file with one that holds only the given entries.
//
// The new file is built under another name and then renamed over the old one.
// A rename happens in one step, so whenever the broker stops there is one
// whole file: the old one or the new one.
func (f *stateFile) startAgain(entries []byte) error {
	for f.syncing {
		f.waitForSync() // a sync of the old file is running, so it cannot be closed yet
	}

	unfinished := f.path + unfinishedSuffix
	if err := writeAndSync(unfinished, entries); err != nil {
		os.Remove(unfinished)
		return err // the old file has not been touched
	}

	// A file that is open cannot be replaced on every operating system, so
	// the old one is closed first and the new one opened afterwards.
	f.file.Close()
	renameErr := os.Rename(unfinished, f.path)
	file, err := os.OpenFile(f.path, os.O_RDWR, 0o644)
	if err != nil {
		return f.fail(err)
	}
	f.file = file
	if renameErr != nil {
		os.Remove(unfinished)
		return renameErr // we are back on the old file, which is whole
	}

	f.size, f.tidySize = int64(len(entries)), int64(len(entries))
	if f.syncWrites {
		if err := syncDir(filepath.Dir(f.path)); err != nil {
			return f.fail(err)
		}
	}
	f.safe = f.written // the new file has it all, and the disk has the new file
	return nil
}

// fail records that writing went wrong. We no longer know what the end of the
// file looks like, so the state file takes no more entries. When the broker
// restarts, load checks the file and cuts off anything that is not a whole
// entry.
func (f *stateFile) fail(err error) error {
	if f.broken == nil {
		f.broken = fmt.Errorf("%s: writing failed, nothing more is stored in it until the broker restarts: %w", f.path, err)
		log.Print(f.broken)
	}
	return f.broken
}

// check returns what is wrong with the state file, or nil if it can be written.
func (f *stateFile) check() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.broken
}

func (f *stateFile) close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.file.Close()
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
