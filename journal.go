package main

// Whatever the broker stores goes into one list first: every batch of
// messages, every new topic, every offset that a consumer group commits, and
// what share groups do with their messages. That list is the journal.
//
// Every change goes the same way:
//
//  1. It is written at the end of the journal, which is a file.
//  2. The broker waits until the disk has it. From then on the change counts.
//  3. It is carried out: a batch is added to the file of its partition, a new
//     topic to the list of topics, and so on. Then whoever asked for the
//     change gets an answer.
//
// If the broker is stopped somewhere in between, nothing is lost. At the next
// start it carries out what is in the journal, and is back where it was.
//
// This writes every message twice. It is worth it for three reasons:
//
//   - One wait for the disk is enough for everything that has come in,
//     whatever it is and whichever partition it is for. Before there was a
//     journal, every partition had to wait for a file of its own.
//   - Everything is in one order, so after a crash it all fits together. There
//     is no committed offset for a message that is gone.
//   - Brokers that carry out the same list end up with the same data. That is
//     how several brokers are going to keep copies of everything.
//
// # On disk
//
// The changes are numbered from 1. The journal is a chain of files, and each
// file is named after the first change in it:
//
//	data/
//	  orders-U0y8XYjNSeSI0zgHnZabaA/
//	    0.log
//	  ~checkpoint
//	  ~journal-00000000000000005000
//
// A change in a file:
//
//	bytes  what
//	4      how many bytes follow
//	4      checksum (CRC-32C) of the change
//	...    the change: one byte for its kind, then its fields (see storage.go)
//
// # Keeping it short
//
// A list that only grows would fill the disk one day, and it would take longer
// and longer to carry it out at the start. So when a file has become long, the
// broker makes a checkpoint: it writes down how everything stands after the
// last change so far (checkpoint.go). The changes up to that one are not
// needed any more. The journal goes on in a new file, and once the disk has
// the checkpoint, the old file is deleted.

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

const (
	// The name of a topic cannot contain "~", so none of these files can be
	// taken for a topic's folder.
	journalFilePrefix = "~journal-"

	// journalSize is how long a file of the journal gets, in megabytes,
	// before the broker makes a checkpoint. The flag -journal-size changes it.
	journalSize = 64

	// maxRound is about how many bytes of changes are written at once. If more
	// are in line, the rest has to wait for the next round. Otherwise a few
	// big requests could need a lot of memory, and hold up everyone else.
	maxRound = 16 * 1024 * 1024
)

// errJournalClosed is for a change that comes when the broker is stopping.
var errJournalClosed = errors.New("the journal is closed")

// journal is the list of changes, together with the goroutine that writes
// them down and carries them out.
type journal struct {
	dir         string
	syncWrites  bool                 // whether to wait for the disk (step 2 above)
	waitForDisk func(*os.File) error // syncs a file; tests put their own in its place

	// carryOut does what a change says (step 3 above). It is called for one
	// change after another, in the order of the journal. An error means that
	// the broker could not do it, for example because the disk is full.
	carryOut func(change []byte) (outcome, error)

	// takeCheckpoint notes how everything stands after the change with the
	// given number. It is called between two changes, so it has to be quick.
	// The function that it returns does the slow part, which is to store the
	// note on the disk. More changes are carried out in the meantime.
	takeCheckpoint func(number int64) (store func() error)

	mu              sync.Mutex
	inLine          []*pendingChange // the changes that wait to be written, in order
	arrived         *sync.Cond       // tells run that something is in line, or that it is time to stop
	closed          bool
	broken          error // set when something went wrong, see fail
	checkpointAfter int64 // how many bytes a file gets before it is time for a checkpoint
	checkpointing   bool  // whether a checkpoint is being stored

	// The fields below belong to the goroutine in run. Nobody else uses them
	// while it is running.
	file    *os.File // the last file in the chain, the one that is written to
	size    int64    // how many bytes it has
	next    int64    // the number of the next change
	entries []byte   // what write puts together; kept so that the next round can use the memory again

	stopped     chan struct{}  // closed when run has come to its end
	checkpoints sync.WaitGroup // counts the checkpoint that is being stored
}

// pendingChange is a change on its way through the journal.
type pendingChange struct {
	change   []byte
	checksum uint32
	lazy     bool // nobody waits for it, see addLazily

	finished chan struct{} // closed when it is known what came of the change
	outcome  outcome
	err      error
}

// outcome is what came of a change that has been carried out.
type outcome struct {
	number  int64 // for a batch the offset of its first message, for producer IDs the first of them
	refused error // why nothing was changed after all, for example: the topic exists already
}

// wait waits until the change has been carried out, and returns what came of
// it. An error means that the change was refused, or that the broker cannot
// store anything any more.
func (p *pendingChange) wait() (number int64, err error) {
	<-p.finished
	if p.err != nil {
		return 0, p.err
	}
	return p.outcome.number, p.outcome.refused
}

func newJournal(dir string, syncWrites bool) *journal {
	j := &journal{
		dir:             dir,
		syncWrites:      syncWrites,
		waitForDisk:     (*os.File).Sync,
		checkpointAfter: journalSize * 1024 * 1024,
		stopped:         make(chan struct{}),
	}
	j.arrived = sync.NewCond(&j.mu)
	return j
}

// ---- adding changes ----

// add puts a change in line for the journal, and returns at once. The caller
// then calls wait, to find out what came of it.
//
// Changes are written and carried out in the order in which they were added.
// So if changes have to stay in order, it is enough to hold a lock while
// adding them.
func (j *journal) add(change []byte) *pendingChange {
	return j.putInLine(&pendingChange{change: change})
}

// addLazily is for a change that nobody waits for, because it would do no harm
// if it got lost in a crash. It is written like any other change, but it is no
// reason to wait for the disk. The next change that somebody waits for does
// that for both.
func (j *journal) addLazily(change []byte) {
	j.putInLine(&pendingChange{change: change, lazy: true})
}

func (j *journal) putInLine(p *pendingChange) *pendingChange {
	p.checksum = crc32.Checksum(p.change, crc32c)
	p.finished = make(chan struct{})

	j.mu.Lock()
	defer j.mu.Unlock()

	if j.closed {
		p.err = errJournalClosed
		close(p.finished)
		return p
	}
	j.inLine = append(j.inLine, p)
	j.arrived.Signal()
	return p
}

// run writes down and carries out the changes that are added, round by round,
// until the journal is closed.
//
// While it waits for the disk, more changes get in line. The next round takes
// all of them at once, so they share the next wait. The busier the broker is,
// the more changes each wait covers.
func (j *journal) run() {
	defer close(j.stopped)
	for {
		round := j.nextRound()
		if len(round) == 0 {
			return // the journal has been closed
		}

		err := j.check()
		if err == nil {
			err = j.write(round)
		}
		for _, p := range round {
			if err == nil {
				p.outcome, err = j.carryOut(p.change)
			}
			if err != nil {
				// This change cannot be carried out, and so neither can
				// those after it.
				err = j.fail(err)
				p.err = err
			}
			close(p.finished)
		}

		if err == nil {
			j.checkpointIfLong()
		}
	}
}

// nextRound waits until there are changes in line, and takes them all, or as
// many as fit in a round. It returns none when the journal has been closed.
func (j *journal) nextRound() []*pendingChange {
	j.mu.Lock()
	defer j.mu.Unlock()

	for len(j.inLine) == 0 && !j.closed {
		j.arrived.Wait() // lets go of the lock while it waits
	}
	count, size := 0, 0
	for count < len(j.inLine) && size < maxRound {
		size += len(j.inLine[count].change)
		count++
	}
	round := j.inLine[:count]
	j.inLine = append([]*pendingChange(nil), j.inLine[count:]...)
	return round
}

// write adds changes to the end of the journal and waits until the disk has
// them, unless nobody asked for that.
func (j *journal) write(round []*pendingChange) error {
	j.entries = j.entries[:0]
	someoneWaits := false
	for _, p := range round {
		j.entries = appendEntry(j.entries, p.change, p.checksum)
		someoneWaits = someoneWaits || !p.lazy
	}
	if _, err := j.file.WriteAt(j.entries, j.size); err != nil {
		return err
	}
	j.size += int64(len(j.entries))
	j.next += int64(len(round))

	if !someoneWaits {
		return nil
	}
	return j.makeSafe()
}

// makeSafe waits until the disk has everything that is in the journal. With
// -fsync=false the broker was told not to wait, and makeSafe does nothing.
func (j *journal) makeSafe() error {
	if !j.syncWrites {
		return nil
	}
	return j.waitForDisk(j.file)
}

// fail records that something went wrong: with writing the journal, with
// carrying out a change, or with a checkpoint. From now on the broker stores
// nothing more, and everyone who asks for a change is told so.
//
// Going on would be wrong. After a failed write nobody knows how much of it is
// in the file, and a change may not be carried out if the one before it was
// not. When the broker is started again, it goes by what the disk has.
func (j *journal) fail(err error) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.broken == nil {
		j.broken = fmt.Errorf("the broker cannot store anything until it is started again: %w", err)
		log.Print(j.broken)
	}
	return j.broken
}

// check returns what is wrong with the journal, or nil if it takes changes.
func (j *journal) check() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.broken
}

// close finishes the changes that are in line, and closes the journal.
func (j *journal) close() {
	j.mu.Lock()
	j.closed = true
	j.arrived.Signal()
	j.mu.Unlock()

	<-j.stopped
	j.checkpoints.Wait()
	j.file.Close()
}

// ---- checkpoints ----

// checkpointIfLong makes a checkpoint if the file of the journal has become
// long. It notes how things stand now, lets the journal go on in a new file,
// and has the note stored in the background.
//
// While the last checkpoint is still being stored, there is no next one, and
// the file grows a little longer.
func (j *journal) checkpointIfLong() {
	j.mu.Lock()
	due := j.size >= j.checkpointAfter && !j.checkpointing
	if due {
		j.checkpointing = true
	}
	j.mu.Unlock()
	if !due {
		return
	}

	store := j.takeCheckpoint(j.next - 1)
	if err := j.goOnInNewFile(); err != nil {
		j.fail(err)
		return
	}
	stillNeeded := j.next // the changes from here on are not in the checkpoint

	j.checkpoints.Add(1)
	go func() {
		defer j.checkpoints.Done()
		if err := store(); err != nil {
			j.fail(fmt.Errorf("making a checkpoint: %w", err))
			return
		}
		j.deleteFilesBefore(stillNeeded)

		j.mu.Lock()
		j.checkpointing = false
		j.mu.Unlock()
	}()
}

// goOnInNewFile ends the file that the journal is in, and starts the next one.
func (j *journal) goOnInNewFile() error {
	// The old file has to be whole before there is a new one. Otherwise a power
	// cut could leave a gap between the two (see dropFiles).
	if err := j.makeSafe(); err != nil {
		return err
	}
	if err := j.file.Close(); err != nil {
		return err
	}
	return j.startFile()
}

// startFile adds a new, empty file to the chain. The next changes go there.
//
// There cannot be a file with that name yet. If there is one after all, it may
// be something that somebody needs, so startFile leaves it alone and fails.
func (j *journal) startFile() error {
	file, err := os.OpenFile(j.pathOf(j.next), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	j.file, j.size = file, 0
	if !j.syncWrites {
		return nil
	}
	return syncDir(j.dir)
}

// deleteFilesBefore deletes the files that end before the change with the
// given number. A checkpoint has made them superfluous.
func (j *journal) deleteFilesBefore(number int64) {
	files, err := j.files()
	for _, first := range files {
		if first < number && err == nil {
			err = os.Remove(j.pathOf(first))
		}
	}
	if err != nil {
		// This does no harm. The broker tries again at its next start.
		log.Printf("deleting an old file of the journal: %v", err)
	}
}

// ---- reading the journal at the start ----

// open reads the journal, and carries out every change in it that comes after
// the change with the given number: the one that the checkpoint was made
// after, or 0 if there is no checkpoint yet. It is called once, before run.
func (j *journal) open(checkpoint int64) error {
	j.next = checkpoint + 1

	// The broker may have been stopped after a checkpoint, and before it could
	// delete the old file. So files that begin before the checkpoint are passed
	// over, and deleted when all is well.
	files, err := j.files()
	if err != nil {
		return err
	}
	files = slices.DeleteFunc(files, func(first int64) bool { return first < j.next })

	if len(files) == 0 && checkpoint == 0 {
		// Nothing has ever been stored here. The disk has to have the name of
		// the first file in any case, also with -fsync=false. Otherwise a
		// power cut could leave a folder with messages and without a journal.
		if err := j.startFile(); err != nil {
			return err
		}
		return syncDir(j.dir)
	}
	if len(files) == 0 || files[0] != j.next {
		return fmt.Errorf("%s is missing: the file with the changes since the last checkpoint", j.pathOf(j.next))
	}

	for i, first := range files {
		if first != j.next {
			if err := j.dropFiles(files[i:]); err != nil {
				return err
			}
			break
		}
		if err := j.read(j.pathOf(first)); err != nil {
			return err
		}
	}
	if err := j.cutOff(); err != nil {
		return err
	}
	j.deleteFilesBefore(checkpoint + 1)
	return syncDir(j.dir)
}

// read carries out the changes in one file, up to the last whole one, and
// leaves the file open to be written to.
func (j *journal) read(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if j.file != nil {
		j.file.Close() // the file before this one
	}
	j.file, j.size = file, 0

	stat, err := file.Stat()
	if err != nil {
		return err
	}
	contents := bufio.NewReaderSize(file, 1024*1024)
	for {
		change, err := readEntry(contents, stat.Size()-j.size)
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}
		if change == nil {
			break
		}
		if _, err := j.carryOut(change); err != nil {
			return fmt.Errorf("%s: carrying out change %d: %w", path, j.next, err)
		}
		j.size += entryHeaderSize + int64(len(change))
		j.next++
	}

	// The last changes may have been written just before the broker stopped,
	// without the disk ever confirming them. Wait for that now, before anyone
	// is told about them.
	return j.waitForDisk(file)
}

// cutOff removes what comes after the last whole change. It is called when all
// files have been read, for the last of them.
//
// If the broker was stopped while it was writing, the file ends with a piece
// of a change. Nobody was told that this change was stored. A change with a
// wrong checksum is cut off too, together with everything after it, because
// its length may be wrong as well.
func (j *journal) cutOff() error {
	stat, err := j.file.Stat()
	if err != nil || stat.Size() == j.size {
		return err
	}
	log.Printf("%s: the bytes after position %d are not a whole change, removing the last %d bytes",
		j.file.Name(), j.size, stat.Size()-j.size)
	return j.file.Truncate(j.size)
}

// dropFiles is called when the next file does not go on where the last one
// ends, because the last one has lost its end.
//
// A power cut can do that if the broker does not wait for the disk: the
// journal goes on in a new file, and the disk does not have all of the old one
// yet. The new file is of no use then, because changes before it are lost.
//
// If the broker does wait for the disk, a power cut cannot do that. Then
// changes that somebody relies on are damaged, and a person has to look at it.
// The files stay as they are.
func (j *journal) dropFiles(files []int64) error {
	if j.syncWrites {
		return fmt.Errorf("%s ends with change %d, and the next file starts with change %d: the disk has damaged the journal. "+
			"If the broker ran with -fsync=false and the power was cut, start it with -fsync=false once more: it then goes on without the changes that are lost",
			j.file.Name(), j.next-1, files[0])
	}
	for _, first := range files {
		log.Printf("%s: changes before this file are lost, so the file is of no use and is deleted", j.pathOf(first))
		if err := os.Remove(j.pathOf(first)); err != nil {
			return err
		}
	}
	return nil
}

// ---- files and entries ----

// pathOf returns the path of the file that starts with the given change.
func (j *journal) pathOf(first int64) string {
	return filepath.Join(j.dir, fmt.Sprintf("%s%020d", journalFilePrefix, first))
}

// files returns the files of the journal in order, each as the number of its
// first change.
func (j *journal) files() ([]int64, error) {
	entries, err := os.ReadDir(j.dir)
	if err != nil {
		return nil, err
	}
	var files []int64
	for _, entry := range entries {
		number, isJournal := strings.CutPrefix(entry.Name(), journalFilePrefix)
		first, err := strconv.ParseInt(number, 10, 64)
		if isJournal && err == nil {
			files = append(files, first)
		}
	}
	slices.Sort(files)
	return files, nil
}

// entryHeaderSize is what stands in front of every change: 4 bytes for the
// length and 4 for the checksum.
const entryHeaderSize = 8

// appendEntry adds a change to a list of entries.
func appendEntry(entries, change []byte, checksum uint32) []byte {
	entries = binary.BigEndian.AppendUint32(entries, uint32(4+len(change)))
	entries = binary.BigEndian.AppendUint32(entries, checksum)
	return append(entries, change...)
}

// readEntry reads one entry and returns the change in it. left is how many
// bytes there are from here to the end of the file. If those do not start with
// a whole, undamaged entry, readEntry returns nil.
func readEntry(contents io.Reader, left int64) ([]byte, error) {
	if left < entryHeaderSize {
		return nil, nil
	}
	header := make([]byte, entryHeaderSize)
	if _, err := io.ReadFull(contents, header); err != nil {
		return nil, err
	}
	length := int64(binary.BigEndian.Uint32(header[0:4])) - 4
	checksum := binary.BigEndian.Uint32(header[4:8])
	if length < 1 || length > left-entryHeaderSize {
		return nil, nil // a change has at least the byte for its kind
	}

	change := make([]byte, length)
	if _, err := io.ReadFull(contents, change); err != nil {
		return nil, err
	}
	if crc32.Checksum(change, crc32c) != checksum {
		return nil, nil
	}
	return change, nil
}
