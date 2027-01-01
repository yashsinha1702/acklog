package main

// A partition's messages live in one file: the record batches that producers
// sent, one after another, in the order they arrived. Nothing in the file is
// ever changed. New batches go on the end. That is the "log" in acklog.
//
// A batch gets here through the journal (journal.go), and only after the disk
// has it there. That makes things easy for the log:
//
//   - It never waits for the disk when it writes a batch. If the batch gets
//     lost here, the journal still has it.
//   - Whatever is in the log can be shown to consumers. They never read a
//     message that a power cut then takes away.

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
)

// errOffsetOutOfRange is what read returns for an offset the log does not
// hold: one below 0, or beyond the newest message.
var errOffsetOutOfRange = errors.New("the offset is outside the log")

// partitionLog is the file behind one partition.
type partitionLog struct {
	path        string
	waitForDisk func(*os.File) error // syncs the file; tests put their own in its place

	// While consumers read, new batches arrive. They all come from one goroutine,
	// and it is the only one that changes the fields below, except for safe. It holds
	// the mutex then, and so does everyone else who looks at them.
	//
	// Nobody holds it while the disk works. A disk can take its time, and a
	// consumer that wants something else should not have to wait for that.
	mu         sync.Mutex
	file       *os.File // nil until there is something to write
	size       int64    // how many bytes the file holds
	safe       int64    // how many of these the disk has for sure, see portions.go
	nextOffset int64    // the offset the next message will get

	// Where each batch starts in the file, in order. A consumer asks for
	// messages by offset, and this list turns an offset into a place in the
	// file. It is kept in memory and built again each time the file is opened.
	batches []batchPosition

	// The last batches of each producer that numbers its batches, for telling
	// when a batch is sent twice. See producers.go. Like the list above, this
	// is kept in memory and built again each time the file is opened.
	producers producerTable
}

// batchPosition says where one batch is.
type batchPosition struct {
	baseOffset int64 // the offset of its first message
	position   int64 // where it starts in the file
}

// newPartitionLog returns the log of a partition that has no messages yet. The
// file is made when the first ones arrive.
func newPartitionLog(path string) *partitionLog {
	return &partitionLog{path: path, waitForDisk: syncFile, producers: producerTable{}}
}

// openPartitionLog opens the log of a partition that has messages. size is how
// many bytes of its file the checkpoint speaks for (checkpoint.go).
//
// The file can be longer, because more batches were added after the checkpoint.
// Nobody looks at those here. The journal has them too, and when they come
// again from there, they are written over what is in the file.
//
// The disk has confirmed the first size bytes. If they are not there any more,
// or are not what they should be, the disk has damaged messages that somebody
// relies on. Then the broker does not start: a person has to look at it.
func openPartitionLog(path string, size int64) (*partitionLog, error) {
	l := newPartitionLog(path)
	if size == 0 {
		return l, nil
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	l.file = file
	if err := l.load(size); err != nil {
		file.Close()
		return nil, fmt.Errorf("%s: stored messages are damaged: %w", path, err)
	}
	l.safe = size
	return l, nil
}

// load reads the first size bytes of the file, to find out where each batch
// starts and what each producer stored last.
func (l *partitionLog) load(size int64) error {
	stat, err := l.file.Stat()
	if err != nil {
		return err
	}
	if stat.Size() < size {
		return fmt.Errorf("the file has %d bytes, and it should have %d", stat.Size(), size)
	}
	contents := bufio.NewReaderSize(io.NewSectionReader(l.file, 0, size), int(min(size, 256*1024)))
	return l.takeIn(contents, size)
}

// takeIn reads the batches that are in the file already, until the log is this long.
func (l *partitionLog) takeIn(batches io.Reader, size int64) error {
	for l.size < size {
		if err := l.takeNext(batches, size, false); err != nil {
			return err
		}
	}
	return nil
}

// takeNext reads the next batch for a log that is going to be this long. It comes out
// of the log's own file, or from another broker (copy.go). In the second case it has
// to be written as well.
func (l *partitionLog) takeNext(batches io.Reader, size int64, write bool) error {
	batch, err := readBatch(batches, size-l.size)
	if err != nil {
		return err
	}
	info, err := checkBatch(batch)
	if err == nil && info.baseOffset != l.nextOffset {
		err = fmt.Errorf("it says that it starts at offset %d", info.baseOffset)
	}
	if err != nil {
		return fmt.Errorf("the batch at offset %d, position %d of the file: %w", l.nextOffset, l.size, err)
	}
	if write {
		return l.write(batch, info)
	}
	l.note(info, int64(len(batch)))
	return nil
}

// cutOff removes whatever is in the file behind the last batch. This is at the
// start of the broker, when the journal has been carried out.
func (l *partitionLog) cutOff() error {
	if l.file != nil {
		return l.file.Truncate(l.size)
	}
	// There are no messages. There can be a file all the same, if the broker was
	// stopped before it had written down what the file is for.
	if err := os.Remove(l.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// note takes a batch that is now at the end of the file into the lists.
func (l *partitionLog) note(info batchInfo, length int64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.batches = append(l.batches, batchPosition{baseOffset: l.nextOffset, position: l.size})
	l.producers.remember(info, l.nextOffset)
	l.size += length
	l.nextOffset += info.messages
}

// readBatch reads the next batch. left is how many bytes there are from here on.
// It returns nil if those cannot begin with a whole batch.
func readBatch(batches io.Reader, left int64) ([]byte, error) {
	if left < batchHeaderSize {
		return nil, nil
	}
	header := make([]byte, batchHeaderSize)
	if _, err := io.ReadFull(batches, header); err != nil {
		return nil, err
	}

	// Bytes 8-11 of the header say how long the rest of the batch is.
	length := batchLengthCountsFrom + int64(int32(binary.BigEndian.Uint32(header[8:12])))
	if length < batchHeaderSize || length > left {
		return nil, nil
	}

	batch := append(make([]byte, 0, length), header...)[:length]
	if _, err := io.ReadFull(batches, batch[batchHeaderSize:]); err != nil {
		return nil, err
	}
	return batch, nil
}

// append adds one batch to the end of the log and returns the offset that its
// first message got. The batch must have passed checkBatch, and info is what
// checkBatch said about it.
//
// A batch that its producer already sent is not written a second time. append
// then returns the offset that the first copy got. A batch that arrives out
// of order is refused with errOutOfOrderSequence or errOldProducerEpoch. See
// producers.go for both.
func (l *partitionLog) append(batch []byte, info batchInfo) (int64, error) {
	if baseOffset, found := l.producers.findRepeat(info); found {
		return baseOffset, nil
	}
	if err := l.producers.check(info); err != nil {
		return 0, err
	}

	// Fill in the two fields that only the broker knows. Neither is covered by
	// the batch's checksum.
	baseOffset := l.nextOffset
	binary.BigEndian.PutUint64(batch[0:8], uint64(baseOffset))
	binary.BigEndian.PutUint32(batch[12:16], 0) // partition leader epoch

	return baseOffset, l.write(batch, info)
}

// write puts a batch at the end of the file, and then into the lists.
func (l *partitionLog) write(batch []byte, info batchInfo) error {
	if l.file == nil {
		if err := l.makeFile(); err != nil {
			return err
		}
	}
	if _, err := writeAt(l.file, batch, l.size); err != nil {
		return err
	}
	l.note(info, int64(len(batch)))
	return nil
}

// makeFile makes the file for the first batch, and the folder of the topic if
// it is not there yet.
//
// There can be a file already, with something in it that nobody looks at: a
// copy that was given up again, for example (copy.go). It is written over.
func (l *partitionLog) makeFile() error {
	if err := os.MkdirAll(filepath.Dir(l.path), 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(l.path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.file = file
	return nil
}

// hasPortion says whether the disk does not have so much of the file yet that it is time
// for a portion (portions.go).
func (l *partitionLog) hasPortion() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size-l.safe >= portionSize
}

// makeSafe waits until the disk has everything that is in the file now. More can be added
// in the meantime, and the disk may or may not have that. The store of the topics calls
// this, for one file at a time.
func (l *partitionLog) makeSafe() error {
	l.mu.Lock()
	file, size, safe := l.file, l.size, l.safe
	l.mu.Unlock()
	if safe == size {
		return nil
	}

	if err := l.waitForDisk(file); err != nil {
		return err
	}
	if safe == 0 {
		// The file may be new, and then the folder has to know it.
		if err := syncDir(filepath.Dir(l.path)); err != nil {
			return err
		}
	}

	// Only now others can rely on it.
	l.mu.Lock()
	defer l.mu.Unlock()
	l.safe = max(l.safe, size)
	return nil
}

// read returns the batches from the one that holds the given offset onward:
// as many whole batches as fit in maxBytes. It also returns the offset after
// the last message, which tells a consumer how far behind it is.
//
// The first batch may be bigger than maxBytes. With atLeastOne it is returned
// anyway, so that a consumer can never get stuck in front of a big batch.
//
// No batches come back when the offset is the one after the last message: the
// consumer has read everything there is.
func (l *partitionLog) read(offset int64, maxBytes int, atLeastOne bool) ([]byte, int64, error) {
	start, end, nextOffset, err := l.find(offset, maxBytes, atLeastOne)
	if err != nil || start == end {
		return nil, nextOffset, err
	}

	// The reading itself is done without holding the lock, so that a producer
	// can add to the end of the file in the meantime.
	batches, err := l.readBytes(start, end)
	return batches, nextOffset, err
}

// find works out which part of the file read should return: the bytes from
// start up to end.
func (l *partitionLog) find(offset int64, maxBytes int, atLeastOne bool) (start, end, nextOffset int64, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if offset < 0 || offset > l.nextOffset {
		return 0, 0, l.nextOffset, errOffsetOutOfRange
	}
	if offset == l.nextOffset {
		return 0, 0, l.nextOffset, nil
	}

	// The batch that holds the offset is the last one that starts at or
	// before it. The list is sorted, so a binary search finds it.
	first := sort.Search(len(l.batches), func(i int) bool { return l.batches[i].baseOffset > offset }) - 1
	start = l.batches[first].position
	end = start

	for i := first; i < len(l.batches); i++ {
		endOfBatch := l.size
		if i+1 < len(l.batches) {
			endOfBatch = l.batches[i+1].position
		}
		fits := endOfBatch-start <= int64(maxBytes)
		if !fits && !(i == first && atLeastOne) {
			break
		}
		end = endOfBatch
	}
	return start, end, l.nextOffset, nil
}

// span finds the batches that hold the messages from offset first to offset
// last: where they start in the file, and where they end. Share groups use
// it, because they hand out messages by offset and not by position in the
// file (see share_fetch.go).
//
// If the batches are more than maxBytes, span stops after the last batch that
// fits. With atLeastOne it never stops before the first batch, however big
// that is. covered is the offset of the last message in the batches it found.
// When it found none, start and end are the same.
func (l *partitionLog) span(first, last int64, maxBytes int, atLeastOne bool) (start, end, covered int64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if first < 0 || first >= l.nextOffset || last < first {
		return 0, 0, first - 1
	}

	// The batch that holds an offset is the last one that starts at or
	// before it.
	i := sort.Search(len(l.batches), func(i int) bool { return l.batches[i].baseOffset > first }) - 1
	start = l.batches[i].position
	end, covered = start, first-1

	for ; i < len(l.batches) && l.batches[i].baseOffset <= last; i++ {
		endOfBatch, nextOffset := l.size, l.nextOffset
		if i+1 < len(l.batches) {
			endOfBatch, nextOffset = l.batches[i+1].position, l.batches[i+1].baseOffset
		}
		fits := endOfBatch-start <= int64(maxBytes)
		if !fits && !(end == start && atLeastOne) {
			break
		}
		end, covered = endOfBatch, nextOffset-1
	}
	return start, end, covered
}

// readBytes returns the piece of the file from start up to end. Bytes that
// are in the file never change, so this needs no lock.
func (l *partitionLog) readBytes(start, end int64) ([]byte, error) {
	piece := make([]byte, end-start)
	if _, err := l.file.ReadAt(piece, start); err != nil {
		return nil, err
	}
	return piece, nil
}

// end returns the offset after the last message. It is where a consumer that
// has read everything waits.
func (l *partitionLog) end() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.nextOffset
}

// length returns how many bytes the file has.
func (l *partitionLog) length() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size
}

// ---- getting a copy ----

// clone returns another log for the same file. It is for a copy that is on its
// way (copy.go): the clone gets the new batches, and nobody sees them in this log
// before the copy is complete.
//
// Both can write to the file at the same time. They cannot disagree about what
// is in it, because it is the same on all brokers.
func (l *partitionLog) clone() *partitionLog {
	l.mu.Lock()
	defer l.mu.Unlock()

	c := newPartitionLog(l.path)
	c.waitForDisk = l.waitForDisk
	c.file, c.size, c.safe, c.nextOffset = l.file, l.size, l.safe, l.nextOffset
	c.batches = slices.Clip(l.batches) // so the next one goes into a list of its own
	for id, p := range l.producers {
		c.producers[id] = &producerState{epoch: p.epoch, batches: slices.Clone(p.batches)}
	}
	return c
}

// salvage takes in what is in the file already. That is from a copy that this
// broker was getting when it was stopped. The batches have checksums and offsets,
// so it is easy to see where the good part ends. What comes behind that is
// written over, and in the end cutOff removes the rest.
func (l *partitionLog) salvage(closing <-chan struct{}) error {
	file, err := os.OpenFile(l.path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	l.file = file // l.safe stays 0, because nobody knows whether the disk has any of it
	l.takeIn(bufio.NewReaderSize(untilClosed{file, closing}, 256*1024), stat.Size())
	return nil
}

// untilClosed reads until the broker is closed.
type untilClosed struct {
	io.Reader
	closing <-chan struct{}
}

func (r untilClosed) Read(p []byte) (int, error) {
	if isClosed(r.closing) {
		return 0, os.ErrClosed
	}
	return r.Reader.Read(p)
}

// become is called when the copy is complete. The log goes on where its clone is
// now, and the clone is not used any more.
func (l *partitionLog) become(c *partitionLog) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.file == nil {
		l.file = c.file
	} else if l.file != c.file {
		c.file.Close() // there was no file at first, and then each of them has opened it
	}
	l.size, l.safe, l.nextOffset = c.size, c.safe, c.nextOffset
	l.batches, l.producers = c.batches, c.producers
}

// close closes the file.
func (l *partitionLog) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file != nil {
		l.file.Close()
	}
}
