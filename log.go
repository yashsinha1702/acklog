package main

// A partition's messages live in one file: the record batches that producers
// sent, one after another, in the order they arrived. Nothing in the file is
// ever changed. New batches go on the end. That is the "log" in acklog.

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"sync"
)

// errOffsetOutOfRange is what read returns for an offset the log does not
// hold: one below 0, or beyond the newest message.
var errOffsetOutOfRange = errors.New("the offset is outside the log")

// partitionLog is the file behind one partition.
type partitionLog struct {
	path        string
	syncWrites  bool         // wait for the disk to confirm each write before reporting it done
	waitForDisk func() error // the file's Sync, except in tests

	// Two producers can send to the same partition at the same moment, and
	// their batches must go into the file one after the other. The mutex lets
	// one goroutine at a time use the fields below.
	mu     sync.Mutex
	file   *os.File
	broken error // set when a write or a sync failed, see fail

	// What is written: the whole file, whether or not the disk has confirmed
	// it yet.
	writtenSize   int64 // how many bytes the file holds
	writtenOffset int64 // the offset the next message will get

	// Where each batch starts in the file, in order. A consumer asks for
	// messages by offset, and this list turns an offset into a place in the
	// file. It is kept in memory and built again each time the file is opened.
	batches []batchPosition

	// The last batches of each producer that numbers its batches, for telling
	// when a batch is sent twice. See producers.go. Like the list above, this
	// is kept in memory and built again each time the file is opened.
	producers producerTable

	// What is safe: the first part of the file, which the disk has confirmed.
	// Producers are told about their messages, and consumers are shown them,
	// only once they are in this part. With syncWrites off, everything that
	// is written counts as safe.
	safeSize    int64 // how many bytes are safe
	safeOffset  int64 // the offset after the last safe message
	safeBatches int   // how many of the batches are safe

	// One goroutine at a time waits for the disk, for itself and for everyone
	// whose batch is already written. See makeSafe.
	syncing      bool
	syncFinished *signal
}

// batchPosition says where one batch is.
type batchPosition struct {
	baseOffset int64 // the offset of its first message
	position   int64 // where it starts in the file
}

// openPartitionLog opens the file of an existing partition and works out where
// its log ends.
func openPartitionLog(path string, syncWrites bool) (*partitionLog, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}

	l := &partitionLog{
		path:         path,
		syncWrites:   syncWrites,
		waitForDisk:  file.Sync,
		file:         file,
		producers:    producerTable{},
		syncFinished: newSignal(),
	}
	if err := l.recover(); err != nil {
		file.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return l, nil
}

// recover reads the file from the start, batch by batch, to find out how many
// bytes and how many messages it holds, and what each producer stored last.
//
// If the broker stopped in the middle of writing a batch, the file ends with a
// piece of a batch. That piece is cut off. The producer was never told that
// the batch was stored, so nothing that was promised is lost.
//
// A batch whose checksum is wrong is cut off as well, together with everything
// after it. That can only happen if the disk lost or changed data, and the
// broker will not hand out messages it cannot trust.
func (l *partitionLog) recover() error {
	stat, err := l.file.Stat()
	if err != nil {
		return err
	}
	fileSize := stat.Size()

	for {
		batch, err := readBatchAt(l.file, l.writtenSize, fileSize)
		if err != nil {
			return err
		}
		if batch == nil {
			break // what is left cannot be a whole batch
		}
		info, problem := checkBatch(batch)
		if problem != nil || info.baseOffset != l.writtenOffset {
			break // the batch is damaged
		}
		l.batches = append(l.batches, batchPosition{baseOffset: info.baseOffset, position: l.writtenSize})
		l.producers.remember(info, info.baseOffset)
		l.writtenSize += int64(len(batch))
		l.writtenOffset += info.messages
	}

	if l.writtenSize < fileSize {
		log.Printf("%s: the bytes after position %d are not a valid batch, removing the last %d bytes",
			l.path, l.writtenSize, fileSize-l.writtenSize)
		if err := l.file.Truncate(l.writtenSize); err != nil {
			return err
		}
	}

	// The last batches may have been written just before the broker stopped,
	// without the disk ever confirming them. Wait for the disk once now, so
	// that everything in the file is safe before consumers are shown it.
	if err := l.waitForDisk(); err != nil {
		return err
	}
	l.safeSize, l.safeOffset, l.safeBatches = l.writtenSize, l.writtenOffset, len(l.batches)
	return nil
}

// readBatchAt reads the batch that starts at the given position in the file.
// It returns nil if the bytes from there to the end of the file cannot be one
// whole batch.
func readBatchAt(file *os.File, position, fileSize int64) ([]byte, error) {
	if fileSize-position < batchHeaderSize {
		return nil, nil
	}
	header := make([]byte, batchHeaderSize)
	if _, err := file.ReadAt(header, position); err != nil {
		return nil, err
	}

	// Bytes 8-11 of the header say how long the rest of the batch is.
	length := batchLengthCountsFrom + int64(int32(binary.BigEndian.Uint32(header[8:12])))
	if length < batchHeaderSize || length > fileSize-position {
		return nil, nil
	}

	batch := make([]byte, length)
	if _, err := file.ReadAt(batch, position); err != nil {
		return nil, err
	}
	return batch, nil
}

// append writes one batch to the end of the log and returns the offset that
// its first message got. The batch must have passed checkBatch, and info is
// what checkBatch said about it.
//
// A batch that its producer already sent is not written a second time. append
// then returns the offset that the first copy got. A batch that arrives out
// of order is refused with errOutOfOrderSequence or errOldProducerEpoch. See
// producers.go for both.
//
// With syncWrites on, it returns only when the batch is safely on the disk.
func (l *partitionLog) append(batch []byte, info batchInfo) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.broken != nil {
		return 0, l.broken
	}

	if baseOffset, found := l.producers.findRepeat(info); found {
		// The first copy is somewhere in what is written, but the disk may
		// not have confirmed it yet. Once all that is written is safe, the
		// first copy is too, and only then may the producer hear "stored".
		if err := l.makeSafe(l.writtenSize); err != nil {
			return 0, err
		}
		return baseOffset, nil
	}
	if err := l.producers.check(info); err != nil {
		return 0, err
	}

	// Fill in the two fields that only the broker knows. Neither is covered by
	// the batch's checksum.
	baseOffset := l.writtenOffset
	binary.BigEndian.PutUint64(batch[0:8], uint64(baseOffset))
	binary.BigEndian.PutUint32(batch[12:16], 0) // partition leader epoch

	if _, err := l.file.WriteAt(batch, l.writtenSize); err != nil {
		return 0, l.fail(err)
	}
	l.batches = append(l.batches, batchPosition{baseOffset: baseOffset, position: l.writtenSize})
	l.producers.remember(info, baseOffset)
	l.writtenSize += int64(len(batch))
	l.writtenOffset += info.messages

	if err := l.makeSafe(l.writtenSize); err != nil {
		return 0, err
	}
	return baseOffset, nil
}

// makeSafe returns once the file is safely stored up to the given size. The
// caller holds the mutex.
//
// "Written" only means the operating system has the bytes in memory. They are
// safe after a sync, which waits until they are on the disk itself. A sync is
// slow, so writers share them: while one writer waits for the disk, the others
// go on writing, and then a single sync covers all of their batches at once.
// The busier the partition, the more batches each sync covers.
func (l *partitionLog) makeSafe(upTo int64) error {
	if !l.syncWrites {
		// We were told not to wait for the disk, so written counts as safe.
		l.safeSize, l.safeOffset, l.safeBatches = l.writtenSize, l.writtenOffset, len(l.batches)
		return nil
	}

	for l.safeSize < upTo {
		if l.broken != nil {
			return l.broken
		}

		if l.syncing {
			// Someone else is waiting for the disk. Their sync may have begun
			// before our batch was written, so it may not cover it. Wait for
			// it to finish, then look again.
			finished := l.syncFinished.wait()
			l.mu.Unlock()
			<-finished
			l.mu.Lock()
			continue
		}

		// Nobody is syncing, so we do it: for our own batch and for every
		// other batch written so far.
		l.syncing = true
		size, offset, batches := l.writtenSize, l.writtenOffset, len(l.batches)

		l.mu.Unlock() // let other producers write while we wait for the disk
		err := l.waitForDisk()
		l.mu.Lock()

		l.syncing = false
		if err != nil {
			l.fail(err)
		} else {
			l.safeSize, l.safeOffset, l.safeBatches = size, offset, batches
		}
		l.syncFinished.announce()
	}
	return nil
}

// fail records that a write or a sync went wrong. We no longer know what the
// end of the file looks like: all of a batch, part of it, or none. So the
// partition stops taking writes. When the broker restarts, recover checks the
// file and cuts off anything that is not a whole batch.
func (l *partitionLog) fail(err error) error {
	if l.broken == nil {
		l.broken = fmt.Errorf("%s: writing failed, the partition is closed until the broker restarts: %w", l.path, err)
	}
	return l.broken
}

// read returns the batches from the one that holds the given offset onward:
// as many whole batches as fit in maxBytes. Only safe batches are returned.
// It also returns the offset after the last safe message, which tells a
// consumer how far behind it is.
//
// The first batch may be bigger than maxBytes. With atLeastOne it is returned
// anyway, so that a consumer can never get stuck in front of a big batch.
//
// No batches come back when the offset is the one after the last safe
// message: the consumer has read everything there is.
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

	if offset < 0 || offset > l.safeOffset {
		return 0, 0, l.safeOffset, errOffsetOutOfRange
	}
	if offset == l.safeOffset {
		return 0, 0, l.safeOffset, nil
	}

	// Only batches that are safely stored are handed out.
	safe := l.batches[:l.safeBatches]

	// The batch that holds the offset is the last one that starts at or
	// before it. The list is sorted, so a binary search finds it.
	first := sort.Search(len(safe), func(i int) bool { return safe[i].baseOffset > offset }) - 1
	start = safe[first].position
	end = start

	for i := first; i < len(safe); i++ {
		endOfBatch := l.safeSize
		if i+1 < len(safe) {
			endOfBatch = safe[i+1].position
		}
		fits := endOfBatch-start <= int64(maxBytes)
		if !fits && !(i == first && atLeastOne) {
			break
		}
		end = endOfBatch
	}
	return start, end, l.safeOffset, nil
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
//
// Like read, it only looks at messages that are safely stored.
func (l *partitionLog) span(first, last int64, maxBytes int, atLeastOne bool) (start, end, covered int64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if first < 0 || first >= l.safeOffset || last < first {
		return 0, 0, first - 1
	}
	safe := l.batches[:l.safeBatches]

	// The batch that holds an offset is the last one that starts at or
	// before it.
	i := sort.Search(len(safe), func(i int) bool { return safe[i].baseOffset > first }) - 1
	start = safe[i].position
	end, covered = start, first-1

	for ; i < len(safe) && safe[i].baseOffset <= last; i++ {
		endOfBatch, nextOffset := l.safeSize, l.safeOffset
		if i+1 < len(safe) {
			endOfBatch, nextOffset = safe[i+1].position, safe[i+1].baseOffset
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

// end returns the offset after the last message that is safely stored. It is
// where a consumer that has read everything waits.
func (l *partitionLog) end() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.safeOffset
}

// close closes the file.
func (l *partitionLog) close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.file.Close()
}
