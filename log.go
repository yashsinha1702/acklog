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
	path       string
	syncWrites bool // wait for the disk to confirm each write before reporting it done

	// Two producers can send to the same partition at the same moment, and
	// their batches must go into the file one after the other. The mutex lets
	// one goroutine at a time use the fields below.
	mu         sync.Mutex
	file       *os.File
	size       int64 // how many bytes the file holds
	nextOffset int64 // the offset the next message will get
	broken     error // set when a write failed, see append

	// Where each batch starts in the file, in order. A consumer asks for
	// messages by offset, and this list turns an offset into a place in the
	// file. It is kept in memory and built again each time the file is opened.
	batches []batchPosition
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

	l := &partitionLog{path: path, syncWrites: syncWrites, file: file}
	if err := l.recover(); err != nil {
		file.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return l, nil
}

// recover reads the file from the start, batch by batch, to find out how many
// bytes and how many messages it holds.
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
		batch, err := readBatchAt(l.file, l.size, fileSize)
		if err != nil {
			return err
		}
		if batch == nil {
			break // what is left cannot be a whole batch
		}
		info, problem := checkBatch(batch)
		if problem != nil || info.baseOffset != l.nextOffset {
			break // the batch is damaged
		}
		l.batches = append(l.batches, batchPosition{baseOffset: info.baseOffset, position: l.size})
		l.size += int64(len(batch))
		l.nextOffset += info.messages
	}

	if l.size == fileSize {
		return nil
	}
	log.Printf("%s: the bytes after position %d are not a valid batch, removing the last %d bytes",
		l.path, l.size, fileSize-l.size)
	if err := l.file.Truncate(l.size); err != nil {
		return err
	}
	return l.file.Sync()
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
// its first message got. The batch must have passed checkBatch, which also
// says how many messages it holds.
func (l *partitionLog) append(batch []byte, messages int64) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.broken != nil {
		return 0, l.broken
	}

	// Fill in the two fields that only the broker knows. Neither is covered by
	// the batch's checksum.
	baseOffset := l.nextOffset
	binary.BigEndian.PutUint64(batch[0:8], uint64(baseOffset))
	binary.BigEndian.PutUint32(batch[12:16], 0) // partition leader epoch

	_, err := l.file.WriteAt(batch, l.size)
	if err == nil && l.syncWrites {
		// Without this, "written" only means the operating system has the
		// bytes in memory. Sync waits until they are on the disk itself.
		err = l.file.Sync()
	}
	if err != nil {
		// We no longer know what the end of the file looks like: all of the
		// batch, part of it, or none. The partition stops taking writes. When
		// the broker restarts, recover checks the file and cuts off any piece.
		l.broken = fmt.Errorf("%s: writing failed, the partition is closed until the broker restarts: %w", l.path, err)
		return 0, l.broken
	}

	l.batches = append(l.batches, batchPosition{baseOffset: baseOffset, position: l.size})
	l.size += int64(len(batch))
	l.nextOffset += messages
	return baseOffset, nil
}

// read returns the batches from the one that holds the given offset onward:
// as many whole batches as fit in maxBytes. It also returns the offset that
// the next message to arrive will get, which tells a consumer how far behind
// it is.
//
// The first batch may be bigger than maxBytes. With atLeastOne it is returned
// anyway, so that a consumer can never get stuck in front of a big batch.
//
// No batches come back when the offset is the next offset: the consumer has
// read everything there is.
func (l *partitionLog) read(offset int64, maxBytes int, atLeastOne bool) ([]byte, int64, error) {
	start, end, nextOffset, err := l.find(offset, maxBytes, atLeastOne)
	if err != nil || start == end {
		return nil, nextOffset, err
	}

	// Bytes that are in the file never change, so they can be read without
	// holding the lock while a producer is adding to the end.
	batches := make([]byte, end-start)
	if _, err := l.file.ReadAt(batches, start); err != nil {
		return nil, nextOffset, err
	}
	return batches, nextOffset, nil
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

// end returns the offset that the next message will get.
func (l *partitionLog) end() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.nextOffset
}

// close closes the file.
func (l *partitionLog) close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.file.Close()
}
