package main

// A partition's messages live in one file: the record batches that producers
// sent, one after another, in the order they arrived. Nothing in the file is
// ever changed. New batches go on the end. That is the "log" in acklog.

import (
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"sync"
)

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

	l.size += int64(len(batch))
	l.nextOffset += messages
	return baseOffset, nil
}

// close closes the file.
func (l *partitionLog) close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.file.Close()
}
