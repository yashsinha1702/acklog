package main

// Producers do not send messages one at a time. They pack them into a "record
// batch" and send the whole batch. The broker stores the batch exactly as it
// arrived and later hands the same bytes to consumers, so it never has to
// unpack the messages inside. It only looks at the header at the front:
//
//	bytes  0-7   base offset: the offset of the first message in the batch
//	bytes  8-11  length: how many bytes follow this field
//	bytes 12-15  partition leader epoch (set by the broker)
//	byte  16     magic: the version of this layout, which is 2
//	bytes 17-20  checksum (CRC-32C) of everything after it
//	bytes 21-22  attributes: flags, such as how the messages are compressed
//	bytes 23-26  last offset delta: the number of messages minus one
//	bytes 27-34  timestamp of the first message
//	bytes 35-42  timestamp of the newest message
//	bytes 43-50  producer ID       \
//	bytes 51-52  producer epoch     > for spotting a batch that was sent twice,
//	bytes 53-56  first sequence    /  see producers.go
//	bytes 57-60  number of messages
//	bytes 61-    the messages themselves, possibly compressed
//
// A producer cannot know which offsets its messages will get, so it writes 0
// as the base offset and the broker fills in the real one. Inside the batch,
// each message only says how far it is from the base offset. That is why
// changing those first 8 bytes is enough. The checksum does not cover them,
// so it stays valid.

import (
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	batchHeaderSize = 61

	// The length field at bytes 8-11 counts the bytes from here on.
	batchLengthCountsFrom = 12

	// Flags in the attributes field. Both belong to transactions, which are
	// not supported yet.
	batchIsTransactional = 0x10
	batchIsControl       = 0x20
)

// Kafka uses the CRC-32C checksum, which is not the default CRC-32.
var crc32c = crc32.MakeTable(crc32.Castagnoli)

// errOldBatchFormat is what checkBatch returns for messages in one of the two
// formats that Kafka used before record batches. Some clients still send them
// to brokers they take to be old.
var errOldBatchFormat = errors.New("the messages are in a format from before record batches, which is not supported")

// batchInfo is what the broker needs to know about a batch.
type batchInfo struct {
	baseOffset int64
	messages   int64 // how many messages, and so how many offsets, it holds

	// These three are set by producers that number their batches, see
	// producers.go. Other producers write -1 in each of them.
	producerID    int64
	producerEpoch int16
	firstSequence int32 // the sequence number of the batch's first message
}

// numbered reports whether the batch comes from a producer that numbers its
// batches.
func (info batchInfo) numbered() bool {
	return info.producerID >= 0
}

// checkBatch makes sure that b is exactly one complete, undamaged record batch
// and returns what its header says.
func checkBatch(b []byte) (batchInfo, error) {
	var info batchInfo
	if len(b) < batchHeaderSize {
		return info, errors.New("the batch is shorter than a batch header")
	}

	r := &reader{buf: b}
	info.baseOffset = r.int64()
	length := r.int32()
	r.int32() // partition leader epoch
	magic := r.take(1)[0]
	checksum := uint32(r.int32())
	checksummed := r.buf // everything after the checksum
	attributes := r.int16()
	lastOffsetDelta := r.int32()
	r.int64() // timestamp of the first message
	r.int64() // timestamp of the newest message
	info.producerID = r.int64()
	info.producerEpoch = r.int16()
	info.firstSequence = r.int32()
	count := r.int32()

	// The magic byte is in the same place in every format, so it is checked
	// first: in the older formats the other fields mean something else.
	if magic < 2 {
		return info, errOldBatchFormat
	}
	if magic != 2 {
		return info, fmt.Errorf("the batch uses format %d, and only format 2 is supported", magic)
	}
	if int(length) != len(b)-batchLengthCountsFrom {
		return info, fmt.Errorf("the batch header says %d bytes follow it, but %d do", length, len(b)-batchLengthCountsFrom)
	}
	if crc32.Checksum(checksummed, crc32c) != checksum {
		return info, errors.New("the checksum does not match: the batch was damaged on the way")
	}
	if count < 1 || lastOffsetDelta != count-1 {
		return info, fmt.Errorf("the batch says it holds %d messages and its last one is number %d", count, lastOffsetDelta)
	}
	if attributes&(batchIsTransactional|batchIsControl) != 0 {
		return info, errors.New("the batch belongs to a transaction, and transactions are not supported")
	}
	if info.numbered() && (info.producerEpoch < 0 || info.firstSequence < 0) {
		return info, fmt.Errorf("the batch is from producer %d, but its epoch is %d and its first sequence number is %d",
			info.producerID, info.producerEpoch, info.firstSequence)
	}

	info.messages = int64(count)
	return info, nil
}
