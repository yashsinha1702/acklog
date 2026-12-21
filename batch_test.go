package main

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"
)

// realBatch is a record batch exactly as the kafka-python client (3.0.13)
// builds it: two messages, "hello" and "world", not compressed.
var realBatch = []byte{
	0, 0, 0, 0, 0, 0, 0, 0, // base offset 0
	0, 0, 0, 73, // 73 bytes follow
	0, 0, 0, 0, // partition leader epoch
	2,                // magic
	235, 7, 130, 221, // checksum
	0, 0, // attributes: not compressed
	0, 0, 0, 1, // last offset delta: 1, so 2 messages
	0, 0, 1, 139, 207, 229, 104, 0, // timestamp of the first message
	0, 0, 1, 139, 207, 229, 104, 1, // timestamp of the newest message
	255, 255, 255, 255, 255, 255, 255, 255, // producer ID: none
	255, 255, // producer epoch: none
	255, 255, 255, 255, // first sequence: none
	0, 0, 0, 2, // 2 messages
	22, 0, 0, 0, 1, 10, 'h', 'e', 'l', 'l', 'o', 0, // message 0
	22, 0, 2, 2, 1, 10, 'w', 'o', 'r', 'l', 'd', 0, // message 1
}

// realNumberedBatch is a batch from librdkafka (2.16.0) with
// "enable.idempotence" switched on, as this broker stored it at offset 3. It
// holds the same two messages as realBatch, sent by producer 1000 in its epoch
// 0, and they have the sequence numbers 3 and 4.
var realNumberedBatch = []byte{
	0, 0, 0, 0, 0, 0, 0, 3, // base offset 3
	0, 0, 0, 73, // 73 bytes follow
	0, 0, 0, 0, // partition leader epoch
	2,                // magic
	169, 57, 213, 33, // checksum
	0, 0, // attributes: not compressed
	0, 0, 0, 1, // last offset delta: 1, so 2 messages
	0, 0, 1, 139, 207, 229, 104, 0, // timestamp of the first message
	0, 0, 1, 139, 207, 229, 104, 1, // timestamp of the newest message
	0, 0, 0, 0, 0, 0, 3, 232, // producer ID 1000
	0, 0, // producer epoch 0
	0, 0, 0, 3, // first sequence 3
	0, 0, 0, 2, // 2 messages
	22, 0, 0, 0, 1, 10, 'h', 'e', 'l', 'l', 'o', 0, // message 0
	22, 0, 2, 2, 1, 10, 'w', 'o', 'r', 'l', 'd', 0, // message 1
}

// makeBatch builds a record batch the way a producer does: base offset 0, and
// one message per value.
func makeBatch(values ...string) []byte {
	const firstTimestamp = 1700000000000

	// Each message is its own length followed by its fields. Most of the
	// numbers are "varints", which take fewer bytes when they are small.
	var messages []byte
	for i, value := range values {
		var message []byte
		message = append(message, 0)                              // attributes: unused
		message = binary.AppendVarint(message, int64(i))          // timestamp, counted from the first timestamp
		message = binary.AppendVarint(message, int64(i))          // offset, counted from the base offset
		message = binary.AppendVarint(message, -1)                // key length: -1 means there is no key
		message = binary.AppendVarint(message, int64(len(value))) // value length
		message = append(message, value...)                       // value
		message = binary.AppendVarint(message, 0)                 // number of headers

		messages = binary.AppendVarint(messages, int64(len(message)))
		messages = append(messages, message...)
	}

	var w writer
	w.int64(0)                                                              // base offset: the broker fills this in
	w.int32(int32(batchHeaderSize - batchLengthCountsFrom + len(messages))) // bytes that follow
	w.int32(0)                                                              // partition leader epoch
	w.buf = append(w.buf, 2)                                                // magic
	w.int32(0)                                                              // checksum: filled in below
	w.int16(0)                                                              // attributes: not compressed
	w.int32(int32(len(values) - 1))                                         // last offset delta
	w.int64(firstTimestamp)                                                 // timestamp of the first message
	w.int64(firstTimestamp + int64(len(values)-1))                          // timestamp of the newest message
	w.int64(-1)                                                             // producer ID: none
	w.int16(-1)                                                             // producer epoch: none
	w.int32(-1)                                                             // first sequence: none
	w.int32(int32(len(values)))                                             // number of messages
	w.buf = append(w.buf, messages...)

	setChecksum(w.buf)
	return w.buf
}

// setChecksum recalculates a batch's checksum, for tests that change a batch.
func setChecksum(batch []byte) {
	binary.BigEndian.PutUint32(batch[17:21], crc32.Checksum(batch[21:], crc32c))
}

// numbered writes a producer's ID, epoch and first sequence number into a
// batch, the way a producer that numbers its batches does.
func numbered(batch []byte, producerID int64, epoch int16, firstSequence int32) []byte {
	binary.BigEndian.PutUint64(batch[43:51], uint64(producerID))
	binary.BigEndian.PutUint16(batch[51:53], uint16(epoch))
	binary.BigEndian.PutUint32(batch[53:57], uint32(firstSequence))
	setChecksum(batch)
	return batch
}

// infoOf returns what checkBatch says about a batch that the test knows to be
// a good one.
func infoOf(batch []byte) batchInfo {
	info, err := checkBatch(batch)
	if err != nil {
		panic(err)
	}
	return info
}

// The helper above must build what a real client builds, or the other tests
// would only be checking our own idea of the format.
func TestMakeBatchMatchesARealClient(t *testing.T) {
	got := makeBatch("hello", "world")
	if !bytes.Equal(got, realBatch) {
		t.Errorf("got  %v\nwant %v", got, realBatch)
	}
}

// The same goes for the numbers of a producer that numbers its batches.
func TestNumberedMatchesARealClient(t *testing.T) {
	got := numbered(makeBatch("hello", "world"), 1000, 0, 3)
	binary.BigEndian.PutUint64(got[0:8], 3) // the real batch was stored at offset 3
	if !bytes.Equal(got, realNumberedBatch) {
		t.Errorf("got  %v\nwant %v", got, realNumberedBatch)
	}
}

func TestCheckBatchAcceptsARealBatch(t *testing.T) {
	info, err := checkBatch(realBatch)
	if err != nil {
		t.Fatalf("a batch from a real client was refused: %v", err)
	}
	if info.baseOffset != 0 || info.messages != 2 {
		t.Errorf("got %+v, want base offset 0 and 2 messages", info)
	}
	if info.numbered() {
		t.Errorf("got %+v: the batch has no producer ID, so it is not numbered", info)
	}
}

func TestCheckBatchReadsTheProducersNumbers(t *testing.T) {
	info, err := checkBatch(realNumberedBatch)
	if err != nil {
		t.Fatalf("a numbered batch from a real client was refused: %v", err)
	}
	if !info.numbered() || info.producerID != 1000 || info.producerEpoch != 0 || info.firstSequence != 3 || info.lastSequence() != 4 {
		t.Errorf("got %+v, want producer 1000, epoch 0, sequence numbers 3 to 4", info)
	}
	if info.baseOffset != 3 || info.messages != 2 {
		t.Errorf("got %+v, want base offset 3 and 2 messages", info)
	}

	info, err = checkBatch(numbered(makeBatch("a", "b", "c"), 4000000000, 7, 123456))
	if err != nil {
		t.Fatalf("a numbered batch was refused: %v", err)
	}
	if !info.numbered() || info.producerID != 4000000000 || info.producerEpoch != 7 || info.firstSequence != 123456 {
		t.Errorf("got %+v, want producer 4000000000, epoch 7, first sequence 123456", info)
	}
	if info.messages != 3 {
		t.Errorf("got %d messages, want 3", info.messages)
	}

	// The very first batch of the very first producer is all zeroes.
	info, err = checkBatch(numbered(makeBatch("a"), 0, 0, 0))
	if err != nil || !info.numbered() {
		t.Errorf("producer 0, epoch 0, sequence 0: got %+v and error %v, want a numbered batch", info, err)
	}
}

func TestCheckBatchRefusesBadBatches(t *testing.T) {
	// change returns a copy of the real batch with one thing changed.
	change := func(edit func(batch []byte)) []byte {
		batch := bytes.Clone(realBatch)
		edit(batch)
		return batch
	}

	cases := []struct {
		why   string
		batch []byte
	}{
		{"nothing at all", nil},
		{"only part of a header", realBatch[:40]},
		{"the end is cut off", realBatch[:len(realBatch)-1]},
		{"extra bytes after the batch", append(bytes.Clone(realBatch), 0)},
		{"two batches where one is expected", append(bytes.Clone(realBatch), realBatch...)},
		{"one byte of a message was changed on the way", change(func(b []byte) { b[70] ^= 0xff })},
		{"the checksum itself was changed", change(func(b []byte) { b[17] ^= 0xff })},
		{"an older batch format", change(func(b []byte) { b[16] = 1 })},
		{"the message count does not match", change(func(b []byte) { b[60] = 3; setChecksum(b) })},
		{"no messages", change(func(b []byte) {
			b[60] = 0
			b[26] = 0xff
			b[25] = 0xff
			b[24] = 0xff
			b[23] = 0xff
			setChecksum(b)
		})},
		{"part of a transaction", change(func(b []byte) { b[22] |= batchIsTransactional; setChecksum(b) })},
		{"a control batch", change(func(b []byte) { b[22] |= batchIsControl; setChecksum(b) })},
		{"a producer ID without an epoch", numbered(bytes.Clone(realBatch), 5, -1, 0)},
		{"a producer ID without a sequence number", numbered(bytes.Clone(realBatch), 5, 0, -1)},
	}

	for _, c := range cases {
		if _, err := checkBatch(c.batch); err == nil {
			t.Errorf("%s: the batch was accepted", c.why)
		}
	}
}
