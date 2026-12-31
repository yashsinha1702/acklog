package main

import (
	"encoding/binary"
	"hash/crc32"
	"time"
)

// Messages travel in batches. A batch has a beginning of 61 bytes, and then the messages one
// after another. The brokers never change them, so a consumer gets the same bytes that were
// sent. The broker's batch.go shows what is in the beginning.

// message is a message, as far as this program cares.
type message struct {
	number int64         // which one it is; the first one that is due is 0
	begin  time.Duration // when its clock began to run
	offset int64         // its place in the partition, once a consumer has read it
}

// batch is what a client sends with one request: one message or more.
type batch struct {
	messages []message
	bytes    []byte // the same, without the beginning
}

const (
	batchBeginning = 61                // bytes
	fullBatch      = 500_000           // bytes; most brokers take 1 MB
	leastSize      = 16                // bytes; that is what add needs of each message
	someTime       = 1_700_000_000_000 // when the messages were written, as far as the brokers know
)

// add puts a message into the batch. A message begins with its number and with the time at
// which its clock began to run. So a consumer can tell how long it has waited. The rest is
// only there to make it as long as it should be.
func (b *batch) add(m message, rest []byte) {
	var fields []byte
	fields = append(fields, 0)                                       // it has no extras
	fields = binary.AppendVarint(fields, 0)                          // its time, counted from the first one
	fields = binary.AppendVarint(fields, int64(len(b.messages)))     // its place, counted from the first one
	fields = binary.AppendVarint(fields, -1)                         // it has no key
	fields = binary.AppendVarint(fields, int64(leastSize+len(rest))) // how long it is

	b.messages = append(b.messages, m)
	b.bytes = binary.AppendVarint(b.bytes, int64(len(fields)+leastSize+len(rest)+1))
	b.bytes = append(b.bytes, fields...)
	b.bytes = binary.BigEndian.AppendUint64(b.bytes, uint64(m.number))
	b.bytes = binary.BigEndian.AppendUint64(b.bytes, uint64(m.begin))
	b.bytes = append(b.bytes, rest...)
	b.bytes = append(b.bytes, 0) // it has no headers
}

func (b *batch) isFull() bool { return len(b.bytes) >= fullBatch }

// complete returns the batch with its beginning. The producer ID and the number of messages
// that this client has sent before make it a batch that a broker recognizes when it comes
// again.
func (b *batch) complete(producerID int64, sentBefore int32) []byte {
	count := int32(len(b.messages))
	r := &request{}
	r.int64(0)                                         // the place in the partition: only the broker knows it
	r.int32(int32(batchBeginning - 12 + len(b.bytes))) // how many bytes follow
	r.int32(-1)                                        // for the broker
	r.int8(2)                                          // the version of this format
	r.int32(0)                                         // for the checksum, see below
	r.int16(0)                                         // it is not compressed
	r.int32(count - 1)                                 // the place of the last message, counted from the first one
	r.int64(someTime)                                  // the time of the first message; nobody looks at that
	r.int64(someTime)                                  // and of the last one
	r.int64(producerID)
	r.int16(0)
	r.int32(sentBefore)
	r.int32(count)
	r.raw(b.bytes)
	binary.BigEndian.PutUint32(r.bytes[17:], crc32.Checksum(r.bytes[21:], castagnoli))
	return r.bytes
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli) // Kafka's kind of checksum

// messagesIn takes batches apart.
func messagesIn(batches []byte) (all []message, err error) {
	a := &answer{bytes: batches}
	for len(a.bytes) >= batchBeginning {
		first := a.int64()
		length := int(a.int32())
		if length > len(a.bytes) {
			break // a broker may cut off the last batch
		}
		b := &answer{bytes: a.raw(length)}
		b.raw(batchBeginning - 12 - 4)
		for count := b.int32(); count > 0; count-- {
			m := &answer{bytes: b.raw(int(b.varint()))}
			m.int8()
			m.varint()
			offset := first + m.varint()
			m.varint()
			m.varint()
			all = append(all, message{number: m.int64(), begin: time.Duration(m.int64()), offset: offset})
			if m.err != nil {
				return nil, m.err
			}
		}
	}
	return all, a.err
}
