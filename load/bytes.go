package main

import (
	"encoding/binary"
	"errors"
)

// This file turns numbers and strings into the bytes of a request, and the bytes of an
// answer back into numbers and strings.
//
// Kafka has two formats for that, an old one and a newer one that it calls "flexible".
// Which one it is depends on the request. They differ in how a length is written, and in
// the flexible one every part ends with a list of extras, which is mostly empty. The top of
// the broker's wire.go shows both. This is a program of its own, so it has functions of its
// own for them, and they can do no more than it needs.

// request is what goes to a broker. It is written field by field.
type request struct {
	bytes    []byte
	flexible bool
}

// newRequest begins a request. All of them begin in the same way: what it is about (Kafka has
// a number for each kind of request), the version of its format, a number that comes back
// with the answer, and the name of the program.
func newRequest(kind, version int16, flexible bool) *request {
	r := &request{}
	r.int32(0) // how long the request is, see ask
	r.int16(kind)
	r.int16(version)
	r.int32(0) // always the same number, because nobody here asks two questions at a time
	r.string("acklog-load")
	r.flexible = flexible // the name is always in the old format
	r.noExtras()
	return r
}

func (r *request) raw(bytes []byte)  { r.bytes = append(r.bytes, bytes...) }
func (r *request) int8(value int8)   { r.bytes = append(r.bytes, byte(value)) }
func (r *request) int16(value int16) { r.bytes = binary.BigEndian.AppendUint16(r.bytes, uint16(value)) }
func (r *request) int32(value int32) { r.bytes = binary.BigEndian.AppendUint32(r.bytes, uint32(value)) }
func (r *request) int64(value int64) { r.bytes = binary.BigEndian.AppendUint64(r.bytes, uint64(value)) }

// count writes how many things follow. In the flexible format it is one more, because 0 is
// for "not even a list".
func (r *request) count(count int) {
	if r.flexible {
		r.bytes = binary.AppendUvarint(r.bytes, uint64(count+1))
	} else {
		r.int32(int32(count))
	}
}

func (r *request) string(text string) {
	if r.flexible {
		r.count(len(text))
	} else {
		r.int16(int16(len(text)))
	}
	r.raw([]byte(text))
}

// noString says that there is no string here. That is not the same as an empty one.
func (r *request) noString() {
	if r.flexible {
		r.count(-1)
	} else {
		r.int16(-1)
	}
}

// noExtras ends a part that could have some.
func (r *request) noExtras() {
	if r.flexible {
		r.int8(0)
	}
}

var errTooShort = errors.New("an answer ended too soon")

// answer is what comes back. It is read field by field. If it ends too soon, all fields after
// that are 0, and err says so. So it is enough to look at err in the end.
type answer struct {
	bytes    []byte
	flexible bool
	err      error
}

// raw returns the next bytes as they are.
func (a *answer) raw(count int) []byte {
	if a.err != nil || count < 0 || count > len(a.bytes) {
		a.err = errTooShort
		return nil
	}
	taken := a.bytes[:count]
	a.bytes = a.bytes[count:]
	return taken
}

// number reads a number that has this many bytes. The first one counts most.
func (a *answer) number(size int) (value uint64) {
	for _, b := range a.raw(size) {
		value = value<<8 | uint64(b)
	}
	return value
}

func (a *answer) int8() int8   { return int8(a.number(1)) }
func (a *answer) int16() int16 { return int16(a.number(2)) }
func (a *answer) int32() int32 { return int32(a.number(4)) }
func (a *answer) int64() int64 { return int64(a.number(8)) }

// uvarint reads a number that has only as many bytes as it needs.
func (a *answer) uvarint() uint64 {
	value, size := binary.Uvarint(a.bytes)
	if size <= 0 {
		a.err = errTooShort
	}
	a.raw(size)
	return value
}

// varint is the same for numbers that can be less than 0.
func (a *answer) varint() int64 {
	value, size := binary.Varint(a.bytes)
	if size <= 0 {
		a.err = errTooShort
	}
	a.raw(size)
	return value
}

// count reads how many things follow. If there is not even a list, it returns 0. All things
// have at least one byte, so there cannot be more of them than bytes.
func (a *answer) count() int {
	var count int
	if a.flexible {
		count = int(a.uvarint()) - 1
	} else {
		count = int(a.int32())
	}
	if count > len(a.bytes) {
		a.err = errTooShort
		return 0
	}
	return max(count, 0)
}

func (a *answer) string() string {
	if a.flexible {
		return string(a.raw(a.count()))
	}
	return string(a.raw(max(0, int(a.int16()))))
}

// extras skips the extras at the end of a part.
func (a *answer) extras() {
	if !a.flexible {
		return
	}
	for count := a.uvarint(); count > 0 && a.err == nil; count-- {
		a.uvarint() // which one it is
		a.raw(int(a.uvarint()))
	}
}
