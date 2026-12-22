package main

// This file holds the small helpers that turn bytes into values and values
// into bytes, following the rules of the Kafka wire protocol.
//
// Some rules are the same in every request:
//
//   - Whole numbers have a fixed size (2 bytes for int16, 4 for int32, 8 for
//     int64) and are written big-endian: the most significant byte comes
//     first.
//
//   - A boolean is one byte: 0 for false, 1 for true.
//
//   - An ID, such as a topic's, is 16 bytes.
//
// For everything that has a length, there are two formats. Each request has a
// version number, and from a certain version on it uses the newer format,
// which Kafka calls "flexible" (api_versions.go lists that version for every
// request).
//
//	                 old format                flexible format
//	string           2-byte length, text       varint of length+1, text
//	"no string"      length -1                 0
//	array            4-byte count, items       varint of count+1, items
//	"no array"       count -1                  0
//	raw bytes        4-byte length, bytes      varint of length+1, bytes
//	"no bytes"       length -1                 0
//
// A varint uses 7 bits of each byte for the number and the top bit to say
// "another byte follows", so small numbers take one byte. That is what the
// flexible format saves. The lengths are stored plus one so that 0 is free to
// mean "nothing here", which is not the same as "empty".
//
// The flexible format also ends every structure with "tagged fields": optional
// extras that a program can skip without understanding them. That is how Kafka
// adds new fields without breaking old programs.
//
// The reader and the writer below are told once which format a request uses.
// After that, the code for a request reads and writes strings and arrays
// without having to care.

import (
	"encoding/binary"
	"errors"
)

var errRequestTooShort = errors.New("request ended before all its fields were read")

// reader walks through the bytes of one request, field by field.
//
// If the bytes run out, the reader remembers that in err and every later read
// returns zero. This lets the code that parses a request read its fields one
// after another and check err once at the end, instead of after every field.
type reader struct {
	buf []byte // the bytes that have not been read yet
	err error

	// flexible says that the request is in the flexible format.
	flexible bool
}

// take returns the next n bytes and moves past them.
func (r *reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || n > len(r.buf) {
		r.err = errRequestTooShort
		return nil
	}
	taken := r.buf[:n]
	r.buf = r.buf[n:]
	return taken
}

func (r *reader) int8() int8 {
	b := r.take(1)
	if b == nil {
		return 0
	}
	return int8(b[0])
}

func (r *reader) int16() int16 {
	b := r.take(2)
	if b == nil {
		return 0
	}
	return int16(binary.BigEndian.Uint16(b))
}

func (r *reader) int32() int32 {
	b := r.take(4)
	if b == nil {
		return 0
	}
	return int32(binary.BigEndian.Uint32(b))
}

func (r *reader) int64() int64 {
	b := r.take(8)
	if b == nil {
		return 0
	}
	return int64(binary.BigEndian.Uint64(b))
}

func (r *reader) bool() bool {
	b := r.take(1)
	if b == nil {
		return false
	}
	return b[0] != 0
}

// uvarint reads an unsigned varint (see the notes at the top of this file).
func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	value, bytesUsed := binary.Uvarint(r.buf)
	if bytesUsed <= 0 {
		r.err = errRequestTooShort
		return 0
	}
	r.buf = r.buf[bytesUsed:]
	return value
}

// string reads a string. "No string" is returned as the empty string.
func (r *reader) string() string {
	if r.flexible {
		lengthPlusOne := r.uvarint()
		if lengthPlusOne == 0 {
			return ""
		}
		return string(r.take(int(lengthPlusOne - 1)))
	}

	length := r.int16()
	if length < 0 {
		return ""
	}
	return string(r.take(int(length)))
}

// bytes reads a block of raw bytes. It returns nil for "no bytes".
//
// The result is not a copy. It is a view into the request, so changing it
// changes the request's own bytes.
func (r *reader) bytes() []byte {
	if r.flexible {
		lengthPlusOne := r.uvarint()
		if lengthPlusOne == 0 {
			return nil
		}
		return r.take(int(lengthPlusOne - 1))
	}

	length := r.int32()
	if length < 0 {
		return nil
	}
	return r.take(int(length))
}

// arrayLength reads the count at the start of an array. It returns -1 for "no
// array".
//
// A request can claim any count it likes. Every item takes at least one byte,
// so a count larger than the number of bytes left cannot be true, and we
// refuse it. Otherwise a broken client could make us loop a billion times.
func (r *reader) arrayLength() int {
	if r.flexible {
		countPlusOne := r.uvarint()
		if countPlusOne == 0 {
			return -1
		}
		if countPlusOne-1 > uint64(len(r.buf)) {
			r.err = errRequestTooShort
			return 0
		}
		return int(countPlusOne - 1)
	}

	count := int(r.int32())
	if count < 0 {
		return -1
	}
	if count > len(r.buf) {
		r.err = errRequestTooShort
		return 0
	}
	return count
}

// uuid reads a 16-byte ID.
func (r *reader) uuid() [16]byte {
	var id [16]byte
	copy(id[:], r.take(16))
	return id
}

// skipTaggedFields moves past the tagged fields at the end of a structure
// without looking inside. They are a count, then for each field: its tag
// number, its size, and that many bytes of data.
//
// Only the flexible format has tagged fields. In the old format there is
// nothing to skip.
func (r *reader) skipTaggedFields() {
	if !r.flexible {
		return
	}
	count := r.uvarint()
	for i := uint64(0); i < count && r.err == nil; i++ {
		r.uvarint() // the tag number, which we do not need
		size := r.uvarint()
		r.take(int(size))
	}
}

// writer builds the bytes of one response, field by field.
type writer struct {
	buf []byte

	// flexible says that the response is in the flexible format. A response
	// is always in the format of its request.
	flexible bool
}

func (w *writer) int8(value int8) {
	w.buf = append(w.buf, byte(value))
}

func (w *writer) int16(value int16) {
	w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(value))
}

func (w *writer) int32(value int32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(value))
}

func (w *writer) int64(value int64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(value))
}

func (w *writer) bool(value bool) {
	if value {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

// string writes a string.
func (w *writer) string(value string) {
	if w.flexible {
		w.uvarint(uint64(len(value)) + 1)
	} else {
		w.int16(int16(len(value)))
	}
	w.buf = append(w.buf, value...)
}

// nullableString is for fields that are allowed to be missing. It writes the
// empty string as "no string".
func (w *writer) nullableString(value string) {
	if value != "" {
		w.string(value)
	} else if w.flexible {
		w.uvarint(0)
	} else {
		w.int16(-1)
	}
}

// bytes writes a block of raw bytes.
func (w *writer) bytes(value []byte) {
	if w.flexible {
		w.uvarint(uint64(len(value)) + 1)
	} else {
		w.int32(int32(len(value)))
	}
	w.buf = append(w.buf, value...)
}

// arrayLength writes the count at the start of an array. The items are
// written after it, one by one.
func (w *writer) arrayLength(count int) {
	if w.flexible {
		w.uvarint(uint64(count) + 1)
	} else {
		w.int32(int32(count))
	}
}

// uuid writes a 16-byte ID.
func (w *writer) uuid(id [16]byte) {
	w.buf = append(w.buf, id[:]...)
}

func (w *writer) uvarint(value uint64) {
	w.buf = binary.AppendUvarint(w.buf, value)
}

// noTaggedFields ends a structure that has no tagged fields. In the flexible
// format that is a count of zero. In the old format a structure simply ends,
// and nothing is written.
func (w *writer) noTaggedFields() {
	if w.flexible {
		w.uvarint(0)
	}
}
