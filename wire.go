package main

// This file holds the small helpers that turn bytes into values and values
// into bytes, following the rules of the Kafka wire protocol.
//
// The rules we need so far:
//
//   - Whole numbers have a fixed size (2 bytes for int16, 4 for int32, 8 for
//     int64) and are written big-endian: the most significant byte comes
//     first.
//
//   - A boolean is one byte: 0 for false, 1 for true.
//
//   - An old-style string is a 2-byte length followed by that many bytes.
//     A length of -1 means "no string".
//
//   - An old-style array is a 4-byte count followed by that many items.
//     A count of -1 means "no array", which is not the same as an empty one.
//
//   - A block of raw bytes is a 4-byte length followed by the bytes. A length
//     of -1 means "no bytes".
//
//   - Newer message versions are called "flexible". They save space by writing
//     lengths as varints. A varint uses 7 bits of each byte for the number and
//     the top bit to say "another byte follows", so small numbers take one
//     byte. A compact string stores its length plus one, so that 0 can mean
//     "no string".
//
//   - Flexible versions also end each structure with "tagged fields": optional
//     extras that a program can skip without understanding them. That is how
//     Kafka adds new fields without breaking old programs.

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

// string reads an old-style string: a 2-byte length, then the text.
// "No string" (length -1) is returned as the empty string.
func (r *reader) string() string {
	length := r.int16()
	if length < 0 {
		return ""
	}
	return string(r.take(int(length)))
}

// bytes reads a block of raw bytes: a 4-byte length, then the bytes. It returns
// nil for "no bytes".
//
// The result is not a copy. It is a view into the request, so changing it
// changes the request's own bytes.
func (r *reader) bytes() []byte {
	length := r.int32()
	if length < 0 {
		return nil
	}
	return r.take(int(length))
}

// arrayLength reads the count at the start of an old-style array. It returns
// -1 for "no array".
//
// A request can claim any count it likes. Every item takes at least one byte,
// so a count larger than the number of bytes left cannot be true, and we
// refuse it. Otherwise a broken client could make us loop a billion times.
func (r *reader) arrayLength() int {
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

// compactString reads a flexible-version string: a varint holding the length
// plus one, then the text.
func (r *reader) compactString() string {
	lengthPlusOne := r.uvarint()
	if lengthPlusOne == 0 {
		return ""
	}
	return string(r.take(int(lengthPlusOne - 1)))
}

// skipTaggedFields moves past a tagged-fields section without looking inside.
// The section is a count, then for each field: its tag number, its size, and
// that many bytes of data.
func (r *reader) skipTaggedFields() {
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

// string writes an old-style string: a 2-byte length, then the text.
func (w *writer) string(value string) {
	w.int16(int16(len(value)))
	w.buf = append(w.buf, value...)
}

// nullableString is for fields that are allowed to be missing. It writes the
// empty string as "no string" (length -1).
func (w *writer) nullableString(value string) {
	if value == "" {
		w.int16(-1)
		return
	}
	w.string(value)
}

// bytes writes a block of raw bytes: a 4-byte length, then the bytes.
func (w *writer) bytes(value []byte) {
	w.int32(int32(len(value)))
	w.buf = append(w.buf, value...)
}

// arrayLength writes the count at the start of an old-style array. The items
// are written after it, one by one.
func (w *writer) arrayLength(count int) {
	w.int32(int32(count))
}

func (w *writer) uvarint(value uint64) {
	w.buf = binary.AppendUvarint(w.buf, value)
}

// noTaggedFields writes an empty tagged-fields section: a count of zero.
func (w *writer) noTaggedFields() {
	w.uvarint(0)
}
