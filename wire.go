package main

// This file holds the small helpers that turn bytes into values and values
// into bytes, following the rules of the Kafka wire protocol.
//
// The rules we need so far:
//
//   - Whole numbers have a fixed size (2 bytes for int16, 4 bytes for int32)
//     and are written big-endian: the most significant byte comes first.
//
//   - An old-style string is a 2-byte length followed by that many bytes.
//     A length of -1 means "no string".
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

// nullableString reads an old-style string: a 2-byte length, then the text.
// "No string" (length -1) is returned as the empty string.
func (r *reader) nullableString() string {
	length := r.int16()
	if length < 0 {
		return ""
	}
	return string(r.take(int(length)))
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

func (w *writer) uvarint(value uint64) {
	w.buf = binary.AppendUvarint(w.buf, value)
}

// noTaggedFields writes an empty tagged-fields section: a count of zero.
func (w *writer) noTaggedFields() {
	w.uvarint(0)
}
