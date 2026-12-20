package main

import (
	"bytes"
	"testing"
)

func TestReadStrings(t *testing.T) {
	r := &reader{buf: []byte{
		0, 2, 'h', 'i', // old-style string: 2 bytes long, "hi"
		0xff, 0xff, // old-style string: length -1 means "no string"
		3, 'h', 'i', // compact string: 2 bytes long (stored as 2 + 1), "hi"
		0, // compact string: 0 means "no string"
	}}

	got := []string{r.string(), r.string(), r.compactString(), r.compactString()}
	want := []string{"hi", "", "hi", ""}

	if r.err != nil {
		t.Fatalf("unexpected error: %v", r.err)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("string %d: got %q, want %q", i, got[i], want[i])
		}
	}
}

func TestSkipTaggedFields(t *testing.T) {
	r := &reader{buf: []byte{
		2,                   // two tagged fields follow
		0, 3, 'a', 'b', 'c', // tag 0, 3 bytes of data
		5, 0, // tag 5, no data
		0x01, 0x02, // the next real field
	}}

	r.skipTaggedFields()
	next := r.int16()

	if r.err != nil {
		t.Fatalf("unexpected error: %v", r.err)
	}
	if next != 0x0102 {
		t.Errorf("after skipping, read %#x, want 0x0102", next)
	}
}

func TestReaderRemembersRunningOutOfBytes(t *testing.T) {
	r := &reader{buf: []byte{0, 1, 2}} // 3 bytes: enough for an int16, not for an int32 after it

	r.int16()
	r.int32()
	r.compactString()

	if r.err != errRequestTooShort {
		t.Errorf("got error %v, want errRequestTooShort", r.err)
	}
}

func TestReadArrayLength(t *testing.T) {
	r := &reader{buf: []byte{
		0, 0, 0, 2, // an array of 2 items
		0xff, 0xff, 0xff, 0xff, // -1: no array
		'x', 'y', // two more bytes, so that the count of 2 above is believable
	}}

	if got := r.arrayLength(); got != 2 {
		t.Errorf("first array: got length %d, want 2", got)
	}
	if got := r.arrayLength(); got != -1 {
		t.Errorf("second array: got length %d, want -1", got)
	}
	if r.err != nil {
		t.Errorf("unexpected error: %v", r.err)
	}
}

// A request that claims a billion items but has 3 bytes left is lying.
func TestReadArrayLengthRefusesImpossibleCounts(t *testing.T) {
	r := &reader{buf: []byte{
		0x40, 0, 0, 0, // "about a billion items follow"
		1, 2, 3,
	}}

	r.arrayLength()

	if r.err != errRequestTooShort {
		t.Errorf("got error %v, want errRequestTooShort", r.err)
	}
}

func TestWriteStringsBoolsAndArrays(t *testing.T) {
	var w writer
	w.string("hi")
	w.nullableString("hi")
	w.nullableString("")
	w.bool(true)
	w.bool(false)
	w.arrayLength(3)

	want := []byte{
		0, 2, 'h', 'i', // string: 2 bytes long, "hi"
		0, 2, 'h', 'i', // nullable string with text: written the same way
		0xff, 0xff, // nullable string without text: length -1
		1,          // true
		0,          // false
		0, 0, 0, 3, // an array of 3 items (the items would follow)
	}
	if !bytes.Equal(w.buf, want) {
		t.Errorf("got  %v\nwant %v", w.buf, want)
	}
}

func TestReadBools(t *testing.T) {
	r := &reader{buf: []byte{0, 1}}

	first, second := r.bool(), r.bool()

	if first != false || second != true || r.err != nil {
		t.Errorf("got %v, %v (error %v), want false, true", first, second, r.err)
	}
}

func TestReadAndWriteInt64(t *testing.T) {
	var w writer
	w.int64(5)
	w.int64(-1)

	want := []byte{
		0, 0, 0, 0, 0, 0, 0, 5, // 5
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // -1
	}
	if !bytes.Equal(w.buf, want) {
		t.Fatalf("wrote %v\nwant  %v", w.buf, want)
	}

	r := &reader{buf: w.buf}
	if first, second := r.int64(), r.int64(); first != 5 || second != -1 || r.err != nil {
		t.Errorf("read back %d, %d (error %v), want 5, -1", first, second, r.err)
	}
}

func TestWriteBytes(t *testing.T) {
	var w writer
	w.bytes([]byte("abc"))
	w.bytes(nil)

	want := []byte{
		0, 0, 0, 3, 'a', 'b', 'c', // 3 bytes
		0, 0, 0, 0, // no bytes: length 0
	}
	if !bytes.Equal(w.buf, want) {
		t.Errorf("got  %v\nwant %v", w.buf, want)
	}
}

func TestReadBytes(t *testing.T) {
	r := &reader{buf: []byte{
		0, 0, 0, 3, 'a', 'b', 'c', // 3 bytes
		0xff, 0xff, 0xff, 0xff, // -1: no bytes
		0, 0, 0, 9, 'x', // claims 9 bytes, but only 1 is left
	}}

	if got := r.bytes(); string(got) != "abc" {
		t.Errorf("first block: got %q, want abc", got)
	}
	if got := r.bytes(); got != nil {
		t.Errorf("second block: got %q, want nil", got)
	}
	if r.err != nil {
		t.Fatalf("unexpected error: %v", r.err)
	}

	r.bytes()
	if r.err != errRequestTooShort {
		t.Errorf("third block: got error %v, want errRequestTooShort", r.err)
	}
}
