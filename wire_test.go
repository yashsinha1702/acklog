package main

import (
	"bytes"
	"testing"
)

// ---- the old format ----

func TestReadStrings(t *testing.T) {
	r := &reader{buf: []byte{
		0, 2, 'h', 'i', // 2 bytes long, "hi"
		0xff, 0xff, // length -1 means "no string"
		0, 0, // an empty string
		0, 1, 'x', // 1 byte long, "x"
	}}

	got := []string{r.string(), r.string(), r.string(), r.string()}
	want := []string{"hi", "", "", "x"}

	if r.err != nil {
		t.Fatalf("unexpected error: %v", r.err)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("string %d: got %q, want %q", i, got[i], want[i])
		}
	}
}

func TestReaderRemembersRunningOutOfBytes(t *testing.T) {
	r := &reader{buf: []byte{0, 1, 2}} // 3 bytes: enough for an int16, not for an int32 after it

	r.int16()
	r.int32()
	r.string()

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

// ---- the flexible format ----

func TestReadStringsInTheFlexibleFormat(t *testing.T) {
	r := &reader{flexible: true, buf: []byte{
		3, 'h', 'i', // 2 bytes long (stored as 2 + 1), "hi"
		0,      // 0 means "no string"
		1,      // an empty string (0 + 1)
		2, 'x', // 1 byte long, "x"
	}}

	got := []string{r.string(), r.string(), r.string(), r.string()}
	want := []string{"hi", "", "", "x"}

	if r.err != nil {
		t.Fatalf("unexpected error: %v", r.err)
	}
	if len(r.buf) != 0 {
		t.Errorf("%d bytes were left unread", len(r.buf))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("string %d: got %q, want %q", i, got[i], want[i])
		}
	}
}

// A string longer than 126 bytes needs two bytes for its length.
func TestReadALongStringInTheFlexibleFormat(t *testing.T) {
	text := bytes.Repeat([]byte("a"), 300)
	r := &reader{flexible: true, buf: append([]byte{0xad, 0x02}, text...)} // 301 as a varint

	if got := r.string(); got != string(text) || r.err != nil {
		t.Errorf("got a string of %d bytes and error %v, want 300 bytes", len(got), r.err)
	}

	short := &reader{flexible: true, buf: []byte{0xad, 0x02, 'a', 'a'}} // claims 300 bytes, has 2
	short.string()
	if short.err != errRequestTooShort {
		t.Errorf("a string that claims more bytes than there are: got error %v, want errRequestTooShort", short.err)
	}
}

func TestReadArrayLengthInTheFlexibleFormat(t *testing.T) {
	r := &reader{flexible: true, buf: []byte{
		3,        // an array of 2 items (stored as 2 + 1)
		0,        // 0: no array
		1,        // an empty array
		'x', 'y', // two more bytes, so that the count of 2 above is believable
	}}

	for i, want := range []int{2, -1, 0} {
		if got := r.arrayLength(); got != want {
			t.Errorf("array %d: got length %d, want %d", i, got, want)
		}
	}
	if r.err != nil {
		t.Errorf("unexpected error: %v", r.err)
	}
}

// A count is believable as long as one byte is left for every item. So 3
// items with 3 bytes left are fine, in both formats.
func TestReadArrayLengthAcceptsOneByteForEachItem(t *testing.T) {
	old := &reader{buf: []byte{0, 0, 0, 3, 'x', 'y', 'z'}}
	if got := old.arrayLength(); got != 3 || old.err != nil {
		t.Errorf("old format: got length %d and error %v, want 3 and no error", got, old.err)
	}

	flexible := &reader{flexible: true, buf: []byte{4, 'x', 'y', 'z'}}
	if got := flexible.arrayLength(); got != 3 || flexible.err != nil {
		t.Errorf("flexible format: got length %d and error %v, want 3 and no error", got, flexible.err)
	}
}

func TestReadArrayLengthInTheFlexibleFormatRefusesImpossibleCounts(t *testing.T) {
	impossible := [][]byte{
		{5, 1, 2, 3},                         // 4 items, but 3 bytes are left
		{0x80, 0x80, 0x80, 0x80, 0x04, 1, 2}, // about a billion items
		{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 1, 2}, // the largest number a varint can hold
		{0x85, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01, 1, 2}, // a count too large for a signed number
		{0x80}, // a varint that never ends
	}
	for _, buf := range impossible {
		r := &reader{flexible: true, buf: buf}
		if count := r.arrayLength(); r.err != errRequestTooShort {
			t.Errorf("bytes %v: got a count of %d and error %v, want errRequestTooShort", buf, count, r.err)
		}
	}
}

func TestReadBytesInTheFlexibleFormat(t *testing.T) {
	r := &reader{flexible: true, buf: []byte{
		4, 'a', 'b', 'c', // 3 bytes (stored as 3 + 1)
		0,       // 0: no bytes
		1,       // an empty block
		10, 'x', // claims 9 bytes, but only 1 is left
	}}

	if got := r.bytes(); string(got) != "abc" {
		t.Errorf("first block: got %q, want abc", got)
	}
	if got := r.bytes(); got != nil {
		t.Errorf("second block: got %q, want nil", got)
	}
	if got := r.bytes(); got == nil || len(got) != 0 {
		t.Errorf("third block: got %v, want an empty block that is not nil", got)
	}
	if r.err != nil {
		t.Fatalf("unexpected error: %v", r.err)
	}

	r.bytes()
	if r.err != errRequestTooShort {
		t.Errorf("fourth block: got error %v, want errRequestTooShort", r.err)
	}
}

func TestSkipTaggedFields(t *testing.T) {
	r := &reader{flexible: true, buf: []byte{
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

	// A tagged field that claims more data than there is.
	short := &reader{flexible: true, buf: []byte{1, 0, 9, 'a'}}
	short.skipTaggedFields()
	if short.err != errRequestTooShort {
		t.Errorf("a tagged field that is cut off: got error %v, want errRequestTooShort", short.err)
	}

	// A count of fields that cannot be true: the largest number a varint can
	// hold, with nothing after it. Going through that many fields would take
	// longer than a lifetime, so the reader has to give up at the first one
	// that is not there.
	endless := &reader{flexible: true, buf: []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}}
	endless.skipTaggedFields()
	if endless.err != errRequestTooShort {
		t.Errorf("a count of fields that cannot be true: got error %v, want errRequestTooShort", endless.err)
	}
}

// The old format has no tagged fields, so there is nothing to skip.
func TestTheOldFormatHasNoTaggedFields(t *testing.T) {
	r := &reader{buf: []byte{0x01, 0x02}}
	r.skipTaggedFields()
	if next := r.int16(); next != 0x0102 || r.err != nil {
		t.Errorf("after skipping nothing, read %#x and error %v, want 0x0102", next, r.err)
	}

	var w writer
	w.int16(7)
	w.noTaggedFields()
	if want := []byte{0, 7}; !bytes.Equal(w.buf, want) {
		t.Errorf("got  %v\nwant %v", w.buf, want)
	}
}

func TestWriteInTheFlexibleFormat(t *testing.T) {
	w := writer{flexible: true}
	w.string("hi")
	w.string("")
	w.nullableString("hi")
	w.nullableString("")
	w.arrayLength(3)
	w.arrayLength(0)
	w.bytes([]byte("abc"))
	w.bytes(nil)
	w.int32(5) // numbers are the same in both formats
	w.noTaggedFields()

	want := []byte{
		3, 'h', 'i', // string: 2 bytes long (stored as 2 + 1)
		1,           // an empty string
		3, 'h', 'i', // nullable string with text: written the same way
		0,                // nullable string without text
		4,                // an array of 3 items (the items would follow)
		1,                // an empty array
		4, 'a', 'b', 'c', // 3 bytes
		1,          // no bytes: length 0
		0, 0, 0, 5, // the number 5
		0, // no tagged fields
	}
	if !bytes.Equal(w.buf, want) {
		t.Errorf("got  %v\nwant %v", w.buf, want)
	}
}

// What the writer writes in the flexible format, the reader must read back.
func TestWriteAndReadBackInTheFlexibleFormat(t *testing.T) {
	long := string(bytes.Repeat([]byte("k"), 20000))
	w := writer{flexible: true}
	w.string(long)
	w.arrayLength(200)
	w.bytes([]byte(long))
	w.noTaggedFields()
	w.buf = append(w.buf, make([]byte, 200)...) // so that 200 items are believable

	r := &reader{flexible: true, buf: w.buf}
	if got := r.string(); got != long {
		t.Errorf("read back a string of %d bytes, want %d", len(got), len(long))
	}
	if got := r.arrayLength(); got != 200 {
		t.Errorf("read back an array length of %d, want 200", got)
	}
	if got := r.bytes(); string(got) != long {
		t.Errorf("read back %d bytes, want %d", len(got), len(long))
	}
	r.skipTaggedFields()
	if r.err != nil || len(r.buf) != 200 {
		t.Errorf("got error %v and %d bytes left, want no error and 200 bytes", r.err, len(r.buf))
	}
}

// ---- IDs ----

func TestReadAndWriteUUIDs(t *testing.T) {
	id := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	for _, flexible := range []bool{false, true} { // an ID looks the same in both formats
		w := writer{flexible: flexible}
		w.uuid(id)
		w.int16(7)
		if want := append(id[:], 0, 7); !bytes.Equal(w.buf, want) {
			t.Errorf("flexible=%v: wrote %v, want %v", flexible, w.buf, want)
		}

		r := &reader{flexible: flexible, buf: w.buf}
		if got := r.uuid(); got != id || r.int16() != 7 || r.err != nil {
			t.Errorf("flexible=%v: read back %v (error %v), want %v", flexible, got, r.err, id)
		}
	}

	short := &reader{buf: id[:15]}
	if got := short.uuid(); short.err != errRequestTooShort || got != [16]byte{} {
		t.Errorf("an ID with a byte missing: got %v and error %v, want errRequestTooShort", got, short.err)
	}
}
