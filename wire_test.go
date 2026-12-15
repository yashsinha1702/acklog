package main

import "testing"

func TestReadStrings(t *testing.T) {
	r := &reader{buf: []byte{
		0, 2, 'h', 'i', // old-style string: 2 bytes long, "hi"
		0xff, 0xff, // old-style string: length -1 means "no string"
		3, 'h', 'i', // compact string: 2 bytes long (stored as 2 + 1), "hi"
		0, // compact string: 0 means "no string"
	}}

	got := []string{r.nullableString(), r.nullableString(), r.compactString(), r.compactString()}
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
