package main

import (
	"math"
	"testing"
)

// What is written into a request can be read from an answer again, in both formats. And if the
// answer is cut off somewhere, that is noticed.
func TestFields(t *testing.T) {
	type fields struct {
		small, code, number, count int64
		big                        int64
		text, none, rest           string
	}
	want := fields{small: -3, code: 256, number: math.MinInt32, count: 2, big: math.MaxInt64, text: "some text", none: "", rest: "raw"}
	for _, flexible := range []bool{false, true} {
		r := &request{flexible: flexible}
		r.int8(int8(want.small))
		r.int16(int16(want.code))
		r.int32(int32(want.number))
		r.count(int(want.count))
		r.int64(want.big)
		r.string(want.text)
		r.noString()
		r.noExtras()
		r.raw([]byte(want.rest))

		read := func(bytes []byte) (fields, error) {
			a := &answer{bytes: bytes, flexible: flexible}
			var got fields
			got.small = int64(a.int8())
			got.code = int64(a.int16())
			got.number = int64(a.int32())
			got.count = int64(a.count())
			got.big = a.int64()
			got.text = a.string()
			got.none = a.string()
			a.extras()
			got.rest = string(a.raw(len(want.rest)))
			return got, a.err
		}
		if got, err := read(r.bytes); err != nil || got != want {
			t.Errorf("flexible=%t: read %+v (%v), want %+v", flexible, got, err, want)
		}
		for length := range r.bytes {
			if _, err := read(r.bytes[:length]); err == nil {
				t.Errorf("flexible=%t: only %d of %d bytes came, and nobody noticed", flexible, length, len(r.bytes))
			}
		}
	}
}
