package main

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// The hello, byte by byte. A broker of another version has to understand it, at
// least far enough to say what is wrong.
func TestTheBytesOfAHello(t *testing.T) {
	want := []byte{
		39, 16, // api key 10000
		0, 3, // version 3
		0, 0, 0, 0, // nobody looks at this
		0, 15, 'a', 'c', 'k', 'l', 'o', 'g', ' ', 'b', 'r', 'o', 'k', 'e', 'r', ' ', '2',
		0, 0, 0, 2, // from broker 2
		0, 0, 0, 1, // to broker 1
		0, 0, 0, 3, // of 3
	}
	h := hello{from: 2, to: 1, brokers: 3}
	if got := h.bytes(); !bytes.Equal(got, want) {
		t.Fatalf("the hello\n got: %v\nwant: %v", got, want)
	}
	if got, err := readHello(&reader{buf: want}); err != nil || got != h || !isHello(want) {
		t.Errorf("read back: %+v and error %v, want %+v", got, err, h)
	}

	for _, version := range []byte{2, 4} {
		other := bytes.Clone(want)
		other[3] = version
		if _, err := readHello(&reader{buf: other}); err == nil || !strings.Contains(err.Error(), "same version of acklog") {
			t.Errorf("a hello in version %d: got error %v", version, err)
		}
	}
	for length := range want {
		if _, err := readHello(&reader{buf: want[:length]}); err == nil {
			t.Errorf("the first %d of %d bytes were taken for a hello", length, len(want))
		}
	}
	for _, request := range [][]byte{nil, {39}, {0, 18, 0, 0}} {
		if isHello(request) {
			t.Errorf("%v was taken for a hello", request)
		}
	}
}

// All kinds of messages, byte by byte, without the length and the checksum.
func TestTheBytesOfTheMessagesBetweenBrokers(t *testing.T) {
	for _, c := range []struct {
		m    message
		want []byte
	}{
		{
			message{term: 258, body: voteRequest{trial: true, lastNumber: 5, lastTerm: 4}},
			[]byte{1, 0, 0, 0, 0, 0, 0, 1, 2, 1, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 4},
		},
		{
			message{term: 3, body: voteAnswer{trial: false, yes: true}},
			[]byte{2, 0, 0, 0, 0, 0, 0, 0, 3, 0, 1},
		},
		{
			message{term: 3, body: appendRequest{after: 6, afterTerm: 2, committed: 7, tooFarBehind: true, newcomer: 772, enough: 10, entries: []entry{
				{number: 7, term: 2, change: []byte("hi")},
				{number: 8, term: 3},
			}}},
			[]byte{
				3, 0, 0, 0, 0, 0, 0, 0, 3,
				0, 0, 0, 0, 0, 0, 0, 6, // after change 6
				0, 0, 0, 0, 0, 0, 0, 2, // of term 2
				0, 0, 0, 2, // come two changes:
				0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 2, 'h', 'i', // one from term 2
				0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, // and an empty one from term 3
				0, 0, 0, 0, 0, 0, 0, 7, // 7 changes count
				1,                      // it is too far behind
				0, 0, 0, 0, 0, 0, 3, 4, // newcomer 772
				0, 0, 0, 0, 0, 0, 0, 10, // is not one any more with 10 changes
			},
		},
		{
			message{term: 3, body: appendRequest{after: 6, afterTerm: 2}},
			slices.Concat([]byte{3, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 2}, make([]byte, 4+8+1+8+8)),
		},
		{
			message{term: 3, body: appendAnswer{fits: true, has: 9}},
			[]byte{4, 0, 0, 0, 0, 0, 0, 0, 3, 1, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0},
		},
		{
			message{term: 3, body: appendAnswer{has: 9, newcomer: 772}},
			[]byte{4, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 3, 4},
		},
		{
			message{term: 0, body: diskList{disks: []int64{772, 0}}},
			[]byte{5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 3, 4, 0, 0, 0, 0, 0, 0, 0, 0},
		},
		{
			message{body: areYouThere{}},
			[]byte{6, 0, 0, 0, 0, 0, 0, 0, 0},
		},
	} {
		frame := messageFrame(c.m)
		length, checksum := binary.BigEndian.Uint32(frame), binary.BigEndian.Uint32(frame[4:])
		if int(length) != len(frame)-4 || checksum != crc32.Checksum(frame[8:], crc32c) {
			t.Errorf("%T: the length is %d and the checksum %x, and the frame is %v", c.m.body, length, checksum, frame)
		}
		if got := frame[8:]; !bytes.Equal(got, c.want) {
			t.Errorf("%T\n got: %v\nwant: %v", c.m.body, got, c.want)
		}
		if got, err := readMessage(frame[4:]); err != nil || !reflect.DeepEqual(got, c.m) {
			t.Errorf("%T, read back: %+v and error %v, want %+v", c.m.body, got, err, c.m)
		}

		// Whatever is damaged on the way is noticed.
		for i := 4; i < len(frame); i++ {
			damaged := bytes.Clone(frame[4:])
			damaged[i-4] ^= 0x10
			if _, err := readMessage(damaged); err != errDamagedMessage {
				t.Errorf("%T with a changed byte at position %d: got error %v, want %q", c.m.body, i, err, errDamagedMessage)
			}
			if _, err := readMessage(frame[4:i]); err == nil {
				t.Errorf("%T: the first %d bytes were read as a message", c.m.body, i-4)
			}
		}
	}
}

// withChecksum puts the right checksum in front of a message, whatever it is.
func withChecksum(contents []byte) []byte {
	return append(binary.BigEndian.AppendUint32(nil, crc32.Checksum(contents, crc32c)), contents...)
}

func TestMessagesThatMakeNoSense(t *testing.T) {
	for what, contents := range map[string][]byte{
		"nothing at all":             {},
		"a kind that does not exist": {9, 0, 0, 0, 0, 0, 0, 0, 3, 1, 1, 1, 1},
		"an answer that ends early":  {4, 0, 0, 0, 0, 0, 0, 0, 3, 1, 0, 0},
		"more changes than there is room for": slices.Concat(
			[]byte{3, 0, 0, 0, 0, 0, 0, 0, 3}, make([]byte, 16), []byte{0x7f, 0xff, 0xff, 0xff}, make([]byte, 20)),
	} {
		if m, err := readMessage(withChecksum(contents)); err == nil {
			t.Errorf("%s was read as %+v", what, m)
		}
	}
}

// Whatever comes in from another broker, it must not crash this one. And what
// can be read comes out the same when it is written again.
func FuzzReadMessage(f *testing.F) {
	for _, body := range []any{
		voteRequest{trial: true, lastNumber: 5, lastTerm: 4},
		voteAnswer{yes: true},
		appendRequest{after: 6, afterTerm: 2, committed: 7, entries: []entry{{7, 2, []byte("hi")}, {8, 2, []byte("there")}}},
		appendAnswer{fits: true, has: 9},
		diskList{disks: []int64{772, 0}},
	} {
		f.Add(messageFrame(message{term: 3, body: body})[8:])
	}
	f.Fuzz(func(t *testing.T, contents []byte) {
		m, err := readMessage(withChecksum(contents))
		if err != nil {
			return
		}
		again, err := readMessage(messageFrame(m)[4:])
		if err != nil || !reflect.DeepEqual(again, m) {
			t.Errorf("%+v was written and read back as %+v (error %v)", m, again, err)
		}
	})
}
