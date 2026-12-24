package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The file with the vote, byte by byte. A later version of the broker has to
// read what this one writes, or at least say that it cannot.
func TestTheBytesOfAVote(t *testing.T) {
	dir := t.TempDir()
	f := newVoteFile(dir, 2, 3)
	if term, votedFor, err := f.load(); term != 0 || votedFor != nobody || err != nil {
		t.Errorf("a new broker is in term %d and voted for broker %d (error %v), want term 0 and nobody", term, votedFor, err)
	}
	if err := f.store(258, 1); err != nil {
		t.Fatal(err)
	}
	want := bytesOf([]entry{{number: 0, term: 258, change: []byte{
		0, 0, 0, 1, // the version of the folder
		0, 0, 0, 2, // broker 2
		0, 0, 0, 3, // of 3
		0, 0, 0, 1, // voted for broker 1
	}}})
	if got, err := os.ReadFile(filepath.Join(dir, "~vote")); err != nil || !bytes.Equal(got, want) {
		t.Errorf("the file holds\n%v (error %v), want\n%v", got, err, want)
	}

	// It is read back, also by a broker that has not voted.
	for _, votedFor := range []int32{3, nobody} {
		if err := f.store(7, votedFor); err != nil {
			t.Fatal(err)
		}
		if term, got, err := newVoteFile(dir, 2, 3).load(); term != 7 || got != votedFor || err != nil {
			t.Errorf("read back: term %d and broker %d (error %v), want term 7 and broker %d", term, got, err, votedFor)
		}
	}
}

func TestVotesThatAreNotTaken(t *testing.T) {
	dir := t.TempDir()
	if err := newVoteFile(dir, 2, 3).store(5, 2); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, voteFileName)
	good, _ := os.ReadFile(path)

	// Another broker has nothing to do with this folder. And neither does the
	// same one when there are suddenly more brokers, or fewer.
	for _, other := range []struct{ id, brokers int32 }{{1, 3}, {2, 5}, {1, 1}} {
		_, _, err := newVoteFile(dir, other.id, other.brokers).load()
		if err == nil || !strings.Contains(err.Error(), "belongs to broker 2 of 3") {
			t.Errorf("broker %d of %d read the vote of broker 2 of 3 with the error %v", other.id, other.brokers, err)
		}
	}

	for what, contents := range map[string][]byte{
		"is damaged":              append(bytes.Clone(good), 0),
		"version 2":               bytesOf([]entry{{term: 5, change: []byte{0, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 2}}}),
		"ended before":            bytesOf([]entry{{term: 5, change: []byte{0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3}}}),
		"what it has promised to": {},
	} {
		if err := os.WriteFile(path, contents, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := newVoteFile(dir, 2, 3).load(); err == nil || !strings.Contains(err.Error(), what) {
			t.Errorf("got error %v, want one with %q in it", err, what)
		}
		if left, _ := os.ReadFile(path); !bytes.Equal(left, contents) {
			t.Errorf("the file that cannot be read was changed")
		}
	}
}
