package main

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// The file with the vote, byte by byte. A later version of the broker has to
// read what this one writes, or at least say that it cannot.
func TestTheBytesOfAVote(t *testing.T) {
	dir := t.TempDir()
	f := newVoteFile(dir, 2, 3)
	f.disk = 772
	if err := f.store(258, 1, true); err != nil {
		t.Fatal(err)
	}
	want := bytesOf([]entry{{number: 0, term: 258, change: []byte{
		0, 0, 0, 2, // the version of the folder
		0, 0, 0, 2, // broker 2
		0, 0, 0, 3, // of 3
		0, 0, 0, 1, // voted for broker 1
		0, 0, 0, 0, 0, 0, 3, 4, // the disk has the number 772
		1, // it is a newcomer
	}}})
	if got, err := os.ReadFile(filepath.Join(dir, "~vote")); err != nil || !bytes.Equal(got, want) {
		t.Errorf("the file holds\n%v (error %v), want\n%v", got, err, want)
	}

	// It is read back, also by a broker that has not voted, and by one that is
	// not a newcomer.
	for _, want := range []remembered{{term: 7, votedFor: 3, disk: 772}, {term: 7, votedFor: nobody, disk: 772}, {term: 7, votedFor: 1, disk: 772, newcomer: true}} {
		if err := f.store(want.term, want.votedFor, want.newcomer); err != nil {
			t.Fatal(err)
		}
		if got, err := newVoteFile(dir, 2, 3).load(); !reflect.DeepEqual(got, want) || err != nil {
			t.Errorf("read back: %+v (error %v), want %+v", got, err, want)
		}
	}

	// Version 1 had no newcomers.
	old := bytesOf([]entry{{term: 5, change: []byte{0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 1}}})
	if err := os.WriteFile(filepath.Join(dir, "~vote"), old, 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := f.load()
	if want := (remembered{term: 5, votedFor: 1, disk: got.disk}); !reflect.DeepEqual(got, want) || err != nil || got.disk <= 0 {
		t.Errorf("read from an older version: %+v (error %v), want term 5, a vote for broker 1, and a number for the disk", got, err)
	}
	if err := f.store(6, 1, false); err != nil {
		t.Fatal(err)
	}
	if again, err := newVoteFile(dir, 2, 3).load(); again.disk != got.disk || err != nil {
		t.Errorf("the number of the disk is %d (error %v), and it was %d before", again.disk, err, got.disk)
	}
}

// An empty folder can be a new one, or the disk was lost. The broker cannot know
// that, so it is a newcomer. A broker without others has nobody to ask.
func TestAnEmptyFolder(t *testing.T) {
	seen := make(map[int64]bool)
	for range 100 {
		dir := t.TempDir()
		first, err := newVoteFile(dir, 2, 3).load()
		if err != nil || first.term != 0 || first.votedFor != nobody || !first.newcomer || first.disk <= 0 || seen[first.disk] {
			t.Fatalf("a new broker remembers %+v (error %v), want a newcomer in term 0, without a vote, and with a number for its disk that no other one has", first, err)
		}
		seen[first.disk] = true
		if again, err := newVoteFile(dir, 2, 3).load(); !reflect.DeepEqual(again, first) || err != nil {
			t.Fatalf("after a restart it remembers %+v (error %v), want %+v", again, err, first)
		}
	}
	if alone, err := newVoteFile(t.TempDir(), 1, 1).load(); alone.newcomer || err != nil {
		t.Errorf("a broker without others is a newcomer (error %v)", err)
	}
}

func TestVotesThatAreNotTaken(t *testing.T) {
	dir := t.TempDir()
	if err := newVoteFile(dir, 2, 3).store(5, 2, false); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, voteFileName)
	good, _ := os.ReadFile(path)

	// Another broker has nothing to do with this folder. And neither does the
	// same one when there are suddenly more brokers, or fewer.
	for _, other := range []struct{ id, brokers int32 }{{1, 3}, {2, 5}, {1, 1}} {
		_, err := newVoteFile(dir, other.id, other.brokers).load()
		if err == nil || !strings.Contains(err.Error(), "belongs to broker 2 of 3") {
			t.Errorf("broker %d of %d read the vote of broker 2 of 3 with the error %v", other.id, other.brokers, err)
		}
	}

	for what, contents := range map[string][]byte{
		"is damaged":              append(bytes.Clone(good), 0),
		"version 0":               bytesOf([]entry{{term: 5, change: []byte{0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 2}}}),
		"version 3":               bytesOf([]entry{{term: 5, change: []byte{0, 0, 0, 3, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 2}}}),
		"ended before":            bytesOf([]entry{{term: 5, change: []byte{0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3}}}),
		"what it has promised to": {},
	} {
		if err := os.WriteFile(path, contents, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := newVoteFile(dir, 2, 3).load(); err == nil || !strings.Contains(err.Error(), what) {
			t.Errorf("got error %v, want one with %q in it", err, what)
		}
		if left, _ := os.ReadFile(path); !bytes.Equal(left, contents) {
			t.Errorf("the file that cannot be read was changed")
		}
	}
}
