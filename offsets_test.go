package main

import (
	"errors"
	"os"
	"reflect"
	"testing"
)

// ---- helpers ----

// commit stores offsets for a group, and waits until that is done.
func (s *offsetStore) commit(group string, commits []offsetCommit) error {
	_, err := s.add(anyTerm, group, commits).wait()
	return err
}

// commitOffset stores one offset for a partition of the topic "orders".
func commitOffset(t testing.TB, store *offsetStore, group string, partition int32, offset int64) {
	t.Helper()
	commit := offsetCommit{topic: "orders", partition: partition, committedOffset: committedOffset{offset: offset}}
	if err := store.commit(group, []offsetCommit{commit}); err != nil {
		t.Fatalf("committing: %v", err)
	}
}

// expectOffset checks what a group has committed for a partition of "orders".
// A want of -1 means: nothing.
func expectOffset(t *testing.T, store *offsetStore, group string, partition int32, want int64) {
	t.Helper()
	got, found := store.get(group, "orders", partition)
	switch {
	case want == -1 && found:
		t.Errorf("group %q has offset %d for partition %d, want none", group, got.offset, partition)
	case want != -1 && !found:
		t.Errorf("group %q has no offset for partition %d, want %d", group, partition, want)
	case want != -1 && got.offset != want:
		t.Errorf("group %q has offset %d for partition %d, want %d", group, got.offset, partition, want)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	stat, err := os.Stat(path)
	if err != nil {
		t.Fatalf("looking at the file: %v", err)
	}
	return stat.Size()
}

// ---- committing and reading back ----

func TestCommittedOffsetsCanBeReadBack(t *testing.T) {
	store := openTestStorage(t, t.TempDir(), false).offsets

	commitOffset(t, store, "billing", 0, 10)
	commitOffset(t, store, "billing", 1, 20)
	commitOffset(t, store, "shipping", 0, 30)

	expectOffset(t, store, "billing", 0, 10)
	expectOffset(t, store, "billing", 1, 20)
	expectOffset(t, store, "shipping", 0, 30)
	expectOffset(t, store, "shipping", 1, -1) // this group never committed partition 1
	expectOffset(t, store, "nobody", 0, -1)
}

func TestALaterCommitReplacesAnEarlierOne(t *testing.T) {
	store := openTestStorage(t, t.TempDir(), false).offsets

	commitOffset(t, store, "billing", 0, 10)
	commitOffset(t, store, "billing", 0, 25)

	expectOffset(t, store, "billing", 0, 25)
}

// One request can commit several partitions, with a note on each.
func TestOneCommitCanCoverSeveralPartitions(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	store := st.offsets

	err := store.commit("billing", []offsetCommit{
		{topic: "payments", partition: 0, committedOffset: committedOffset{offset: 7, metadata: "up to invoice 7"}},
		{topic: "orders", partition: 1, committedOffset: committedOffset{offset: 5}},
		{topic: "orders", partition: 0, committedOffset: committedOffset{offset: 3}},
	})
	if err != nil {
		t.Fatalf("committing: %v", err)
	}

	// Everything the group committed, sorted by topic and partition.
	want := []offsetCommit{
		{topic: "orders", partition: 0, committedOffset: committedOffset{offset: 3}},
		{topic: "orders", partition: 1, committedOffset: committedOffset{offset: 5}},
		{topic: "payments", partition: 0, committedOffset: committedOffset{offset: 7, metadata: "up to invoice 7"}},
	}
	if got := store.all("billing"); !reflect.DeepEqual(got, want) {
		t.Errorf("the group has committed %+v, want %+v", got, want)
	}
	store = restartedStorage(t, st).offsets
	if got := store.all("billing"); !reflect.DeepEqual(got, want) {
		t.Errorf("after a restart the group has committed %+v, want %+v", got, want)
	}
	if others := store.all("shipping"); len(others) != 0 {
		t.Errorf("a group that committed nothing has %d offsets", len(others))
	}
}

// ---- after a restart ----

func TestCommittedOffsetsSurviveARestart(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	commitOffset(t, st.offsets, "billing", 0, 10)
	commitOffset(t, st.offsets, "billing", 1, 20)
	commitOffset(t, st.offsets, "billing", 0, 11) // replaces the first

	st = restartedStorage(t, st)
	expectOffset(t, st.offsets, "billing", 0, 11)
	expectOffset(t, st.offsets, "billing", 1, 20)
}

// ---- waiting for the disk ----

// A consumer may count on a committed offset from the moment that the commit
// is reported as stored. So the disk must have it by then.
func TestACommitWaitsForTheDisk(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), true)
	store := st.offsets
	syncs := 0
	st.journal.files.waitForDisk = func(*os.File) error {
		syncs++
		return nil
	}

	commitOffset(t, store, "billing", 0, 10)
	if syncs != 1 {
		t.Errorf("one commit led to %d syncs, want 1", syncs)
	}
	three := []offsetCommit{{topic: "orders", partition: 0}, {topic: "orders", partition: 1}, {topic: "payments", partition: 0}}
	if err := store.commit("billing", three); err != nil {
		t.Fatalf("committing: %v", err)
	}
	if syncs != 2 {
		t.Errorf("a commit of three partitions led to %d syncs, want 1", syncs-1)
	}
}

// ---- when the disk fails ----

func TestAFailedCommitIsNotShown(t *testing.T) {
	captureLog(t)
	st := openTestStorage(t, t.TempDir(), true)
	commitOffset(t, st.offsets, "billing", 0, 10)

	st.journal.files.waitForDisk = func(*os.File) error { return errors.New("the disk is on fire") }
	failing := offsetCommit{topic: "orders", partition: 0, committedOffset: committedOffset{offset: 11}}
	for range 2 {
		if err := st.offsets.commit("billing", []offsetCommit{failing}); err == nil {
			t.Errorf("a commit that the disk did not confirm was reported as stored")
		}
	}

	// What was stored before can still be read, and the failed commit is not
	// shown as if it had worked.
	expectOffset(t, st.offsets, "billing", 0, 10)
}
