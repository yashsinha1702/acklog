package main

import (
	"bytes"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// ---- helpers ----

// openOffsets opens an offset store on the file at path. The test closes it
// when it ends.
func openOffsets(t *testing.T, path string) *offsetStore {
	t.Helper()
	store, err := openOffsetStore(path, false)
	if err != nil {
		t.Fatalf("opening the offset store: %v", err)
	}
	t.Cleanup(store.close)
	return store
}

// commitOffset stores one offset for a partition of the topic "orders".
func commitOffset(t *testing.T, store *offsetStore, group string, partition int32, offset int64) {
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
	store := openOffsets(t, filepath.Join(t.TempDir(), offsetsFileName))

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
	store := openOffsets(t, filepath.Join(t.TempDir(), offsetsFileName))

	commitOffset(t, store, "billing", 0, 10)
	commitOffset(t, store, "billing", 0, 25)

	expectOffset(t, store, "billing", 0, 25)
}

// One request can commit several partitions, with a note on each.
func TestOneCommitCanCoverSeveralPartitions(t *testing.T) {
	path := filepath.Join(t.TempDir(), offsetsFileName)
	store := openOffsets(t, path)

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
	store.close()
	store = openOffsets(t, path)
	if got := store.all("billing"); !reflect.DeepEqual(got, want) {
		t.Errorf("after a restart the group has committed %+v, want %+v", got, want)
	}
	if others := store.all("shipping"); len(others) != 0 {
		t.Errorf("a group that committed nothing has %d offsets", len(others))
	}
}

// ---- the file ----

// The layout of one entry, byte by byte.
func TestOffsetEntryBytes(t *testing.T) {
	key := committedPartition{group: "g", topic: "hi", partition: 2}
	value := committedOffset{offset: 258, metadata: "ok"}

	fields := []byte{
		0, 1, 'g', // group
		0, 2, 'h', 'i', // topic
		0, 0, 0, 2, // partition
		0, 0, 0, 0, 0, 0, 1, 2, // offset 258
		0, 2, 'o', 'k', // the consumer's note
	}
	checksum := crc32.Checksum(fields, crc32c)
	want := []byte{
		0, 0, 0, byte(4 + len(fields)), // how many bytes follow
		byte(checksum >> 24), byte(checksum >> 16), byte(checksum >> 8), byte(checksum),
	}
	want = append(want, fields...)

	got := encodeOffset(key, value)
	if !bytes.Equal(got, want) {
		t.Fatalf("entry bytes\n got: %v\nwant: %v", got, want)
	}

	entry, used := decodeEntry(got)
	gotKey, gotValue := readOffset(entry)
	if gotKey != key || gotValue != value || used != len(got) {
		t.Errorf("reading the entry back gave %+v %+v using %d bytes, want %+v %+v using %d",
			gotKey, gotValue, used, key, value, len(got))
	}
}

func TestCommittedOffsetsSurviveARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), offsetsFileName)
	store := openOffsets(t, path)
	commitOffset(t, store, "billing", 0, 10)
	commitOffset(t, store, "billing", 1, 20)
	commitOffset(t, store, "billing", 0, 11) // replaces the first
	store.close()

	reopened := openOffsets(t, path)
	expectOffset(t, reopened, "billing", 0, 11)
	expectOffset(t, reopened, "billing", 1, 20)
}

// If the broker stops in the middle of writing an entry, the piece that made
// it to the file is cut off at the next start. The consumer was never told
// that this commit was stored.
func TestAHalfWrittenOffsetEntryIsCutOff(t *testing.T) {
	path := filepath.Join(t.TempDir(), offsetsFileName)
	store := openOffsets(t, path)
	commitOffset(t, store, "billing", 0, 10)
	store.close()
	whole := fileSize(t, path)

	// Add the first 9 bytes of another entry.
	entry := encodeOffset(committedPartition{group: "billing", topic: "orders"}, committedOffset{offset: 99})
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("opening the file: %v", err)
	}
	file.Write(entry[:9])
	file.Close()

	reopened := openOffsets(t, path)
	expectOffset(t, reopened, "billing", 0, 10)
	if size := fileSize(t, path); size != whole {
		t.Errorf("the file is %d bytes after the restart, want %d: the half entry should be gone", size, whole)
	}

	// The store works normally afterwards.
	commitOffset(t, reopened, "billing", 0, 12)
	reopened.close()
	expectOffset(t, openOffsets(t, path), "billing", 0, 12)
}

// An entry whose checksum is wrong cannot be trusted, and neither can anything
// after it, because the entry's length may be wrong too.
func TestADamagedOffsetEntryIsCutOffWithEverythingAfterIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), offsetsFileName)
	store := openOffsets(t, path)
	commitOffset(t, store, "billing", 0, 10)
	firstEntry := fileSize(t, path)
	commitOffset(t, store, "billing", 1, 20)
	commitOffset(t, store, "billing", 2, 30)
	store.close()

	// Change the last byte of the second entry's offset.
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the file: %v", err)
	}
	contents[2*firstEntry-3] ^= 0xff
	if err := os.WriteFile(path, contents, 0o644); err != nil {
		t.Fatalf("writing the file: %v", err)
	}

	reopened := openOffsets(t, path)
	expectOffset(t, reopened, "billing", 0, 10)
	expectOffset(t, reopened, "billing", 1, -1)
	expectOffset(t, reopened, "billing", 2, -1)
	if size := fileSize(t, path); size != firstEntry {
		t.Errorf("the file is %d bytes after the restart, want %d", size, firstEntry)
	}
}

// An entry can be whole and still have too few fields. Nothing of it may be
// taken in.
func TestAnOffsetEntryWithTooFewFieldsIsNotTakenIn(t *testing.T) {
	path := filepath.Join(t.TempDir(), offsetsFileName)
	var fields writer
	fields.string("billing")
	fields.string("orders")
	fields.int32(0)
	fields.int64(99) // and no note
	good := encodeOffset(committedPartition{group: "billing", topic: "orders"}, committedOffset{offset: 10})
	if err := os.WriteFile(path, append(good, encodeEntry(fields.buf)...), 0o644); err != nil {
		t.Fatal(err)
	}
	expectOffset(t, openOffsets(t, path), "billing", 0, 10)
}

// ---- dropping old entries ----

// A commit only adds to the file, so old entries pile up. At startup the file
// is rewritten with just the newest entry for each partition.
func TestOldOffsetEntriesAreDroppedAtStartup(t *testing.T) {
	path := filepath.Join(t.TempDir(), offsetsFileName)
	store := openOffsets(t, path)
	commitOffset(t, store, "billing", 1, 500)
	oneEntry := fileSize(t, path)
	for offset := int64(0); offset < 50; offset++ {
		commitOffset(t, store, "billing", 0, offset)
	}
	store.close()
	if size := fileSize(t, path); size != 51*oneEntry {
		t.Fatalf("the file is %d bytes before the restart, want 51 entries of %d bytes", size, oneEntry)
	}

	reopened := openOffsets(t, path)
	expectOffset(t, reopened, "billing", 0, 49)
	expectOffset(t, reopened, "billing", 1, 500)
	if size := fileSize(t, path); size != 2*oneEntry {
		t.Errorf("the file is %d bytes after the restart, want 2 entries of %d bytes", size, oneEntry)
	}
	if _, err := os.Stat(path + unfinishedSuffix); !os.IsNotExist(err) {
		t.Errorf("the temporary file of the rewrite is still there")
	}

	// And the rewritten file can be added to and read again.
	commitOffset(t, reopened, "billing", 0, 50)
	reopened.close()
	again := openOffsets(t, path)
	expectOffset(t, again, "billing", 0, 50)
	expectOffset(t, again, "billing", 1, 500)
}

// A broker that runs for months must not wait for a restart to tidy up.
func TestOldOffsetEntriesAreDroppedWhileRunning(t *testing.T) {
	path := filepath.Join(t.TempDir(), offsetsFileName)
	store := openOffsets(t, path)
	commitOffset(t, store, "billing", 1, 500)
	oneEntry := fileSize(t, path)
	store.journal.tidyAbove = 10 * oneEntry

	for offset := int64(0); offset < 100; offset++ {
		commitOffset(t, store, "billing", 0, offset)
	}

	if size := fileSize(t, path); size > 11*oneEntry {
		t.Errorf("after 101 commits the file holds %d entries, want it kept to 11 or fewer", size/oneEntry)
	}
	expectOffset(t, store, "billing", 0, 99)
	expectOffset(t, store, "billing", 1, 500)

	store.close()
	reopened := openOffsets(t, path)
	expectOffset(t, reopened, "billing", 0, 99)
	expectOffset(t, reopened, "billing", 1, 500)
}

// ---- waiting for the disk ----

// A consumer may count on a committed offset from the moment that the commit
// is reported as stored. So the disk must have it by then.
func TestACommitWaitsForTheDisk(t *testing.T) {
	store, err := openOffsetStore(filepath.Join(t.TempDir(), offsetsFileName), true)
	if err != nil {
		t.Fatalf("opening the offset store: %v", err)
	}
	t.Cleanup(store.close)
	syncs := 0
	store.journal.waitForDisk = func(*os.File) error {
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
	if err := store.commit("billing", nil); err != nil || syncs != 2 {
		t.Errorf("a commit of nothing: %v, and %d syncs, want none", err, syncs-2)
	}

	store.journal.waitForDisk = func(*os.File) error { return errors.New("the disk is on fire") }
	if err := store.commit("billing", three); err == nil {
		t.Error("a commit that the disk did not confirm was reported as stored")
	}
}

// ---- when the disk fails ----

func TestOffsetStoreStopsTakingCommitsAfterAFailure(t *testing.T) {
	store := openOffsets(t, filepath.Join(t.TempDir(), offsetsFileName))
	commitOffset(t, store, "billing", 0, 10)

	store.journal.file.Close() // from now on every write fails
	failing := offsetCommit{topic: "orders", partition: 0, committedOffset: committedOffset{offset: 11}}
	if err := store.commit("billing", []offsetCommit{failing}); err == nil {
		t.Fatalf("a commit to a closed file was reported as stored")
	}
	if err := store.commit("billing", []offsetCommit{failing}); err == nil {
		t.Fatalf("a commit after a failed one was reported as stored")
	}

	// What was stored before can still be read, and the failed commit is not
	// shown as if it had worked.
	expectOffset(t, store, "billing", 0, 10)

	// Even when the disk works again, the store stays shut until a restart:
	// after a failed write nobody knows what the end of the file looks like.
	file, err := os.OpenFile(store.journal.path, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("opening the file again: %v", err)
	}
	store.journal.file = file
	if err := store.commit("billing", []offsetCommit{failing}); err == nil {
		t.Errorf("a commit was stored after an earlier one had failed")
	}
}
