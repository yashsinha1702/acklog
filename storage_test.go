package main

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// ---- helpers ----

// openTestStorage opens the storage in a data folder, and closes it again when
// the test ends.
func openTestStorage(t testing.TB, dataDir string, syncWrites bool) *storage {
	t.Helper()
	st, err := openStorage(dataDir, syncWrites)
	if err != nil {
		t.Fatalf("opening the storage: %v", err)
	}
	t.Cleanup(st.close)
	return st
}

// restartedStorage closes the storage and opens the same folder again. Closing
// writes nothing that is not in the journal already, so this is also what is
// left after the broker was killed.
func restartedStorage(t testing.TB, st *storage) *storage {
	t.Helper()
	st.close()
	return openTestStorage(t, st.dir, st.journal.syncWrites)
}

// settle waits until the journal has written and carried out everything that
// was added to it so far.
func settle(t testing.TB, st *storage) {
	t.Helper()
	topics := st.topics.all()
	if len(topics) == 0 {
		return
	}
	// Asking for a topic that exists already changes nothing, and the answer
	// comes after everything that was added before.
	var change writer
	change.int8(changeNewTopic)
	change.string(topics[0].name)
	change.uuid(newTopicID())
	change.int32(1)
	if _, err := st.journal.add(change.buf).wait(); err != errTopicExists {
		t.Fatalf("waiting for the journal: %v", err)
	}
}

// copyOf copies the data folder of a storage as it is now. This is what a
// broker would find that is started after this one was killed.
func copyOf(t testing.TB, st *storage) string {
	t.Helper()
	settle(t, st)
	resume := pauseCheckpoints(st.journal)
	defer resume()
	return copyFolder(t, st.dir)
}

// pauseCheckpoints waits until no checkpoint is being stored, and sees to it
// that none is begun until resume is called. In a copy that is made during a
// checkpoint, some of the files would be from before it and some from after it.
func pauseCheckpoints(j *journal) (resume func()) {
	j.mu.Lock()
	before := j.checkpointAfter
	j.checkpointAfter = math.MaxInt64
	j.mu.Unlock()
	for {
		j.mu.Lock()
		busy := j.checkpointing && j.broken == nil
		j.mu.Unlock()
		if !busy {
			break
		}
		time.Sleep(time.Millisecond)
	}
	return func() {
		j.mu.Lock()
		defer j.mu.Unlock()
		j.checkpointAfter = before
	}
}

// endOfJournal waits until the journal has written everything that was added to
// it so far. It returns where the journal ends then: the name of its last file,
// how long that is, and the number of the last change.
func endOfJournal(t testing.TB, st *storage) (file string, size, number int64) {
	t.Helper()
	settle(t, st)
	resume := pauseCheckpoints(st.journal) // otherwise the journal may just be moving on to a new file
	defer resume()
	return filepath.Base(st.journal.file.Name()), st.journal.size, st.journal.next - 1
}

// checkpointNow makes a checkpoint, and waits until it is stored.
func checkpointNow(t testing.TB, st *storage) {
	t.Helper()
	pauseCheckpoints(st.journal) // wait for one that may be going on
	st.journal.mu.Lock()
	st.journal.checkpointAfter = 1
	st.journal.mu.Unlock()
	settle(t, st) // the change that this makes is followed by a checkpoint

	files := func() string { return journalFiles(t, st.dir) }
	for deadline := time.Now().Add(5 * time.Second); files() == "1" || strings.Contains(files(), " "); time.Sleep(time.Millisecond) {
		if err := st.journal.check(); err != nil {
			t.Fatalf("making a checkpoint: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("there is no checkpoint; the journal has the files %s", files())
		}
	}
	pauseCheckpoints(st.journal) // no more of them
}

// mustCreate creates a topic and fails the test if that does not work.
func mustCreate(t testing.TB, store *topicStore, name string, partitions int) {
	t.Helper()
	if code, message := store.create(name, partitions, false); code != errorNone {
		t.Fatalf("creating %q: error %d (%s)", name, code, message)
	}
}

// contentsOf describes everything that is stored, as text: every topic with
// its messages, every committed offset, what the share groups have done and
// the count of producer IDs. Two storages with the same text have the same
// contents.
func contentsOf(t testing.TB, st *storage) string {
	t.Helper()
	var lines []string
	say := func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }

	for _, topic := range st.topics.all() {
		say("topic %s: ID %s, %d partitions", topic.name, topic.id, len(topic.partitions))
		for i, partition := range topic.partitions {
			batches, end, err := partition.read(0, math.MaxInt32, true)
			if err != nil {
				t.Fatalf("reading %s partition %d: %v", topic.name, i, err)
			}
			if end > 0 {
				say("topic %s partition %d: %d messages in %d batches, %d bytes with the checksum %x",
					topic.name, i, end, len(partition.batches), len(batches), crc32.ChecksumIEEE(batches))
			}
			for id, producer := range partition.producers {
				say("topic %s partition %d: producer %d in epoch %d has sent %v", topic.name, i, id, producer.epoch, producer.batches)
			}
		}
	}
	for group := range st.offsets.groups {
		say("group %q: %+v", group, st.offsets.all(group))
	}
	for key, state := range st.shares.stored {
		say("share group %q: topic %s partition %d: %x", key.group, topicID(key.topic), key.index, state)
	}
	say("producer IDs: %d", st.producerIDs.reserved)
	slices.Sort(lines) // the maps come in any order
	return strings.Join(lines, "\n")
}

// fillStorage puts something of every kind into a storage.
func fillStorage(t testing.TB, st *storage) {
	t.Helper()
	mustCreate(t, st.topics, "orders", 3)
	mustCreate(t, st.topics, "empty", 2)
	orders, _ := st.topics.get("orders")
	store(t, st.topics, "orders", 0, "a", "b")
	for _, batch := range [][]byte{numbered(makeBatch("c"), 7, 0, 0), numbered(makeBatch("d", "e"), 7, 0, 1)} {
		if _, err := st.topics.addBatch(orders, 1, batch).wait(); err != nil {
			t.Fatalf("adding a batch: %v", err)
		}
	}
	commitOffset(t, st.offsets, "billing", 0, 3)
	commitOffset(t, st.offsets, "billing", 1, 1)
	commitOffset(t, st.offsets, "shipping", 0, 2)
	if _, _, err := st.shares.handOut("jobs", "ana", []topicPartition{{orders, 0}, {orders, 1}}, 3, maxFetchBytes); err != nil {
		t.Fatalf("handing out: %v", err)
	}
	if change, code := st.shares.acknowledge("jobs", "ana", topicPartition{orders, 0}, []acknowledgement{one(0, 0, ackAccept)}); code != errorNone {
		t.Fatalf("acknowledging: error %d", code)
	} else if _, err := change.wait(); err != nil {
		t.Fatalf("acknowledging: %v", err)
	}
	if _, err := st.producerIDs.take(); err != nil {
		t.Fatalf("taking a producer ID: %v", err)
	}
}

// ---- the files, byte by byte ----

// A later version of the broker has to read what this one writes. So the bytes
// of a change may not change. (The one of share groups is in
// share_journal_test.go.)
func TestTheBytesOfEveryKindOfChange(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	mustCreate(t, st.topics, "hi", 3)
	hi, _ := st.topics.get("hi")
	batch := makeBatch("a")
	if _, err := st.topics.addBatch(hi, 2, bytes.Clone(batch)).wait(); err != nil {
		t.Fatal(err)
	}
	if err := st.offsets.commit("g", []offsetCommit{
		{topic: "hi", partition: 2, committedOffset: committedOffset{offset: 258, metadata: "ok"}},
		{topic: "x", partition: 0, committedOffset: committedOffset{offset: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.producerIDs.take(); err != nil {
		t.Fatal(err)
	}

	id := hi.id[:]
	want := [][]byte{
		slices.Concat([]byte{1, 0, 2, 'h', 'i'}, id, []byte{0, 0, 0, 3}), // a new topic: its name, ID and number of partitions
		slices.Concat([]byte{2}, id, []byte{0, 0, 0, 2}, batch),          // a batch: topic ID, partition, and the batch as it was sent
		{
			3,         // a commit
			0, 1, 'g', // the group
			0, 0, 0, 2, // two offsets
			0, 2, 'h', 'i', 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 1, 2, 0, 2, 'o', 'k', // topic, partition, offset 258, note
			0, 1, 'x', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0,
		},
		{5}, // a thousand producer IDs
	}
	got := changesIn(t, st.dir)
	if len(got) != len(want) {
		t.Fatalf("there are %d changes in the journal, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Errorf("change %d\n got: %v\nwant: %v", i+1, got[i], want[i])
		}
	}
}

func TestTheBytesOfACheckpoint(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	mustCreate(t, st.topics, "hi", 2)
	hi, _ := st.topics.get("hi")
	batch := makeBatch("a", "b")
	if _, err := st.topics.addBatch(hi, 1, bytes.Clone(batch)).wait(); err != nil {
		t.Fatal(err)
	}
	commitOffset(t, st.offsets, "g", 3, 258)
	if _, _, err := st.shares.handOut("jobs", "ana", []topicPartition{{hi, 1}}, 1, maxFetchBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := st.producerIDs.take(); err != nil {
		t.Fatal(err)
	}
	checkpointNow(t, st) // this adds a change of its own, number 6

	id := hi.id[:]
	fields := slices.Concat([]byte{
		0, 0, 0, 0, 0, 0, 0, 6, // after change 6
		0, 0, 0, 0, 0, 0, 3, 0xe8, // 1000 producer IDs are reserved
		0, 0, 0, 1, // one topic
		0, 2, 'h', 'i',
	}, id, []byte{
		0, 0, 0, 2, // two partitions
		0, 0, 0, 0, 0, 0, 0, 0, // the first one has no messages
		0, 0, 0, 0, 0, 0, 0, byte(len(batch)), // the file of the second one has one batch
		0, 0, 0, 1, // one group
		0, 1, 'g',
		0, 0, 0, 1, // with one offset
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 1, 2, 0, 0,
		0, 0, 0, 1, // one share group
		0, 0, 0, 4, 'j', 'o', 'b', 's',
	}, id, []byte{
		0, 0, 0, 1, // partition 1
		0, 0, 0, 19, // 19 bytes about it:
		0, 0, 0, 0, 0, 0, 0, 0, // it starts at offset 0
		0, 0, 0, 1, // one run
		1, 0, 1, 0, 0, 0, 1, // locked, handed out once, one message
	})
	want := appendEntry(nil, fields, crc32.Checksum(fields, crc32c))
	got, err := os.ReadFile(filepath.Join(st.dir, "~checkpoint"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("the checkpoint\n got: %v\nwant: %v", got, want)
	}
}

// ---- stopping and starting again ----

// Everything is there again after a restart: from the journal, from the
// checkpoint, or from both. And the broker can go on with it.
func TestEverythingSurvivesARestart(t *testing.T) {
	for _, syncWrites := range []bool{true, false} {
		for _, when := range []string{"without a checkpoint", "with a checkpoint at the end", "with a checkpoint in the middle", "with nothing but a checkpoint"} {
			st := openTestStorage(t, t.TempDir(), syncWrites)
			if when == "with a checkpoint in the middle" {
				mustCreate(t, st.topics, "payments", 1)
				store(t, st.topics, "payments", 0, "x", "y", "z")
				commitOffset(t, st.offsets, "billing", 0, 1)
				checkpointNow(t, st)
				store(t, st.topics, "payments", 0, "later")
			}
			fillStorage(t, st)
			if strings.HasSuffix(when, "checkpoint at the end") || when == "with nothing but a checkpoint" {
				checkpointNow(t, st)
			}
			if when == "with a checkpoint at the end" {
				store(t, st.topics, "empty", 1, "the first message here")
			}

			for restart := 1; restart <= 3; restart++ {
				before := contentsOf(t, st)
				st = restartedStorage(t, st)
				if after := contentsOf(t, st); after != before {
					t.Fatalf("%s (fsync %v): after restart %d there is\n%s\nwant\n%s", when, syncWrites, restart, after, before)
				}
				if offset, want := store(t, st.topics, "orders", 0, "f"), int64(1+restart); offset != want {
					t.Errorf("%s: after restart %d a new message got offset %d, want %d", when, restart, offset, want)
				}
			}
		}
	}
}

// A new data folder has nothing in it but the first file of the journal.
func TestANewDataFolder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new", "data")
	st := openTestStorage(t, dir, true)
	if got, want := contentsOf(t, st), "producer IDs: 0"; got != want {
		t.Errorf("a new storage has the contents %q, want %q", got, want)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 || entries[0].Name() != "~journal-00000000000000000001" {
		t.Errorf("a new data folder holds %v", entries)
	}
	st = restartedStorage(t, st)
	fillStorage(t, st)
}

// Closing the storage finishes everything that is still on its way, and leaves
// no file open.
func TestClosingTheStorage(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	fillStorage(t, st)
	orders, _ := st.topics.get("orders")
	var batches []*pendingChange
	for range 200 {
		batches = append(batches, st.topics.addBatch(orders, 2, makeBatch("a")))
	}
	st.close()
	for i, batch := range batches {
		if offset, err := batch.wait(); offset != int64(i) || err != nil {
			t.Fatalf("batch %d got offset %d and error %v", i, offset, err)
		}
	}
	for _, file := range []*os.File{st.journal.file, orders.partitions[0].file, orders.partitions[1].file, orders.partitions[2].file} {
		if err := file.Close(); !errors.Is(err, os.ErrClosed) {
			t.Errorf("%s was still open", file.Name())
		}
	}
}

// An older version of acklog kept its files in another way. To this version
// such a folder would look empty, and all of its topics would be gone.
func TestTheFolderOfAnOlderVersionIsRefused(t *testing.T) {
	dir := t.TempDir()
	os.Mkdir(filepath.Join(dir, "orders"), 0o755)
	os.WriteFile(filepath.Join(dir, "orders", "0.log"), makeBatch("a"), 0o644)
	os.WriteFile(filepath.Join(dir, "~offsets"), nil, 0o644)

	st, err := openStorage(dir, false)
	if err == nil {
		st.close()
		t.Fatalf("the folder of an older version was opened as if it were empty")
	}
	if !strings.Contains(err.Error(), "older version") || !strings.Contains(err.Error(), dir) {
		t.Errorf("the error %q does not say what is wrong", err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 2 {
		t.Errorf("the broker put something into the folder: %v", entries)
	}
}

// ---- when files are damaged ----

// Without the checkpoint nobody knows how things stood. Going on without it
// would be like starting from nothing.
func TestTheBrokerDoesNotStartWithADamagedCheckpoint(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	fillStorage(t, st)
	checkpointNow(t, st)
	st.close()
	path := st.checkpointPath()
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	damaged := map[string][]byte{
		"empty":                    {},
		"without its last byte":    good[:len(good)-1],
		"with something behind it": append(bytes.Clone(good), 0),
	}
	for i := range good {
		changed := bytes.Clone(good)
		changed[i] ^= 0x10
		damaged[fmt.Sprintf("with byte %d changed", i)] = changed
	}
	// A whole entry, and it ends too early.
	short := good[entryHeaderSize : len(good)-1]
	damaged["with a field missing"] = appendEntry(nil, short, crc32.Checksum(short, crc32c))

	for what, contents := range damaged {
		if err := os.WriteFile(path, contents, 0o644); err != nil {
			t.Fatal(err)
		}
		if again, err := openStorage(st.dir, false); err == nil {
			again.close()
			t.Errorf("the broker started with a checkpoint %s", what)
		} else if !strings.Contains(err.Error(), path) {
			t.Errorf("a checkpoint %s: the error %q does not name the file", what, err)
		}
	}
	// It is there, and it cannot be read: a folder has its name.
	os.Remove(path)
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if again, err := openStorage(st.dir, false); err == nil {
		again.close()
		t.Errorf("the broker started with a checkpoint that it cannot read")
	} else if !strings.Contains(err.Error(), path) {
		t.Errorf("a checkpoint that cannot be read: the error %q does not name it", err)
	}
	os.Remove(path)

	if err := os.WriteFile(path, good, 0o644); err != nil {
		t.Fatal(err)
	}
	openTestStorage(t, st.dir, false)

	// The checkpoint is fine, and the journal after it is gone. The error says
	// which file is missing.
	st.close()
	missing := lastJournalFile(t, st.dir)
	if err := os.Remove(missing); err != nil {
		t.Fatal(err)
	}
	if again, err := openStorage(st.dir, false); err == nil {
		again.close()
		t.Errorf("the broker started without its journal")
	} else if !strings.Contains(err.Error(), missing) {
		t.Errorf("the error %q does not name the missing file %s", err, missing)
	}
}

// What a broker leaves behind that is killed while it writes a checkpoint is
// not a checkpoint.
func TestAnUnfinishedCheckpointIsNotUsed(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	fillStorage(t, st)
	before := contentsOf(t, st)
	st.close()
	if err := os.WriteFile(st.checkpointPath()+"~new", []byte("half a chec"), 0o644); err != nil {
		t.Fatal(err)
	}
	st = openTestStorage(t, st.dir, false)
	if after := contentsOf(t, st); after != before {
		t.Errorf("there is\n%s\nwant\n%s", after, before)
	}
	checkpointNow(t, st)
	st = restartedStorage(t, st)
	if after := contentsOf(t, st); after != before {
		t.Errorf("after a checkpoint there is\n%s\nwant\n%s", after, before)
	}
}

// The checkpoint speaks for messages, and their file is damaged or gone.
func TestTheBrokerDoesNotStartWithoutMessagesThatWereStored(t *testing.T) {
	for what, damage := range map[string]func(path string) error{
		"is gone":      os.Remove,
		"is too short": func(path string) error { return os.Truncate(path, 10) },
	} {
		st := openTestStorage(t, t.TempDir(), false)
		fillStorage(t, st)
		checkpointNow(t, st)
		orders, _ := st.topics.get("orders")
		path := st.topics.partitionPath(orders, 1)
		st.close()
		if err := damage(path); err != nil {
			t.Fatal(err)
		}
		if again, err := openStorage(st.dir, false); err == nil {
			again.close()
			t.Errorf("the broker started, and the file of a partition %s", what)
		} else if !strings.Contains(err.Error(), path) {
			t.Errorf("the file of a partition %s: the error %q does not name it", what, err)
		}
	}
}

// A change in the journal that makes no sense to this version stops the start.
// Leaving it out would be a guess.
func TestTheBrokerDoesNotStartWithAChangeItCannotRead(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	fillStorage(t, st)
	settle(t, st)
	st.close()
	journal := st.journal.pathOf(1)
	good, err := os.ReadFile(journal)
	if err != nil {
		t.Fatal(err)
	}

	unreadable := map[string][]byte{
		"of a kind that does not exist":         {99, 1, 2, 3},
		"with a batch for an unknown topic":     slices.Concat([]byte{2}, make([]byte, 16), []byte{0, 0, 0, 0}, makeBatch("a")),
		"with a batch that is not one":          nil,
		"with a batch for an unknown partition": nil,
	}
	for _, change := range changesIn(t, st.dir) {
		switch change[0] {
		case byte(changeProducerIDs):
			continue // this one has no fields
		case byte(changeBatch):
			damaged := bytes.Clone(change)
			damaged[len(damaged)-1] ^= 0xff
			unreadable["with a batch that is not one"] = damaged
			elsewhere := bytes.Clone(change)
			elsewhere[1+16+3] = 3 // orders has the partitions 0 to 2
			unreadable["with a batch for an unknown partition"] = elsewhere
		}
		unreadable[fmt.Sprintf("of kind %d that ends too early", change[0])] = change[:len(change)-1]
		unreadable[fmt.Sprintf("of kind %d with nothing in it", change[0])] = change[:1]
	}
	for what, change := range unreadable {
		contents := appendEntry(bytes.Clone(good), change, crc32.Checksum(change, crc32c))
		if err := os.WriteFile(journal, contents, 0o644); err != nil {
			t.Fatal(err)
		}
		if again, err := openStorage(st.dir, false); err == nil {
			again.close()
			t.Errorf("the broker started with a change %s", what)
		} else if !strings.Contains(err.Error(), journal) && !strings.Contains(err.Error(), "share group \"jobs\"") {
			t.Errorf("a change %s: the error %q does not say where it is", what, err)
		}
	}
}

// If the broker does not start because something is wrong with its files, it
// leaves them as they are. Somebody may want to rescue what is in them.
func TestABrokerThatDoesNotStartChangesNothing(t *testing.T) {
	captureLog(t)
	st := openTestStorage(t, t.TempDir(), true)
	fillStorage(t, st)
	checkpointNow(t, st)
	// More messages, for a partition that is in the checkpoint and for one that
	// had none then.
	store(t, st.topics, "orders", 0, "after", "the", "checkpoint")
	store(t, st.topics, "empty", 1, "not empty any more")
	settle(t, st)
	stored := contentsOf(t, st)
	st.close()
	// The broker was killed before it could delete the old file of the journal.
	if err := os.WriteFile(st.journal.pathOf(1), entryOf("an old change"), 0o644); err != nil {
		t.Fatal(err)
	}

	addToJournal := func(dir string, bytes []byte) error {
		file, err := os.OpenFile(lastJournalFile(t, dir), os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return err
		}
		defer file.Close()
		_, err = file.Write(bytes)
		return err
	}
	for what, damage := range map[string]func(dir string) error{
		"the checkpoint is damaged":           func(dir string) error { return os.Truncate(filepath.Join(dir, checkpointFileName), 20) },
		"the journal is gone":                 func(dir string) error { return os.Remove(lastJournalFile(t, dir)) },
		"there is a change that nobody knows": func(dir string) error { return addToJournal(dir, entryOf("what is this")) },
		"the journal has a piece, and then a gap": func(dir string) error {
			if err := addToJournal(dir, entryOf("a piece")[:10]); err != nil {
				return err
			}
			return os.WriteFile(newJournal(dir, true).pathOf(1000), entryOf("far away"), 0o644)
		},
		"the last partition's file is gone": func(dir string) error {
			orders, _ := st.topics.get("orders")
			return os.Remove(filepath.Join(dir, orders.folder(), partitionFile(1)))
		},
	} {
		dir := copyFolder(t, st.dir)
		if err := damage(dir); err != nil {
			t.Fatal(err)
		}
		before := everyFile(t, dir)
		if again, err := openStorage(dir, true); err == nil {
			again.close()
			t.Errorf("%s: the broker started", what)
		}
		after := everyFile(t, dir)
		for path := range before {
			if after[path] != before[path] {
				t.Errorf("%s: the broker did not start, and it changed %s from %d bytes to %d", what, path, len(before[path]), len(after[path]))
			}
		}
		if len(after) > len(before) {
			t.Errorf("%s: the broker did not start, and it made new files", what)
		}
	}

	// And without any damage it starts, and tidies up: the old file of the
	// journal, and what a power cut may have left at the end of the partitions'
	// files.
	dir := copyFolder(t, st.dir)
	orders, _ := st.topics.get("orders")
	for partition := range 2 {
		file, err := os.OpenFile(filepath.Join(dir, orders.folder(), partitionFile(partition)), os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatal(err)
		}
		file.Write(make([]byte, 5000))
		file.Close()
	}
	again := openTestStorage(t, dir, true)
	if found := contentsOf(t, again); found != stored {
		t.Errorf("there is\n%s\nwant\n%s", found, stored)
	}
	if got := journalFiles(t, dir); strings.Contains(got, " ") {
		t.Errorf("the journal has the files %s, want only the last one", got)
	}
	orders, _ = again.topics.get("orders")
	for i, partition := range orders.partitions[:2] {
		if size := fileSize(t, partition.path); size != partition.length() {
			t.Errorf("the file of partition %d has %d bytes, want the %d bytes of its messages", i, size, partition.length())
		}
	}
}

// everyFile returns the contents of every file in a folder and in the folders
// in it.
func everyFile(t testing.TB, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		contents, err := os.ReadFile(path)
		files[path] = string(contents)
		return err
	})
	if err != nil {
		t.Fatalf("reading the data folder: %v", err)
	}
	return files
}

// ---- when the disk fails ----

// A batch is in the journal, and then the file of its partition cannot be
// written. The producer is told that something went wrong, and the broker
// stores nothing more. After a restart the batch is there: the journal has it.
func TestABatchThatCannotBeAddedToItsPartition(t *testing.T) {
	lines := captureLog(t)
	st := openTestStorage(t, t.TempDir(), false)
	mustCreate(t, st.topics, "orders", 2)
	orders, _ := st.topics.get("orders")
	store(t, st.topics, "orders", 0, "a")
	store(t, st.topics, "orders", 1, "b")
	orders.partitions[0].file.Close()

	if _, err := st.topics.addBatch(orders, 0, makeBatch("c")).wait(); err == nil {
		t.Errorf("a batch was called stored that could not be written")
	}
	// It is all one list, so nothing that comes after it can be stored either.
	if _, err := st.topics.addBatch(orders, 1, makeBatch("d")).wait(); err == nil {
		t.Errorf("a batch for another partition was called stored")
	}
	if code, _ := st.topics.create("payments", 1, false); code != errorKafkaStorage {
		t.Errorf("creating a topic: error %d, want %d", code, errorKafkaStorage)
	}
	if err := st.offsets.commit("g", []offsetCommit{{topic: "orders"}}); err == nil {
		t.Errorf("an offset was called stored")
	}
	if got, _, err := orders.partitions[1].read(0, 1000, true); err != nil || !bytes.Equal(got, makeBatch("b")) {
		t.Errorf("reading what was stored before: %d bytes and error %v", len(got), err)
	}
	if want := "until it is started again: write " + st.topics.partitionPath(orders, 0); !strings.Contains(lines.String(), want) {
		t.Errorf("the broker logged %q, want it to say what went wrong", lines)
	}

	st = restartedStorage(t, st)
	orders, _ = st.topics.get("orders")
	if a, b := orders.partitions[0].end(), orders.partitions[1].end(); a != 2 || b != 1 {
		t.Errorf("after the restart the partitions end at offsets %d and %d, want 2 and 1", a, b)
	}
}

// The checkpoint may only say that messages are stored if the disk has them.
// Here the disk does not take the file of a partition. So there must not be a
// new checkpoint, and the journal must keep everything.
func TestNoCheckpointBeforeTheMessagesAreSafe(t *testing.T) {
	captureLog(t)
	st := openTestStorage(t, t.TempDir(), false)
	fillStorage(t, st)
	checkpointNow(t, st)
	old, err := os.ReadFile(st.checkpointPath())
	if err != nil {
		t.Fatal(err)
	}
	store(t, st.topics, "orders", 1, "new")
	before := contentsOf(t, st)

	orders, _ := st.topics.get("orders")
	orders.partitions[1].file.Close() // its sync is going to fail
	st.journal.mu.Lock()
	st.journal.checkpointAfter = 1
	st.journal.mu.Unlock()
	settle(t, st)
	for deadline := time.Now().Add(5 * time.Second); st.journal.check() == nil; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("nobody noticed that the messages are not safe")
		}
	}

	if now, err := os.ReadFile(st.checkpointPath()); err != nil || !bytes.Equal(now, old) {
		t.Errorf("there is a new checkpoint")
	}
	st = restartedStorage(t, st)
	if after := contentsOf(t, st); after != before {
		t.Errorf("after a restart there is\n%s\nwant\n%s", after, before)
	}
}

// ---- waiting for the disk ----

// Until the disk has a batch, the producer gets no answer and consumers do not
// see the messages. Otherwise a consumer could read a message that is gone
// again after a power cut.
//
// The producer may lose its patience and send the batch again. That request
// must not be answered any earlier. And if the disk fails, neither of them may
// hear "stored".
func TestMessagesStayHiddenUntilTheDiskHasThem(t *testing.T) {
	captureLog(t)
	for _, diskFails := range []error{nil, errors.New("the disk is on fire")} {
		st := openTestStorage(t, t.TempDir(), true)
		mustCreate(t, st.topics, "orders", 1)
		store(t, st.topics, "orders", 0, "a")
		orders, _ := st.topics.get("orders")
		log := orders.partitions[0]

		begins, finish := blockDisk(st.journal)
		batch := numbered(makeBatch("b", "c"), 7, 0, 0)
		first := st.topics.addBatch(orders, 0, bytes.Clone(batch))
		<-begins
		second := st.topics.addBatch(orders, 0, bytes.Clone(batch))
		notYet(t, "the batch", first)
		notYet(t, "the batch that was sent again", second)
		if end := log.end(); end != 1 {
			t.Errorf("before the disk had the batch the log ended at offset %d, want 1", end)
		}

		finish <- diskFails
		if diskFails != nil {
			for _, request := range []*pendingChange{first, second} {
				if _, err := request.wait(); err == nil {
					t.Errorf("the disk failed, and a request was told that the batch is stored")
				}
			}
			if end := log.end(); end != 1 {
				t.Errorf("after the disk failed the log ends at offset %d, want 1", end)
			}
			continue
		}
		if offset, err := first.wait(); offset != 1 || err != nil {
			t.Errorf("the batch got offset %d and error %v, want offset 1", offset, err)
		}
		if end := log.end(); end != 3 {
			t.Errorf("when the disk had the batch the log ended at offset %d, want 3", end)
		}
		<-begins
		notYet(t, "the batch that was sent again", second)
		finish <- nil
		if offset, err := second.wait(); offset != 1 || err != nil {
			t.Errorf("the batch that was sent again got offset %d and error %v, want offset 1 like the first copy", offset, err)
		}
		if end := log.end(); end != 3 {
			t.Errorf("in the end the log ends at offset %d, want 3: the batch is stored once", end)
		}
		st.journal.waitForDisk = (*os.File).Sync
	}
}
