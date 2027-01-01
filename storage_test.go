package main

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ---- helpers ----

// stillClock returns the cluster of a broker without others, whose clock does
// not tick. So nothing happens in the journal unless the test does something.
func stillClock() *cluster {
	all := alone()
	all.tickTime = time.Hour
	return all
}

// openTestStorage opens the storage in a data folder, and closes it again when
// the test ends.
func openTestStorage(t testing.TB, dataDir string, syncWrites bool) *storage {
	t.Helper()
	st, err := openStorage(dataDir, syncWrites, stillClock())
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
	return openTestStorage(t, st.dir, st.journal.files.syncWrites)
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
	return filepath.Base(st.journal.files.file.Name()), st.journal.files.size, lastChange(t, st.dir)
}

// checkpointNow makes a checkpoint, and waits until it is stored.
func checkpointNow(t testing.TB, st *storage) {
	t.Helper()
	pauseCheckpoints(st.journal) // wait for one that may be going on
	st.journal.atWork.Lock()     // if a round came to its end now, there would be one right away
	st.journal.setSize(1)
	st.journal.atWork.Unlock()
	settle(t, st) // the change that this makes is followed by a checkpoint

	files := func() string { return journalFileNames(t, st.dir) }
	for deadline := time.Now().Add(5 * time.Second); files() == "1" || strings.Contains(files(), " "); time.Sleep(time.Millisecond) {
		if err := st.journal.ready(); err != nil {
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
// its messages, every committed offset, what the share groups have done, who is
// in every consumer group, and the count of producer IDs. Two storages with the
// same text have the same contents.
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
	for name, state := range st.groups.stored {
		say("who is in group %q: %x", name, state)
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
	if err := storeGroup(st, "billing", 1, "ana", "bo"); err != nil {
		t.Fatalf("storing who is in a group: %v", err)
	}
	if _, err := st.producerIDs.take(); err != nil {
		t.Fatalf("taking a producer ID: %v", err)
	}
}

// storeGroup puts into the journal who is in a group.
func storeGroup(st *storage, name string, generation int32, members ...string) error {
	g := newGroup(name)
	g.generation, g.protocolType, g.protocol, g.leader = generation, "consumer", "range", members[0]
	for _, id := range members {
		m := g.add(id)
		m.sessionTimeout, m.rebalanceTimeout = 10*time.Second, 30*time.Second
		m.protocols = []memberProtocol{{"range", []byte(id + " wants orders")}}
		m.assignment = []byte("the share of " + id)
	}
	_, err := st.journal.add(groupChange(g)).wait()
	return err
}

// ---- the files, byte by byte ----

// A later version of the broker has to read what this one writes. So the bytes
// of a change may not change. (The one of share groups is in
// share_journal_test.go, and the one of consumer groups in groups_journal_test.go.)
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
	g := newGroup("g")
	g.generation = 9
	if _, err := st.journal.add(groupChange(g)).wait(); err != nil {
		t.Fatal(err)
	}
	checkpointNow(t, st) // this adds a change of its own, number 8

	id := hi.id[:]
	fields := slices.Concat([]byte{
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
		0, 0, 0, 1, // one consumer group
		0, 1, 'g',
		0, 0, 0, 14, // 14 bytes about it:
		0, 0, 0, 9, // it is in generation 9
		0, 0, 0, 0, 0, 0, // it is used for nothing, has no protocol and no leader
		0, 0, 0, 0, // and nobody is in it
	})
	want := bytesOf([]entry{{number: 8, term: 1, change: fields}})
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

// A change can be a small part of a long message from another broker. Whoever keeps a piece
// of it keeps all of that in memory. So nobody may, whatever kind of change it is. The same
// goes for the checkpoint, which has everything in it.
func TestNobodyKeepsAPieceOfAChange(t *testing.T) {
	st, other := openTestStorage(t, t.TempDir(), false), openTestStorage(t, t.TempDir(), false)
	fillStorage(t, st)
	settle(t, st)
	expectTheSame := func(after string) {
		t.Helper()
		if got, want := contentsOf(t, other), contentsOf(t, st); got != want {
			t.Errorf("after %s there is\n%s\nwant\n%s", after, got, want)
		}
	}
	kinds := make(map[int8]bool)
	for _, change := range changesIn(t, st.dir) {
		kinds[int8(change[0])] = true
		message := bytes.Clone(change)
		if _, err := other.carryOut(message); err != nil {
			t.Fatalf("carrying out % x: %v", change, err)
		}
		for i := range message {
			message[i] = '?'
		}
	}
	if len(kinds) != int(changeGroup) {
		t.Errorf("there are %d kinds of changes in this test, want all %d", len(kinds), changeGroup)
	}
	expectTheSame("the changes")

	var checkpoint writer
	st.offsets.writeTo(&checkpoint)
	st.shares.writeTo(&checkpoint)
	st.groups.writeTo(&checkpoint)
	fields := &reader{buf: checkpoint.buf}
	other.offsets.readFrom(fields)
	other.shares.readFrom(fields)
	other.groups.readFrom(fields)
	if fields.err != nil || len(fields.buf) > 0 {
		t.Fatalf("reading the checkpoint: error %v, and %d bytes are left", fields.err, len(fields.buf))
	}
	for i := range checkpoint.buf {
		checkpoint.buf[i] = '?'
	}
	expectTheSame("the checkpoint")
}

// A new data folder has nothing in it but the first file of the journal, and
// the vote that the broker gave itself.
func TestANewDataFolder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new", "data")
	st := openTestStorage(t, dir, true)
	if got, want := contentsOf(t, st), "producer IDs: 0"; got != want {
		t.Errorf("a new storage has the contents %q, want %q", got, want)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 2 || entries[0].Name() != "~journal-00000000000000000001" || entries[1].Name() != "~vote" {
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
	for _, file := range []*os.File{st.journal.files.file, orders.partitions[0].file, orders.partitions[1].file, orders.partitions[2].file} {
		if err := file.Close(); !errors.Is(err, os.ErrClosed) {
			t.Errorf("%s was still open", file.Name())
		}
	}
}

// Older versions of acklog kept their files in another way. To this version
// such a folder would look empty or damaged. None of them had a vote in it.
func TestTheFolderOfAnOlderVersionIsRefused(t *testing.T) {
	for what, files := range map[string][]string{
		"before there was a journal": {"~offsets", "orders/0.log"},
		"with a journal":             {"~journal-00000000000000000001"},
		"with a checkpoint":          {"~checkpoint", "~journal-00000000000000000005", "orders-U0y8XYjNSeSI0zgHnZabaA/0.log"},
		"with only a checkpoint":     {"~checkpoint"},
	} {
		dir := t.TempDir()
		for _, name := range files {
			path := filepath.Join(dir, name)
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, makeBatch("a"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		before := everyFile(t, dir)

		st, err := openStorage(dir, false, alone())
		if err == nil {
			st.close()
			t.Fatalf("%s: the folder of an older version was opened", what)
		}
		if !strings.Contains(err.Error(), "older version") || !strings.Contains(err.Error(), dir) {
			t.Errorf("%s: the error %q does not say what is wrong", what, err)
		}
		if after := everyFile(t, dir); !maps.Equal(before, after) {
			t.Errorf("%s: the broker changed something in the folder", what)
		}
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
	whole, err := readOnlyEntry(path)
	if err != nil {
		t.Fatal(err)
	}
	whole.change = whole.change[:len(whole.change)-1]
	damaged["with a field missing"] = bytesOf([]entry{whole})

	for what, contents := range damaged {
		if err := os.WriteFile(path, contents, 0o644); err != nil {
			t.Fatal(err)
		}
		if again, err := openStorage(st.dir, false, alone()); err == nil {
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
	if again, err := openStorage(st.dir, false, alone()); err == nil {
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
	if again, err := openStorage(st.dir, false, alone()); err == nil {
		again.close()
		t.Errorf("the broker started without its journal")
	} else if !strings.Contains(err.Error(), missing) {
		t.Errorf("the error %q does not name the missing file %s", err, missing)
	}
}

// A broker that follows another one does not need what is stored about the groups, until it
// leads one day. That would be a bad moment to find out that it cannot read it. So it looks
// at that right away.
func TestAFollowerDoesNotStartWithAGroupThatItCannotRead(t *testing.T) {
	for what, damage := range map[string]func(st *storage){
		"nothing":             func(*storage) {},
		`share group "jobs"`:  func(st *storage) { st.shares.stored[sharedPartitionKey{group: "jobs"}] = []byte{1, 2, 3} },
		`the group "billing"`: func(st *storage) { st.groups.stored["billing"] = []byte{1, 2, 3} },
	} {
		oneOfThree, err := newCluster(1, []string{"a:1", "b:2", "c:3"}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		st, err := openStorage(t.TempDir(), false, oneOfThree)
		if err != nil {
			t.Fatal(err)
		}
		damage(st)
		if err := st.storeCheckpoint(st.noteEverything(0, 0)); err != nil {
			t.Fatal(err)
		}
		st.close()

		switch again, err := openStorage(st.dir, false, oneOfThree); {
		case err == nil:
			again.close()
			if what != "nothing" {
				t.Errorf("%s cannot be read, and the broker starts", what)
			}
		case !strings.Contains(err.Error(), what):
			t.Errorf("%s cannot be read, and the broker says: %v", what, err)
		}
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
		if again, err := openStorage(st.dir, false, alone()); err == nil {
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
	journal := st.journal.files.pathOf(1)
	good, err := os.ReadFile(journal)
	if err != nil {
		t.Fatal(err)
	}

	last := entriesIn(t, st.dir)[len(entriesIn(t, st.dir))-1]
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
		contents := appendEntry(bytes.Clone(good), entry{number: last.number + 1, term: last.term, change: change})
		if err := os.WriteFile(journal, contents, 0o644); err != nil {
			t.Fatal(err)
		}
		if again, err := openStorage(st.dir, false, alone()); err == nil {
			again.close()
			t.Errorf("the broker started with a change %s", what)
		} else if text := err.Error(); !strings.Contains(text, journal) && !strings.Contains(text, `share group "jobs"`) && !strings.Contains(text, `the group "billing"`) {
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
	writeJournalFile(t, st.dir, 1, bytesOf(wordsFrom(1, 1, "an old change")))
	last := entriesIn(t, st.dir)[len(entriesIn(t, st.dir))-1]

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
		"the checkpoint is damaged": func(dir string) error { return os.Truncate(filepath.Join(dir, checkpointFileName), 20) },
		"the journal is gone":       func(dir string) error { return os.Remove(lastJournalFile(t, dir)) },
		"the vote is gone":          func(dir string) error { return os.Remove(filepath.Join(dir, voteFileName)) },
		"the vote is damaged":       func(dir string) error { return os.Truncate(filepath.Join(dir, voteFileName), 20) },
		"there is a change that nobody knows": func(dir string) error {
			return addToJournal(dir, bytesOf(wordsFrom(last.number+1, last.term, "what is this")))
		},
		"a share group has a partition that does not exist, and the journal ends with a piece": func(dir string) error {
			var change writer
			change.int8(changeShare)
			orders, _ := st.topics.get("orders")
			writePartitionKey(&change, sharedPartitionKey{group: "jobs", topic: orders.id, index: 99})
			(&sharedPartition{}).writeTo(&change)
			strange := bytesOf([]entry{{number: last.number + 1, term: last.term, change: change.buf}})
			return addToJournal(dir, append(strange, strange[:30]...))
		},
		"the journal has a piece, and then a gap": func(dir string) error {
			if err := addToJournal(dir, bytesOf(wordsFrom(last.number+1, last.term, "a piece"))[:30]); err != nil {
				return err
			}
			writeJournalFile(t, dir, 1000, bytesOf(wordsFrom(1000, last.term, "far away")))
			return nil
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
		if again, err := openStorage(dir, true, alone()); err == nil {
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
	if got := journalFileNames(t, dir); strings.Contains(got, " ") {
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
	st.journal.setSize(1)
	settle(t, st)
	for deadline := time.Now().Add(5 * time.Second); st.journal.ready() == nil; time.Sleep(time.Millisecond) {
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
		st.journal.files.waitForDisk = (*os.File).Sync
	}
}

// ---- crashes ----

// Clients do all kinds of things, and the broker keeps crashing. After every
// crash the storage has to be exactly what it was after some change: every
// change up to that one is there, and nothing of those after it. And that has
// to be at least as far as somebody was told.
//
// To check that, the test keeps a list of all changes. It carries out the
// first of them once more, in an empty storage, and compares the two.
func TestEverythingFitsTogetherAfterACrash(t *testing.T) {
	captureLog(t)
	usePortions(t, 1) // and later more, see open
	totals := make(map[string]int)
	for seed := int64(1); seed <= 15; seed++ {
		g := &crashGame{t: t, random: rand.New(rand.NewSource(seed)), totals: totals}
		g.play(250)
		if t.Failed() {
			t.Fatalf("this was game %d", seed)
		}
	}
	for _, what := range []string{"topic", "batch", "batch again", "batch out of order", "commit", "hand-out", "acknowledgement", "producer ID",
		"crash", "lost changes", "damaged changes", "crash during a checkpoint", "messages behind the checkpoint", "partition that starts over"} {
		if totals[what] < 10 {
			t.Errorf("%q came up %d times, too few for this test to mean much", what, totals[what])
		}
	}
	t.Logf("in all games together: %v", totals)
}

type crashGame struct {
	t      *testing.T
	random *rand.Rand
	totals map[string]int

	st      *storage
	changes [][]byte // everything that was carried out, in order; the empty changes are nil

	// What was stored when somebody was last told so.
	toldChanges int64
	toldFile    string
	toldSize    int64

	beforeCheckpoint string           // a copy of the folder from just before the last checkpoint took the place of the one before
	sequences        map[string]int32 // the next sequence number of producer 7 in each partition
}

// open starts the broker in a folder.
func (g *crashGame) open(dir string) {
	portionSize = int64(1 + g.random.Intn(3000))
	st := openTestStorage(g.t, dir, true)
	st.journal.files.waitForDisk = func(*os.File) error { return nil } // the disk is pretended here
	st.journal.setSize(int64(1000 + g.random.Intn(5000)))
	st.journal.carryOut = func(change []byte) (outcome, error) {
		g.changes = append(g.changes, bytes.Clone(change))
		return st.carryOut(change)
	}
	st.journal.takeCheckpoint = func(number, term int64) func() error {
		store := st.takeCheckpoint(number, term)
		return func() error {
			g.beforeCheckpoint = copyFolder(g.t, dir)
			return store()
		}
	}
	g.st = st
	g.beforeCheckpoint = ""
}

// told notes that somebody was told that the last change is stored.
func (g *crashGame) told() {
	g.toldFile, g.toldSize, g.toldChanges = endOfJournal(g.t, g.st)
}

func (g *crashGame) play(rounds int) {
	g.sequences = make(map[string]int32)
	g.open(g.t.TempDir())
	g.changes = append(g.changes, nil) // every broker begins with an empty change
	mustCreate(g.t, g.st.topics, "orders", 3)
	g.told()

	for range rounds {
		if g.random.Intn(12) == 0 {
			g.crash()
		} else {
			g.doSomething()
		}
		if g.t.Failed() {
			return
		}
	}
	g.crash()
}

// doSomething is one request of some client. In half of the cases the client
// gets its answer, and otherwise the next crash comes before.
func (g *crashGame) doSomething() {
	t, st := g.t, g.st
	topics := st.topics.all()
	topic := topics[g.random.Intn(len(topics))]
	at := topicPartition{topic, int32(g.random.Intn(len(topic.partitions)))}
	member := fmt.Sprint("member ", g.random.Intn(3))
	getsAnswer := g.random.Intn(2) == 0

	switch dice := g.random.Intn(100); {
	case dice < 5:
		g.totals["topic"]++
		st.topics.create(fmt.Sprint("topic ", g.random.Intn(20)), 1+g.random.Intn(4), false)

	case dice < 45:
		batch := makeBatch(strings.Split(strings.Repeat("m", 1+g.random.Intn(8)), "")...)
		where := fmt.Sprint(topic.name, at.index)
		next := g.sequences[where]
		what, wantOffset, wantError := "batch", at.log().end(), error(nil)
		switch kind := g.random.Intn(10); {
		case kind < 4:
			batch = numbered(batch, 7, 0, next)
			g.sequences[where] = next + int32(infoOf(batch).messages)
		case kind < 5 && next > 0:
			what = "batch again"
			last := at.log().producers[7].batches
			b := last[g.random.Intn(len(last))]
			batch = numbered(makeBatch(strings.Split(strings.Repeat("m", int(b.lastSequence-b.firstSequence+1)), "")...), 7, 0, b.firstSequence)
			wantOffset = b.baseOffset
		case kind < 6:
			what = "batch out of order"
			batch = numbered(batch, 7, 0, next+3)
			wantOffset, wantError = 0, errOutOfOrderSequence
		}
		g.totals[what]++
		if offset, err := st.topics.addBatch(topic, at.index, batch).wait(); offset != wantOffset || err != wantError {
			t.Errorf("%s: offset %d and error %v, want offset %d and error %v", what, offset, err, wantOffset, wantError)
		}

	case dice < 60:
		g.totals["commit"]++
		commits := []offsetCommit{{topic: topic.name, partition: at.index, committedOffset: committedOffset{offset: at.log().end()}}}
		if err := st.offsets.commit(member, commits); err != nil {
			t.Errorf("committing: %v", err)
		}

	case dice < 80:
		pieces, _, err := st.shares.handOut("jobs", member, []topicPartition{at}, 1+g.random.Intn(5), maxFetchBytes)
		if err != nil {
			t.Errorf("handing out: %v", err)
		}
		g.totals["hand-out"] += len(pieces)
		getsAnswer = false // nobody is told that this is stored

	case dice < 97:
		// Say something about the first message that this member has.
		p := st.shares.partitionFor("jobs", at)
		for i, m := range p.messages {
			if m.state == messageLocked && m.owner == member {
				g.totals["acknowledgement"]++
				offset := p.start + int64(i)
				change, code := st.shares.acknowledge("jobs", member, at, []acknowledgement{one(offset, offset, int8(1+g.random.Intn(3)))})
				if code != errorNone {
					t.Errorf("acknowledging: error %d", code)
				} else if _, err := change.wait(); err != nil {
					t.Errorf("acknowledging: %v", err)
				}
				break
			}
		}

	case dice < 98:
		g.totals["rebalance"]++
		if err := storeGroup(st, "billing", int32(g.totals["rebalance"]), fmt.Sprint("member ", g.random.Intn(3)), "another member"); err != nil {
			t.Errorf("storing who is in a group: %v", err)
		}

	default:
		g.totals["producer ID"]++
		if _, err := st.producerIDs.take(); err != nil {
			t.Errorf("taking a producer ID: %v", err)
		}
	}
	if getsAnswer {
		g.told()
	}
}

// crash stops the broker, damages its files in a way that a crash can, starts
// a new broker, and checks what it finds.
func (g *crashGame) crash() {
	t := g.t
	g.totals["crash"]++
	dir := copyOf(t, g.st)
	g.st.close()

	// The crash may have come just before the last checkpoint took the place of
	// the one before it. Then the old one is still there, and so is the old
	// file of the journal.
	if g.beforeCheckpoint != "" && g.random.Intn(2) == 0 {
		g.totals["crash during a checkpoint"]++
		os.Remove(filepath.Join(dir, checkpointFileName))
		for _, first := range strings.Fields(journalFileNames(t, g.beforeCheckpoint)) {
			number, _ := strconv.ParseInt(first, 10, 64)
			name := filepath.Base(newJournalFiles(dir, true).pathOf(number))
			if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
				g.copyFile(g.beforeCheckpoint, dir, name)
			}
		}
		if exists(filepath.Join(g.beforeCheckpoint, checkpointFileName)) {
			g.copyFile(g.beforeCheckpoint, dir, checkpointFileName)
		}
		os.WriteFile(filepath.Join(dir, checkpointFileName+"~new"), []byte("half a chec"), 0o644)
	}

	// The end of the journal may be missing or damaged: everything that nobody
	// was told about yet.
	last := lastJournalFile(t, dir)
	contents, err := os.ReadFile(last)
	if err != nil {
		t.Fatal(err)
	}
	safe := 0
	if filepath.Base(last) == g.toldFile {
		safe = int(g.toldSize)
	}
	if safe < len(contents) {
		place := safe + g.random.Intn(len(contents)-safe)
		switch g.random.Intn(3) {
		case 0:
			g.totals["lost changes"]++
			contents = contents[:place]
		case 1:
			g.totals["damaged changes"]++
			contents[place] ^= 0xff
		}
		if err := os.WriteFile(last, contents, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	g.damagePartitions(dir)
	g.open(dir)
	recovered := lastChange(t, dir) - 1 // without the empty change that this one has begun with
	if recovered < g.toldChanges || recovered > int64(len(g.changes)) {
		t.Fatalf("after a crash there are %d changes, and %d were made, %d of them for sure", recovered, len(g.changes), g.toldChanges)
	}
	g.changes = append(g.changes[:recovered], nil)

	// Carry out the same changes in an empty storage.
	again := openTestStorage(t, t.TempDir(), false)
	for i, change := range g.changes {
		if change == nil {
			continue
		}
		if _, err := again.carryOut(bytes.Clone(change)); err != nil {
			t.Fatalf("carrying out change %d: %v", i+1, err)
		}
	}
	if got, want := contentsOf(t, g.st), contentsOf(t, again); got != want {
		t.Fatalf("after a crash there is\n%s\nand the first %d changes give\n%s", got, recovered, want)
	}
	again.close()

	// Nobody has a lock after a restart, and nothing that is done has come
	// back.
	for key, state := range g.st.shares.stored {
		was := readSharedPartition(&reader{buf: state})
		is := g.st.shares.partitions[key]
		was.unlockAll("") // what is read back is locked for nobody in particular
		if got, want := picture(is), picture(was); got != want {
			t.Errorf("after a crash the partition is %q, want %q", got, want)
		}
	}

	for _, topic := range g.st.topics.all() {
		for i, partition := range topic.partitions {
			where := fmt.Sprint(topic.name, i)
			delete(g.sequences, where)
			if producer := partition.producers[7]; producer != nil {
				g.sequences[where] = producer.batches[len(producer.batches)-1].lastSequence + 1
			}
		}
	}
	g.told()
}

// damagePartitions puts anything at all behind the messages that the
// checkpoint speaks for. That part of the files was never confirmed by the
// disk.
func (g *crashGame) damagePartitions(dir string) {
	sizes, err := sizesInCheckpoint(dir)
	if err != nil {
		g.t.Fatalf("reading the checkpoint: %v", err)
	}
	paths, err := filepath.Glob(filepath.Join(g.st.dir, "*", "*.log"))
	if err != nil {
		g.t.Fatal(err)
	}
	for _, from := range paths {
		contents, err := os.ReadFile(from)
		if err != nil {
			g.t.Fatal(err)
		}
		path := filepath.Join(dir, filepath.Base(filepath.Dir(from)), filepath.Base(from))
		safe := int(sizes[path])
		if safe == len(contents) {
			continue
		}
		if safe == 0 {
			g.totals["partition that starts over"]++
		}
		g.totals["messages behind the checkpoint"]++
		switch behind := contents[safe:]; g.random.Intn(4) {
		case 0:
			contents = contents[:safe+g.random.Intn(len(behind))]
		case 1:
			clear(behind)
		case 2:
			g.random.Read(behind)
		}
		if err := os.WriteFile(path, contents, 0o644); err != nil {
			g.t.Fatal(err)
		}
	}
}

// sizesInCheckpoint returns how long the file of each partition is, as far as
// the checkpoint in a data folder speaks for it.
func sizesInCheckpoint(dir string) (map[string]int64, error) {
	st := &storage{dir: dir}
	st.topics, st.offsets, st.shares, st.groups, st.producerIDs = newTopicStore(dir, nil), newOffsetStore(nil), newShareStore(nil), newGroupStore(nil, nil), &producerIDs{}
	if _, err := st.loadCheckpoint(); err != nil {
		return nil, err
	}
	defer st.topics.close()
	sizes := make(map[string]int64)
	for _, topic := range st.topics.all() {
		for i, partition := range topic.partitions {
			sizes[st.topics.partitionPath(topic, i)] = partition.length()
		}
	}
	return sizes, nil
}

func (g *crashGame) copyFile(from, to, name string) {
	contents, err := os.ReadFile(filepath.Join(from, name))
	if err == nil {
		err = os.WriteFile(filepath.Join(to, name), contents, 0o644)
	}
	if err != nil {
		g.t.Fatalf("copying %s: %v", name, err)
	}
}
