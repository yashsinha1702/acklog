package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ---- helpers ----

// loseDisk stops a broker and empties its folder.
func (c *testCluster) loseDisk(id int32) {
	c.t.Helper()
	c.stop(id)
	left, err := os.ReadDir(c.dirs[id-1])
	for _, file := range left {
		if err == nil {
			err = os.RemoveAll(filepath.Join(c.dirs[id-1], file.Name()))
		}
	}
	if err != nil {
		c.t.Fatal(err)
	}
}

// isNewcomer says whether a broker has an empty disk, see raft.go.
func (c *testCluster) isNewcomer(id int32) bool {
	j := c.storage(id).journal
	j.atWork.Lock()
	defer j.atWork.Unlock()
	return j.raft.newcomer
}

// expectSameFiles checks that all brokers have the same files with messages.
func (c *testCluster) expectSameFiles(leader int32) {
	c.t.Helper()
	want := partitionFiles(c.t, c.dirs[leader-1])
	for i, dir := range c.dirs {
		if got := partitionFiles(c.t, dir); !slices.Equal(got, want) {
			c.t.Errorf("the files of broker %d differ from those of broker %d", i+1, leader)
		}
	}
}

// startAnew starts a broker, and forgets what was logged and copied before that.
// With a very short journal, any broker can need a copy now and then.
func (c *testCluster) startAnew(id int32, lines *logLines) {
	c.t.Helper()
	lines.clear()
	c.askedForCopy.Store(0)
	c.copied.Store(0)
	c.start(id)
}

// letItForget stores messages until the leader has forgotten the change that comes
// after this one. Then a broker that has nothing newer needs a copy.
func (c *testCluster) letItForget(leader int32, change int64) {
	c.t.Helper()
	j := c.storage(leader).journal
	eventually(c.t, fmt.Sprintf("broker %d has forgotten change %d", leader, change+1), func() bool {
		store(c.t, c.storage(leader).topics, "orders", 0, "one more message")
		j.atWork.Lock()
		defer j.atWork.Unlock()
		return j.raft.entries[0].number > change
	})
}

// missingBytes returns how many bytes of messages were missing when a broker got
// a copy, for each copy that is in the log.
func missingBytes(lines *logLines) (missing []int) {
	for _, found := range regexp.MustCompile("with ([0-9]+) bytes of messages that are missing").FindAllStringSubmatch(lines.String(), -1) {
		bytes, _ := strconv.Atoi(found[1])
		missing = append(missing, bytes)
	}
	return missing
}

// storeMany stores this many messages of about a hundred bytes.
func storeMany(t *testing.T, st *storage, topic string, partition int32, count int) {
	t.Helper()
	found, _ := st.topics.get(topic)
	var last *pendingChange
	for i := range count {
		last = st.topics.addBatch(found, partition, makeBatch(fmt.Sprintf("message %d of many", i)))
	}
	if _, err := last.wait(); err != nil {
		t.Fatalf("storing messages: %v", err)
	}
}

// ---- brokers that are too far behind ----

// A broker was away for so long that the others do not have the changes any more
// that it needs. It gets a copy of what it has missed, and then the journal goes
// on as usual.
func TestABrokerThatWasAwayForTooLong(t *testing.T) {
	lines := captureLog(t)
	c := newTestCluster(t, 3)
	c.journalSize = 1000
	c.startAll()
	leader := c.waitForLeader()
	fillStorage(t, c.storage(leader))
	storeMany(t, c.storage(leader), "orders", 0, 2000)
	c.waitForCopies(leader)
	away := leader%3 + 1
	c.stop(away)
	has := int64(0) // when it starts again, it goes by its checkpoint
	for _, size := range sizesInCheckpoint(t, c.dirs[away-1]) {
		has += size
	}

	// A lot happens without it, of every kind.
	storeMany(t, c.storage(leader), "orders", 0, 300)
	mustCreate(t, c.storage(leader).topics, "new", 2)
	store(t, c.storage(leader).topics, "new", 1, "x", "y")
	mustCreate(t, c.storage(leader).topics, "new and empty", 2)
	commitOffset(t, c.storage(leader).offsets, "billing", 0, 4)
	commitOffset(t, c.storage(leader).offsets, "new", 0, 1)
	orders, _ := c.storage(leader).topics.get("orders")
	if _, _, err := c.storage(leader).shares.handOut("jobs", "bo", []topicPartition{{orders, 1}}, 3, maxFetchBytes); err != nil {
		t.Fatal(err)
	}
	c.letItForget(leader, lastChange(t, c.dirs[away-1]))
	missed := c.storage(leader).topics.size() - has
	c.waitForCopies(leader)

	c.startAnew(away, lines)
	c.expectCopies(leader)
	c.expectSameFiles(leader)
	for _, want := range []string{
		fmt.Sprintf("this broker is too far behind, and gets a copy from broker %d", leader),
		"the copy was complete",
	} {
		if !strings.Contains(lines.String(), want) {
			t.Errorf("nobody has logged %q", want)
		}
	}
	// Only what it did not have was sent. (On a busy computer the broker may have to
	// try more than once.)
	if missing := missingBytes(lines); int64(missing[0]) != missed {
		t.Errorf("the broker says that %v bytes were missing, and it has missed %d", missing, missed)
	}
	if copied, tries := c.copied.Load(), c.askedForCopy.Load(); copied < missed || copied > missed+5000*tries {
		t.Errorf("%d bytes were sent in %d tries, and it has missed %d", copied, tries, missed)
	}

	// From now on it is worth as much as the others, also after a restart.
	store(t, c.storage(leader).topics, "orders", 0, "after the copy")
	c.expectCopies(leader)
	c.stop(away)
	c.start(away)
	c.stop(leader)
	next := c.waitForLeader(leader)
	store(t, c.storage(next).topics, "new", 0, "after the restart")
	c.startAll()
	c.expectCopies(c.waitForLeader())
}

// size returns how many bytes the files of all partitions have.
func (s *topicStore) size() (size int64) {
	for _, t := range s.all() {
		for _, partition := range t.partitions {
			size += partition.length()
		}
	}
	return size
}

// A broker has lost its disk. As long as it does not have everything, it is only
// a newcomer. In the first round the others still have the whole journal, so it
// needs no copy.
func TestABrokerThatHasLostItsDisk(t *testing.T) {
	for _, size := range []int64{1000 * 1000, 1000} {
		lines := captureLog(t)
		c := newTestCluster(t, 3)
		c.journalSize = size
		c.startAll()
		leader := c.waitForLeader()
		fillStorage(t, c.storage(leader))
		storeMany(t, c.storage(leader), "orders", 0, 300)
		c.waitForCopies(leader)
		lost := leader%3 + 1
		c.loseDisk(lost)
		if size == 1000 {
			c.letItForget(leader, 0)
		}
		store(t, c.storage(leader).topics, "orders", 1, "f")

		c.startAnew(lost, lines)
		c.expectCopies(leader)
		c.expectSameFiles(leader)
		eventually(t, "the broker is not a newcomer any more", func() bool { return !c.isNewcomer(lost) })
		if gotCopy := len(missingBytes(lines)) > 0; gotCopy != (size == 1000) {
			t.Errorf("with a journal of %d bytes, the broker got a copy: %t", size, gotCopy)
		}
		if !strings.Contains(lines.String(), fmt.Sprintf("broker %d has started with an empty folder", lost)) {
			t.Errorf("the leader has not logged that broker %d has an empty folder", lost)
		}

		// Now the other two are needed.
		c.stop(leader)
		next := c.waitForLeader(leader)
		store(t, c.storage(next).topics, "orders", 1, "g")
		c.start(leader)
		c.expectCopies(c.waitForLeader())
		for id := range c.all() {
			c.stop(id)
		}
	}
}

// The leader is gone, and one of the other two has just lost its disk. The one
// that is left does not have everything that counts, and cannot know that. So
// nobody leads, until the old leader is back.
func TestNobodyLeadsAfterALostDisk(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	c.waitForCopies(leader)
	behind, lost := leader%3+1, (leader+1)%3+1
	c.stop(behind)
	store(t, c.storage(leader).topics, "orders", 0, "only two brokers have this")
	c.waitForCopies(leader)
	c.stop(leader)
	c.loseDisk(lost)
	c.start(behind)
	c.start(lost)
	time.Sleep(50 * testTick)
	for _, id := range []int32{behind, lost} {
		if c.storage(id).journal.ready() == nil {
			t.Fatalf("broker %d leads, and it does not have the last message", id)
		}
	}
	c.start(leader)
	if contents := c.expectCopies(c.waitForLeader()); !strings.Contains(contents, "topic orders partition 0: 1 messages") {
		t.Errorf("the message is gone. This is left:\n%s", contents)
	}
}

// The format, byte by byte.
func TestTheBytesOfACopy(t *testing.T) {
	lines := captureLog(t)
	c, leader := startedCluster(t, 3)
	st := c.storage(leader)
	mustCreate(t, st.topics, "orders", 3)
	for partition, words := range [][]string{{"a", "b", "c"}, {"d", "e"}, {"f"}} {
		for _, word := range words {
			store(t, st.topics, "orders", int32(partition), word)
		}
	}
	orders, _ := st.topics.get("orders")
	files := orders.partitions
	batch := int64(len(makeBatch("a")))
	h := hello{from: leader%3 + 1, to: leader, brokers: 3}
	request := h.bytes()
	request[0], request[1] = 0x27, 0x11 // api key 10001

	// ask sends the request, and says how much there is already of each file. It
	// returns the checkpoint, and whatever comes after that. In between it can do
	// something else.
	meanwhile := func() {}
	ask := func(has ...int64) (checkpoint entry, rest []byte) {
		t.Helper()
		conn := connect(t, c.addresses[leader-1])
		send(t, conn, request)
		checkpoint, found, err := readEntry(conn, 1000000)
		if !found || err != nil {
			t.Fatalf("there is no checkpoint in the answer (error %v)", err)
		}
		meanwhile()
		var lengths writer
		for _, length := range has {
			lengths.int64(length)
		}
		if _, err := conn.Write(lengths.buf); err != nil {
			t.Fatal(err)
		}
		rest, _ = io.ReadAll(conn)
		return checkpoint, rest
	}
	part := func(partition int, from int64) []byte {
		t.Helper()
		contents, err := os.ReadFile(files[partition].path)
		if err != nil {
			t.Fatal(err)
		}
		return contents[from:]
	}

	checkpoint, rest := ask(0, 0, 0)
	if want := slices.Concat(part(0, 0), part(1, 0), part(2, 0)); !bytes.Equal(rest, want) {
		t.Errorf("for a broker that has nothing there were %d bytes, want the %d of all files", len(rest), len(want))
	}
	if want := st.checkpointNow(); !reflect.DeepEqual(checkpoint, want) {
		t.Errorf("the checkpoint is change %d of term %d with %d bytes, want change %d of term %d with %d", checkpoint.number, checkpoint.term, len(checkpoint.change), want.number, want.term, len(want.change))
	}
	want := []topicNote{{name: "orders", id: orders.id, lengths: []int64{3 * batch, 2 * batch, batch}}}
	if got := topicsIn(checkpoint); !reflect.DeepEqual(got, want) {
		t.Errorf("the checkpoint has the topics %v, want %v", got, want)
	}
	if _, rest = ask(batch, 2*batch, 0); !bytes.Equal(rest, slices.Concat(part(0, batch), part(2, 0))) {
		t.Errorf("for a broker that has some of it there were %d bytes, want the %d that are missing", len(rest), 3*batch)
	}
	if _, rest = ask(9*batch, 2*batch, batch); len(rest) != 0 {
		t.Errorf("for a broker that has everything there were %d bytes", len(rest))
	}

	// Before the first file is sent, it gets longer. What comes after the
	// checkpoint is for the journal.
	want0, want1 := part(0, 0), part(1, 0)
	meanwhile = func() { store(t, st.topics, "orders", 0, "too late") }
	if _, rest = ask(0, 0, batch); !bytes.Equal(rest, slices.Concat(want0, want1)) {
		t.Errorf("while something new arrived there were %d bytes, want the %d in the checkpoint", len(rest), len(want0)+len(want1))
	}
	meanwhile = func() {}

	// This file is so long that the leader reads it in several pieces.
	for range 3 {
		store(t, st.topics, "orders", 1, strings.Repeat("a long message ", 60000))
	}
	want1 = part(1, 0)
	if _, rest = ask(9*batch, batch, batch); int64(len(want1)) < 2*copyPiece || !bytes.Equal(rest, want1[batch:]) {
		t.Errorf("of a long file %d bytes were sent, want %d", len(rest), int64(len(want1))-batch)
	}

	// These do the leader no harm.
	if strings.Contains(lines.String(), "for a copy") {
		t.Errorf("something went wrong before that:\n%s", lines)
	}
	if _, rest = ask(-1, 0, 0); len(rest) != 0 || !strings.Contains(lines.String(), "reading for a copy") {
		t.Errorf("for a broker that has less than nothing there were %d bytes", len(rest))
	}
	for _, cut := range [][]byte{request[:5], request[:len(request)-1]} {
		conn := connect(t, c.addresses[leader-1])
		send(t, conn, cut)
		expectClosed(t, conn)
	}
	store(t, st.topics, "orders", 0, "g")
}
