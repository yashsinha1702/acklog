package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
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
	sizes, err := sizesInCheckpoint(c.dirs[away-1])
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range sizes {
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
		eventually(t, fmt.Sprintf("somebody logs %q", want), func() bool { return strings.Contains(lines.String(), want) })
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

// ---- when something goes wrong in the middle ----

// The connection breaks again and again. Each try goes on where the last one has
// stopped.
func TestACopyThatIsInterrupted(t *testing.T) {
	lines := captureLog(t)
	c := newTestCluster(t, 3)
	c.journalSize = 1000
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 3)
	storeMany(t, c.storage(leader), "orders", 0, 100)
	c.waitForCopies(leader)
	away := leader%3 + 1
	c.stop(away)
	for partition := range int32(3) {
		storeMany(t, c.storage(leader), "orders", partition, 1000)
	}
	c.letItForget(leader, lastChange(t, c.dirs[away-1]))
	size := c.storage(leader).topics.size()
	c.breakAfter.Store(30000)
	c.startAnew(away, lines)
	c.expectCopies(leader)
	c.expectSameFiles(leader)

	tries := missingBytes(lines)
	if len(tries) < 5 || !slices.IsSortedFunc(tries, func(a, b int) int { return b - a }) {
		t.Errorf("the broker says that %v bytes were missing, want less with every try", tries)
	}
	if copied := c.copied.Load(); copied > size+int64(len(tries))*5000 {
		t.Errorf("%d bytes were sent in %d tries, and all messages have %d", copied, len(tries), size)
	}
	if got := strings.Count(lines.String(), "did not get a copy"); got == 0 || got > 3 {
		t.Errorf("that the connection broke was logged %d times, want once for each of the files at most", got)
	}
}

// A broker with an empty disk is stopped while it gets its copy. It does not go on
// until everything is there. And when it is started again, it goes on with what has
// come so far.
func TestABrokerThatIsStoppedWhileItGetsACopy(t *testing.T) {
	lines := captureLog(t)
	c := newTestCluster(t, 3)
	c.journalSize = 1000
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 3)
	for partition := range int32(3) {
		storeMany(t, c.storage(leader), "orders", partition, 1000)
	}
	c.waitForCopies(leader)
	lost := leader%3 + 1
	c.loseDisk(lost)
	c.letItForget(leader, 0)
	size := c.storage(leader).topics.size()
	c.slowCopies.Store(true)
	c.startAnew(lost, lines)
	eventually(t, "half of the copy is there", func() bool { return c.copied.Load() > size/2 })
	c.stop(lost)
	if copied := c.copied.Load(); copied > size*9/10 {
		t.Errorf("when the broker had stopped it had %d of %d bytes, want about half", copied, size)
	}
	if strings.Contains(lines.String(), "did not get a copy") {
		t.Errorf("the broker complains that it did not get a copy, and it was stopped")
	}
	// Then the power goes out, and a file has a lot of garbage at its end.
	orders, _ := c.storage(leader).topics.get("orders")
	file, err := os.OpenFile(filepath.Join(c.dirs[lost-1], orders.folder(), partitionFile(0)), os.O_WRONLY|os.O_APPEND, 0)
	if err == nil {
		_, err = file.Write(make([]byte, size))
		file.Close()
	}
	if err != nil {
		t.Fatal(err)
	}

	c.slowCopies.Store(false)
	c.startAnew(lost, lines)
	c.expectCopies(leader)
	c.expectSameFiles(leader)
	if missing := missingBytes(lines); len(missing) == 0 || int64(missing[0]) > size*6/10 {
		t.Errorf("after the restart %v bytes were missing, and half of %d was there", missing, size)
	}
}

// The leader dies while another broker gets a copy from it. The next leader needs
// that broker: without it, it has only itself.
func TestTheLeaderDiesWhileItGivesACopy(t *testing.T) {
	lines := captureLog(t)
	c := newTestCluster(t, 3)
	c.journalSize = 1000
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 2)
	c.waitForCopies(leader)
	away := leader%3 + 1
	c.stop(away)
	for partition := range int32(2) {
		storeMany(t, c.storage(leader), "orders", partition, 1000)
	}
	c.letItForget(leader, lastChange(t, c.dirs[away-1]))
	c.waitForCopies(leader)
	want := contentsOf(t, c.storage(leader))
	size := c.storage(leader).topics.size()
	c.breakAfter.Store(size / 10)
	c.startAnew(away, lines)
	eventually(t, "a part of the copy is there", func() bool { return c.copied.Load() > size/3 })
	c.stop(leader)

	next := c.waitForLeader(leader)
	if next == away {
		t.Fatalf("the broker that did not have everything leads")
	}
	if got := c.expectCopies(next); got != want {
		t.Errorf("the old leader had\n%s\nand now there is\n%s", want, got)
	}
	store(t, c.storage(next).topics, "orders", 0, "a")
	c.start(leader)
	c.expectCopies(c.waitForLeader())
	c.expectSameFiles(next)
}

// This time the next leader still has the changes in its journal. So the broker
// does not need the copy any more, and what has come of it is forgotten.
func TestTheNextLeaderStillHasTheChanges(t *testing.T) {
	lines := captureLog(t)
	c, leader := startedCluster(t, 3)
	mustCreate(t, c.storage(leader).topics, "orders", 2)
	storeMany(t, c.storage(leader), "orders", 0, 10)
	c.waitForCopies(leader)
	away := leader%3 + 1
	c.stop(away)
	c.storage(leader).journal.setSize(1000) // only this one forgets
	mustCreate(t, c.storage(leader).topics, "new", 1)
	for range 10 {
		storeMany(t, c.storage(leader), "orders", 0, 100)
		storeMany(t, c.storage(leader), "new", 0, 100)
	}
	c.letItForget(leader, lastChange(t, c.dirs[away-1]))
	c.waitForCopies(leader)
	size := c.storage(leader).topics.size()
	c.slowCopies.Store(true)
	c.noMoreAfter.Store(size * 2 / 3)
	c.startAnew(away, lines)
	eventually(t, "a part of the copy is there", func() bool { return c.copied.Load() > size*2/3 })
	c.stop(leader)

	next := c.waitForLeader(leader)
	store(t, c.storage(next).topics, "orders", 0, "a")
	c.expectCopies(next)
	c.noMoreAfter.Store(0)
	c.start(leader)
	c.expectCopies(c.waitForLeader())
	c.expectSameFiles(next)
}

// Something is damaged on the way: first the checkpoint, and then a message. The
// broker notices both, and tries again.
func TestACopyThatIsDamagedOnTheWay(t *testing.T) {
	lines := captureLog(t)
	c := newTestCluster(t, 3)
	c.journalSize = 1000
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	c.waitForCopies(leader)
	away := leader%3 + 1
	for at, want := range map[int64]string{30: errDamagedMessage.Error(), 5000: "the batch at offset"} {
		c.stop(away)
		for range 10 {
			storeMany(t, c.storage(leader), "orders", 0, 20)
		}
		c.letItForget(leader, lastChange(t, c.dirs[away-1]))
		c.damageAt.Store(at)
		c.startAnew(away, lines)
		c.expectCopies(leader)
		if !strings.Contains(lines.String(), want) {
			t.Errorf("byte %d of a copy was damaged, and nobody has logged %q", at, want)
		}
	}
	c.expectSameFiles(leader)
}

// The leader has a damaged file, and does not know it. A broker that gets a copy
// notices that, and does not take it. It keeps what it has.
func TestADamagedCopyIsNotTaken(t *testing.T) {
	lines := captureLog(t)
	c := newTestCluster(t, 3)
	c.journalSize = 1000
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	c.waitForCopies(leader)
	away := leader%3 + 1
	c.stop(away)
	for range 10 {
		storeMany(t, c.storage(leader), "orders", 0, 20)
	}
	orders, _ := c.storage(leader).topics.get("orders")
	file, middle := orders.partitions[0].file, orders.partitions[0].batches[100].position+batchHeaderSize
	c.letItForget(leader, lastChange(t, c.dirs[away-1]))
	good := make([]byte, 1)
	if _, err := file.ReadAt(good, middle); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{good[0] ^ 1}, middle); err != nil {
		t.Fatal(err)
	}

	c.startAnew(away, lines)
	eventually(t, "the broker notices it", func() bool {
		return strings.Contains(lines.String(), "0.log: the batch at offset") && strings.Contains(lines.String(), "the checksum does not match")
	})
	before := c.askedForCopy.Load()
	time.Sleep(10 * retryTicks * testTick)
	if tries := c.askedForCopy.Load() - before; tries < 2 || tries > 12 {
		t.Errorf("the broker has tried %d times to get a copy, want about 10 times", tries)
	}
	if topics := c.storage(away).topics.size(); topics != 0 {
		t.Errorf("the broker has %d bytes of messages, want nothing new", topics)
	}
	if got := strings.Count(lines.String(), "the checksum does not match"); got > 3 {
		t.Errorf("that the copy was damaged was logged %d times, want once, or a little more if this computer is busy", got)
	}
	if got := len(missingBytes(lines)); got > 4 {
		t.Errorf("that the broker gets a copy was logged %d times, want twice, or a little more if this computer is busy", got)
	}
	if _, err := file.WriteAt(good, middle); err != nil {
		t.Fatal(err)
	}
	c.expectCopies(leader)
}

// While a broker gets its copy, clients go on sending messages. So there is always
// something new, and the leader forgets the old changes again and again.
func TestCatchingUpWhileClientsWork(t *testing.T) {
	lines := captureLog(t)
	c := newTestCluster(t, 3)
	c.journalSize = 50000
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 4)
	c.waitForCopies(leader)
	away := leader%3 + 1
	c.stop(away)
	for partition := range int32(4) {
		storeMany(t, c.storage(leader), "orders", partition, 5000)
	}
	c.letItForget(leader, lastChange(t, c.dirs[away-1]))

	stop, stopped := make(chan bool), make(chan bool)
	for client := range int32(4) {
		go func() {
			defer func() { stopped <- true }()
			for {
				select {
				case <-stop:
					return
				default:
					store(t, c.storage(leader).topics, "orders", client, "some message", "and another one")
				}
			}
		}()
	}
	c.startAnew(away, lines)
	eventually(t, "the broker has caught up", func() bool {
		_, inSync := c.storage(leader).journal.brokers()
		return strings.Contains(lines.String(), "the copy was complete") && slices.Contains(inSync, away)
	})
	time.Sleep(10 * testTick)
	close(stop)
	for range 4 {
		<-stopped
	}
	c.expectCopies(leader)
	c.expectSameFiles(leader)
}

// ---- the last step ----

// lastStep is a broker that is not running, and a copy for it. Everything has
// arrived, and it only has to be put in its place.
type lastStep struct {
	*storage
	checkpoint    entry
	copy          *incomingCopy
	disk          *weakDisk // it does not know anything yet about what has arrived
	before, after string    // what the broker has now, and what it is going to have

	start func(dir string) *storage // opens a folder of this broker
}

func newLastStep(t *testing.T) *lastStep {
	t.Helper()
	c := newTestCluster(t, 3)
	c.journalSize = 1000
	c.startAll()
	leader := c.waitForLeader()
	fillStorage(t, c.storage(leader))
	mustCreate(t, c.storage(leader).topics, "nothing new", 1)
	store(t, c.storage(leader).topics, "nothing new", 0, "a")
	c.waitForCopies(leader)
	away := leader%3 + 1
	c.stop(away)
	storeMany(t, c.storage(leader), "orders", 0, 100)
	mustCreate(t, c.storage(leader).topics, "new", 1)
	store(t, c.storage(leader).topics, "new", 0, "x")
	c.waitForCopies(leader)
	from := c.storage(leader)
	l := &lastStep{checkpoint: from.checkpointNow(), copy: newIncomingCopy(), after: contentsOf(t, from)}
	for id := range c.all() {
		c.stop(id)
	}

	l.start = func(dir string) *storage {
		all, err := newCluster(int(away), c.addresses, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		st, err := openStorage(dir, true, all)
		if err != nil {
			t.Fatalf("starting the broker: %v", err)
		}
		return st
	}
	l.storage = l.start(c.dirs[away-1])
	t.Cleanup(l.storage.close)
	l.disk = newWeakDisk(t, l.dir)
	l.before = contentsOf(t, l.storage)
	files, err := l.copy.filesFor(l.checkpoint, l.topics, nil)
	for _, file := range files {
		if err != nil {
			break
		}
		var contents []byte
		contents, err = os.ReadFile(strings.Replace(file.path, c.dirs[away-1], c.dirs[leader-1], 1))
		if err == nil || file.upTo == 0 {
			err = file.takeIn(bytes.NewReader(contents[file.length():]), file.upTo, true)
		}
	}
	if err != nil {
		t.Fatalf("copying the messages: %v", err)
	}
	return l
}

// weakDisk is a disk that only has what it was told to keep. If the power goes out,
// a file is as it was when it was synced, and a folder has the files that it had
// when the folder was synced. Or it was a little faster with some of that, see
// powerCut.
type weakDisk struct {
	t       *testing.T
	mu      sync.Mutex                        // several goroutines can use the disk at the same time
	files   map[uint64][]byte                 // what is in every file, by the number that the file has for good, whatever its name is
	folders map[string]map[string]fs.FileInfo // the names in every folder
	open    map[uint64]*os.File               // these files, so that none of their numbers is used again when they are deleted
	moment  func()                            // called before and after every sync
	takes   time.Duration                     // how long the sync of a file takes at most
}

// newWeakDisk returns a disk that has everything that is in a folder now.
func newWeakDisk(t *testing.T, dir string) *weakDisk {
	t.Helper()
	d := &weakDisk{t: t, files: make(map[uint64][]byte), folders: make(map[string]map[string]fs.FileInfo), open: make(map[uint64]*os.File), moment: func() {}}
	t.Cleanup(func() {
		for _, file := range d.open {
			file.Close()
		}
	})
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return d.syncDir(path)
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()
		return d.syncFile(file)
	})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func numberOf(file fs.FileInfo) uint64 {
	return file.Sys().(*syscall.Stat_t).Ino
}

// syncFile takes what is in the file now. It is only safe in the end.
func (d *weakDisk) syncFile(file *os.File) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.moment()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	contents, err := io.ReadAll(io.NewSectionReader(file, 0, info.Size()))
	if err != nil {
		return err
	}

	d.mu.Unlock()
	time.Sleep(rand.N(d.takes + 1))
	d.mu.Lock()
	d.files[numberOf(info)] = contents
	d.moment()
	return nil
}

func (d *weakDisk) syncDir(dir string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.moment()
	defer d.moment()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	names := make(map[string]fs.FileInfo)
	for _, entry := range entries {
		file, err := os.Open(filepath.Join(dir, entry.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue // it was deleted just now
		}
		if err != nil {
			return err
		}
		info, err := file.Stat()
		if err != nil {
			return err
		}
		names[entry.Name()] = info
		if d.open[numberOf(info)] == nil {
			d.open[numberOf(info)] = file
		} else {
			file.Close()
		}
	}
	d.folders[dir] = names
	return nil
}

// powerCut puts what is left of a folder into another one, if the power goes out
// now. If the disk was fast, it has already replaced files that have the same name as
// before, and does not know any new names yet.
func (d *weakDisk) powerCut(dir, left string, fast bool) {
	names := maps.Clone(d.folders[dir])
	for name := range names {
		if now, err := os.Lstat(filepath.Join(dir, name)); err == nil && fast {
			names[name] = now
		}
	}
	for name, info := range names {
		var err error
		if to := filepath.Join(left, name); info.IsDir() {
			err = os.Mkdir(to, 0o755)
			d.powerCut(filepath.Join(dir, name), to, fast)
		} else {
			err = os.WriteFile(to, d.files[numberOf(info)], 0o644)
		}
		if err != nil {
			d.t.Fatal(err)
		}
	}
}

// Whenever the broker is killed while it puts a copy in its place, or its power goes
// out, it comes back with everything that it had before, or with everything that is
// in the copy.
func TestACopyIsPutInItsPlaceInOneStep(t *testing.T) {
	captureLog(t)
	realFile, realDir := syncFile, syncDir
	defer func() { syncFile, syncDir = realFile, realDir }()
	var disk *weakDisk // while there is none, it is the real one
	syncFile = func(file *os.File) error {
		if disk == nil {
			return realFile(file)
		}
		return disk.syncFile(file)
	}
	syncDir = func(dir string) error {
		if disk == nil {
			return realDir(dir)
		}
		return disk.syncDir(dir)
	}

	l := newLastStep(t)
	disk = l.disk
	var moments []string
	disk.moment = func() {
		left, leftByFastDisk := t.TempDir(), t.TempDir()
		disk.powerCut(l.dir, left, false)
		disk.powerCut(l.dir, leftByFastDisk, true)
		moments = append(moments, copyFolder(t, l.dir), left, leftByFastDisk)
	}
	if used, err := l.switchTo(l.checkpoint, l.copy); !used || err != nil {
		t.Fatalf("the copy was used: %t, and there was the error %v", used, err)
	}
	disk.moment()
	disk = nil
	if got := contentsOf(t, l.storage); got != l.after {
		t.Errorf("the broker has\n%s\nand in the copy there is\n%s", got, l.after)
	}

	kinds := []string{"killed", "without power", "without power, and with a fast disk"}
	for k, kind := range kinds {
		switched, count := 0, len(moments)/len(kinds)
		for i := range count {
			dir := moments[i*len(kinds)+k]
			st := l.start(dir)
			switch got := contentsOf(t, st); {
			case got == l.after:
				switched++
			case got != l.before:
				t.Errorf("%s at moment %d of %d, the broker has\n%s\nbefore the copy it had\n%s\nand in the copy there is\n%s", kind, i, count, got, l.before, l.after)
			case switched > 0:
				t.Errorf("%s at moment %d of %d, the broker is back to what it had before the copy", kind, i, count)
			}
			if rules := st.journal.raft; switched > 0 && rules.last() != rules.carriedOut {
				t.Errorf("%s at moment %d of %d, there is something in the journal: %s", kind, i, count, journalFileNames(t, dir))
			}
			st.close()
		}
		if switched < 2 || switched > count-2 {
			t.Errorf("%s at %d moments, the broker has the copy after %d of them, want some before and some after the switch", kind, count, switched)
		}
	}
}

// Taking a checkpoint for another broker, and putting a copy in its place, both have
// to wait until the journal has finished its round. And a copy also waits for a
// checkpoint of this broker that is still being stored, or that one would take the
// place of the copy.
func TestNothingHappensInTheMiddleOfARound(t *testing.T) {
	captureLog(t)
	l := newLastStep(t)
	j := l.journal
	takeCheckpoint := func() { l.checkpointNow() }
	switchToCopy := func() { l.switchTo(l.checkpoint, l.copy) }
	for _, c := range []struct {
		what       string
		do         func()
		begin, end func()
	}{
		{"a checkpoint was taken in the middle of a round", takeCheckpoint, j.atWork.Lock, j.atWork.Unlock},
		{"a copy took its place in the middle of a round", switchToCopy, j.atWork.Lock, j.atWork.Unlock},
		{"a copy took its place while a checkpoint was being stored", switchToCopy, func() { j.checkpoints.Add(1) }, j.checkpoints.Done},
	} {
		done := make(chan bool)
		c.begin()
		go func() {
			c.do()
			close(done)
		}()
		select {
		case <-done:
			t.Error(c.what)
		case <-time.After(50 * time.Millisecond):
		}
		c.end()
		<-done
	}
	if got := contentsOf(t, l.storage); got != l.after {
		t.Errorf("in the end the broker has\n%s\nand in the copy there is\n%s", got, l.after)
	}
}

func TestACopyThatIsNotUsed(t *testing.T) {
	captureLog(t)
	l := newLastStep(t)
	if used, err := l.switchTo(l.checkpoint, l.copy); !used || err != nil {
		t.Fatalf("the copy was used: %t, and there was the error %v", used, err)
	}
	if got := l.journal.progress(); got != l.checkpoint.number {
		t.Errorf("the broker says that it has carried out everything up to change %d, and the copy goes up to %d", got, l.checkpoint.number)
	}
	if len(l.copy.clones) != 0 || len(l.copy.topics) != 0 {
		t.Errorf("%d logs and %d topics are still in the copy, and the broker uses them already", len(l.copy.clones), len(l.copy.topics))
	}

	// The broker has got on by itself, and the copy is older than what it has.
	files := everyFile(t, l.dir)
	if used, err := l.switchTo(l.checkpoint, newIncomingCopy()); used || err != nil {
		t.Errorf("a copy that brings nothing new was used: %t, and there was the error %v", used, err)
	}
	if got := everyFile(t, l.dir); !maps.Equal(got, files) {
		t.Errorf("a copy that brings nothing new has changed the files")
	}

	// Something is wrong with the disk. After that nothing is stored any more, and
	// this is not either.
	l = newLastStep(t)
	files = everyFile(t, l.dir)
	broken := l.journal.fail(errors.New("the disk is on fire"))
	if used, err := l.switchTo(l.checkpoint, l.copy); used || err != broken {
		t.Errorf("after the disk has failed, the copy was used: %t, and there was the error %v", used, err)
	}
	if got := everyFile(t, l.dir); !maps.Equal(got, files) {
		t.Errorf("after the disk has failed, the copy has changed the files")
	}
}

// ---- one try after the other ----

// The leader does not say that it is gone: somebody has pulled out a cable. The
// broker waits for a while, and then it gives up. As long as something comes now
// and then, it goes on. All the time it is known whether it waits or not.
func TestThePatienceForACopy(t *testing.T) {
	here, there := net.Pipe()
	defer there.Close()
	const patience = 200 * time.Millisecond
	go func() {
		for range 6 {
			time.Sleep(patience / 4)
			there.Write([]byte("x"))
		}
	}()
	arrived := make(chan int)
	var uses []bool
	go func() {
		all, _ := io.ReadAll(patientReader{here, patience, func(isUsed bool) { uses = append(uses, isUsed) }})
		arrived <- len(all)
	}()
	select {
	case got := <-arrived:
		if got != 6 {
			t.Errorf("%d bytes have arrived, want 6", got)
		}
		for i, isUsed := range uses {
			if isUsed != (i%2 == 1) || len(uses) != 2*7 { // the last time nothing comes
				t.Errorf("it has asked 7 times for something, and it says that it was busy with it: %v", uses)
				break
			}
		}
	case <-time.After(5 * time.Second):
		t.Errorf("after 5 seconds the broker still waits")
	}
}

// What came with one try is still there for the next one, unless something else has
// happened since.
func TestWhatIsKeptForTheNextTry(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), true)
	mustCreate(t, st.topics, "orders", 1)
	store(t, st.topics, "orders", 0, "a")
	orders, _ := st.topics.get("orders")
	l, a := orders.partitions[0], int64(len(makeBatch("a")))
	b, c := storedAt(makeBatch("b"), 1), storedAt(makeBatch("c"), 2)

	// The checkpoint has the topic "orders" with three messages, and a new one with
	// two.
	fresh := topicNote{name: "new", id: newTopicID(), lengths: []int64{2 * a}}
	checkpointWith := func(length int64) entry {
		var fields writer
		new(producerIDs).writeTo(&fields)
		fields.arrayLength(2)
		for _, note := range []topicNote{{"orders", orders.id, []int64{length}}, fresh} {
			fields.string(note.name)
			fields.uuid(note.id)
			fields.arrayLength(1)
			fields.int64(note.lengths[0])
		}
		return entry{number: 100, term: 1, change: fields.buf}
	}
	incoming := newIncomingCopy()
	filesFor := func(length int64) (old, new growingLog) {
		t.Helper()
		files, err := incoming.filesFor(checkpointWith(length), st.topics, nil)
		if err != nil || len(files) != 2 || files[0].upTo != length || files[1].upTo != fresh.lengths[0] {
			t.Fatalf("for a copy with two files there are %d (error %v)", len(files), err)
		}
		return files[0], files[1]
	}
	comes := func(file growingLog, batches ...[]byte) {
		t.Helper()
		contents := bytes.Join(batches, nil)
		if err := file.takeIn(bytes.NewReader(contents), file.length()+int64(len(contents)), true); err != nil {
			t.Fatal(err)
		}
	}

	old, fromNew := filesFor(3 * a)
	comes(old, b)
	comes(fromNew, makeBatch("x"))
	if l.length() != a {
		t.Errorf("everybody can see what has arrived so far")
	}
	if again, fromNewAgain := filesFor(3 * a); again.partitionLog != old.partitionLog || fromNewAgain.partitionLog != fromNew.partitionLog || again.length() != 2*a || fromNewAgain.length() != a {
		t.Errorf("at the second try %d and %d bytes are there, want %d and %d", again.length(), fromNewAgain.length(), 2*a, a)
	}

	// The next leader has not carried out as much as the last one.
	comes(old, c)
	comes(fromNew, storedAt(makeBatch("y"), 1))
	fresh.lengths[0] = a
	if shorter, shorterNew := filesFor(2 * a); shorter.length() != a || shorterNew.length() != 0 {
		t.Errorf("for a shorter copy %d and %d bytes are there, want %d and 0", shorter.length(), shorterNew.length(), a)
	}

	// This broker has got on by itself.
	store(t, st.topics, "orders", 0, "b")
	store(t, st.topics, "orders", 0, "c")
	if behind, _ := filesFor(3 * a); behind.length() != 3*a {
		t.Errorf("the broker has %d bytes, and the copy goes on after %d", 3*a, behind.length())
	}
	if len(incoming.topics) != 1 {
		t.Errorf("there are %d new topics in the copy, want 1", len(incoming.topics))
	}
	st.topics.put(&topic{name: fresh.name, id: fresh.id, partitions: []*partitionLog{newPartitionLog(fromNew.path)}})
	filesFor(3 * a)
	if len(incoming.topics) != 0 {
		t.Errorf("the broker has the topic by now, and the copy would replace it")
	}
}
