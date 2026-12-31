package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// ---- helpers ----

// badDisks are disks that can be made to hang: whoever waits for one waits until it
// is mended. Every folder of a broker is on a disk of its own.
type badDisks struct {
	mu   sync.Mutex
	hang map[hangingFiles]chan struct{} // closed when they are mended
	slow time.Duration                  // how long a sync takes, on any disk

	waiting atomic.Int32 // how many goroutines wait for a disk that hangs
}

// hangingFiles are the files in a folder that hang. Their paths have this word in
// them; an empty one is for all files.
type hangingFiles struct{ dir, word string }

// newBadDisks takes the place of all disks. At first they are fine.
func newBadDisks(t *testing.T) *badDisks {
	t.Helper()
	d := &badDisks{hang: make(map[hangingFiles]chan struct{})}
	folderSync := syncDir
	syncFile = func(file *os.File) error { d.wait(file.Name(), true); return nil }
	syncDir = func(dir string) error { d.wait(dir, true); return nil }
	writeAt = func(file *os.File, p []byte, at int64) (int, error) {
		d.wait(file.Name(), false)
		return file.WriteAt(p, at)
	}
	t.Cleanup(func() { syncFile, syncDir, writeAt = (*os.File).Sync, folderSync, (*os.File).WriteAt })
	return d
}

// newClusterWithBadDisks prepares some brokers that wait for their disks.
func newClusterWithBadDisks(t *testing.T, brokers int) (*testCluster, *badDisks) {
	t.Helper()
	d := newBadDisks(t)
	c := newTestCluster(t, brokers)
	c.syncWrites = true
	t.Cleanup(d.mend) // before the brokers are stopped
	return c, d
}

func (d *badDisks) wait(path string, isSync bool) {
	d.mu.Lock()
	takes := d.slow
	var mended chan struct{}
	for files, until := range d.hang {
		if strings.HasPrefix(path, files.dir) && strings.Contains(path, files.word) {
			mended = until
		}
	}
	d.mu.Unlock()
	if isSync {
		time.Sleep(takes)
	}
	if mended != nil {
		d.waiting.Add(1)
		defer d.waiting.Add(-1)
		<-mended
	}
}

func (d *badDisks) letHang(dir, word string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.hang[hangingFiles{dir, word}] = make(chan struct{})
}

// mend puts all disks right again.
func (d *badDisks) mend() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for files, until := range d.hang {
		close(until)
		delete(d.hang, files)
	}
}

func (d *badDisks) makeSlow(takes time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.slow = takes
}

// ---- when the disk of the leader hangs ----

// The others choose a new leader, and that is not enough. The clients of the old
// one have to hear of it, too, whatever they are waiting for.
//
// It can hang in different places. If it is the journal that hangs, the others may
// have the last message or not. If it is the file of a partition, they have it: the
// message counts already.
func TestTheDiskOfTheLeaderHangs(t *testing.T) {
	for _, files := range []string{"~journal", ".log"} {
		lines := captureLog(t)
		c, disks := newClusterWithBadDisks(t, 3)
		c.startAll()
		old := c.waitForLeader()
		mustCreate(t, c.storage(old).topics, "orders", 2)
		store(t, c.storage(old).topics, "orders", 0, "a")
		c.waitForCopies(old)
		orders, _ := c.server(old).topics.get("orders")

		// One client has asked for nothing, and two wait for more messages. One wants
		// to store something. And one asks for messages while nobody has noticed yet
		// that the disk hangs.
		names := []string{"the one that does nothing", "the consumer", "the share consumer", "the producer", "the one that comes later"}
		var clients []net.Conn
		for range names {
			clients = append(clients, connect(t, c.addresses[old-1]))
		}
		send(t, clients[0], newRequest(apiKeyApiVersions, 0, 7).buf)
		receive(t, clients[0])
		send(t, clients[1], fetchRequest(6, "orders", 0, 1, 60000, 1))
		shareFetch := waiting(shareFetchFor("jobs", "ana", 0, of(orders, 1)))
		shareFetch.maxWaitMs = 60000
		send(t, clients[2], shareFetch.bytes())
		time.Sleep(5 * testTick)

		disks.letHang(c.dirs[old-1], files)
		send(t, clients[3], produceRequest(7, 1, "orders", 0, makeBatch("b")))
		eventually(t, "somebody waits for the disk", func() bool { return disks.waiting.Load() > 0 })
		send(t, clients[4], waiting(shareFetchFor("jobs", "bo", 0, of(orders, 0))).bytes())
		for i, conn := range clients {
			if _, err := io.ReadAll(conn); err != nil && !errors.Is(err, syscall.ECONNRESET) {
				t.Errorf("%s hangs: %s is still connected to the old leader (%v)", files, names[i], err)
			}
		}

		// They come back, to the same broker. Its disk still hangs, but soon it knows
		// who leads now. Until then it hangs up on everyone.
		next := nobody
		eventually(t, "the old leader knows the next one", func() bool {
			conn := connect(t, c.addresses[old-1])
			send(t, conn, metadataRequest(6, nil))
			answer, err := readFrame(conn)
			if err == nil {
				next = decodeMetadata(t, 6, answer).controller
			}
			return err == nil
		})
		if next == old || next == nobody {
			t.Fatalf("%s hangs: the old leader says that broker %d leads", files, next)
		}
		eventually(t, "the next leader takes over", func() bool { return c.storage(next).journal.ready() == nil })
		if offset := store(t, c.storage(next).topics, "orders", 0, "c"); offset != 2 && (offset != 1 || files == ".log") {
			t.Errorf("%s hangs: the next message got offset %d", files, offset)
		}

		// Whatever they ask for, they do not wait for the disk.
		for what, request := range map[string][]byte{
			"Metadata":            metadataRequest(6, []string{"orders"}),
			"FindCoordinator":     findCoordinatorRequest("billing"),
			"CreateTopics":        createTopicsRequest(4, "new", 1, 1, false),
			"InitProducerId":      initProducerIDRequest(1, false, ""),
			"Produce":             produceRequest(7, 1, "orders", 0, makeBatch("x")),
			"Fetch":               fetchRequest(6, "orders", 0, 0, 10000, 1),
			"ListOffsets":         listOffsetsRequest(3, "orders", 0, latestOffset),
			"JoinGroup":           joinGroupRequest(4, ""),
			"Heartbeat":           heartbeatRequest(2, 1, "m1"),
			"OffsetCommit":        offsetCommitRequest(4, "billing", -1, "", "orders", 0, 1, ""),
			"OffsetFetch":         offsetFetchRequest(4, "billing", "orders", 0),
			"ShareGroupHeartbeat": shareHeartbeatRequest("jobs", "bo", 0, true, "orders"),
			"ShareFetch":          shareFetchFor("jobs", "cy", 0, of(orders, 0)).bytes(),
			"ShareAcknowledge":    shareAcknowledgeBytes("jobs", "ana", 1, of(orders, 1, one(0, 0, ackAccept))),
		} {
			conn := connect(t, c.addresses[old-1])
			send(t, conn, request)
			if _, err := readFrame(conn); err != nil {
				t.Errorf("%s hangs: %s got no answer from the old leader (%v)", files, what, err)
			}
		}
		if got := lines.String(); !strings.Contains(got, "the disk has not answered for") {
			t.Errorf("%s hangs: the broker logged %q", files, got)
		}
		disks.mend()
		c.expectCopies(next)
		eventually(t, "the broker says that its disk works again", func() bool { return strings.Contains(lines.String(), "the disk has answered after") })
		for id := range c.all() {
			c.stop(id)
		}
	}
}

// The disk hangs, and works again before anybody else wants to lead. The leader has
// told everyone that it does not lead, so there has to be an election.
func TestTheDiskHangsForAMoment(t *testing.T) {
	captureLog(t)
	c, disks := newClusterWithBadDisks(t, 3)
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	for range 5 {
		c.waitForCopies(leader)
		for id := range c.all() {
			j := c.storage(id).journal
			j.atWork.Lock()
			j.raft.random = func(int) int { return 20 * electionTicks } // so patient are all of them
			if id == leader {
				j.raft.random = func(int) int { return 0 }
			}
			j.raft.bePatient()
			j.atWork.Unlock()
		}
		j := c.storage(leader).journal
		orders, _ := c.storage(leader).topics.get("orders")
		client := connect(t, c.addresses[leader-1]) // it is just there, and asks for nothing
		send(t, client, newRequest(apiKeyApiVersions, 0, 7).buf)
		receive(t, client)
		before, over := j.leads()
		disks.letHang(c.dirs[leader-1], "")
		change := c.storage(leader).topics.addBatch(orders, 0, makeBatch("x"))
		select {
		case <-over:
		case <-time.After(5 * time.Second):
			t.Fatal("the disk hangs, and the broker goes on leading")
		}
		if who, _ := j.currentLeader(); who != nobody {
			t.Errorf("the broker says that broker %d leads, and nobody does", who)
		}
		expectClosed(t, client)
		disks.mend()
		if _, err := change.wait(); err != nil && err != errNotLeader {
			t.Errorf("a client was told %v, want nothing or %q", err, errNotLeader)
		}

		next := c.waitForLeader()
		if term, _ := c.storage(next).journal.leads(); term <= before {
			t.Errorf("broker %d leads in term %d, and there was a leader in term %d that had given up", next, term, before)
		}
		leader = next
		store(t, c.storage(leader).topics, "orders", 0, "y")
	}
	c.expectCopies(leader)
}

// The disk of a broker that does not lead hangs. Clients can still ask it who
// leads. It knows that even if the leader changes in the meantime.
func TestTheDiskOfAFollowerHangs(t *testing.T) {
	captureLog(t)
	c, disks := newClusterWithBadDisks(t, 5)
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	c.waitForCopies(leader)

	follower := leader%5 + 1
	conn := connect(t, c.addresses[follower-1])
	ask := func() int32 {
		t.Helper()
		send(t, conn, metadataRequest(6, nil))
		return decodeMetadata(t, 6, receive(t, conn)).controller
	}
	j := c.storage(follower).journal
	disks.letHang(c.dirs[follower-1], "")
	store(t, c.storage(leader).topics, "orders", 0, "a")
	eventually(t, "the broker notices that its disk hangs", func() bool {
		j.mu.Lock()
		defer j.mu.Unlock()
		return j.hangs
	})
	if got := ask(); got != leader {
		t.Errorf("the broker says that broker %d leads, want %d", got, leader)
	}

	// If a client takes it for the leader, it hears at once that it is wrong.
	for _, request := range [][]byte{listOffsetsRequest(3, "orders", 0, latestOffset), offsetFetchRequest(4, "billing", "orders", 0)} {
		send(t, conn, request)
		receive(t, conn)
	}

	c.stop(leader)
	next := c.waitForLeader()
	store(t, c.storage(next).topics, "orders", 0, "b")
	eventually(t, "the broker hears of the next leader", func() bool {
		who, _ := j.currentLeader()
		return who == next
	})
	if got := ask(); got != next {
		t.Errorf("the broker says that broker %d leads, want %d", got, next)
	}

	// What the others send does not pile up.
	time.Sleep(30 * testTick)
	j.mu.Lock()
	waiting := len(j.messages)
	j.mu.Unlock()
	if waiting > 3*electionTicks {
		t.Errorf("%d messages wait until the disk works again", waiting)
	}
	disks.mend()
	c.expectCopies(next)
}

// A disk that is slow does its work. So the leader stays the leader. But its page says that
// the disk is slow.
func TestASlowDiskIsNoReasonToGiveUp(t *testing.T) {
	lines := captureLog(t)
	c, disks := newClusterWithBadDisks(t, 3)
	c.tickTime = 5 * testTick // so this works on a slow computer as well
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	term, over := c.storage(leader).journal.leads()
	before, takes := metricsOf(t, c.server(leader)), electionTicks*c.tickTime/4
	disks.makeSlow(takes)
	for range 12 {
		store(t, c.storage(leader).topics, "orders", 0, "a")
	}
	now := metricsOf(t, c.server(leader))
	since := func(what string) float64 {
		return now["acklog_disk_sync_seconds_"+what] - before["acklog_disk_sync_seconds_"+what]
	}
	if got := since("sum") / since("count"); got < takes.Seconds()/2 {
		t.Errorf("the page says that the disk took %v seconds for a sync, and it was more like %v", got, takes.Seconds())
	}
	select {
	case <-over:
		t.Errorf("the leader of term %d has given up, although its disk works", term)
	default:
	}
	disks.makeSlow(0)
	c.expectCopies(leader)
	if strings.Contains(lines.String(), "the disk") {
		t.Errorf("the brokers logged %q", lines)
	}
}

// The leader is cut off, and its disk is slow. It has to notice that it is alone
// about as soon as any other leader would. Otherwise its clients stay with it for
// much longer, and see nothing of what happens in the meantime.
func TestALeaderWithASlowDiskIsCutOff(t *testing.T) {
	captureLog(t)
	c, disks := newClusterWithBadDisks(t, 3)
	c.tickTime = 5 * testTick
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	c.waitForCopies(leader)
	orders, _ := c.storage(leader).topics.get("orders")
	_, over := c.storage(leader).journal.leads()
	disks.makeSlow(electionTicks * c.tickTime / 2)
	c.cutOff(leader)
	started := time.Now()
	for i := range 1000 { // so there is something to wait for in every round
		c.storage(leader).topics.addBatch(orders, 0, makeBatch(fmt.Sprint(i)))
		select {
		case <-over:
			disks.makeSlow(0)
			if took, limit := time.Since(started), 3*electionTicks*c.tickTime; took > limit {
				t.Errorf("it took %v until the leader noticed that it is alone, want %v at most", took, limit)
			}
			return
		case <-time.After(testTick):
		}
	}
	t.Errorf("the leader goes on, and is alone")
}

// The clients of a single broker have nowhere else to go. They just wait until the
// disk works again.
func TestTheDiskOfASingleBrokerHangs(t *testing.T) {
	lines := captureLog(t)
	disks := newBadDisks(t)
	single, dir := alone(), t.TempDir()
	single.tickTime = testTick
	server, err := Listen("127.0.0.1:0", dir, true, 0, single)
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve()
	t.Cleanup(func() { server.Close() })
	t.Cleanup(disks.mend)
	mustCreate(t, server.topics, "orders", 1)

	disks.letHang(dir, "")
	conn := connect(t, server.Addr())
	send(t, conn, produceRequest(7, 1, "orders", 0, makeBatch("a")))
	time.Sleep(3 * electionTicks * testTick)
	disks.mend()
	if got := decodeProduce(t, 7, receive(t, conn)); got[0].errorCode != errorNone || got[0].baseOffset != 0 {
		t.Errorf("the producer got the answer %+v, want that its message has offset 0", got)
	}
	if got := lines.String(); got != "" {
		t.Errorf("the broker logged %q", got)
	}
}

// ---- in the middle of a round ----

// The disk hangs just when a new leader is about to take over: it still has to carry
// out what came from the leaders before it. By the time that is done, everyone has
// been told that it does not lead. So it does not begin to, and with the next round
// it follows.
func TestALeaderThatHasGivenUp(t *testing.T) {
	h := newJournalByHand(t)
	h.journal.round(from(2, 1, appendRequest{entries: append([]entry{{number: 1, term: 1}}, wordsFrom(2, 1, "a")...)}).messages, nil, false)
	h.restart()
	h.lead()
	carryOut := h.carryOut
	h.carryOut = func(change []byte) (outcome, error) {
		h.giveUp()
		return carryOut(change)
	}
	x := changeOf("x")
	h.round(from(2, 2, appendAnswer{fits: true, has: 3}).and(input{changes: []*pendingChange{x}}),
		"to 2 in term 2: after change 3, and 3 count: x2",
		"carries out a",
		"takes over in term 2",
		"sync",
	)
	if term, _ := h.leads(); term != 0 {
		t.Errorf("the broker leads in term %d, and it has said that it does not", term)
	}
	if who, _ := h.currentLeader(); who != nobody {
		t.Errorf("the broker says that broker %d leads, want that it does not know", who)
	}
	expectNoOutcome(t, x)

	h.carryOut = carryOut
	h.round(input{ticked: true})
	expectOutcome(t, x, errNotLeader)
	if h.raft.role != following {
		t.Errorf("the broker goes on leading")
	}

	// Then all is as usual. It can win the next election.
	h.lead()
	h.journal.round(from(2, h.raft.term, appendAnswer{fits: true, has: h.raft.last()}).messages, nil, false)
	if term, _ := h.leads(); term != h.raft.term {
		t.Errorf("the broker has won the next election, and leads in term %d, want %d", term, h.raft.term)
	}
}

// If there is another leader by the time the disk works again, the broker goes on
// with that one.
func TestALeaderThatWasReplacedInTheMeantime(t *testing.T) {
	h := newJournalByHand(t)
	h.lead()
	h.giveUp()
	h.round(from(3, 2, appendRequest{}),
		"writes down term 2 and vote -1",
		"to 3 in term 2: fits: true, I have 0",
	)
	if who, _ := h.currentLeader(); who != 3 {
		t.Errorf("the broker says that broker %d leads, want 3", who)
	}
}

// While the disk hangs, nobody takes in what the other brokers send. It gets lost,
// but whoever leads can be seen from it.
func TestMessagesForABrokerWhoseDiskHangs(t *testing.T) {
	h := newJournalByHand(t)
	h.lead()
	expectLeader := func(want int32) {
		t.Helper()
		if who, _ := h.currentLeader(); who != want {
			t.Errorf("the broker says that broker %d leads, want %d", who, want)
		}
	}
	h.receive(message{from: 2, to: 1, term: 1, body: appendAnswer{fits: true, has: 1}})
	expectLeader(1)
	h.giveUp()
	expectLeader(nobody)

	_, changed := h.currentLeader()
	h.receive(message{from: 2, to: 1, term: 2, body: voteRequest{}})
	h.receive(message{from: 3, to: 1, term: 2, body: voteRequest{trial: true}})
	h.receive(message{from: 3, to: 1, term: 2, body: appendAnswer{}})
	expectLeader(nobody)
	select {
	case <-changed:
		t.Errorf("whoever waits for a leader is woken up, and there is none")
	default:
	}
	h.receive(message{from: 2, to: 1, term: 2, body: appendRequest{}})
	expectLeader(2)
	select {
	case <-changed:
	default:
		t.Errorf("there is a leader, and nobody is told")
	}
	_, changed = h.currentLeader()
	h.receive(message{from: 2, to: 1, term: 2, body: appendRequest{}})
	select {
	case <-changed:
		t.Errorf("it is still the same leader, and everyone is woken up")
	default:
	}
	h.receive(message{from: 3, to: 1, term: 3, body: appendRequest{}})
	expectLeader(3)
	h.receive(message{from: 2, to: 1, term: 2, body: appendRequest{}}) // it has stood still, and does not know that it is over
	expectLeader(3)
	if now := h.state(); now.term != 3 || now.leader != 3 {
		t.Errorf("the page says that broker %d leads in term %d, want 3 and 3", now.leader, now.term)
	}
	h.setLeader(nobody, 4) // it has heard of the next term, and not yet who leads in it
	h.receive(message{from: 2, to: 1, term: 4, body: appendRequest{}})
	expectLeader(2)
	if messages, _, _ := h.whatArrived(); len(messages) != 1 {
		t.Errorf("%d messages wait for the next round, want only the one from before", len(messages))
	}

	// From the next round on they are taken in again.
	h.journal.round(nil, nil, true)
	h.receive(message{from: 2, to: 1, term: 3, body: appendRequest{}})
	if messages, _, _ := h.whatArrived(); len(messages) != 1 {
		t.Errorf("the disk works again, and %d messages wait for the next round, want 1", len(messages))
	}
}

// Whoever leads is known even if it is not this broker that has led.
func TestAFollowerWhoseDiskHangsKeepsItsLeader(t *testing.T) {
	h := newJournalByHand(t)
	h.journal.round(from(3, 1, appendRequest{}).messages, nil, false)
	_, changed := h.currentLeader()
	h.giveUp()
	if who, _ := h.currentLeader(); who != 3 {
		t.Errorf("the broker says that broker %d leads, want 3", who)
	}
	select {
	case <-changed:
		t.Errorf("everyone is woken up, and nothing has changed for them")
	case <-h.gaveUp:
		t.Errorf("the broker hangs up on its clients, and they are at the right place: it passes their questions on")
	default:
	}
}
