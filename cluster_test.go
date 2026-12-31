package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- helpers ----

// testTick is how long a tick is in these tests. It is much shorter than usual,
// so that nobody has to wait long for an election.
const testTick = 10 * time.Millisecond

// testCluster is several brokers in this program. Each has a folder of its own,
// and they talk to each other over real connections, which the test can break.
type testCluster struct {
	t         testing.TB
	addresses []string
	dirs      []string
	servers   []*Server // broker 1 is the first one; nil while it is down

	syncWrites  bool
	journalSize int64
	tickTime    time.Duration
	patient     bool          // clients wait for a leader for as long as it takes, even if this computer is busy
	distance    time.Duration // how long a message is on its way from one broker to another

	mu      sync.Mutex
	blocked map[route]bool // on these routes every message gets lost
	lossy   int            // and of all others, this many percent
	forGood bool           // a connection that has lost something never works again
	thin    int            // how many bytes get through on a route in a tick; 0 is any number

	askedForCopy atomic.Int64 // how often a broker has asked for a copy
	copied       atomic.Int64 // how many bytes brokers have received in copies
	breakAfter   atomic.Int64 // a connection for a copy breaks after this many bytes; 0 is never
	noMoreAfter  atomic.Int64 // and after this many bytes in all, there are no more copies
	damageAt     atomic.Int64 // this byte arrives damaged, counted from 1 like the bytes above
	slowCopies   atomic.Bool  // whether there is not much that arrives at once
}

// newTestCluster prepares some brokers. They are not started yet.
func newTestCluster(t testing.TB, brokers int) *testCluster {
	t.Helper()
	c := &testCluster{
		t:           t,
		servers:     make([]*Server, brokers),
		journalSize: journalSize * 1024 * 1024,
		tickTime:    testTick,
		blocked:     make(map[route]bool),
	}
	for len(c.addresses) < brokers {
		if address := freeAddress(t); !slices.Contains(c.addresses, address) {
			c.addresses = append(c.addresses, address)
			c.dirs = append(c.dirs, t.TempDir())
		}
	}
	t.Cleanup(func() {
		for id := range c.all() {
			c.stop(id)
		}
	})
	return c
}

// startedCluster returns some brokers that are up, and the one that leads.
func startedCluster(t testing.TB, brokers int) (c *testCluster, leader int32) {
	t.Helper()
	c = newTestCluster(t, brokers)
	c.startAll()
	return c, c.waitForLeader()
}

// freeAddress returns an address that nobody listens on. It is not one of the
// ports that the system hands out by itself, because while a broker is down,
// another program could be given its port.
func freeAddress(t testing.TB) string {
	t.Helper()
	for range 100 {
		address := fmt.Sprintf("127.0.0.1:%d", ownPorts()+1+rand.IntN(99))
		if listener, err := net.Listen("tcp", address); err == nil {
			listener.Close()
			return address
		}
	}
	t.Fatal("there is no free port")
	return ""
}

// ownPorts returns the first of a hundred ports that are only for this run of the tests. There
// may be other runs at the same time. So it listens on the first one until the program ends,
// and whoever finds that taken goes on to the next hundred.
var ownPorts = sync.OnceValue(func() (first int) {
	for i := range 100 {
		first = 20000 + (os.Getpid()+i)%100*100
		var err error
		if portsAreTaken, err = net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", first)); err == nil {
			return first
		}
	}
	panic("there are a hundred other runs of the tests")
})

var portsAreTaken net.Listener // without a variable for it, it would be closed at some time

// all goes through the IDs of all brokers.
func (c *testCluster) all() func(yield func(int32) bool) {
	return func(yield func(int32) bool) {
		for i := range c.servers {
			if !yield(int32(i + 1)) {
				return
			}
		}
	}
}

func (c *testCluster) server(id int32) *Server   { return c.servers[id-1] }
func (c *testCluster) storage(id int32) *storage { return c.servers[id-1].storage }

func (c *testCluster) start(id int32) {
	c.t.Helper()
	all, err := newCluster(int(id), c.addresses, c.tickTime)
	if err != nil {
		c.t.Fatal(err)
	}
	for _, l := range all.links {
		dial, at := l.dial, route{id, l.hello.to}
		l.dial = func(ctx context.Context, address string) (net.Conn, error) {
			conn, err := dial(ctx, address)
			if err != nil {
				return nil, err
			}
			if c.distance > 0 {
				conn = newLongWay(conn, c.distance)
			}
			return &badConn{Conn: conn, cluster: c, at: at}, nil
		}
	}
	server, err := Listen(c.addresses[id-1], c.dirs[id-1], c.syncWrites, 0, all)
	if err != nil {
		c.t.Fatalf("starting broker %d: %v", id, err)
	}
	if got := server.storage.journal.tickTime; got != c.tickTime {
		c.t.Fatalf("a tick of broker %d takes %v, want %v", id, got, c.tickTime)
	}
	server.storage.journal.setSize(c.journalSize)
	if c.patient {
		server.maxLeaderWait = time.Minute
	}
	go server.Serve()
	c.servers[id-1] = server
}

func (c *testCluster) startAll() {
	c.t.Helper()
	for id := range c.all() {
		if c.servers[id-1] == nil {
			c.start(id)
		}
	}
}

func (c *testCluster) stop(id int32) {
	c.t.Helper()
	server := c.servers[id-1]
	if server == nil {
		return
	}
	server.Close()
	for _, l := range server.cluster.links {
		if l.conn != nil {
			c.t.Errorf("broker %d has stopped, and still has a connection to broker %d", id, l.hello.to)
		}
	}
	c.servers[id-1] = nil
}

// cutOff lets every message from and to a broker get lost.
func (c *testCluster) cutOff(id int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for other := range c.all() {
		c.blocked[route{id, other}], c.blocked[route{other, id}] = true, true
	}
}

func (c *testCluster) heal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.blocked)
}

func (c *testCluster) isBlocked(at route) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.blocked[at]
}

// loses says whether a message gets lost on a route.
func (c *testCluster) loses(at route) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.blocked[at] || rand.IntN(100) < c.lossy
}

// badConn is a connection from one broker to another. It can lose messages, but
// not the hello.
type badConn struct {
	net.Conn
	cluster *testCluster
	at      route
	isDead  bool // see forGood

	isForCopy atomic.Bool // whether a copy comes back on it
	received  int64
}

func (conn *badConn) Read(p []byte) (int, error) {
	if conn.isForCopy.Load() {
		if limit := conn.cluster.breakAfter.Load(); limit > 0 {
			if conn.received >= limit {
				return 0, errors.New("the connection broke")
			}
			p = p[:min(int64(len(p)), limit-conn.received)]
		}
		if conn.cluster.slowCopies.Load() {
			time.Sleep(time.Millisecond)
			p = p[:min(len(p), 1000)]
		}
		if limit := conn.cluster.noMoreAfter.Load(); limit > 0 && conn.cluster.copied.Load() > limit {
			return 0, errors.New("the connection broke")
		}
	}
	n, err := conn.Conn.Read(p)
	for err == nil && conn.cluster.isBlocked(route{conn.at.to, conn.at.from}) {
		n, err = conn.Conn.Read(p) // what comes back gets lost as well
	}
	if conn.isForCopy.Load() {
		conn.received += int64(n)
		copied := conn.cluster.copied.Add(int64(n))
		if at := conn.cluster.damageAt.Load(); at > copied-int64(n) && at <= copied {
			p[at-copied+int64(n)-1] ^= 1
		}
	}
	return n, err
}

func (conn *badConn) Write(frame []byte) (int, error) {
	if isCopyRequest(frame[4:]) {
		conn.isForCopy.Store(true)
		conn.cluster.askedForCopy.Add(1)
	}
	if conn.isDead || !isHello(frame[4:]) && conn.cluster.loses(conn.at) {
		conn.isDead = conn.cluster.forGood
		return len(frame), nil
	}
	if thin := conn.cluster.thin; thin > 0 {
		time.Sleep(time.Duration(len(frame)) * conn.cluster.tickTime / time.Duration(thin))
	}
	return conn.Conn.Write(frame)
}

// longWay is a connection to a broker that is far away. What is written to it is on
// its way for a while. It can be a lot that is on its way at the same time.
type longWay struct {
	net.Conn
	underWay chan delayed
	closed   chan struct{}
	close    sync.Once
}

type delayed struct {
	frame   []byte
	arrives time.Time
}

func newLongWay(conn net.Conn, takes time.Duration) *longWay {
	w := &longWay{Conn: conn, underWay: make(chan delayed, 1000), closed: make(chan struct{})}
	go func() {
		for {
			select {
			case d := <-w.underWay:
				time.Sleep(time.Until(d.arrives.Add(takes)))
				conn.Write(d.frame)
			case <-w.closed:
				return
			}
		}
	}()
	return w
}

func (w *longWay) Write(frame []byte) (int, error) {
	select {
	case w.underWay <- delayed{frame, time.Now()}:
		return len(frame), nil
	case <-w.closed:
		return 0, net.ErrClosed
	}
}

func (w *longWay) Close() error {
	w.close.Do(func() { close(w.closed) })
	return w.Conn.Close()
}

// eventually waits until something is true.
func eventually(t testing.TB, what string, isTrue func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !isTrue(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waited 10 seconds, and it did not happen: %s", what)
		}
	}
}

// waitForLeader waits until some broker leads, other than these, and returns
// which one it is.
func (c *testCluster) waitForLeader(notThese ...int32) (leader int32) {
	c.t.Helper()
	eventually(c.t, "a broker leads", func() bool {
		for id := range c.all() {
			if c.server(id) != nil && !slices.Contains(notThese, id) && c.storage(id).journal.ready() == nil {
				leader = id
				return true
			}
		}
		return false
	})
	return leader
}

// waitForCopies waits until all brokers that are up have carried out everything
// that the leader has.
func (c *testCluster) waitForCopies(leader int32) {
	c.t.Helper()
	settle(c.t, c.storage(leader)) // a client gets its answer a moment before the journal says how far it is
	eventually(c.t, fmt.Sprintf("the other brokers are where broker %d is", leader), func() bool {
		want := c.storage(leader).journal.progress()
		for id := range c.all() {
			if c.server(id) == nil {
				continue
			}
			if who, _ := c.storage(id).journal.currentLeader(); who != leader || c.storage(id).journal.progress() != want {
				return false
			}
		}
		return true
	})
}

// expectCopies checks that all brokers that are up have the same data, and
// returns it.
func (c *testCluster) expectCopies(leader int32) string {
	c.t.Helper()
	c.waitForCopies(leader)
	want := contentsOf(c.t, c.storage(leader))
	for id := range c.all() {
		if c.server(id) == nil {
			continue
		}
		if got := contentsOf(c.t, c.storage(id)); got != want {
			c.t.Errorf("broker %d has\n%s\nand broker %d, which leads, has\n%s", id, got, leader, want)
		}
	}
	return want
}

// ---- copies ----

// The point of it all: whatever the leader stores, the others have it too.
func TestSeveralBrokersKeepTheSameData(t *testing.T) {
	captureLog(t)
	for _, brokers := range []int{2, 3, 5} {
		c, leader := startedCluster(t, brokers)
		fillStorage(t, c.storage(leader))
		contents := c.expectCopies(leader)
		if !strings.Contains(contents, "topic orders partition 1: 3 messages in 2 batches") {
			t.Errorf("%d brokers have the contents\n%s", brokers, contents)
		}

		// Not only the contents are the same, but also the files with the
		// messages, byte for byte.
		want := partitionFiles(t, c.dirs[leader-1])
		if len(want) != 2 {
			t.Errorf("the leader has %d files with messages, want 2", len(want))
		}
		for i, dir := range c.dirs {
			if got := partitionFiles(t, dir); !slices.Equal(got, want) {
				t.Errorf("the files of broker %d differ from those of the leader", i+1)
			}
		}
		// The links know that there is somebody at the other end.
		for id := range c.all() {
			for _, l := range c.server(id).cluster.links {
				between := id == leader || l.hello.to == leader // the others have nothing to say to each other
				if silence := time.Since(time.Unix(0, l.heard.Load())); between && silence > quietTicks*testTick {
					t.Errorf("broker %d has not heard anything from broker %d for %v", id, l.hello.to, silence)
				}
			}
		}
		for id := range c.all() {
			c.stop(id)
		}
	}
}

// partitionFiles returns the name and the contents of every partition's file.
func partitionFiles(t testing.TB, dir string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*", "*.log"))
	if err != nil {
		t.Fatal(err)
	}
	var files []string
	for _, path := range paths {
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, path[len(dir):]+": "+string(contents))
	}
	return files
}

// The promise to a client: when it is told that a change is stored, most of the
// brokers have it on their disks.
func TestWhatIsAnsweredIsOnMostOfTheDisks(t *testing.T) {
	captureLog(t)
	// For every folder: the changes that its disk has for sure. A sync confirms
	// what was in the file when it began.
	var mu sync.Mutex
	confirmed := make(map[string]map[string]bool)
	syncFile = func(file *os.File) error {
		contents, err := os.ReadFile(file.Name())
		if err != nil {
			return err
		}
		time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		dir := filepath.Dir(file.Name())
		if confirmed[dir] == nil {
			confirmed[dir] = make(map[string]bool)
		}
		for rest := bytes.NewReader(contents); rest.Len() > 0; {
			e, found, err := readEntry(rest, int64(rest.Len()))
			if err != nil || !found {
				return err
			}
			confirmed[dir][string(e.change)] = true
		}
		return nil
	}
	t.Cleanup(func() { syncFile = (*os.File).Sync })

	c := newTestCluster(t, 3)
	c.syncWrites = true
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	orders, _ := c.storage(leader).topics.get("orders")

	var clients sync.WaitGroup
	for client := range 4 {
		clients.Add(1)
		go func() {
			defer clients.Done()
			for i := range 50 {
				change := c.storage(leader).topics.addBatch(orders, 0, makeBatch(fmt.Sprint(client, "/", i)))
				if _, err := change.wait(); err != nil {
					t.Errorf("storing a message: %v", err)
					return
				}
				mu.Lock()
				copies := 0
				for _, changes := range confirmed {
					if changes[string(change.change)] {
						copies++
					}
				}
				mu.Unlock()
				if copies < 2 {
					t.Errorf("a message was called stored when %d of 3 disks had it", copies)
				}
			}
		}()
	}
	clients.Wait()
	for id := range c.all() {
		c.stop(id)
	}
}

// A broker goes on as soon as something arrives, and does not wait for the next
// tick of its clock.
func TestChangesDoNotWaitForATick(t *testing.T) {
	captureLog(t)
	c := newTestCluster(t, 3)
	c.tickTime = 5 * testTick
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)

	const changes = 40
	start := time.Now()
	for range changes {
		store(t, c.storage(leader).topics, "orders", 0, "some message")
	}
	if took := time.Since(start); took > changes*c.tickTime/2 {
		t.Errorf("%d changes, one after another, took %v, and a tick takes %v", changes, took, c.tickTime)
	}
}

// Many messages between the brokers get lost. That makes things slower, and
// nothing else.
func TestALossyNetworkBetweenBrokers(t *testing.T) {
	captureLog(t)
	c := newTestCluster(t, 3)
	c.lossy = 20
	c.startAll()

	stored := 0
	for i := 0; stored < 200; i++ {
		leader := c.waitForLeader()
		topics := c.storage(leader).topics
		if code, _ := topics.create("orders", 1, false); code != errorNone && code != errorTopicAlreadyExists {
			continue // it does not lead any more
		}
		orders, _ := topics.get("orders")
		if _, err := topics.addBatch(orders, 0, makeBatch(fmt.Sprint(i))).wait(); err == nil {
			stored++
		} else if err != errNotLeader {
			t.Fatal(err)
		}
	}
	c.mu.Lock()
	c.lossy = 0
	c.mu.Unlock()
	time.Sleep(5 * testTick)
	c.expectCopies(c.waitForLeader())
}

// The longest batch that is allowed gets through to the other brokers, and one
// that is a byte longer is refused right away.
func TestTheLongestBatchThereIs(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	batchOf := func(size int) (batch []byte) {
		for value := size; batch == nil || len(batch) > size; value-- {
			batch = makeBatch(strings.Repeat("x", value))
		}
		return batch
	}
	for size, want := range map[int]int16{maxCopiedBatch: errorNone, maxCopiedBatch + 1: errorMessageTooLarge} {
		batch := batchOf(size)
		if len(batch) != size {
			t.Fatalf("the batch has %d bytes, want %d", len(batch), size)
		}
		if got := produceOne(t, c.server(leader), 7, produceRequest(7, 1, "orders", 0, batch)); got.errorCode != want {
			t.Errorf("a batch with %d bytes: error %d, want %d", size, got.errorCode, want)
		}
	}
	c.expectCopies(leader)

	// A single broker has nobody to send it to, so it can be longer.
	single := newTestServer(t)
	mustCreate(t, single.topics, "orders", 1)
	if got := produceOne(t, single, 7, produceRequest(7, 1, "orders", 0, batchOf(5*maxCopiedBatch))); got.errorCode != errorNone {
		t.Errorf("a single broker refuses a long batch with error %d", got.errorCode)
	}

	// The same for any other change. This one is much longer than the request
	// that it comes from, because it has the name of the topic many times.
	name := strings.Repeat("n", maxTopicNameLength)
	mustCreate(t, c.storage(leader).topics, name, 1)
	var commits []offsetCommit
	for range 5000 {
		commits = append(commits, offsetCommit{topic: name})
	}
	if err := c.storage(leader).offsets.commit("g", commits); err != errChangeTooLong {
		t.Errorf("a change with more than a megabyte: got error %v, want %q", err, errChangeTooLong)
	}
	c.expectCopies(leader)
}

// ---- when brokers come and go ----

// The leader is stopped, again and again. Every time another broker takes over
// with everything that was stored, and the old one comes back and follows.
func TestAnotherBrokerTakesOver(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	fillStorage(t, c.storage(leader))
	for round := range 6 {
		before := c.expectCopies(leader)
		c.stop(leader)
		old := leader
		leader = c.waitForLeader()
		if after := c.expectCopies(leader); after != before {
			t.Fatalf("round %d: the new leader has\n%s\nand the old one had\n%s", round, after, before)
		}
		if offset, want := store(t, c.storage(leader).topics, "orders", 0, "more"), int64(2+round); offset != want {
			t.Errorf("round %d: a new message got offset %d, want %d", round, offset, want)
		}
		commitOffset(t, c.storage(leader).offsets, "billing", 0, int64(round))
		c.start(old)
	}
	c.expectCopies(leader)
}

// A broker is stopped before it has heard from any other one. Its folder is
// almost empty, but it is a good one, and it is known whose it is.
func TestABrokerThatIsStoppedRightAway(t *testing.T) {
	c := newTestCluster(t, 3)
	for range 3 {
		c.start(1)
		c.stop(1)
	}
	if st, err := openStorage(c.dirs[0], false, alone()); err == nil {
		st.close()
		t.Errorf("a single broker has opened the folder of broker 1 of 3")
	}
}

// Somebody starts a broker that is running already. The second one finds its
// port taken, and does not touch the files of the first one.
func TestABrokerThatIsStartedTwice(t *testing.T) {
	first := startServerIn(t, t.TempDir())
	mustCreate(t, first.topics, "orders", 1)
	store(t, first.topics, "orders", 0, "a")
	settle(t, first.storage)
	before := everyFile(t, first.storage.dir)
	if second, err := Listen(first.Addr(), first.storage.dir, false, 0, alone()); err == nil {
		second.Close()
		t.Errorf("the same broker was started twice")
	}
	if after := everyFile(t, first.storage.dir); !maps.Equal(before, after) {
		t.Errorf("the second one has changed something in the folder")
	}

	// If it is the folder that is wrong, the port is free again right away.
	address := freeAddress(t)
	bad := t.TempDir()
	writeJournalFile(t, bad, 1, []byte("from an older version"))
	if server, err := Listen(address, bad, false, 0, alone()); err == nil {
		server.Close()
		t.Errorf("a broker was started with a folder that it cannot read")
	}
	server, err := Listen(address, t.TempDir(), false, 0, alone())
	if err != nil {
		t.Fatalf("with a good folder: %v", err)
	}
	server.Close()
}

// All brokers are stopped, and started again. There is nobody who could tell
// them what counted, and still nothing is missing.
func TestAllBrokersAreStartedAgain(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	fillStorage(t, c.storage(leader))
	for range 3 {
		before := c.expectCopies(leader)
		for id := range c.all() {
			c.stop(id)
		}
		c.startAll()
		leader = c.waitForLeader()
		if after := c.expectCopies(leader); after != before {
			t.Fatalf("after the restart there is\n%s\nand before there was\n%s", after, before)
		}
		store(t, c.storage(leader).topics, "empty", 1, "not empty any more")
	}
}

// The leader is cut off from the others, and does not notice it right away. A
// client that sends it something is not told that it is stored. The others go
// on, and what the old leader has in its journal is replaced by what they have.
func TestALeaderThatIsCutOff(t *testing.T) {
	captureLog(t)
	c, old := startedCluster(t, 3)
	mustCreate(t, c.storage(old).topics, "orders", 1)
	store(t, c.storage(old).topics, "orders", 0, "a")
	takeAll(t, c.server(old), "ana", 0)
	c.waitForCopies(old)
	c.cutOff(old)

	// Now there is a client for every kind of change, and all of them wait.
	server := c.server(old)
	orders, _ := server.topics.get("orders")
	lost := server.topics.addBatch(orders, 0, makeBatch("lost"))
	var clients sync.WaitGroup
	for what, request := range map[string][]byte{
		"Produce":          produceRequest(7, 1, "orders", 0, makeBatch("x")),
		"CreateTopics":     createTopicsRequest(4, "new", 1, 1, false),
		"OffsetCommit":     offsetCommitRequest(4, "billing", -1, "", "orders", 0, 1, ""),
		"InitProducerId":   initProducerIDRequest(1, false, ""),
		"ShareAcknowledge": shareAcknowledgeBytes("jobs", "ana", 1, of(orders, 0, one(0, 0, ackAccept))),
	} {
		clients.Add(1)
		go func() {
			defer clients.Done()
			if response, err := server.handleRequest(request); err != errNoLeader {
				t.Errorf("%s: a client of the old leader got the answer %v and error %v, want %q", what, response, err, errNoLeader)
			}
		}()
	}
	clients.Wait()
	if _, err := lost.wait(); err != errNotLeader {
		t.Errorf("the leader is alone, and a client is told %v, want %q", err, errNotLeader)
	}

	leader := c.waitForLeader(old)
	if offset := store(t, c.storage(leader).topics, "orders", 0, "b"); offset != 1 {
		t.Errorf("the next leader gave a message offset %d, want 1", offset)
	}
	if err := c.storage(old).journal.ready(); err != errNotLeader {
		t.Errorf("the old leader says %v, want %q", err, errNotLeader)
	}

	c.heal()
	c.expectCopies(leader)
	replaced := false
	for _, e := range entriesIn(t, c.dirs[old-1]) {
		if e.number == lost.number && e.term > lost.term {
			replaced = true
		}
	}
	if !replaced {
		t.Errorf("the message that did not count was not in the journal of the old leader, so this test does not mean much")
	}
}

// The leader is cut off, and when it is back, the next one is. A connection that
// something got lost on stays silent for good, although nobody has ended it. (In
// a real network that takes a while at least, and some firewalls do it for
// good.) The two that are left have such connections between them. They have to
// notice that, or they never agree on a leader.
func TestOneLeaderAfterTheOtherIsCutOff(t *testing.T) {
	captureLog(t)
	c := newTestCluster(t, 3)
	c.forGood = true
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	for range 6 {
		c.waitForCopies(leader)
		c.cutOff(leader)
		next := c.waitForLeader(leader)
		store(t, c.storage(next).topics, "orders", 0, "a")
		time.Sleep(2 * quietTicks * testTick) // long enough for every link to have something lost
		c.heal()
		leader = c.waitForLeader()
	}
	c.expectCopies(leader)
}

// A connection can break in one direction only. The rules get along with all the
// networks that three brokers can have then (raft_game_test.go). This tries some of
// them with real brokers. Their links have to notice that nothing gets through, and
// connect again, and nobody may be disturbed by that.
//
// As long as two brokers hear each other, clients can store something, and the leader
// stays the leader. Otherwise nothing is stored, and nobody says that it is.
func TestRealBrokersInABrokenNetwork(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	tries := 12
	if *killTime >= time.Minute {
		tries = 200
	}
	good := 0
	for range tries {
		c.heal()
		c.waitForCopies(c.waitForLeader())
		c.mu.Lock()
		for from := range c.all() {
			for to := range c.all() {
				if from != to && rand.IntN(100) < 45 {
					c.blocked[route{from, to}] = true
				}
			}
		}
		network := fmt.Sprint(c.blocked)
		hears := func(a, b int32) bool { return !c.blocked[route{a, b}] && !c.blocked[route{b, a}] }
		isEnough := hears(1, 2) || hears(1, 3) || hears(2, 3)
		c.mu.Unlock()

		// store tries to store a message at any broker that leads.
		store := func(patience time.Duration) (stored bool, leader int32) {
			for deadline := time.Now().Add(patience); time.Now().Before(deadline); time.Sleep(testTick) {
				for id := range c.all() {
					orders, _ := c.storage(id).topics.get("orders")
					if c.storage(id).journal.ready() != nil {
						continue
					}
					if _, err := c.storage(id).topics.addBatch(orders, 0, makeBatch("a")).wait(); err == nil {
						return true, id
					}
				}
			}
			return false, nobody
		}
		time.Sleep(3 * electionTicks * testTick) // a leader that is cut off notices it
		if !isEnough {
			if stored, id := store(3 * electionTicks * testTick); stored {
				t.Errorf("with these routes blocked, broker %d stored something: %s", id, network)
			}
			continue
		}
		good++
		stored, leader := store(5 * time.Second)
		if !stored {
			t.Fatalf("with these routes blocked, nothing can be stored any more: %s", network)
		}
		term, _ := c.storage(leader).journal.leads()
		time.Sleep(2 * quietTicks * testTick)
		if now, _ := c.storage(leader).journal.leads(); now != term {
			t.Errorf("with these routes blocked, broker %d did not stay the leader: %s", leader, network)
		}
	}
	if good == 0 || good == tries {
		t.Errorf("in %d of %d networks two brokers heard each other, so this test does not mean much", good, tries)
	}
	c.heal()
	c.expectCopies(c.waitForLeader())
}

// A broker is closed while a client waits for a change that does not count yet.
// The client is not left waiting for ever.
func TestClosingALeaderThatIsCutOff(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	c.cutOff(leader)
	orders, _ := c.storage(leader).topics.get("orders")
	change := c.storage(leader).topics.addBatch(orders, 0, makeBatch("x"))
	c.stop(leader)
	select {
	case <-change.finished:
		if change.err != errJournalClosed && change.err != errNotLeader {
			t.Errorf("the client is told %v, want %q", change.err, errJournalClosed)
		}
	case <-time.After(5 * time.Second):
		t.Errorf("the client was not told anything")
	}
}

// The disk of the leader fails. It tells the client that it cannot store
// anything any more, and it does not keep the others from going on. (That it
// stops then is in leader_test.go.)
func TestTheDiskOfTheLeaderFails(t *testing.T) {
	captureLog(t)
	c, old := startedCluster(t, 3)
	mustCreate(t, c.storage(old).topics, "orders", 1)
	store(t, c.storage(old).topics, "orders", 0, "a")
	c.waitForCopies(old)
	orders, _ := c.storage(old).topics.get("orders")
	c.storage(old).journal.files.file.Close()
	if _, err := c.storage(old).topics.addBatch(orders, 0, makeBatch("b")).wait(); err == nil || err == errNotLeader {
		t.Errorf("a client is told %v, want that the disk failed", err)
	}

	leader := c.waitForLeader(old)
	if offset := store(t, c.storage(leader).topics, "orders", 0, "c"); offset < 1 || offset > 2 {
		t.Errorf("a message got offset %d, want 1 or 2", offset) // the others may have got b or not
	}
	if end := orders.partitions[0].end(); end != 1 {
		t.Errorf("the partition ends at offset %d on the broker without a disk, want 1", end)
	}
	c.stop(old)
	c.start(old)
	c.expectCopies(leader)
}

// ---- share groups ----

// takeAll lets a member of the share group "jobs" ask for messages of orders 0,
// and returns what it is handed: every offset with its count.
func takeAll(t *testing.T, server *Server, member string, epoch int32, acks ...acknowledgement) string {
	t.Helper()
	orders, _ := server.topics.get("orders")
	got := shareFetch(t, server, 1, shareFetchFor("jobs", member, epoch, of(orders, 0, acks...)))
	if got.errorCode != errorNone {
		t.Fatalf("%s asks for messages: error %d (%s)", member, got.errorCode, got.errorMessage)
	}
	partition := got.partition(orders, 0)
	if partition == nil {
		return ""
	}
	var messages []string
	for _, r := range partition.ranges {
		for offset := r.first; offset <= r.last; offset++ {
			messages = append(messages, fmt.Sprintf("%d (%d)", offset, r.deliveries))
		}
	}
	return strings.Join(messages, " ")
}

// A share group goes on with the next leader. What was finished stays finished,
// and what was out comes again, with a higher count.
//
// It has to be right as well when a broker leads for the second time without a
// restart in between: what it knew from the first time is out of date.
func TestAShareGroupAndTheNextLeader(t *testing.T) {
	captureLog(t)
	c, first := startedCluster(t, 3)
	mustCreate(t, c.storage(first).topics, "orders", 1)
	for _, value := range []string{"a", "b", "c", "d", "e"} {
		store(t, c.storage(first).topics, "orders", 0, value)
	}
	if got, want := takeAll(t, c.server(first), "ana", 0), "0 (1) 1 (1) 2 (1) 3 (1) 4 (1)"; got != want {
		t.Errorf("the first leader handed out %q, want %q", got, want)
	}
	// Message 0 is finished. Message 1 is given back, and comes again at once.
	if got, want := takeAll(t, c.server(first), "ana", 1, one(0, 0, ackAccept), one(1, 1, ackRelease)), "1 (2)"; got != want {
		t.Errorf("then it handed out %q, want %q", got, want)
	}

	c.cutOff(first)
	second := c.waitForLeader(first)
	if got, want := takeAll(t, c.server(second), "bo", 0), "1 (3) 2 (2) 3 (2) 4 (2)"; got != want {
		t.Errorf("the second leader handed out %q, want %q", got, want)
	}
	if got, want := takeAll(t, c.server(second), "bo", 1, one(1, 3, ackAccept)), ""; got != want {
		t.Errorf("then it handed out %q, want nothing", got)
	}

	// Now the first one leads again. It may take a few elections until it wins.
	c.heal()
	leader := second
	for tries := 0; leader != first; tries++ {
		if tries == 50 {
			t.Fatal("the first leader never wins again")
		}
		c.waitForCopies(leader)
		c.cutOff(leader)
		next := c.waitForLeader(leader)
		c.heal()
		leader = next
	}
	if got, want := takeAll(t, c.server(first), "cy", 0), "4 (3)"; got != want {
		t.Errorf("when the first one leads again, it hands out %q, want %q", got, want)
	}
	orders, _ := c.server(first).topics.get("orders")
	if got := shareAcknowledge(t, c.server(first), "jobs", "ana", 2, of(orders, 0, one(1, 1, ackAccept))); got.errorCode != errorShareSessionNotFound {
		t.Errorf("a session from the first time: error %d, want %d", got.errorCode, errorShareSessionNotFound)
	}
}

// A consumer says that a message is done, and waits for more. Meanwhile the leader finds
// out that it is over. So what the consumer has said does not count, and it has to hear that.
func TestAConsumerThatWaitsAtAnOldLeader(t *testing.T) {
	captureLog(t)
	c, old := startedCluster(t, 3)
	mustCreate(t, c.storage(old).topics, "orders", 1)
	store(t, c.storage(old).topics, "orders", 0, "a")
	takeAll(t, c.server(old), "ana", 0)
	c.waitForCopies(old)
	c.cutOff(old)

	orders, _ := c.server(old).topics.get("orders")
	request := shareFetchRequest{group: "jobs", memberID: "ana", epoch: 1, maxWait: time.Minute, minBytes: 1, maxBytes: maxFetchBytes, maxRecords: 1}
	p := request.partitions.find(orders.id, 0)
	p.acks = []acknowledgement{one(0, 0, ackAccept)}
	if errorCode, _, err := c.server(old).shareFetch(1, &request); errorCode != errorNone || err != nil {
		t.Errorf("the consumer was answered with error %d (%v)", errorCode, err)
	}
	if p.errorCode != errorNotLeader || p.ackErrorCode != errorNotLeader {
		t.Errorf("asking for more: error %d; what the consumer has said: error %d. Want %d for both", p.errorCode, p.ackErrorCode, errorNotLeader)
	}
}

// ---- consumer groups ----

// The members of a consumer group go on with the next leader. They are still in the group,
// and each of them has the partitions that it had. A newcomer has to wait for them.
func TestAConsumerGroupAndTheNextLeader(t *testing.T) {
	captureLog(t)
	c, first := startedCluster(t, 3)
	member := decodeJoinGroup(t, c.ask(first, joinGroupRequest(3, ""))).memberID
	share, code := decodeSyncGroup(t, c.ask(first, syncGroupRequest(2, 1, member, memberAssignment{member, []byte("everything")})))
	if code != errorNone || string(share) != "everything" {
		t.Fatalf("the member has got %q (error code %d)", share, code)
	}

	c.cutOff(first)
	second := c.waitForLeader(first)
	if code := decodeErrorCode(t, c.ask(second, heartbeatRequest(2, 1, member))); code != errorNone {
		t.Errorf("the next leader does not know the member: error code %d", code)
	}
	if share, code := decodeSyncGroup(t, c.ask(second, syncGroupRequest(2, 1, member))); code != errorNone || string(share) != "everything" {
		t.Errorf("with the next leader the member has %q (error code %d)", share, code)
	}

	newcomer := make(chan joinAnswer, 1)
	go func() { newcomer <- decodeJoinGroup(t, c.ask(second, joinGroupRequest(3, ""))) }()
	eventually(t, "the member hears that somebody else wants to join", func() bool {
		return decodeErrorCode(t, c.ask(second, heartbeatRequest(2, 1, member))) == errorRebalanceInProgress
	})
	if len(newcomer) > 0 {
		t.Errorf("the newcomer did not have to wait")
	}
	if answer := decodeJoinGroup(t, c.ask(second, joinGroupRequest(3, member))); answer.generation != 2 || answer.leader != member || len(answer.members) != 2 {
		t.Errorf("the member joins again and hears %+v", answer)
	}
	if answer := <-newcomer; answer.generation != 2 || answer.leader != member {
		t.Errorf("the newcomer hears %+v", answer)
	}
}

// ---- checkpoints ----

// Every broker makes its own checkpoints. A broker that was away for a little
// while still gets what it has missed.
func TestCheckpointsOfSeveralBrokers(t *testing.T) {
	captureLog(t)
	c := newTestCluster(t, 3)
	c.journalSize = 3000 // about 25 messages
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	c.waitForCopies(leader)
	away := leader%3 + 1
	for range 15 {
		c.stop(away)
		for range 20 {
			store(t, c.storage(leader).topics, "orders", 0, "some message")
		}
		c.start(away)
		c.expectCopies(leader)
	}

	for id := range c.all() {
		c.stop(id)
		files := strings.Fields(journalFileNames(t, c.dirs[id-1]))
		if len(files) < 2 || len(files) > 3 || files[0] == "1" {
			t.Errorf("the journal of broker %d has the files %s, want the last two or three", id, files)
		}
	}
	c.startAll()
	c.expectCopies(c.waitForLeader())
}

// ---- the list of brokers ----

func TestTheListOfBrokers(t *testing.T) {
	good := []string{"a:1", "b:2", "[::1]:3"}
	c, err := newCluster(2, good, tickTime)
	if err != nil {
		t.Fatal(err)
	}
	if c.id != 2 || c.size() != 3 || !slices.Equal(c.others(), []int32{1, 3}) || c.links[1].address != "[::1]:3" {
		t.Errorf("broker 2 of %q is broker %d of %d, and the others are %v", good, c.id, c.size(), c.others())
	}
	if c := alone(); c.id != 1 || c.size() != 1 || c.others() != nil {
		t.Errorf("a broker without others is broker %d of %d, and the others are %v", c.id, c.size(), c.others())
	}

	for _, bad := range []struct {
		id        int
		addresses []string
		want      string
	}{
		{0, good, "from 1 to 3"},
		{4, good, "from 1 to 3"},
		{1, []string{"a:1", "b"}, `broker 2: "b" is not an address`},
		{1, []string{"a:1", ":2"}, `broker 2: ":2" is not an address`},
		{1, []string{""}, `broker 1: "" is not an address`},
		{1, []string{"a:x", "b:2"}, `broker 1: the address "a:x" has no port number`},
		{1, []string{"a:1", "b:2", "a:1"}, "two brokers have the address a:1"},
	} {
		if _, err := newCluster(bad.id, bad.addresses, tickTime); err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Errorf("broker %d of %q: got error %v, want one with %q in it", bad.id, bad.addresses, err, bad.want)
		}
	}
}

// Brokers that were started with different lists do not belong together. If
// they talked to each other, there could be two leaders.
func TestWhoIsWelcome(t *testing.T) {
	lines := captureLog(t)
	c := newTestCluster(t, 3)
	c.start(1)
	for _, h := range []hello{
		{from: 2, to: 1, brokers: 5},
		{from: 2, to: 3, brokers: 3},
		{from: 4, to: 1, brokers: 3},
		{from: 1, to: 1, brokers: 3},
	} {
		for _, request := range [][]byte{h.bytes(), copyRequest(h)} {
			before := strings.Count(lines.String(), "all brokers need the same list")
			conn := connect(t, c.addresses[0])
			send(t, conn, request)
			expectClosed(t, conn)
			eventually(t, "the refusal is logged", func() bool {
				return strings.Count(lines.String(), "all brokers need the same list") > before
			})
		}
	}

	// This one is right. After the hello it can send as many messages as it
	// likes, until one is damaged. It is told that they arrive, but not for every
	// single one.
	conn := connect(t, c.addresses[0])
	send(t, conn, hello{from: 2, to: 1, brokers: 3}.bytes())
	vote := messageFrame(message{term: 7, body: voteRequest{}})
	for range 1003 {
		if _, err := conn.Write(vote); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the broker has voted in term 7", func() bool {
		e, err := readOnlyEntry(filepath.Join(c.dirs[0], voteFileName))
		return err == nil && e.term == 7
	})
	vote[len(vote)-1] ^= 1
	conn.Write(vote)
	if arrived, err := io.ReadAll(conn); err != nil || len(arrived) == 0 || len(arrived) > 200 || arrived[0] != 1 {
		t.Errorf("for 1003 messages came back %d bytes (%v ...), want a few, and then the end", len(arrived), arrived[:min(10, len(arrived))])
	}
}

// What arrives is confirmed for as long as something does. If that stopped, the
// link at the other end would think that nothing gets through any more.
func TestMessagesAreConfirmed(t *testing.T) {
	c := newTestCluster(t, 3)
	c.start(1)
	conn := connect(t, c.addresses[0])
	send(t, conn, hello{from: 2, to: 1, brokers: 3}.bytes())
	for i := range 5 {
		if _, err := conn.Write(messageFrame(message{term: 1, body: voteRequest{}})); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Read(make([]byte, 1)); err != nil {
			t.Fatalf("message %d was not confirmed: %v", i+1, err)
		}
		time.Sleep(2 * testTick) // within a tick, one byte is enough for everything
	}
}

// If a message takes a while, the broker does not wait for the end of it before it
// says something. Only if there is no end to it, it stops.
func TestALongMessageIsConfirmedInParts(t *testing.T) {
	c := newTestCluster(t, 3)
	c.start(1)
	conn := connect(t, c.addresses[0])
	send(t, conn, hello{from: 2, to: 1, brokers: 3}.bytes())
	frame := messageFrame(message{term: 1, body: appendRequest{entries: []entry{{number: 1, term: 1, change: make([]byte, 10000)}}}})
	next := func() byte {
		t.Helper()
		var what [1]byte
		if _, err := conn.Read(what[:]); err != nil {
			t.Fatalf("nothing is confirmed: %v", err)
		}
		return what[0]
	}
	for at := 0; at < len(frame); at += 2000 {
		if _, err := conn.Write(frame[at:min(at+2000, len(frame))]); err != nil {
			t.Fatal(err)
		}
		want := byte(partArrived)
		if at+2000 >= len(frame) {
			want = arrived
		}
		if got := next(); got != want {
			t.Errorf("after %d of %d bytes the broker says %d, want %d", at+2000, len(frame), got, want)
		}
		time.Sleep(2 * testTick)
	}
	if leader, _ := c.storage(1).journal.currentLeader(); leader != 2 {
		t.Errorf("the message has not arrived: broker %d leads", leader)
	}

	// This one goes on for ever.
	conn.SetReadDeadline(time.Now().Add(2 * longTicks * testTick))
	go func() {
		for at := range len(frame) - 1 {
			if _, err := conn.Write(frame[at : at+1]); err != nil {
				return
			}
			time.Sleep(testTick / 2)
		}
	}()
	confirmed := 0
	for {
		if _, err := conn.Read(make([]byte, 1)); err != nil {
			break
		}
		confirmed++
	}
	if confirmed < longTicks/5 || confirmed > longTicks {
		t.Errorf("%d parts were confirmed, want about one per tick for %d ticks", confirmed, longTicks)
	}
}

// The network between the brokers is thin, and the messages are as long as they can
// be. Each takes longer than a broker may have patience. Still, they all get
// through, and the leader stays the leader.
func TestAThinNetworkBetweenBrokers(t *testing.T) {
	captureLog(t)
	c := newTestCluster(t, 3)
	c.thin = 2 * maxCopiedBatch / (3 * electionTicks) // the last two go together, and that takes 30 ticks
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	term, _ := c.storage(leader).journal.leads()
	start := time.Now()
	var changes []*pendingChange
	orders, _ := c.storage(leader).topics.get("orders")
	for range 3 {
		changes = append(changes, c.storage(leader).topics.addBatch(orders, 0, makeBatch(strings.Repeat("x", maxCopiedBatch-200))))
	}
	for i, change := range changes {
		if _, err := change.wait(); err != nil {
			t.Fatalf("long message %d: %v", i+1, err)
		}
	}
	if took := time.Since(start); took < 4*electionTicks*testTick {
		t.Errorf("three long messages took %v, so the network was not thin", took)
	}
	if now, _ := c.storage(leader).journal.leads(); now != term {
		t.Errorf("the leader of term %d does not lead any more", term)
	}
	c.expectCopies(leader)
}

// ---- links ----

// asksOnly says whether a broker has nothing to say, and only asks whether somebody is there.
func asksOnly(frame []byte) bool {
	return bytes.Equal(frame, messageFrame(message{body: areYouThere{}})[4:])
}

// readSaid reads the next thing that a broker has to say.
func readSaid(conn net.Conn) (frame []byte, err error) {
	for frame, err = readFrame(conn); err == nil && asksOnly(frame); {
		frame, err = readFrame(conn)
	}
	return frame, err
}

// listenFor returns a listener that notes what is sent to it, connection by
// connection. If it is told to, it also confirms every message, like a broker.
func listenFor(t *testing.T, address string) (listener net.Listener, frames chan []byte, confirms *atomic.Bool) {
	t.Helper()
	confirms = new(atomic.Bool)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	frames = make(chan []byte, 1000)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { conn.Close() })
			go func() {
				for {
					frame, err := readFrame(conn)
					if err != nil {
						return
					}
					if confirms.Load() && !isHello(frame) {
						conn.Write([]byte{1})
					}
					if !asksOnly(frame) {
						frames <- frame
					}
				}
			}()
		}
	}()
	return listener, frames, confirms
}

func TestALink(t *testing.T) {
	lines := captureLog(t)
	address := freeAddress(t)
	l := newLink(hello{from: 1, to: 2, brokers: 3}, address, testTick)
	var tries atomic.Int64
	dial := l.dial
	l.dial = func(ctx context.Context, address string) (net.Conn, error) {
		tries.Add(1)
		return dial(ctx, address)
	}
	ctx, stop := context.WithCancel(context.Background())
	stopped := make(chan bool)
	go func() {
		l.run(ctx)
		close(stopped)
	}()
	defer stop()
	sign := message{term: 1, body: appendAnswer{has: 5}}
	signFrame := messageFrame(sign)[4:]

	// Nobody is there yet. What is sent gets lost, the link does not try again
	// every time, and one line is logged.
	for range 50 {
		l.send(sign)
		time.Sleep(testTick / 5)
	}
	if got := tries.Load(); got < 2 || got > 25 {
		t.Errorf("the link has tried to connect %d times for 50 messages", got)
	}
	if got := strings.Count(lines.String(), "\n"); got != 1 || !strings.Contains(lines.String(), "broker 2 cannot be reached") {
		t.Errorf("the link logged %q", lines)
	}

	// Now there is somebody. The first thing to arrive is the hello.
	expectHello := func(when string, frames chan []byte) {
		t.Helper()
		var first []byte
		eventually(t, when+" something arrives", func() bool {
			l.send(sign)
			select {
			case first = <-frames:
				return true
			case <-time.After(testTick):
				return false
			}
		})
		if h, err := readHello(&reader{buf: first}); err != nil || h != l.hello {
			t.Errorf("%s the first thing that arrives is %v (error %v), want the hello", when, first, err)
		}
		if second := <-frames; !bytes.Equal(second, signFrame) {
			t.Errorf("%s the next thing that arrives is %v, want %v", when, second, signFrame)
		}
	}
	listener, frames, confirms := listenFor(t, address)
	expectHello("after the first connection", frames)

	// The other broker gets some time to confirm something.
	for range quietTicks / 2 {
		l.send(sign)
		time.Sleep(testTick / 2)
	}
	for len(frames) > 0 {
		if frame := <-frames; isHello(frame) {
			t.Errorf("the link has given up its first connection right away")
		}
	}

	// It confirms nothing for a while. So the link makes a new connection, although the
	// old one looks fine. It does not wait for that until there is something to say.
	eventually(t, "the link says hello once more", func() bool {
		return len(frames) > 0 && isHello(<-frames)
	})
	if l.reaches() {
		t.Error("the link has never got an answer, and says that it reaches the other broker")
	}

	// As long as something is confirmed, it does not do that, whether there is
	// something to say or not.
	confirms.Store(true)
	eventually(t, "the link has got an answer", l.reaches)
	for len(frames) > 0 {
		<-frames
	}
	for i := range 4 * quietTicks {
		if i%(2*quietTicks) < quietTicks {
			l.send(sign)
		}
		time.Sleep(testTick)
	}
	for len(frames) > 0 {
		if frame := <-frames; isHello(frame) {
			t.Errorf("the link made a new connection, and everything was confirmed on the old one")
		}
	}
	if !l.reaches() {
		t.Error("the link gets answers all the time, and says that it does not reach the other broker")
	}
	confirms.Store(false)
	eventually(t, "the link notices that nothing comes back any more", func() bool { return !l.reaches() })
	slow := newLink(l.hello, address, time.Minute)
	for ago, want := range map[time.Duration]bool{electionTicks - 1: true, electionTicks + 1: false} {
		slow.answered.Store(time.Now().Add(-ago * time.Minute).UnixNano())
		if got := slow.reaches(); got != want {
			t.Errorf("the last answer came %d ticks ago, and the link says that it reaches the other broker: %v, want %v", ago, got, want)
		}
	}

	// It does not get stuck on somebody who does not read, or on nobody.
	listener.Close()
	for range 10 * outboxSize {
		l.send(sign)
	}
	stop()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Errorf("the link did not stop")
	}
	if err := l.conn; err != nil {
		t.Errorf("the link has stopped, and still has a connection")
	}
}

// It takes a long time to send a long message. But something of it gets through all
// the time, so the link does not give up. And the journal hears that the other
// broker is alive.
func TestALinkWithALongMessage(t *testing.T) {
	captureLog(t)
	ends := make(chan net.Conn, 10)
	l := newLink(hello{from: 1, to: 2, brokers: 3}, "somewhere", testTick)
	l.dial = func(context.Context, string) (net.Conn, error) {
		mine, theirs := net.Pipe() // nothing gets through here unless somebody reads
		ends <- theirs
		return mine, nil
	}
	told := make(chan message, 1000)
	l.receive = func(m message) { told <- m }
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go l.run(ctx)

	long := message{term: 1, body: appendRequest{entries: []entry{{number: 1, term: 1, change: make([]byte, 6*sendPiece)}}}}
	l.send(long)
	conn := <-ends
	if _, err := readFrame(conn); err != nil {
		t.Fatalf("reading the hello: %v", err)
	}
	frame := make([]byte, len(messageFrame(long)))
	parts := 0
	for at := 0; at < len(frame); at += sendPiece {
		time.Sleep(sendTicks * testTick / 2)
		if _, err := io.ReadFull(conn, frame[at:min(at+sendPiece, len(frame))]); err != nil {
			t.Fatalf("the link has given up after %d of %d bytes: %v", at, len(frame), err)
		}
		conn.Write([]byte{partArrived})
		parts++
	}
	if !bytes.Equal(frame, messageFrame(long)) {
		t.Errorf("another message has arrived than the one that was sent")
	}
	for range parts {
		select {
		case m := <-told:
			if _, isPart := m.body.(partOfMessage); !isPart || m.from != 2 || m.to != 1 {
				t.Errorf("the journal is told %+v", m)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("the journal does not hear that parts of the message have arrived")
		}
	}

	// A whole message is confirmed. The journal is going to hear from the other
	// broker itself, so that is nothing to tell.
	l.send(message{term: 1, body: appendAnswer{}})
	if _, err := readSaid(conn); err != nil {
		t.Fatalf("the link has made a new connection: %v", err)
	}
	conn.Write([]byte{arrived})
	for range 2 { // after that the link only asks now and then whether somebody is there
		if frame, err := readFrame(conn); err != nil || !asksOnly(frame) {
			t.Errorf("the link sends %v (error %v), and it has nothing to say", frame, err)
		}
	}
	if len(told) > 0 {
		t.Errorf("the journal is told %+v", <-told)
	}

	// When the broker is stopped, nobody waits for the end of a long message.
	l.send(long)
	if _, err := io.ReadFull(conn, frame[:sendPiece]); err != nil {
		t.Fatal(err)
	}
	stop()
	if rest, _ := io.Copy(io.Discard, conn); rest > 2*sendPiece {
		t.Errorf("the link was stopped, and has still sent %d bytes", rest)
	}
}

// The journal must not wait for the network. What a link cannot take is lost.
func TestALinkTakesMessagesWithoutWaiting(t *testing.T) {
	l := newLink(hello{from: 1, to: 2, brokers: 3}, "nowhere", testTick)
	done := make(chan bool)
	go func() {
		for range 2 * outboxSize {
			l.send(message{term: 1, body: appendAnswer{}}) // nobody takes them out
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Errorf("somebody who has something to send was made to wait")
	}
}

// The other broker is stopped and started again. The link notices that its
// connection has ended, so not even the first message after that gets lost.
func TestALinkToABrokerThatIsStartedAgain(t *testing.T) {
	captureLog(t)
	ends := make(chan net.Conn, 10)
	l := newLink(hello{from: 1, to: 2, brokers: 3}, "somewhere", testTick)
	l.dial = func(context.Context, string) (net.Conn, error) {
		mine, theirs := net.Pipe()
		ends <- theirs
		return mine, nil
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go l.run(ctx)
	for has := range int64(5) {
		m := message{term: 1, body: appendAnswer{has: has}}
		l.send(m)
		select {
		case conn := <-ends:
			for _, want := range [][]byte{l.hello.bytes(), messageFrame(m)[4:]} {
				if got, err := readSaid(conn); err != nil || !bytes.Equal(got, want) {
					t.Errorf("connection %d: got %v (error %v), want %v", has, got, err, want)
				}
			}
			conn.Close()
		case <-time.After(5 * time.Second):
			t.Fatalf("message %d got lost", has)
		}
		time.Sleep((retryTicks + 1) * testTick)
	}
}

// The network is stuck in the middle of a message. After a while the link gives
// up, and begins again with a new connection.
func TestALinkThatIsStuck(t *testing.T) {
	captureLog(t)
	ends := make(chan net.Conn, 10)
	l := newLink(hello{from: 1, to: 2, brokers: 3}, "nowhere", testTick)
	l.dial = func(context.Context, string) (net.Conn, error) {
		mine, theirs := net.Pipe() // nothing gets through here unless somebody reads
		ends <- theirs
		return mine, nil
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go l.run(ctx)
	l.send(message{term: 1, body: appendAnswer{}})
	first := <-ends
	if _, err := readFrame(first); err != nil {
		t.Fatalf("reading the hello: %v", err)
	}
	eventually(t, "the link gives up", func() bool {
		l.hears() // so it is not the silence that makes it give up
		l.send(message{term: 1, body: appendAnswer{}})
		select {
		case second := <-ends:
			second.Close()
			return true
		case <-time.After(testTick):
			return false
		}
	})
	if _, err := first.Read(make([]byte, 1)); err == nil {
		t.Errorf("the first connection is still open")
	}
}
