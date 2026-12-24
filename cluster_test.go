package main

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// ---- helpers ----

// testTick is how long a tick is in these tests. It is much shorter than usual,
// so that nobody has to wait long for an election.
const testTick = 10 * time.Millisecond

// freeAddress returns an address that nobody listens on. It is not one of the
// ports that the system hands out by itself, because while a broker is down,
// another program could be given its port.
func freeAddress(t testing.TB) string {
	t.Helper()
	for range 100 {
		address := fmt.Sprintf("127.0.0.1:%d", 20000+rand.IntN(10000))
		if listener, err := net.Listen("tcp", address); err == nil {
			listener.Close()
			return address
		}
	}
	t.Fatal("there is no free port")
	return ""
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

// ---- when brokers come and go ----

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
		{1, []string{"a:1", "b"}, `broker 2 has the address "b"`},
		{1, []string{"a:1", ":2"}, `broker 2 has the address ":2"`},
		{1, []string{""}, `broker 1 has the address ""`},
		{1, []string{"a:1", "b:2", "a:1"}, "two brokers have the address a:1"},
	} {
		if _, err := newCluster(bad.id, bad.addresses, tickTime); err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Errorf("broker %d of %q: got error %v, want one with %q in it", bad.id, bad.addresses, err, bad.want)
		}
	}
}

// ---- links ----

// listenFor returns a listener that notes what is sent to it, connection by
// connection.
func listenFor(t *testing.T, address string) (listener net.Listener, frames chan []byte) {
	t.Helper()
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
					frames <- frame
				}
			}()
		}
	}()
	return listener, frames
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
		if h, err := readHello(first); err != nil || h != l.hello {
			t.Errorf("%s the first thing that arrives is %v (error %v), want the hello", when, first, err)
		}
		if second := <-frames; !bytes.Equal(second, signFrame) {
			t.Errorf("%s the next thing that arrives is %v, want %v", when, second, signFrame)
		}
	}
	listener, frames := listenFor(t, address)
	expectHello("after the first connection", frames)

	// The other broker gets some time to say something, too.
	for range quietTicks / 2 {
		l.send(sign)
		time.Sleep(testTick / 2)
	}
	for len(frames) > 0 {
		if frame := <-frames; isHello(frame) {
			t.Errorf("the link has given up its first connection right away")
		}
	}

	// It says nothing for a while. So the link tries a new connection, although
	// the old one looks fine.
	time.Sleep((quietTicks + 1) * testTick)
	for len(frames) > 0 {
		<-frames
	}
	expectHello("after a silence", frames)

	// As long as it hears from the other one, it does not do that.
	for range 2 * quietTicks {
		l.hears()
		l.send(sign)
		time.Sleep(testTick)
	}
	for len(frames) > 0 {
		if frame := <-frames; isHello(frame) {
			t.Errorf("the link made a new connection, and it hears from the other broker all the time")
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
				if got, err := readFrame(conn); err != nil || !bytes.Equal(got, want) {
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
		l.hears() // in the other direction all is well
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
