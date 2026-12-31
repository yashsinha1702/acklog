package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// cluster is the list of brokers that keep the same journal, and the way to
// each of the others.
//
// All of them are started with the same list of addresses. A broker's ID is
// its place in that list, counted from 1.
type cluster struct {
	id        int32
	addresses []brokerAddress // of all brokers, in the order of their IDs
	links     []*link         // to the others, in the same order
	tickTime  time.Duration   // how long a tick is; the same for all brokers

	stop    context.CancelFunc
	running sync.WaitGroup // counts the goroutines of the links
}

// brokerAddress is where a broker can be reached.
type brokerAddress struct {
	host string
	port int32
}

// parseAddress reads an address like "localhost:9092".
func parseAddress(text string) (brokerAddress, error) {
	host, portText, err := net.SplitHostPort(text)
	if err != nil || host == "" {
		return brokerAddress{}, fmt.Errorf("%q is not an address like localhost:9092", text)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return brokerAddress{}, fmt.Errorf("the address %q has no port number between 1 and 65535", text)
	}
	return brokerAddress{host: host, port: int32(port)}, nil
}

// alone returns the cluster of a broker that has no others.
func alone() *cluster {
	return &cluster{id: 1, tickTime: tickTime}
}

// newCluster returns the cluster with brokers at these addresses.
func newCluster(id int, addresses []string, tickTime time.Duration) (*cluster, error) {
	if id < 1 || id > len(addresses) {
		return nil, fmt.Errorf("there are %d brokers, so the ID is a number from 1 to %d, and it is %d", len(addresses), len(addresses), id)
	}
	c := &cluster{id: int32(id), tickTime: tickTime}
	for i, text := range addresses {
		address, err := parseAddress(text)
		if err != nil {
			return nil, fmt.Errorf("broker %d: %w", i+1, err)
		}
		if slices.Contains(c.addresses, address) {
			return nil, fmt.Errorf("two brokers have the address %s", text)
		}
		c.addresses = append(c.addresses, address)
		if i+1 != id {
			c.links = append(c.links, newLink(hello{from: c.id, to: int32(i + 1), brokers: int32(len(addresses))}, text, tickTime))
		}
	}
	return c, nil
}

// size returns how many brokers there are.
func (c *cluster) size() int32 {
	return int32(len(c.links)) + 1
}

// everyone returns the IDs of all brokers.
func (c *cluster) everyone() []int32 {
	var ids []int32
	for id := int32(1); id <= c.size(); id++ {
		ids = append(ids, id)
	}
	return ids
}

// others returns the IDs of the other brokers.
func (c *cluster) others() []int32 {
	var others []int32
	for _, l := range c.links {
		others = append(others, l.hello.to)
	}
	return others
}

// maxBatch returns how long a batch of messages can be.
func (c *cluster) maxBatch() int {
	if len(c.links) == 0 {
		return maxRequestSize
	}
	return maxCopiedBatch
}

// link returns the way to another broker, or nil if there is no such broker.
func (c *cluster) link(id int32) *link {
	for _, l := range c.links {
		if l.hello.to == id {
			return l
		}
	}
	return nil
}

// start begins to send what the links are given.
func (c *cluster) start() {
	var ctx context.Context
	ctx, c.stop = context.WithCancel(context.Background())
	for _, l := range c.links {
		c.running.Add(1)
		go func() {
			defer c.running.Done()
			l.run(ctx)
		}()
	}
}

func (c *cluster) close() {
	if c.stop != nil {
		c.stop()
	}
	c.running.Wait()
}

// send hands a message to the link that it is for, and returns at once.
func (c *cluster) send(m message) {
	c.link(m.to).send(m)
}

// welcome checks who it is that says hello.
func (c *cluster) welcome(h hello) error {
	if h.to != c.id || h.brokers != c.size() || c.link(h.from) == nil {
		return fmt.Errorf("this is broker %d of %d, and somebody says that it is broker %d of %d and wants to talk to broker %d: all brokers need the same list, in the same order",
			c.id, c.size(), h.from, h.brokers, h.to)
	}
	return nil
}

const (
	// tickTime is how long a tick of the clock is in raft.go. The leader gives
	// a sign of life at every tick, and after 10 to 19 ticks without one the
	// others look for a new leader.
	tickTime = 100 * time.Millisecond

	// maxCopiedBatch is how long a batch of messages can be if it has to be
	// copied to other brokers. A longer one could keep a slow network busy for
	// so long that the others think the leader is gone. Kafka has the same
	// limit, unless it is told otherwise.
	maxCopiedBatch = 1024*1024 + 12

	// outboxSize is how many messages can wait to be sent to one broker. In a
	// normal moment it is one or none.
	outboxSize = 16

	// sendPiece is how many bytes of a message are sent at once.
	sendPiece = 64 * 1024

	// These are in ticks. sendTicks is how long it may take to connect to
	// another broker, or to send it one piece of a message. retryTicks is how
	// long a broker waits before it tries to connect again. askTicks is how often
	// it asks another one whether it is still there. quietTicks is how long
	// nothing may come back on a connection before the broker gives it up (see
	// link, ask in leader.go, and getCopy in copy.go). And longTicks is how long a
	// message may take in all (see listenTo in server.go).
	sendTicks  = 10
	retryTicks = 3
	askTicks   = 3
	quietTicks = 20
	longTicks  = 50
)

// link is the way to one other broker: a connection on which this broker sends
// its messages. What the other one has to say comes on a connection of its own.
// All that comes back here is a single byte, once per tick at most: arrived, or
// partArrived.
//
// Messages can get lost here, and the rules are made for that (raft.go). If the
// other broker cannot be reached, what is for it is thrown away. There would be
// no point in keeping it: with the next tick there is something newer to say.
//
// Two followers have nothing to say to each other for days. When the leader
// dies, they need each other at once. So a link has to know what its connection
// is still good for. There are two ways to lose it:
//
//   - The other broker was stopped, or killed. Then the connection ends, and the
//     link waits for that (see connect).
//   - A network cable was pulled out. Then the connection just goes quiet, and
//     when the cable is back, it can take a minute until something gets through
//     again, or it never does. So a link gives up a connection on which nothing
//     has come back for a while, and makes a new one. That the other broker is
//     heard does not mean that this connection is good: what it says comes on
//     another one, which may be newer.
//
// Something can only come back if something is sent. So every few ticks a link asks
// the other broker whether it is still there, whatever else there is to say. Otherwise
// nobody would know when two followers cannot reach each other. All goes on as usual
// then, until the leader dies, and nobody can take its place. So this broker finds that
// out, and says it on the page with its numbers (metrics.go).
//
// A message can have two megabytes, and a thin network is busy with that for
// seconds. The brokers at both ends would hear nothing else from each other in that
// time, and think that the other one is gone. So a part of a message that has arrived
// counts as a sign of life for both of them, see partOfMessage in raft.go.
type link struct {
	hello    hello
	address  string
	tickTime time.Duration
	outbox   chan message
	heard    atomic.Int64 // when something has last come back, or when the connection was made, in nanoseconds since 1970
	answered atomic.Int64 // only the first of the two

	dial    func(ctx context.Context, address string) (net.Conn, error) // tests put their own in its place
	receive func(message)                                               // tells the journal something, see hears

	// The fields below belong to the goroutine in run.
	conn      net.Conn      // nil when there is no connection
	ended     chan struct{} // closed when the other broker has ended the connection
	since     time.Time     // when the connection was made, or when it was last tried
	reachable bool          // whether the last try was a success
	tried     bool          // whether there was one
}

func newLink(h hello, address string, tickTime time.Duration) *link {
	dialer := &net.Dialer{Timeout: sendTicks * tickTime}
	return &link{
		hello:    h,
		address:  address,
		tickTime: tickTime,
		outbox:   make(chan message, outboxSize),
		dial: func(ctx context.Context, address string) (net.Conn, error) {
			return dialer.DialContext(ctx, "tcp", address)
		},
		receive: func(message) {},
	}
}

// send puts a message into the outbox. If that is full, the message is lost.
func (l *link) send(m message) {
	select {
	case l.outbox <- m:
	default:
	}
}

// These can come back on a connection.
const (
	arrived     = 1 // your messages arrive
	partArrived = 2 // a part of a long message has arrived, and the rest is still on its way
)

// hears is called when something has come back on the connection.
func (l *link) hears(what ...byte) {
	now := time.Now().UnixNano()
	l.heard.Store(now)
	if len(what) > 0 {
		l.answered.Store(now)
	}
	if slices.Contains(what, partArrived) {
		l.receive(message{from: l.hello.to, to: l.hello.from, body: partOfMessage{}})
	}
}

// reaches says whether the other broker has answered this one within the last second.
func (l *link) reaches() bool {
	return time.Since(time.Unix(0, l.answered.Load())) < electionTicks*l.tickTime
}

// run sends the messages in the outbox, one after another.
func (l *link) run(ctx context.Context) {
	clock := time.NewTicker(askTicks * l.tickTime)
	defer clock.Stop()
	for {
		select {
		case m := <-l.outbox:
			l.deliver(ctx, m)
		case <-clock.C:
			l.deliver(ctx, message{from: l.hello.from, to: l.hello.to, body: areYouThere{}})
		case <-ctx.Done():
			l.hangUp()
			return
		}
	}
}

// deliver sends a message, if the other broker can be reached.
func (l *link) deliver(ctx context.Context, m message) {
	if l.conn != nil && l.isUseless() {
		l.hangUp()
	}
	if l.conn == nil && !l.connect(ctx) {
		return
	}
	for frame := messageFrame(m); len(frame) > 0; {
		piece := frame[:min(len(frame), sendPiece)]
		frame = frame[len(piece):]
		l.conn.SetWriteDeadline(time.Now().Add(sendTicks * l.tickTime))
		if _, err := l.conn.Write(piece); err != nil || ctx.Err() != nil {
			l.hangUp()
			return
		}
	}
}

// isUseless says whether nothing is going to get through on this connection.
func (l *link) isUseless() bool {
	select {
	case <-l.ended:
		return true
	default:
	}
	return time.Since(time.Unix(0, l.heard.Load())) > quietTicks*l.tickTime
}

// connect connects to the other broker and says hello. It returns whether there
// is a connection now.
func (l *link) connect(ctx context.Context) bool {
	if time.Since(l.since) < retryTicks*l.tickTime {
		return false
	}
	conn, err := l.dial(ctx, l.address)
	if err == nil {
		conn.SetWriteDeadline(time.Now().Add(sendTicks * l.tickTime))
		if err = writeFrame(conn, l.hello.bytes()); err == nil {
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				var received [64]byte
				for {
					n, err := conn.Read(received[:])
					if err != nil {
						return
					}
					l.hears(received[:n]...)
				}
			}()
			l.conn, l.ended = conn, ended
			l.hears() // it is a new one, so let us see
		} else {
			conn.Close()
		}
	}
	l.since = time.Now()

	// One line in the log is enough, until something changes.
	reachable := err == nil
	if reachable != l.reachable || !l.tried {
		if reachable {
			log.Printf("connected to broker %d at %s", l.hello.to, l.address)
		} else if ctx.Err() == nil {
			log.Printf("broker %d cannot be reached: %v", l.hello.to, err)
		}
	}
	l.reachable, l.tried = reachable, true
	return reachable
}

func (l *link) hangUp() {
	if l.conn != nil {
		l.conn.Close()
		l.conn = nil
	}
}
