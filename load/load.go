package main

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"time"
)

// settings are what one can choose with flags.
type settings struct {
	brokers    []string
	rate       float64       // messages a second, from all clients together
	lasts      time.Duration // how long to go on like that
	size       int           // bytes in every message
	clients    int           // how many send
	partitions int           // of the topic
	workers    int           // how many consumers the share group has; if it is 0, there is no such group
	timeout    time.Duration // how long a client waits for an answer
	every      time.Duration // how often there is a line about how it goes
}

// load is one run.
type load struct {
	settings
	topic    string        // every run has a topic of its own
	messages atomic.Int64  // how many there are to send
	start    time.Time     // all other times in here are counted from this one
	giveUp   time.Duration // after that nobody goes on, even if there are messages left
	over     chan struct{} // closed when the consumers can stop
	rest     []byte        // what every message has after its first bytes

	mu       sync.Mutex // for everything below
	stored   column     // how long messages had to wait until they were stored
	received column     // and until a consumer had them
	requests waits      // how long it took to store them, but only from when they were sent
	late     waits      // by how much this program woke up too late when a message was due
	seen     []sighting // what is known about each message
	trouble  string     // the last thing that went wrong, until it is in a line

	// These are counted in the end: messages that could not be stored, that a broker has said
	// are stored and that no consumer got, and that came more than once.
	notStored, lost, again int
}

// column is a part of the table that is printed: the waits since the last line, and all.
type column struct{ now, all waits }

func (c *column) add(wait time.Duration) {
	c.now.add(wait)
	c.all.add(wait)
}

// sighting is what is known about a message.
type sighting struct {
	stored bool
	times  uint8 // how often a consumer was given it
}

const (
	headStart = 200 * time.Millisecond // so that the consumers are there before the first message
	afterLine = 50 * time.Millisecond  // a line comes a bit later, so that the last ones of its second are in it
)

var ( // shorter in tests
	gettingReady = 5 * time.Second  // how long the brokers may take before the run
	stragglers   = 30 * time.Second // how long the last messages may take
)

// run sends all messages, and writes to out how it goes. When somebody stops it, it ends early,
// but the messages that were due by then are sent, and counted.
func run(s settings, out io.Writer, stop chan os.Signal) (*load, error) {
	l := &load{
		settings: s,
		topic:    "load-" + time.Now().Format("20060102-150405.000"),
		giveUp:   s.lasts + stragglers,
		over:     make(chan struct{}),
		rest:     bytes.Repeat([]byte("x"), s.size-leastSize),
	}
	l.messages.Store(int64(math.Ceil(s.rate * s.lasts.Seconds())))
	l.seen = make([]sighting, l.messages.Load())
	senders, err := l.getReady()
	if err != nil {
		return nil, err
	}

	l.printBeginning(out)
	l.start = time.Now().Add(headStart)
	allSent, allGone := together(senders), together(l.consumers())
	line := l.every
	for ; !isClosed(allSent) || l.isMissingSome(); time.Sleep(shortBreak) {
		if l.clock() >= line+afterLine {
			l.printLine(out, line)
			line += l.every
		}
		if len(stop) > 0 {
			<-stop
			signal.Stop(stop) // the next time, this program is just stopped
			l.messages.Store(min(l.messages.Load(), int64(l.clock().Seconds()*l.rate)+1))
		}
	}
	close(l.over)
	<-allGone
	l.printLine(out, line)
	l.countTheRest()
	l.printResult(out)
	return l, nil
}

// countTheRest looks what has become of every message.
//
// Those that never arrived belong into the table, too. They have been waiting until now.
// Without them, the numbers would look best when things are worst.
func (l *load) countTheRest() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for number, about := range l.seen[:l.messages.Load()] {
		wait := l.clock() - l.due(int64(number))
		if !about.stored {
			l.notStored++
			l.stored.all.add(wait)
		}
		if about.times == 0 {
			l.received.all.add(wait)
		}
		if about.stored && about.times == 0 {
			l.lost++
		}
		if about.times > 1 {
			l.again++
		}
	}
}

// allIsWell says whether every message was stored, and came once. The workers of a share group
// may get one again, if a broker has let them down before they could say that it is done.
func (l *load) allIsWell() bool {
	return l.notStored == 0 && l.lost == 0 && (l.again == 0 || l.workers > 0)
}

// due is the plan. It says when each message has to be sent, and nothing that happens in the
// run changes that.
func (l *load) due(number int64) time.Duration {
	return time.Duration(float64(number) / l.rate * float64(time.Second))
}

// clock says how long the run has been going on.
func (l *load) clock() time.Duration { return time.Since(l.start) }

// getReady creates the topic, and connects the clients that send. So nothing of that is
// measured. It returns what each of them has to do in the run.
func (l *load) getReady() (all []func(), err error) {
	err = tryFor(gettingReady, func() (err error) {
		for _, broker := range l.brokers {
			if err = createTopic(broker, l.topic, l.partitions); err == nil {
				return nil
			}
		}
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("creating a topic: %w", err)
	}

	problems := make([]error, l.clients)
	var connect []func()
	for i := range l.clients {
		s := &sender{client: l.newClient(i % l.partitions), l: l, first: int64(i)}
		connect = append(connect, func() {
			problems[i] = tryFor(gettingReady, func() error {
				s.hangUp()
				return s.askForProducerID()
			})
		})
		all = append(all, s.run)
	}
	<-together(connect)
	for _, err := range problems {
		if err != nil {
			return nil, fmt.Errorf("connecting a client: %w", err)
		}
	}
	return all, nil
}

// consumers returns what each consumer has to do. There is one for every partition, or there
// are the workers of a share group.
func (l *load) consumers() (all []func()) {
	if l.workers == 0 {
		for partition := range l.partitions {
			c := l.newClient(partition)
			all = append(all, func() { l.read(c) })
		}
	}
	for i := range l.workers {
		w := &worker{client: l.newClient(0), group: l.topic, name: fmt.Sprintf("worker-%d", i+1), partitions: l.partitions}
		all = append(all, func() { l.work(w) })
	}
	return all
}

func (l *load) newClient(partition int) *client {
	first := rand.IntN(len(l.brokers))
	return &client{brokers: l.brokers, topic: l.topic, partition: int32(partition), timeout: l.timeout, next: first}
}

// isMissingSome says whether there are messages that are stored, and that no consumer has yet.
func (l *load) isMissingSome() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.received.all.number < l.stored.all.number && l.clock() < l.giveUp
}

// ---- what the clients report ----

// isStored is called when a client was told that a batch is stored. It had sent it at the time
// sent.
func (l *load) isStored(b *batch, sent time.Duration) {
	now := l.clock()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, m := range b.messages {
		l.stored.add(now - m.begin)
		l.requests.add(now - sent)
		l.seen[m.number].stored = true
	}
}

// arrived is called when a consumer has got messages.
func (l *load) arrived(messages []message) {
	now := l.clock()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, m := range messages {
		about := &l.seen[m.number]
		if about.times == 0 {
			l.received.add(now - m.begin)
		}
		if about.times < math.MaxUint8 {
			about.times++
		}
	}
}

// wokeUp is called when a client has slept until a message was due.
func (l *load) wokeUp(late time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.late.add(late)
}

// goesWrong is called when a broker has let a client down. The client hangs up, and after a
// short break it can look for the broker that leads now.
func (l *load) goesWrong(c *client, err error) {
	l.mu.Lock()
	l.trouble = err.Error()
	l.mu.Unlock()
	c.hangUp()
	time.Sleep(shortBreak)
}

// ---- helpers ----

// together lets all of them run at the same time. The channel that it returns is closed when
// the last one is done.
func together(all []func()) chan struct{} {
	var running sync.WaitGroup
	for _, f := range all {
		running.Add(1)
		go func() {
			defer running.Done()
			f()
		}()
	}
	done := make(chan struct{})
	go func() {
		running.Wait()
		close(done)
	}()
	return done
}

func isClosed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
