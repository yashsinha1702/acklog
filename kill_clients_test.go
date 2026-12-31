package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// These are the clients in the game of kill_test.go. They work with the brokers all
// the time, and check what they are told.

// client is one of them.
type client struct {
	g        *killGame
	name     string
	patience time.Duration // how long it waits for an answer; if it is 0, that is different every time
	done     atomic.Int64  // how many things it has got done
	failed   []time.Time   // when each broker has let this client down for the last time
	asked    int           // the broker that it has asked last
}

func (g *killGame) newClient(name string) *client {
	return &client{g: g, name: name, failed: make([]time.Time, len(g.addresses))}
}

// startClients starts all of them. They go on until stop is closed.
func (g *killGame) startClients(stop chan struct{}) {
	start := func(name string, work func(c *client)) {
		c := g.newClient(name)
		g.clients = append(g.clients, c)
		g.working.Add(1)
		go func() {
			defer g.working.Done()
			work(c)
		}()
	}
	g.sent = make([][]sentMessage, 4)
	var producers sync.WaitGroup
	for i := range g.sent {
		producers.Add(1)
		start(fmt.Sprintf("producer %d", i), func(c *client) {
			defer producers.Done()
			c.send(i, stop)
		})
	}
	start("the one that reads", func(c *client) { c.read(stop) })
	start("the one that creates topics", func(c *client) { c.createTopics(stop) })
	start("the one that takes producer IDs", func(c *client) { c.takeProducerIDs(stop) })
	start("the one that notes how far its group has got", func(c *client) { c.commitPlaces(stop) })
	start("the one that asks how things are", func(c *client) { c.askAgainAndAgain(stop) })

	// The share group has to finish all messages. So it goes on until there are no new ones
	// any more, and until the last of them is done. The other one has nothing to do.
	noMore := make(chan struct{})
	go func() {
		producers.Wait()
		close(noMore)
	}()
	for i := range 4 {
		start(fmt.Sprintf("share consumer %d", i), func(c *client) { c.takeJobs(g.jobs, noMore) })
	}
	start("the one that looks for old jobs", func(c *client) { c.looksForOldJobs(stop) })
	for i := range 4 {
		start(fmt.Sprintf("member %d", i), func(c *client) { c.beAMember(stop) })
	}

	// And there are some that are just starting. They have no work to go on with, so they
	// are not in the list.
	for range 3 {
		g.working.Add(1)
		go func() {
			defer g.working.Done()
			g.startAgainAndAgain(stop)
		}()
	}
}

// ---- asking ----

// errNobodyThere is what ask returns if it could not even send the request.
var errNobodyThere = errors.New("the broker cannot be reached")

// ask sends one request to a broker, on a connection of its own, and returns what comes
// back.
func (c *client) ask(i int, request []byte) (*reader, error) {
	conn, err := c.connect(i)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return c.askOn(conn, i, request)
}

func (c *client) connect(i int) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", c.g.addresses[i], time.Second)
	if err != nil {
		c.failed[i] = time.Now()
		return nil, errNobodyThere
	}
	return conn, nil
}

// askOn does the same as ask, on a connection to broker i that is there already.
func (c *client) askOn(conn net.Conn, i int, request []byte) (*reader, error) {
	c.asked = i
	patience := c.patience
	if patience == 0 {
		patience = 50*time.Millisecond + rand.N(2*time.Second)
	}
	conn.SetDeadline(time.Now().Add(patience))
	err := writeFrame(conn, request)
	var response []byte
	if err == nil {
		response, err = readFrame(conn)
	}
	if err != nil {
		c.failed[i] = time.Now()
	}
	return &reader{buf: response}, err
}

// choose returns the broker that this client asks next. That is the one that it would
// like to ask. But if that one has let it down within the last second, it is the one that
// has not done so for the longest time.
func (c *client) choose(favourite int) int {
	if time.Since(c.failed[favourite]) > time.Second {
		return favourite
	}
	best := 0
	for i, at := range c.failed {
		if at.Before(c.failed[best]) {
			best = i
		}
	}
	return best
}

// askUntilDone asks until some broker has done what was asked. Every time, whom says
// which one the client would like to ask. What was asked must be fine to ask twice.
// answer reads the error code from a response. askUntilDone returns how many times the
// request was sent.
func (c *client) askUntilDone(whom func() int, request []byte, answer func(*reader) int16) (times int, err error) {
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		i := c.choose(whom())
		r, err := c.ask(i, request)
		if err != errNobodyThere {
			times++
		}
		if err == nil {
			switch code := answer(r); {
			case r.err != nil:
				return times, r.err
			case code == errorNone:
				return times, nil
			case code == errorNotLeader || code == errorNotController || code == errorNotCoordinator || code == errorCoordinatorLoadInProgress:
				c.g.report.count("a client was told that this broker does not lead", 1)
			case code == errorUnknownTopicOrPartition:
				return times, c.topicIsGone()
			case code != errorKafkaStorage:
				return times, fmt.Errorf("broker %d answered with error %d", i+1, code)
			}
		} else if err != errNobodyThere {
			c.g.report.count("a client got no answer", 1)
		}
		c.findLeader()
	}
	return times, errors.New("for 30 seconds there was no broker that could do it")
}

func (g *killGame) theLeader() int { return int(g.leader.Load()) } // as far as the clients know
func (g *killGame) anybody() int   { return rand.IntN(len(g.addresses)) }

// anybodyBut returns any broker other than this one.
func (g *killGame) anybodyBut(i int) int {
	return (i + 1 + rand.IntN(len(g.addresses)-1)) % len(g.addresses)
}

// findLeader asks who leads.
func (c *client) findLeader() {
	r, err := c.ask(c.choose(c.g.anybody()), metadataRequest(6, []string{}))
	if err != nil {
		return
	}
	r.int32() // correlation ID
	r.int32() // throttle time
	for range r.arrayLength() {
		r.int32()  // the ID of the broker
		r.string() // its host
		r.int32()  // its port
		r.string() // and its rack
	}
	r.string() // cluster ID
	if leader := r.int32(); r.err == nil && leader != nobody {
		c.g.leader.Store(leader - 1)
	}
}

// ---- messages ----

// createTopic creates a topic that the clients need, and returns its ID.
func (g *killGame) createTopic(name string, partitions int32) topicID {
	c := g.newClient("the one that gets everything ready")
	_, err := c.askUntilDone(g.anybody, createTopicsRequest(4, name, partitions, 1, false), func(r *reader) int16 {
		if code := decodeCreateTopics(g.t, r.buf)[0].errorCode; code != errorTopicAlreadyExists {
			return code
		}
		return errorNone
	})
	var id topicID
	if err == nil {
		id, err = c.askForTopicID(name)
	}
	if err != nil {
		g.t.Fatalf("creating the topic %q: %v", name, err)
	}
	return id
}

// sentMessage is a message that a client was told is stored.
type sentMessage struct {
	storedBatch
	times       int       // how many times it was sent
	began, told time.Time // from the first time until the client was told
}

// storedBatch is a batch, and the offset that it has got.
type storedBatch struct {
	batch  []byte
	offset int64
}

// send sends one message after another, each until it is stored. They are
// numbered, so that each is stored once, however often it is sent.
func (c *client) send(producer int, stop chan struct{}) {
	g, partition := c.g, int32(producer%killPartitions)
	for i := int32(0); !isClosed(stop); i++ {
		m := sentMessage{began: time.Now()}
		m.batch = numbered(makeBatch(fmt.Sprintf("message %d of client %d", i, producer)), int64(producer), 0, i)
		var err error
		m.times, err = c.askUntilDone(g.theLeader, produceRequest(7, -1, "orders", partition, m.batch), func(r *reader) int16 {
			r.int32() // correlation ID
			r.arrayLength()
			r.string()
			r.arrayLength()
			r.int32()
			code := r.int16()
			m.offset = r.int64()
			if code == errorOutOfOrderSequenceNumber {
				g.isOneShort(c.asked, producer, m.began)
			}
			return code
		})
		if err != nil {
			g.report.wentWrong("message %d of client %d could not be stored: %v", i, producer, err)
			return
		}
		m.told = time.Now()
		g.sent[producer] = append(g.sent[producer], m)
		g.mu.Lock()
		g.ends[partition] = max(g.ends[partition], m.offset+1)
		g.mu.Unlock()
		c.done.Add(1)
	}
}

// isOneShort is called when broker i says that a producer has left out a message. It has not.
// So either the last one that was stored is gone. Or it is there, and the broker has
// forgotten whose it is.
func (g *killGame) isOneShort(i, producer int, began time.Time) {
	last := len(g.sent[producer]) - 1
	promise, problem := "stored", "message %d of client %d is gone, and the client was told that it is stored"
	if last >= 0 && bytes.Contains(g.contentsOf(i, producer%killPartitions), g.sent[producer][last].batch[batchLengthCountsFrom:]) {
		promise, problem = "once", "message %d of client %d is stored, but the broker does not know that any more, and does not take the next one"
	}
	g.report.check(promise, began, time.Now(), fmt.Sprintf(problem, last, producer))
}

// read reads at any place, all the time. Mostly it asks the broker that leads, but not
// always: there may be one that only thinks that it leads.
func (c *client) read(stop chan struct{}) {
	g := c.g
	for !isClosed(stop) {
		time.Sleep(rand.N(10 * time.Millisecond))
		partition, i, began := int32(rand.IntN(killPartitions)), g.theLeader(), time.Now()
		if rand.IntN(3) == 0 {
			i = g.anybody()
		}
		i = c.choose(i)
		_, end, err := c.fetch(i, partition, 0)
		var batches []storedBatch
		if err == nil {
			batches, _, err = c.fetch(i, partition, max(0, end-1-rand.Int64N(20)))
		}
		if err != nil {
			c.findLeader()
			continue
		}
		if len(batches) > 0 {
			g.report.check("same for all", began, time.Now(), g.compareWithOthers(i, partition, batches))
			c.done.Add(1)
		}
	}
}

// fetch reads messages from one broker. It returns the batches from an offset
// on, and where the partition ends.
func (c *client) fetch(i int, partition int32, offset int64) (batches []storedBatch, end int64, err error) {
	r, err := c.ask(i, fetchRequest(6, "orders", partition, offset, 0, 0))
	if err != nil {
		return nil, 0, err
	}
	r.int32() // correlation ID
	r.int32() // throttle time
	r.arrayLength()
	r.string()
	r.arrayLength()
	r.int32()
	code := r.int16()
	end = r.int64()
	r.int64() // last stable offset
	r.int64() // log start offset
	r.arrayLength()
	contents := r.bytes()
	if r.err != nil || code != errorNone {
		return nil, 0, fmt.Errorf("error %d (%v)", code, r.err)
	}
	batches, err = splitBatches(contents)
	return batches, end, err
}

func splitBatches(contents []byte) (batches []storedBatch, err error) {
	for len(contents) > 0 {
		size := batchLengthCountsFrom + int(int32(binary.BigEndian.Uint32(contents[8:])))
		info, err := checkBatch(contents[:size])
		if err != nil {
			return nil, err
		}
		batches = append(batches, storedBatch{contents[:size], info.baseOffset})
		contents = contents[size:]
	}
	return batches, nil
}

// compareWithOthers remembers what somebody has read, and returns what is different
// from what others have read in these places.
func (g *killGame) compareWithOthers(i int, partition int32, batches []storedBatch) (problem string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, b := range batches {
		at := place{int64(partition), b.offset}
		if before, known := g.seen[at]; known && !bytes.Equal(before, b.batch) {
			problem = fmt.Sprintf("broker %d has something else at offset %d of partition %d than was read there before", i+1, b.offset, partition)
		}
		g.seen[at] = b.batch
	}
	return problem
}

// ---- topics and producer IDs ----

// createTopics creates topics, until there are a hundred of them. After that it looks
// whether they are still there. It asks any broker, and that one passes it on.
func (c *client) createTopics(stop chan struct{}) {
	ids := make(map[string]topicID) // of the topics that this client was told are created
	for !isClosed(stop) {
		name, began := fmt.Sprintf("topic-%d", rand.IntN(100)), time.Now()
		var code int16
		_, err := c.askUntilDone(c.g.anybody, createTopicsRequest(4, name, 1, 1, false), func(r *reader) int16 {
			code = decodeCreateTopics(c.g.t, r.buf)[0].errorCode
			if code == errorTopicAlreadyExists {
				return errorNone // maybe it was created just now: a request can be passed on twice
			}
			return code
		})
		var id topicID
		if err == nil {
			id, err = c.askForTopicID(name)
		}
		if err != nil {
			c.g.report.wentWrong("%s could not be created: %v", name, err)
			return
		}

		problem := ""
		switch before, known := ids[name]; {
		case known && code != errorTopicAlreadyExists:
			problem = fmt.Sprintf("%s was there, and it could be created again", name)
		case known && id != before:
			problem = fmt.Sprintf("%s has the ID %v, and it had %v before", name, id, before)
		}
		ids[name] = id
		c.g.report.check("topics", began, time.Now(), problem)
		c.done.Add(1)
		time.Sleep(rand.N(50 * time.Millisecond))
	}
}

// askForTopicID asks what ID a topic has. If a broker does not know the topic, this
// goes on for 5 seconds: maybe that one has led, and does not know yet that it is over.
func (c *client) askForTopicID(name string) (id topicID, err error) {
	for deadline := time.Now().Add(5 * time.Second); ; {
		var code int16
		_, err := c.askUntilDone(c.g.anybody, metadataRequest(12, []string{name}), func(r *reader) int16 {
			answer, ids := decodeMetadataWithIDs(c.g.t, 12, r.buf)
			code, id = answer.topics[0].errorCode, ids[0]
			return errorNone
		})
		if err != nil || code == errorNone {
			return id, err
		}
		if time.Now().After(deadline) {
			return id, fmt.Errorf("the topic is not there any more (error %d)", code)
		}
	}
}

// takeProducerIDs takes one producer ID after another, like many producers that are
// just starting. It asks any broker, and that one passes it on.
func (c *client) takeProducerIDs(stop chan struct{}) {
	taken := make(map[int64]bool)
	for !isClosed(stop) {
		began := time.Now()
		var id int64
		_, err := c.askUntilDone(c.g.anybody, initProducerIDRequest(1, false, ""), func(r *reader) int16 {
			answer := decodeInitProducerID(c.g.t, r.buf)
			id = answer.producerID
			return answer.errorCode
		})
		if err != nil {
			c.g.report.wentWrong("nobody could give out a producer ID: %v", err)
			return
		}
		problem := ""
		if taken[id] {
			problem = fmt.Sprintf("the ID %d was given out twice", id)
		}
		taken[id] = true
		c.g.report.check("producer IDs", began, time.Now(), problem)
		c.done.Add(1)
		time.Sleep(rand.N(20 * time.Millisecond))
	}
}

// ---- how things are ----

const killGroup = "readers"

// commitPlaces is the consumer of a group. It gets one message further every time, and
// notes that.
func (c *client) commitPlaces(stop chan struct{}) {
	for place := int64(1); !isClosed(stop); place++ {
		_, err := c.askUntilDone(c.g.theLeader, offsetCommitRequest(4, killGroup, -1, "", "orders", 0, place, ""), func(r *reader) int16 {
			return decodeOffsetCommit(c.g.t, r.buf)
		})
		if err != nil {
			c.g.report.wentWrong("nobody could note that the group has got to %d: %v", place, err)
			return
		}
		c.g.committed.Store(place)
		c.done.Add(1)
		time.Sleep(rand.N(10 * time.Millisecond))
	}
}

// askAgainAndAgain asks how things are, all the time.
func (c *client) askAgainAndAgain(stop chan struct{}) {
	for !isClosed(stop) {
		time.Sleep(rand.N(10 * time.Millisecond))
		if err := c.askHowThingsAre(c.choose(c.g.theLeader())); err != nil {
			c.findLeader()
			continue
		}
		c.done.Add(1)
	}
}

// startAgainAndAgain is one consumer after another that is just starting, and takes over
// from somebody else. It knows nothing about the brokers yet, so it asks any of them. That
// may be one that only thinks that it leads.
func (g *killGame) startAgainAndAgain(stop chan struct{}) {
	for !isClosed(stop) {
		time.Sleep(rand.N(10 * time.Millisecond))
		c := g.newClient("a consumer that is just starting")
		c.patience = 50*time.Millisecond + rand.N(300*time.Millisecond)
		c.askHowThingsAre(g.anybody())
	}
}

// askHowThingsAre asks a broker how far the group has got, or where a partition ends. If
// the broker does not know, that is an error. If it says something that is not true any
// more, a promise is broken.
func (c *client) askHowThingsAre(i int) error {
	g, began := c.g, time.Now()
	var what string
	var atLeast, got int64
	var err error
	if partition := int32(rand.IntN(killPartitions + 1)); partition < killPartitions {
		g.mu.Lock()
		what, atLeast = fmt.Sprintf("partition %d ends", partition), g.ends[partition]
		g.mu.Unlock()
		got, err = c.askForEnd(i, partition)
	} else {
		what, atLeast = "the group has got", g.committed.Load()
		got, err = c.askForPlace(i, killGroup, "orders", 0)
	}
	if err != nil {
		return err
	}
	problem := ""
	if got < atLeast {
		problem = fmt.Sprintf("%s at %d or later, and broker %d says %d", what, atLeast, i+1, got)
	}
	g.report.check("up to date", began, time.Now(), problem)
	return nil
}

var errDoesNotLead = errors.New("this broker says that it does not lead")

// askForPlace asks a broker how far a group has got in a partition.
func (c *client) askForPlace(i int, group, topic string, partition int32) (int64, error) {
	r, err := c.ask(i, offsetFetchRequest(4, group, topic, partition))
	if err != nil {
		return 0, err
	}
	r.int32() // correlation ID
	r.int32() // throttle time
	if r.arrayLength() == 0 {
		return 0, errDoesNotLead
	}
	r.string()
	r.arrayLength()
	r.int32()
	return max(0, r.int64()), r.err // it is -1 if nobody has noted anything yet
}

// askForEnd asks a broker where a partition ends.
func (c *client) askForEnd(i int, partition int32) (int64, error) {
	r, err := c.ask(i, listOffsetsRequest(3, "orders", partition, latestOffset))
	if err != nil {
		return 0, err
	}
	r.int32() // correlation ID
	r.int32() // throttle time
	r.arrayLength()
	r.string()
	r.arrayLength()
	r.int32()
	if code := r.int16(); code != errorNone {
		return 0, errDoesNotLead
	}
	r.int64() // the time of the message
	return r.int64(), r.err
}

// topicIsGone is called when a broker says that it does not know a topic. All the topics that
// clients ask for have been there before.
func (c *client) topicIsGone() error {
	problem := fmt.Sprintf("broker %d does not know a topic any more", c.asked+1)
	c.g.report.check("topics", time.Now(), time.Now(), problem)
	return errors.New(problem)
}

// ---- moments without surprises ----

// rest gives everybody a moment in which nothing is wrong. Then every client has to go
// on soon, all brokers have to have everything soon, and all pages have to say that all is
// well.
func (g *killGame) rest() {
	g.weatherIsBad.Lock() // so it stays fine until the rest is over
	defer g.weatherIsBad.Unlock()
	began := time.Now()
	for i := range g.brokers {
		g.staysUp(i)
	}
	g.everyClientGoesOn("goes on", nothing)
	g.sameCopies(began)
	g.pagesAreRight("all is well", nothing, began, 10*time.Second)
}

// sameCopies checks that all brokers have everything soon after nothing was wrong any
// more. The clients may not have stopped. So a broker has to have what the leader has
// now, and maybe it has more.
func (g *killGame) sameCopies(began time.Time) {
	soon := func(isFine func() bool, problem string) {
		for !isFine() {
			if time.Since(began) > 10*time.Second {
				g.report.checkAlone("same copies", nothing, "nothing was wrong for 10 seconds, and "+problem)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		g.report.checkAlone("same copies", nothing, "")
	}
	for partition := range killPartitions {
		leader := g.contentsOf(g.theLeader(), partition)
		for i := range g.brokers {
			soon(func() bool { return bytes.HasPrefix(g.contentsOf(i, partition), leader) },
				fmt.Sprintf("broker %d did not have the same as broker %d in partition %d", i+1, g.theLeader()+1, partition))
		}
	}
	soon(func() bool { return !g.hasNewcomer() }, "a broker that had lost its disk did not vote again")
}

// withoutOne puts one broker out of order, or the way between two of them, right after a
// rest. Nothing else is wrong. Every client has to go on soon with the other two, while that
// one is still out. And the pages have to say what is wrong, and nothing else.
func (g *killGame) withoutOne() {
	g.weatherIsBad.Lock()
	defer g.weatherIsBad.Unlock()
	victim := g.anybody()
	if rand.IntN(3) > 0 {
		victim = g.theLeader()
	}
	var what string
	var all []weather
	dice := rand.IntN(6)
	switch dice {
	case 0:
		what = g.who(victim) + " is killed"
	case 1:
		what = g.who(victim) + " is frozen"
	default:
		for !slices.Contains(outOfOrder, what) {
			what, all, victim = g.anyWeather()
		}
	}
	defer g.trouble(what)()
	began := time.Now()
	switch dice {
	case 0:
		g.kill(victim)
		defer g.start(victim)
	case 1:
		g.freeze(victim)
		defer g.thaw(victim)
	default:
		g.setWeather(what, all)
		defer g.setWeather(nothing, g.fineWeather())
		defer g.askPatiently(victim, what)()
	}
	g.everyClientGoesOn("without one", what)
	g.pagesAreRight("it shows", what, began, 5*time.Second)
}

// askPatiently asks a broker that is out of order for all kinds of things, and waits. Most
// real clients are that patient: they stay with a broker for half a minute or longer,
// unless it hangs up. The function that it returns waits until all of this is over.
func (g *killGame) askPatiently(victim int, while string) (wait func()) {
	var asking sync.WaitGroup
	for what, request := range map[string][]byte{
		"who leads":                       metadataRequest(6, []string{}),
		"for a producer ID":               initProducerIDRequest(1, false, ""),
		"where a partition ends":          listOffsetsRequest(3, "orders", 0, latestOffset),
		"how far a group has got":         offsetFetchRequest(4, "patient", "orders", 0),
		"to note how far a group has got": offsetCommitRequest(4, "patient", -1, "", "orders", 0, 1, ""),
		"for messages of a share group":   shareFetchFor("patient", "patient", 0, g.jobs.about(nil)...).bytes(),
	} {
		asking.Add(1)
		go func() {
			defer asking.Done()
			c := g.newClient("a patient client")
			c.patience = 5 * time.Second
			for range 2 {
				began, problem := time.Now(), ""
				if _, err := c.ask(victim, request); errors.Is(err, os.ErrDeadlineExceeded) {
					problem = fmt.Sprintf("%s, and somebody who asked it %s has waited for 5 seconds", while, what)
				}
				g.report.waited("hangs up", time.Since(began))
				g.report.checkAlone("hangs up", while, problem)
				time.Sleep(rand.N(500 * time.Millisecond)) // so that it has noticed what is wrong
			}
		}()
	}
	return asking.Wait
}

// everyClientGoesOn checks that every client gets something done within 5 seconds. while
// is what is wrong at the moment.
func (g *killGame) everyClientGoesOn(promise, while string) {
	g.isCalm.Store(true)
	defer g.isCalm.Store(false)
	began := time.Now()
	// A client may be waiting for something that was nearly done before. So it only
	// counts when it has got two things done.
	before := make([]int64, len(g.clients))
	for i, c := range g.clients {
		before[i] = c.done.Load()
	}
	for i, c := range g.clients {
		problem := ""
		for c.done.Load() < before[i]+2 && !g.t.Failed() {
			if time.Since(began) > 5*time.Second {
				problem = fmt.Sprintf("%s could not go on for 5 seconds. What was wrong: %s", c.name, while)
				break
			}
			time.Sleep(time.Millisecond)
		}
		g.report.waited(promise, time.Since(began))
		g.report.checkAlone(promise, while, problem)
	}
}

// contentsOf returns everything that a broker has of a partition.
func (g *killGame) contentsOf(i, partition int) []byte {
	paths, _ := filepath.Glob(filepath.Join(g.dataDir(i), "orders*", partitionFile(partition)))
	if len(paths) != 1 {
		return nil
	}
	contents, _ := os.ReadFile(paths[0])
	return contents
}

// ---- the end of the game ----

// compare checks that all brokers have the same in the end, and that it is
// what the clients were told.
func (g *killGame) compare() {
	client := g.newClient("the one that reads everything in the end")
	g.sameCopies(time.Now())
	var ends [killPartitions]int64
	for partition := range int32(killPartitions) {
		// Every client has waited until its last message was stored. So this is
		// how many there have to be.
		want := 0
		for producer, sent := range g.sent {
			if int32(producer%killPartitions) == partition {
				want += len(sent)
			}
		}
		var all []storedBatch
		var contents []byte
		for deadline := time.Now().Add(20 * time.Second); len(all) < want; time.Sleep(10 * time.Millisecond) {
			batches, _, err := client.fetch(g.theLeader(), partition, int64(len(all))) // every batch has one message
			if err != nil {
				client.findLeader()
			}
			for _, b := range batches {
				all = append(all, b)
				contents = append(contents, b.batch...)
			}
			if time.Now().After(deadline) {
				g.report.check("stored", deadline, deadline, fmt.Sprintf("there are %d messages in partition %d, and the clients were told that %d are stored (%v)", len(all), partition, want, err))
				return
			}
		}
		now := time.Now()
		ends[partition] = int64(len(all))

		// All files are the same by now. And they have what the client has just read.
		if !bytes.Equal(g.contentsOf(g.theLeader(), int(partition)), contents) {
			g.report.wentWrong("the file of partition %d is different from what a client has read", partition)
		}

		// Whatever anybody has read before has to be there in the end.
		problem := g.compareWithOthers(g.theLeader(), partition, all)
		for at := range g.seen {
			if at.number == int64(partition) && at.term >= int64(len(all)) {
				problem = fmt.Sprintf("a message was read at offset %d of partition %d, and it is gone", at.term, partition)
			}
		}
		g.report.check("same for all", now, now, problem)

		// The messages of each producer are all there, once and in order.
		type message struct {
			producer int64
			number   int32
		}
		places := make(map[message][]storedBatch)
		for _, b := range all {
			info := infoOf(b.batch)
			m := message{info.producerID, info.firstSequence}
			places[m] = append(places[m], b)
		}
		for producer, sent := range g.sent {
			if int32(producer%killPartitions) != partition {
				continue
			}
			last := int64(-1)
			for number, m := range sent {
				name := message{int64(producer), int32(number)}
				g.checkMessage(partition, m, places[name], last)
				delete(places, name)
				last = m.offset
			}
		}
		for m := range places {
			g.report.wentWrong("message %d of client %d is in partition %d, and the client was not told that it is stored", m.number, m.producer, partition)
		}
	}
	g.checkJobs(ends)
	g.checkTeam()
	g.numbersInTheEnd(ends)
	for i := range g.brokers {
		contents, _ := os.ReadFile(g.logFile(i))
		lines := string(contents)
		g.changes = max(g.changes, strings.Count(lines, " leads (term"))
		if _, race, found := strings.Cut(lines, "DATA RACE"); found { // go test -race looks for that
			g.report.wentWrong("broker %d has a data race: %s", i+1, race[:min(3000, len(race))])
		}
		g.report.count("a broker noticed that its disk hangs", strings.Count(lines, "the disk has not answered"))
		begun, finished := strings.Count(lines, copyHasBegun), strings.Count(lines, copyIsComplete)
		g.report.count("a broker got a copy of everything", finished)
		g.report.count("a broker did not get its copy to the end, and had to try again", begun-finished)
	}
	g.report.count("another broker began to lead", g.changes)
}

// checkMessage checks what became of a message that a producer was told is stored. The
// one before it is at the offset last. found is where the message is in the end.
func (g *killGame) checkMessage(partition int32, m sentMessage, found []storedBatch, last int64) {
	isThere := slices.ContainsFunc(found, func(b storedBatch) bool {
		return b.offset == m.offset && bytes.Equal(b.batch[batchLengthCountsFrom:], m.batch[batchLengthCountsFrom:])
	})
	what := fmt.Sprintf("the message that was stored at offset %d of partition %d", m.offset, partition)
	g.report.check("stored", m.began, m.told, unless(isThere && m.offset > last, what+" is not there, or it is in front of an older one"))
	if m.times > 1 {
		g.report.count("a message was sent more than once", 1)
		g.report.check("once", m.began, m.told, unless(len(found) <= 1, fmt.Sprintf("%s is there %d times", what, len(found))))
	}
}

// unless returns a problem, or nothing if all is well.
func unless(isFine bool, problem string) string {
	if isFine {
		return ""
	}
	return problem
}
