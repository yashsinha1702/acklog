package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// ---- helpers ----

// ask hands a request to a broker.
func (c *testCluster) ask(id int32, request []byte) []byte {
	c.t.Helper()
	response, err := c.server(id).handleRequest(request)
	if err != nil {
		c.t.Fatalf("asking broker %d: %v", id, err)
	}
	return response
}

// waitUntilUp waits until the leader has heard from these brokers, and from no
// others lately.
func (c *testCluster) waitUntilUp(leader int32, want ...int32) {
	c.t.Helper()
	eventually(c.t, fmt.Sprintf("broker %d says that brokers %v are up", leader, want), func() bool {
		up, _ := c.storage(leader).journal.brokers()
		return slices.Equal(up, want)
	})
}

// list returns how a Metadata response lists these brokers.
func (c *testCluster) list(ids ...int32) (brokers []string) {
	for _, id := range ids {
		brokers = append(brokers, fmt.Sprint(id, " ", c.addresses[id-1]))
	}
	return brokers
}

func findCoordinatorRequest(group string) []byte {
	w := newRequest(apiKeyFindCoordinator, 2, 7)
	w.string(group)
	w.int8(coordinatorForGroup)
	return w.buf
}

// decodeFindCoordinator returns the error code, and the broker as "1 localhost:9092".
func decodeFindCoordinator(t *testing.T, response []byte) (errorCode int16, coordinator string) {
	t.Helper()
	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time
	errorCode = r.int16()
	r.string() // error message
	id, host, port := r.int32(), r.string(), r.int32()
	if r.err != nil || len(r.buf) != 0 {
		t.Fatalf("the response does not have the expected shape (error %v, %d bytes left)", r.err, len(r.buf))
	}
	return errorCode, fmt.Sprintf("%d %s:%d", id, host, port)
}

// ---- who leads ----

// Whichever broker a client asks, it hears the same: which brokers there are,
// and that one of them leads for everything.
func TestEveryBrokerKnowsWhoLeads(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	mustCreate(t, c.storage(leader).topics, "orders", 2)
	c.waitForCopies(leader)
	c.waitUntilUp(leader, 1, 2, 3)

	everyone := []int32{1, 2, 3}
	for _, version := range []int16{4, 6, 9, 13} {
		for id := range c.all() {
			got := decodeMetadata(t, version, c.ask(id, metadataRequest(version, []string{"orders", "nonsense"})))
			if !slices.Equal(got.brokers, c.list(1, 2, 3)) || got.controller != leader {
				t.Errorf("version %d, broker %d: the brokers are %q and %d creates topics, want %q and %d", version, id, got.brokers, got.controller, c.list(1, 2, 3), leader)
			}
			want := []decodedTopic{{errorNone, "orders", 2}, {errorUnknownTopicOrPartition, "nonsense", 0}}
			if !slices.Equal(got.topics, want) {
				t.Errorf("version %d, broker %d: got the topics %v, want %v", version, id, got.topics, want)
			}
			for _, who := range got.whoLeads {
				if who.leader != leader || !slices.Equal(who.replicas, everyone) || !slices.Equal(who.inSync, everyone) || who.offline != nil {
					t.Errorf("version %d, broker %d: got %+v, want that broker %d leads, and that all three have an up-to-date copy", version, id, who, leader)
				}
			}
		}
	}
	for id := range c.all() {
		code, coordinator := decodeFindCoordinator(t, c.ask(id, findCoordinatorRequest("billing")))
		if code != errorNone || coordinator != c.list(leader)[0] {
			t.Errorf("broker %d: the group's coordinator is %q (error %d), want %q", id, coordinator, code, c.list(leader)[0])
		}
	}
}

// A broker that is down stays in the list, and it still has a copy. But clients
// are told that they cannot count on that one.
func TestABrokerThatIsDown(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	c.waitForCopies(leader)
	down := leader%3 + 1
	rest := slices.DeleteFunc([]int32{1, 2, 3}, func(id int32) bool { return id == down })

	expect := func(up, offline []int32) {
		t.Helper()
		c.waitUntilUp(leader, up...)
		got := decodeMetadata(t, 6, c.ask(leader, metadataRequest(6, nil)))
		who := got.whoLeads[0]
		if !slices.Equal(got.brokers, c.list(1, 2, 3)) || !slices.Equal(who.replicas, []int32{1, 2, 3}) || !slices.Equal(who.inSync, up) || !slices.Equal(who.offline, offline) {
			t.Errorf("got the brokers %q and %+v; want all three brokers, that %v have an up-to-date copy, and that %v are offline", got.brokers, who, up, offline)
		}
	}
	c.stop(down)
	expect(rest, []int32{down})
	c.start(down)
	expect([]int32{1, 2, 3}, nil)

	// The leader is gone. The next one does not wait until it is sure of that: it
	// only counts on brokers that it has heard from.
	c.stop(leader)
	old := leader
	leader = c.waitForLeader()
	if up, inSync := c.storage(leader).journal.brokers(); slices.Contains(up, old) || slices.Contains(inSync, old) || len(up) != 2 {
		t.Errorf("broker %d has just begun to lead, and says that brokers %v are up and %v keep up, and %d is the old leader", leader, up, inSync, old)
	}
}

// ---- requests that any broker takes ----

// A client can create topics and ask for a producer ID wherever it wants. The
// broker passes that on.
func TestAnyBrokerCanBeAsked(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	ids := make(map[int64]bool)
	for id := range c.all() {
		name := fmt.Sprint("topic-", id)
		if got := createOne(t, c.server(id), createTopicsRequest(4, name, 2, 3, false)); got.errorCode != errorNone {
			t.Errorf("creating a topic at broker %d: error %d (%s)", id, got.errorCode, got.message)
		}
		if got := createOne(t, c.server(id), createTopicsRequest(4, name, 2, 3, false)); got.errorCode != errorTopicAlreadyExists {
			t.Errorf("creating it again: error %d, want %d", got.errorCode, errorTopicAlreadyExists)
		}
		if _, found := c.storage(leader).topics.get(name); !found {
			t.Errorf("a topic was created at broker %d, and the leader does not know it", id)
		}
		got := askForProducerID(t, c.server(id), initProducerIDRequest(1, false, ""))
		if got.errorCode != errorNone || ids[got.producerID] {
			t.Errorf("a producer ID from broker %d: %d (error %d), and before that there were %v", id, got.producerID, got.errorCode, ids)
		}
		ids[got.producerID] = true
	}
	c.expectCopies(leader)
}

// A topic cannot have more copies than there are brokers. It can have fewer, as
// far as the client is concerned.
func TestCopiesOfATopic(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	for copies, want := range map[int16]int16{
		-1: errorNone, 0: errorInvalidReplicationFactor, 1: errorNone, 2: errorNone, 3: errorNone, 4: errorInvalidReplicationFactor,
	} {
		if got := createOne(t, c.server(leader), createTopicsRequest(4, fmt.Sprint("copies-", copies), 1, copies, false)); got.errorCode != want {
			t.Errorf("a topic with %d copies: error %d (%s), want %d", copies, got.errorCode, got.message, want)
		}
	}
	for _, topic := range c.storage(leader).topics.all() {
		got := decodeMetadata(t, 6, c.ask(leader, metadataRequest(6, []string{topic.name})))
		if !slices.Equal(got.whoLeads[0].replicas, []int32{1, 2, 3}) {
			t.Errorf("%s has copies on the brokers %v, want all three", topic.name, got.whoLeads[0].replicas)
		}
	}
}

// The leader dies, and at that very moment clients ask the others. They do not
// have to ask again and again: the first answer comes from the next leader.
func TestRequestsWaitForTheNextLeader(t *testing.T) {
	captureLog(t)
	c := newTestCluster(t, 3)
	c.patient = true
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	for round := range 5 {
		c.waitForCopies(leader)
		c.stop(leader)
		old := leader

		type result struct{ what, problem string }
		results := make(chan result)
		asked := 0
		ask := func(what string, request []byte, check func(response []byte) (problem string)) {
			for id := range c.all() {
				if id == old {
					continue
				}
				asked++
				go func() {
					response, err := c.server(id).handleRequest(request)
					if err != nil {
						results <- result{what, err.Error()}
						return
					}
					results <- result{fmt.Sprint(what, " at broker ", id), check(response)}
				}()
			}
		}
		ask("Metadata", metadataRequest(6, nil), func(response []byte) string {
			got := decodeMetadata(t, 6, response)
			if got.controller == nobody || got.controller == old || len(got.whoLeads) == 0 || got.whoLeads[0].leader != got.controller {
				return fmt.Sprintf("%+v", got)
			}
			return ""
		})
		ask("FindCoordinator", findCoordinatorRequest("billing"), func(response []byte) string {
			if code, coordinator := decodeFindCoordinator(t, response); code != errorNone || coordinator == c.list(old)[0] {
				return fmt.Sprintf("error %d, broker %s", code, coordinator)
			}
			return ""
		})
		ask("CreateTopics", createTopicsRequest(4, fmt.Sprint("topic-", round), 1, 3, false), func(response []byte) string {
			if got := decodeCreateTopics(t, response)[0]; got.errorCode != errorNone && got.errorCode != errorTopicAlreadyExists {
				return fmt.Sprintf("error %d (%s)", got.errorCode, got.message)
			}
			return ""
		})
		ask("InitProducerId", initProducerIDRequest(1, false, ""), func(response []byte) string {
			if got := decodeInitProducerID(t, response); got.errorCode != errorNone {
				return fmt.Sprintf("error %d", got.errorCode)
			}
			return ""
		})
		for range asked {
			if got := <-results; got.problem != "" {
				t.Errorf("round %d, broker %d is gone: %s: %s", round, old, got.what, got.problem)
			}
		}

		leader = c.waitForLeader()
		if _, found := c.storage(leader).topics.get(fmt.Sprint("topic-", round)); !found {
			t.Errorf("round %d: the topic is not there", round)
		}
		c.start(old)
	}
	c.expectCopies(leader)
}

// Two of three brokers are down, so nobody can lead. Or maybe the third one is
// only cut off from them: it cannot tell. So it hangs up on its clients, and they
// can try somebody else. The requests that any broker takes wait a little
// before that. There may be an election going on.
func TestNobodyLeads(t *testing.T) {
	lines := captureLog(t)
	c, leader := startedCluster(t, 3)
	fillStorage(t, c.storage(leader))
	c.waitForCopies(leader)
	last := leader%3 + 1
	c.stop(leader)
	c.stop(last%3 + 1)
	server := c.server(last)
	eventually(t, "the last broker notices that there is no leader", func() bool { return !server.knowsLeader() })
	orders, _ := server.topics.get("orders")
	before := strings.Count(lines.String(), "\n")

	const wait = leaderTicks * testTick
	if leaderTicks < 2*electionTicks {
		t.Errorf("a request waits for %d ticks, and an election can take %d", leaderTicks, 2*electionTicks)
	}
	for what, request := range map[string][]byte{
		"Metadata":        metadataRequest(6, nil),
		"FindCoordinator": findCoordinatorRequest("billing"),
		"CreateTopics":    createTopicsRequest(4, "new", 1, 1, false),
		"InitProducerId":  initProducerIDRequest(1, false, ""),
	} {
		start := time.Now()
		if _, err := server.handleRequest(request); err != errNoLeader {
			t.Errorf("%s: got error %v, want %q", what, err, errNoLeader)
		}
		if took := time.Since(start); took < wait {
			t.Errorf("%s: the broker hung up after %v, want that it waits for a leader for %v", what, took, wait)
		}
	}
	start := time.Now()
	for what, request := range map[string][]byte{
		"Produce":             produceRequest(7, 1, "orders", 0, makeBatch("x")),
		"Fetch":               fetchRequest(6, "orders", 0, 0, 10000, 1),
		"ListOffsets":         listOffsetsRequest(3, "orders", 0, latestOffset),
		"JoinGroup":           joinGroupRequest(4, ""),
		"Heartbeat":           heartbeatRequest(2, 1, "m1"),
		"OffsetFetch":         offsetFetchRequest(4, "billing", "orders", 0),
		"ShareGroupHeartbeat": shareHeartbeatRequest("jobs", "bo", 0, true, "orders"),
		"ShareFetch":          shareFetchFor("jobs", "bo", 0, of(orders, 0)).bytes(),
	} {
		if _, err := server.handleRequest(request); err != errNoLeader {
			t.Errorf("%s: got error %v, want %q", what, err, errNoLeader)
		}
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("requests that only a leader takes: the broker hung up after %v, want that it does so at once", took)
	}

	// The same from the outside. A client can still ask which requests the broker
	// knows. That it cannot be helped is no news for the log.
	conn := connect(t, c.addresses[last-1])
	send(t, conn, newRequest(apiKeyApiVersions, 0, 7).buf)
	receive(t, conn)
	send(t, conn, metadataRequest(6, nil))
	expectClosed(t, conn)
	for _, line := range strings.Split(lines.String(), "\n")[before:] {
		if line != "" && !strings.Contains(line, "cannot be reached") {
			t.Errorf("the broker logged %q", line)
		}
	}
}

// A leader is cut off, and stops leading. Whoever asks it then who leads is not kept
// waiting, unlike at any other broker. Somebody else has to know better, and there
// may be messages right behind the question.
func TestALeaderThatHasJustStopped(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	server := c.server(leader)
	c.cutOff(leader)
	eventually(t, "the leader notices that it is alone", func() bool { return !server.knowsLeader() })
	ask := func() (took time.Duration) {
		t.Helper()
		start := time.Now()
		if _, err := server.handleRequest(metadataRequest(6, nil)); err != errNoLeader {
			t.Errorf("got error %v, want %q", err, errNoLeader)
		}
		return time.Since(start)
	}
	server.maxLeaderWait = time.Minute
	if took := ask(); took > 5*time.Second {
		t.Errorf("the client was kept waiting for %v", took)
	}
	other := leader%3 + 1
	if server := c.server(other); server.storage.journal.hasJustLed(time.Minute) {
		t.Errorf("broker %d says that it has led, and it has not", other)
	}

	// A little later, it is a broker like any other.
	server.maxLeaderWait = 5 * testTick
	time.Sleep(server.maxLeaderWait)
	if took := ask(); took < server.maxLeaderWait {
		t.Errorf("a long time after that the broker still hangs up after %v", took)
	}

	// It is over as well when it knows who is next.
	c.heal()
	c.waitForCopies(c.waitForLeader())
	if server.storage.journal.hasJustLed(time.Minute) {
		t.Errorf("the broker knows who leads, and says that it does not")
	}
}

// ---- requests that only the leader takes ----

// A broker that does not lead refuses everything else, and says so with the
// error codes that make a client look for the right broker. It does not matter
// whether it knows the topic: it may just not have heard of it yet.
func TestWhatOnlyTheLeaderDoes(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	fillStorage(t, c.storage(leader))
	before := c.expectCopies(leader)
	server := c.server(leader%3 + 1)
	orders, _ := server.topics.get("orders")
	start := time.Now()

	for _, topic := range []string{"orders", "nonsense"} {
		if got := produceOne(t, server, 7, produceRequest(7, 1, topic, 0, makeBatch("x"))); got.errorCode != errorNotLeader || got.baseOffset != -1 {
			t.Errorf("Produce to %s: error %d and offset %d, want error %d", topic, got.errorCode, got.baseOffset, errorNotLeader)
		}
		if _, err := server.handleRequest(produceRequest(7, 0, topic, 0, makeBatch("x"))); err == nil {
			t.Errorf("Produce to %s without an answer: the connection stays open, and the client does not hear that its messages are lost", topic)
		}
		if got := fetchOne(t, server, 6, fetchRequest(6, topic, 0, 0, 10000, 1)); got.errorCode != errorNotLeader || got.highWatermark != -1 || len(got.batches) != 0 {
			t.Errorf("Fetch from %s: got %+v, want error %d", topic, got, errorNotLeader)
		}
		if code, offset := listOffset(t, server, listOffsetsRequest(3, topic, 0, latestOffset)); code != errorNotLeader || offset != -1 {
			t.Errorf("ListOffsets of %s: error %d and offset %d, want error %d", topic, code, offset, errorNotLeader)
		}
		if code := commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", topic, 0, 1, "")); code != errorNotCoordinator {
			t.Errorf("OffsetCommit for %s: error %d, want %d", topic, code, errorNotCoordinator)
		}
	}
	for what, request := range map[string][]byte{
		"some partitions": offsetFetchRequest(4, "billing", "orders", 0, 1),
		"everything":      newRequestForAllOffsets("billing"),
	} {
		r := &reader{buf: c.ask(server.cluster.id, request)}
		r.int32() // correlation ID
		r.int32() // throttle time
		if topics, code := r.arrayLength(), r.int16(); topics != 0 || code != errorNotCoordinator || r.err != nil || len(r.buf) != 0 {
			t.Errorf("OffsetFetch of %s: error %d and %d topics, want error %d and none", what, code, topics, errorNotCoordinator)
		}
	}
	if got := decodeJoinGroup(t, c.ask(server.cluster.id, joinGroupRequest(4, ""))); got.errorCode != errorNotCoordinator {
		t.Errorf("JoinGroup: error %d, want %d", got.errorCode, errorNotCoordinator)
	}
	if _, code := decodeSyncGroup(t, c.ask(server.cluster.id, syncGroupRequest(2, 1, "m1"))); code != errorNotCoordinator {
		t.Errorf("SyncGroup: error %d, want %d", code, errorNotCoordinator)
	}
	if code := decodeErrorCode(t, c.ask(server.cluster.id, heartbeatRequest(2, 1, "m1"))); code != errorNotCoordinator {
		t.Errorf("Heartbeat: error %d, want %d", code, errorNotCoordinator)
	}
	if code := decodeErrorCode(t, c.ask(server.cluster.id, leaveGroupRequest(2, "m1"))); code != errorNotCoordinator {
		t.Errorf("LeaveGroup: error %d, want %d", code, errorNotCoordinator)
	}
	if got := decodeShareHeartbeat(t, c.ask(server.cluster.id, shareHeartbeatRequest("jobs", "bo", 0, true, "orders"))); got.errorCode != errorNotCoordinator || !strings.Contains(got.errorMessage, "does not lead") {
		t.Errorf("ShareGroupHeartbeat: error %d (%s), want %d", got.errorCode, got.errorMessage, errorNotCoordinator)
	}

	// The requests of a share group have an error for every partition. It is
	// there as well for partitions that the request does not name, because they
	// are in the session.
	unknown := testSharePartition{topic: newTopicID()}
	opened := shareFetch(t, server, 1, waiting(shareFetchFor("jobs", "bo", 0, of(orders, 0), of(orders, 1), unknown)))
	if codes := errorsIn(opened); codes != "6 6 6" || opened.errorCode != errorNone {
		t.Errorf("ShareFetch: error %d, and for the partitions %s; want no error for the request, and 6 for each partition", opened.errorCode, codes)
	}
	later := shareFetch(t, server, 1, waiting(shareFetchFor("jobs", "bo", 1, of(orders, 0, one(1, 1, ackAccept)))))
	if codes := errorsIn(later); codes != "6 6" || later.partition(orders, 0).ackErrorCode != errorNotLeader {
		t.Errorf("the next ShareFetch: the errors are %s, and the acknowledgement got %d; want 6 for all of it", codes, later.partition(orders, 0).ackErrorCode)
	}
	if got := shareAcknowledge(t, server, "jobs", "bo", 2, of(orders, 0, one(1, 1, ackAccept)), unknown); got.errorCode != errorNone || got.partitions[0].errorCode != errorNotLeader || got.partitions[1].errorCode != errorNotLeader {
		t.Errorf("ShareAcknowledge: got %+v, want error %d for both partitions", got, errorNotLeader)
	}

	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("all of that took %v, so some requests had to wait before they were refused", took)
	}
	time.Sleep(3 * testTick)
	if after := c.expectCopies(leader); after != before {
		t.Errorf("something has changed. Now there is\n%s\nand before there was\n%s", after, before)
	}
}

// newRequestForAllOffsets asks for everything that a group has committed.
func newRequestForAllOffsets(group string) []byte {
	w := newRequest(apiKeyOffsetFetch, 4, 7)
	w.string(group)
	w.arrayLength(-1)
	return w.buf
}

// errorsIn returns the error codes of all partitions in the answer.
func errorsIn(answer decodedShareFetch) string {
	var codes []string
	for _, p := range answer.partitions {
		codes = append(codes, fmt.Sprint(p.errorCode))
	}
	return strings.Join(codes, " ")
}

// A session that has no partitions has no place for an error either. The
// consumer is kept waiting then, as if there were no messages. Otherwise it
// would ask again and again as fast as it can.
func TestAShareSessionWithoutPartitions(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	request := shareFetchFor("jobs", "bo", 0)
	request.maxWaitMs = 100
	start := time.Now()
	got := shareFetch(t, c.server(leader%3+1), 1, request)
	if took := time.Since(start); took < 100*time.Millisecond || got.errorCode != errorNone && got.errorCode != errorNotLeader || len(got.partitions) != 0 {
		t.Errorf("got %+v after %v, want an answer without partitions after 100ms", got, took)
	}
}

// Everyone who is waiting for something at the leader is woken up when it does
// not lead any more. If it knows who leads now, it says that it is the wrong
// broker. If it does not, it hangs up. All of these requests are willing to wait
// for longer than this test is.
func TestWhoeverWaitsHearsThatTheLeaderIsGone(t *testing.T) {
	captureLog(t)
	for _, knowsTheNext := range []bool{true, false} {
		c, leader := startedCluster(t, 3)
		mustCreate(t, c.storage(leader).topics, "orders", 1)
		server := c.server(leader)
		server.groups.firstRebalanceDelay = time.Hour // so a consumer that joins has to wait
		orders, _ := server.topics.get("orders")

		shareFetch := shareFetchFor("jobs", "bo", 0, of(orders, 0))
		shareFetch.maxWaitMs = 60000
		type result struct {
			what     string
			response []byte
			err      error
		}
		results := make(chan result, 3)
		for what, request := range map[string][]byte{
			"Fetch": fetchRequest(6, "orders", 0, 0, 60000, 1), "JoinGroup": joinGroupRequest(3, ""), "ShareFetch": shareFetch.bytes(),
		} {
			go func() {
				response, err := server.handleRequest(request)
				results <- result{what, response, err}
			}()
		}
		select {
		case got := <-results:
			t.Fatalf("%s was answered already (error %v), so there is nothing to see here", got.what, got.err)
		case <-time.After(100 * time.Millisecond):
		}

		next := leader%3 + 1
		if knowsTheNext {
			term, _ := server.storage.journal.leads()
			server.storage.journal.receive(message{from: next, to: leader, term: term + 1, body: appendRequest{}})
		} else {
			c.cutOff(leader)
		}
		for range cap(results) {
			var got result
			select {
			case got = <-results:
			case <-time.After(5 * time.Second):
				t.Fatalf("somebody is still waiting (the next leader is known: %t)", knowsTheNext)
			}
			if !knowsTheNext {
				if got.err != errNoLeader {
					t.Errorf("%s, and nobody knows who leads: got error %v, want %q", got.what, got.err, errNoLeader)
				}
				continue
			}
			if got.err != nil {
				t.Errorf("%s, and the next leader is known: got error %v, want an answer", got.what, got.err)
				continue
			}
			code, want := int16(0), errorNotLeader
			switch got.what {
			case "Fetch":
				code = decodeFetch(t, 6, got.response)[0].errorCode
			case "JoinGroup":
				code, want = decodeJoinGroup(t, got.response).errorCode, errorNotCoordinator
			case "ShareFetch":
				code = decodeShareFetch(t, got.response).partition(orders, 0).errorCode
			}
			if code != want {
				t.Errorf("%s, and the next leader is known: got error code %d, want %d", got.what, code, want)
			}
		}
	}
}

// A broker that stands still for a moment does not know that the others have chosen
// another leader. It still thinks that it leads, and it remembers how things were. But
// nobody may hear that from it. And a share group may not get messages from it: the next
// leader hands out the same ones. It cannot say either that the members of a consumer group
// still have their partitions: the next leader may have given them to somebody else.
func TestAnOldLeaderTellsNothingOld(t *testing.T) {
	captureLog(t)
	c, old := startedCluster(t, 3)
	mustCreate(t, c.storage(old).topics, "orders", 1)
	orders, _ := c.storage(old).topics.get("orders")
	getOn := func(leader int32, place int64) {
		t.Helper()
		if got := produceOne(t, c.server(leader), 7, produceRequest(7, -1, "orders", 0, makeBatch("a message"))); got.errorCode != errorNone {
			t.Fatalf("broker %d does not take a message: error %d", leader, got.errorCode)
		}
		if code := commitOne(t, c.server(leader), offsetCommitRequest(4, "readers", -1, "", "orders", 0, place, "")); code != errorNone {
			t.Fatalf("broker %d does not note how far the group has got: error %d", leader, code)
		}
	}
	getOn(old, 1)
	member := decodeJoinGroup(t, c.ask(old, joinGroupRequest(3, ""))).memberID // of the group "billing"
	c.ask(old, syncGroupRequest(2, 1, member, memberAssignment{member, []byte("everything")}))
	c.waitForCopies(old)

	// From now on this broker gets nothing done. The one that watches the disk would
	// notice that (hanging_disk.go), so it is told that all is well.
	j := c.storage(old).journal
	j.atWork.Lock()
	awake := make(chan struct{})
	go func() {
		for !isClosed(awake) {
			j.mu.Lock()
			j.rounds++
			j.mu.Unlock()
			time.Sleep(testTick / 2)
		}
	}()
	leader := c.waitForLeader(old)
	getOn(leader, 2)
	if !c.server(old).leads() {
		t.Fatal("the old leader has noticed already that it is not the leader any more")
	}

	// It is asked, and has to find out first how things are.
	questions := map[string][]byte{
		"how far the group has got":                 offsetFetchRequest(4, "readers", "orders", 0),
		"where the partition ends":                  listOffsetsRequest(3, "orders", 0, latestOffset),
		"for messages of a share group":             shareFetchFor("jobs", "ana", 0, of(orders, 0)).bytes(),
		"whether a member still has its partitions": heartbeatRequest(2, 1, member),
		"which partitions that member has":          syncGroupRequest(2, 1, member),
	}
	type answer struct {
		to       string
		response []byte
		err      error
	}
	answers := make(chan answer, len(questions))
	for question, request := range questions {
		go func() {
			response, err := c.server(old).handleRequest(request)
			answers <- answer{question, response, err}
		}()
	}
	time.Sleep(5 * testTick)
	if len(answers) > 0 {
		t.Errorf("there are %d answers already", len(answers))
	}
	close(awake)
	j.atWork.Unlock()
	eventually(t, "the old leader finds out who leads now", func() bool {
		known, _ := j.currentLeader()
		return known == leader
	})
	for range questions {
		a := <-answers
		if a.err == errNoLeader {
			continue // it does not even know who leads now
		}
		// By now it is a follower, and says "that is not for me".
		if want := c.ask(old, questions[a.to]); a.err != nil || !bytes.Equal(a.response, want) {
			t.Errorf("the old leader was asked %s, and it said % x (error %v), want % x", a.to, a.response, a.err, want)
		}
	}
}

// A broker leads, then somebody else does for a moment, and then it does again. Then it
// may not store anything that comes from what it remembers from the first time: who is in
// a group, and which messages somebody has.
func TestWhatALeaderRemembersFromAnotherTerm(t *testing.T) {
	captureLog(t)
	server, orders := serverWithOrders(t, 1, 1, 1)
	do := func(request []byte) []byte {
		t.Helper()
		response, err := server.handleRequest(request)
		if err != nil {
			t.Fatal(err)
		}
		return response
	}
	share := func(memberID string, generation int32) int16 {
		t.Helper()
		_, code := decodeSyncGroup(t, do(syncGroupRequest(2, generation, memberID, memberAssignment{memberID, []byte("everything")})))
		return code
	}
	member := decodeJoinGroup(t, do(joinGroupRequest(3, ""))).memberID // of the group "billing"
	if code := share(member, 1); code != errorNone {
		t.Fatalf("the member did not get its partitions: error %d", code)
	}
	ask := func(consumer string, epoch int32) testShareFetch {
		f := shareFetchFor("jobs", consumer, epoch, of(orders, 0))
		f.maxRecords = 1
		return f
	}
	expectLocked(t, shareFetch(t, server, 1, ask("ana", 0)), orders, 0, lockedRange{first: 0, last: 0, deliveries: 1})

	server.groups.term--
	server.shares.term--
	if code := commitOne(t, server, offsetCommitRequest(4, "billing", 1, member, "orders", 0, 1, "")); code != errorNotCoordinator {
		t.Errorf("the member notes its place: error %d, want %d", code, errorNotCoordinator)
	}
	if code := shareAcknowledge(t, server, "jobs", "ana", 1, of(orders, 0, one(0, 0, ackAccept))).errorOf(t, orders, 0); code != errorNotLeader {
		t.Errorf("Ana is done with her message: error %d, want %d", code, errorNotLeader)
	}
	if p := shareFetch(t, server, 2, ask("bo", 0)).partition(orders, 0); p == nil || p.errorCode != errorNotLeader || len(p.ranges) > 0 {
		t.Errorf("Bo wants a message, and gets %+v, want error %d", p, errorNotLeader)
	}
	do(joinGroupRequest(3, member)) // it is the leader of its group, so everything is shared out anew
	if code := share(member, 2); code != errorNotCoordinator {
		t.Errorf("the partitions are shared out: error %d, want %d", code, errorNotCoordinator)
	}
	do(leaveGroupRequest(2, member)) // now nobody is in the group

	// Nothing of that is stored.
	server = restarted(t, server)
	if code := decodeErrorCode(t, do(heartbeatRequest(2, 1, member))); code != errorNone {
		t.Errorf("the member is not in the group any more: error %d", code)
	}
	if got, found := server.offsets.get("billing", "orders", 0); found {
		t.Errorf("the group has got to %d, want that nobody has noted that", got.offset)
	}
	orders, _ = server.topics.get("orders")
	everything := shareFetchFor("jobs", "ana", 0, of(orders, 0))
	expectLocked(t, shareFetch(t, server, 1, everything), orders, 0, lockedRange{first: 0, last: 0, deliveries: 2}, lockedRange{first: 1, last: 2, deliveries: 1})
}

// ---- passing a request on ----

// passOnTo makes a broker whose leader is a pretended one: a function that is
// given the connection.
func passOnTo(t *testing.T, leader func(conn net.Conn)) *Server {
	t.Helper()
	all, err := newCluster(1, []string{"a:1", "b:2"}, time.Hour) // so the broker never does anything by itself
	if err != nil {
		t.Fatal(err)
	}
	st, err := openStorage(t.TempDir(), false, all)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.close)
	address := freeAddress(t)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				leader(conn)
			}()
		}
	}()
	all.links[0].address = address
	st.journal.setLeader(2, 1)
	all.tickTime, all.links[0].tickTime = testTick, testTick
	return newServer(st, all)
}

// The request arrives as it was sent, and so does the answer, however long it
// is. Then the broker hangs up.
func TestARequestIsPassedOnAsItIs(t *testing.T) {
	captureLog(t)
	want := bytes.Repeat([]byte("answer "), maxRequestSize/4)
	requests := make(chan []byte, 1)
	ended := make(chan error, 1)
	server := passOnTo(t, func(conn net.Conn) {
		request, _ := readFrame(conn)
		requests <- request
		writeFrame(conn, want)
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err := readFrame(conn)
		ended <- err
	})
	server.cluster.links[0].tickTime = time.Second // it is a long answer
	request := metadataRequest(6, nil)
	got, err := server.handleRequest(request)
	if err != nil || !bytes.Equal(got, want) {
		t.Errorf("got an answer with %d bytes and error %v, want the leader's answer with %d bytes", len(got), err, len(want))
	}
	if passedOn := <-requests; !bytes.Equal(passedOn, request) {
		t.Errorf("the leader got the request %v, want %v", passedOn, request)
	}
	if err := <-ended; err != io.EOF {
		t.Errorf("after the answer the connection stays open (%v)", err)
	}
}

// A leader that does not answer does not keep the client waiting for ever.
func TestALeaderThatDoesNotAnswer(t *testing.T) {
	captureLog(t)
	for what, leader := range map[string]func(net.Conn){
		"it hangs up":              func(conn net.Conn) {},
		"it hangs up in between":   func(conn net.Conn) { conn.Write([]byte{0, 0, 0, 9, 1}) },
		"it says nothing":          func(conn net.Conn) { io.Copy(io.Discard, conn) },
		"it does not come further": func(conn net.Conn) { conn.Write([]byte{0, 0, 0, 9, 1}); io.Copy(io.Discard, conn) },
	} {
		server := passOnTo(t, leader)
		start := time.Now()
		if _, err := server.handleRequest(metadataRequest(6, nil)); err != errNoLeader {
			t.Errorf("%s: got error %v, want %q", what, err, errNoLeader)
		}
		if took := time.Since(start); took > 5*time.Second {
			t.Errorf("%s: the client had to wait for %v", what, took)
		}
	}
}

// The leader hangs up on a question, because it has just stopped leading. Then it wins
// the next election as well. The broker that has passed the question on may not notice
// any of that: for it, nothing changes. So it has to ask again on its own.
func TestALeaderThatLeadsAgain(t *testing.T) {
	captureLog(t)
	var asked atomic.Int32
	server := passOnTo(t, func(conn net.Conn) {
		request, _ := readFrame(conn)
		if asked.Add(1) == 3 {
			writeFrame(conn, request)
		}
	})
	server.maxLeaderWait = time.Minute
	request := metadataRequest(6, nil)
	start := time.Now()
	if answer, err := server.handleRequest(request); err != nil || !bytes.Equal(answer, request) {
		t.Errorf("the client got the answer %v and error %v, want what the leader says in the end", answer, err)
	}
	if took := time.Since(start); took < 2*retryTicks*testTick || took > 5*time.Second {
		t.Errorf("it took %v, want %v and a little more", took, 2*retryTicks*testTick)
	}
}

// A request was passed on to a leader that is cut off, and nobody knows that yet. As
// soon as there is another one, the request goes there.
func TestARequestThatIsWithTheOldLeader(t *testing.T) {
	captureLog(t)
	asked := make(chan bool, 2)
	var first atomic.Bool
	server := passOnTo(t, func(conn net.Conn) {
		request, _ := readFrame(conn)
		asked <- true
		if first.CompareAndSwap(false, true) {
			io.Copy(io.Discard, conn) // the old leader says nothing
			return
		}
		writeFrame(conn, request)
	})
	server.cluster.links[0].tickTime = time.Minute // so it would wait for a long time
	server.maxLeaderWait = time.Minute
	request := metadataRequest(6, nil)
	answered := make(chan []byte)
	go func() {
		answer, _ := server.handleRequest(request)
		answered <- answer
	}()
	<-asked
	server.storage.journal.setLeader(nobody, 1)
	server.storage.journal.setLeader(2, 1) // which is another broker by now
	select {
	case answer := <-answered:
		if !bytes.Equal(answer, request) {
			t.Errorf("the client got the answer %v, want that of the new leader", answer)
		}
	case <-time.After(5 * time.Second):
		t.Errorf("the client still waits for the old leader")
	}
}

// The server is closed while requests wait for a leader.
func TestClosingABrokerWhileClientsWaitForALeader(t *testing.T) {
	captureLog(t)
	c := newTestCluster(t, 3)
	c.patient = true
	c.start(1)
	conn := connect(t, c.addresses[0])
	send(t, conn, metadataRequest(6, nil))
	time.Sleep(5 * testTick)
	start := time.Now()
	c.stop(1)
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("closing took %v: the broker has waited for the leader", took)
	}
}

// ---- a broker that cannot do anything any more ----

// The disk of the leader fails. If it just went on without one, its clients
// would stay with it. So it stops, and they find the next leader.
func TestABrokerWithoutADiskStops(t *testing.T) {
	lines := captureLog(t)
	c, old := startedCluster(t, 3)
	mustCreate(t, c.storage(old).topics, "orders", 1)
	store(t, c.storage(old).topics, "orders", 0, "a")
	c.waitForCopies(old)
	client := connect(t, c.addresses[old-1])
	send(t, client, fetchRequest(6, "orders", 0, 1, 60000, 1)) // it waits for more

	ended := make(chan error, 1)
	server := c.server(old)
	go func() { ended <- server.Serve() }() // next to the one that is running already
	server.storage.journal.files.file.Close()
	produceOne(t, server, 7, produceRequest(7, 1, "orders", 0, makeBatch("b")))

	expectClosed(t, client)
	select {
	case err := <-ended:
		if err == nil || !errors.Is(err, os.ErrClosed) {
			t.Errorf("the program is told %v, want what is wrong with the disk", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the broker goes on")
	}
	// (Serve runs twice here. The port is closed when both of them are over.)
	eventually(t, "the broker takes no connections any more", func() bool {
		conn, err := net.DialTimeout("tcp", c.addresses[old-1], time.Second)
		if err == nil {
			conn.Close()
		}
		return err != nil
	})
	leader := c.waitForLeader(old)
	if got := decodeMetadata(t, 6, c.ask(leader, metadataRequest(6, nil))); got.controller != leader {
		t.Errorf("the next leader is broker %d, and it says that broker %d leads", leader, got.controller)
	}
	if !strings.Contains(lines.String(), "cannot store anything until it is started again") {
		t.Errorf("the broker logged %q", lines)
	}
}

// Clients of a single broker have nowhere else to go. It goes on without its
// disk, and lets them read what is there.
func TestASingleBrokerWithoutADiskLetsClientsRead(t *testing.T) {
	captureLog(t)
	server := startServerIn(t, t.TempDir())
	mustCreate(t, server.topics, "orders", 1)
	store(t, server.topics, "orders", 0, "a")
	server.storage.journal.files.file.Close()
	if got := produceOne(t, server, 7, produceRequest(7, 1, "orders", 0, makeBatch("b"))); got.errorCode != errorKafkaStorage {
		t.Errorf("Produce: error %d, want %d", got.errorCode, errorKafkaStorage)
	}
	time.Sleep(50 * time.Millisecond)
	conn := connect(t, server.Addr())
	send(t, conn, fetchRequest(6, "orders", 0, 0, 0, 0))
	if got := decodeFetch(t, 6, receive(t, conn))[0]; got.errorCode != errorNone || got.highWatermark != 1 || len(got.batches) == 0 {
		t.Errorf("Fetch: got %+v, want the message that is there", got)
	}
}

// ---- the addresses that clients are told ----

func TestAdvertisedAddressesOfSeveralBrokers(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	c.waitUntilUp(leader, 1, 2, 3)
	outside := []string{"one.example.com:1", "two.example.com:2", "three.example.com:3"}
	for id := range c.all() {
		if err := c.server(id).Advertise(outside[:2]); err == nil {
			t.Errorf("two addresses for three brokers are accepted")
		}
		if err := c.server(id).Advertise(outside); err != nil {
			t.Fatal(err)
		}
	}
	for id := range c.all() {
		got := decodeMetadata(t, 6, c.ask(id, metadataRequest(6, nil)))
		if want := []string{"1 one.example.com:1", "2 two.example.com:2", "3 three.example.com:3"}; !slices.Equal(got.brokers, want) {
			t.Errorf("broker %d says that the brokers are %q, want %q", id, got.brokers, want)
		}
		if _, coordinator := decodeFindCoordinator(t, c.ask(id, findCoordinatorRequest("billing"))); coordinator != fmt.Sprint(leader, " ", outside[leader-1]) {
			t.Errorf("broker %d says that the coordinator is %q", id, coordinator)
		}
	}
}
