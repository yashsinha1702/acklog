package main

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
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
	st.journal.setLeader(2)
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
