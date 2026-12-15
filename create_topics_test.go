package main

import (
	"bytes"
	"testing"
)

// ---- helpers ----

// createTopicsRequest builds a request to create one topic.
func createTopicsRequest(version int16, name string, partitions int32, replicationFactor int16, checkOnly bool) []byte {
	w := newRequest(apiKeyCreateTopics, version, 7)
	w.arrayLength(1) // one topic
	w.string(name)
	w.int32(partitions)
	w.int16(replicationFactor)
	w.arrayLength(0) // no replica assignments
	w.arrayLength(0) // no configs
	w.int32(5000)    // timeout in milliseconds
	w.bool(checkOnly)
	return w.buf
}

// topicResult is what a CreateTopics response says about one topic.
type topicResult struct {
	name      string
	errorCode int16
	message   string
}

// decodeCreateTopics reads a CreateTopics response.
func decodeCreateTopics(t *testing.T, response []byte) []topicResult {
	t.Helper()
	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time

	var results []topicResult
	for i, n := 0, r.arrayLength(); i < n; i++ {
		results = append(results, topicResult{name: r.string(), errorCode: r.int16(), message: r.string()})
	}
	if r.err != nil {
		t.Fatalf("response is too short: %v", r.err)
	}
	if len(r.buf) != 0 {
		t.Fatalf("response has %d bytes left over", len(r.buf))
	}
	return results
}

// createOne sends a request for one topic to the handler and returns the result.
func createOne(t *testing.T, server *Server, request []byte) topicResult {
	t.Helper()
	response, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	results := decodeCreateTopics(t, response)
	if len(results) != 1 {
		t.Fatalf("got %d results, want 1", len(results))
	}
	return results[0]
}

// ---- the formats, byte by byte ----

func TestCreateTopicsBytes(t *testing.T) {
	server := newTestServer()

	got, err := server.handleRequest([]byte{
		0, 19, // api key: CreateTopics
		0, 4, // api version 4
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, 0, 0, 1, // 1 topic
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0, 0, 0, 3, // ...3 partitions
		0, 1, // ...replication factor 1
		0, 0, 0, 0, // ...no replica assignments
		0, 0, 0, 0, // ...no configs
		0, 0, 0x13, 0x88, // timeout: 5000 ms
		0, // check only: no
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, 0, 1, // 1 topic
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0, 0, // ...no error
		0xff, 0xff, // ...no error message
	}
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}

	created, found := server.topics.get("orders")
	if !found || created.partitions != 3 {
		t.Errorf("after the request the topic is %+v (found: %v), want 3 partitions", created, found)
	}
}

// ---- what is accepted and what is refused ----

func TestCreateTopicsChecksTheRequest(t *testing.T) {
	cases := []struct {
		why               string
		name              string
		partitions        int32
		replicationFactor int16
		wantError         int16
	}{
		{"a normal topic", "payments", 3, 1, errorNone},
		{"the client lets us choose", "defaults", -1, -1, errorNone},
		{"the name is taken", "orders", 1, 1, errorTopicAlreadyExists},
		{"the name has a space", "my topic", 1, 1, errorInvalidTopic},
		{"no partitions", "empty", 0, 1, errorInvalidPartitions},
		{"too many partitions", "huge", maxPartitions + 1, 1, errorInvalidPartitions},
		{"more copies than brokers", "copies", 1, 3, errorInvalidReplicationFactor},
		{"no copies", "nocopies", 1, 0, errorInvalidReplicationFactor},
	}

	server := newTestServer()
	server.topics.create(topic{name: "orders", partitions: 1}, false)

	for _, c := range cases {
		result := createOne(t, server, createTopicsRequest(4, c.name, c.partitions, c.replicationFactor, false))

		if result.errorCode != c.wantError {
			t.Errorf("%s: got error %d (%s), want %d", c.why, result.errorCode, result.message, c.wantError)
		}
		if result.errorCode != errorNone && result.message == "" {
			t.Errorf("%s: the error has no message for the client", c.why)
		}
		_, exists := server.topics.get(c.name)
		shouldExist := c.wantError == errorNone || c.wantError == errorTopicAlreadyExists
		if exists != shouldExist {
			t.Errorf("%s: topic exists afterwards: %v, want %v", c.why, exists, shouldExist)
		}
	}

	if chosen, _ := server.topics.get("defaults"); chosen.partitions != defaultPartitions {
		t.Errorf("when the client lets us choose, got %d partitions, want %d", chosen.partitions, defaultPartitions)
	}
}

func TestCreateTopicsCheckOnly(t *testing.T) {
	server := newTestServer()

	result := createOne(t, server, createTopicsRequest(4, "orders", 1, 1, true))

	if result.errorCode != errorNone {
		t.Errorf("got error %d (%s), want none", result.errorCode, result.message)
	}
	if _, exists := server.topics.get("orders"); exists {
		t.Errorf("the topic was created even though the request said check only")
	}
}

// We do not let clients choose brokers or send topic configs yet. Saying so is
// better than accepting the request and quietly ignoring part of it.
func TestCreateTopicsRefusesWhatItCannotDo(t *testing.T) {
	server := newTestServer()

	withAssignment := newRequest(apiKeyCreateTopics, 4, 7)
	withAssignment.arrayLength(1) // one topic
	withAssignment.string("assigned")
	withAssignment.int32(-1)      // partitions: decided by the assignment
	withAssignment.int16(-1)      // replication factor: decided by the assignment
	withAssignment.arrayLength(1) // one replica assignment
	withAssignment.int32(0)       // ...for partition 0
	withAssignment.arrayLength(1) // ...on one broker
	withAssignment.int32(nodeID)  // ...this one
	withAssignment.arrayLength(0) // no configs
	withAssignment.int32(5000)
	withAssignment.bool(false)

	if result := createOne(t, server, withAssignment.buf); result.errorCode != errorInvalidReplicaAssignment {
		t.Errorf("replica assignment: got error %d, want %d", result.errorCode, errorInvalidReplicaAssignment)
	}

	withConfig := newRequest(apiKeyCreateTopics, 4, 7)
	withConfig.arrayLength(1) // one topic
	withConfig.string("configured")
	withConfig.int32(1)
	withConfig.int16(1)
	withConfig.arrayLength(0) // no replica assignments
	withConfig.arrayLength(1) // one config
	withConfig.string("retention.ms")
	withConfig.string("60000")
	withConfig.int32(5000)
	withConfig.bool(false)

	if result := createOne(t, server, withConfig.buf); result.errorCode != errorInvalidConfig {
		t.Errorf("topic config: got error %d, want %d", result.errorCode, errorInvalidConfig)
	}

	if len(server.topics.all()) != 0 {
		t.Errorf("a refused topic was created anyway: %+v", server.topics.all())
	}
}

// One request can ask for several topics. Each gets its own answer, in order,
// and a problem with one does not stop the others.
func TestCreateSeveralTopicsInOneRequest(t *testing.T) {
	server := newTestServer()

	request := newRequest(apiKeyCreateTopics, 4, 7)
	request.arrayLength(3)
	for _, name := range []string{"first", "not allowed!", "third"} {
		request.string(name)
		request.int32(1)       // partitions
		request.int16(1)       // replication factor
		request.arrayLength(0) // no replica assignments
		request.arrayLength(0) // no configs
	}
	request.int32(5000)
	request.bool(false)

	response, err := server.handleRequest(request.buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	results := decodeCreateTopics(t, response)

	wantErrors := []int16{errorNone, errorInvalidTopic, errorNone}
	if len(results) != 3 {
		t.Fatalf("got %d results, want 3", len(results))
	}
	for i, want := range wantErrors {
		if results[i].errorCode != want {
			t.Errorf("topic %q: got error %d, want %d", results[i].name, results[i].errorCode, want)
		}
	}
	if len(server.topics.all()) != 2 {
		t.Errorf("got topics %+v, want first and third", server.topics.all())
	}
}

// ---- over a real TCP connection ----

// Create a topic with each version we support, then ask Metadata about it.
func TestCreateTopicThenSeeItInMetadata(t *testing.T) {
	conn := connect(t, startServer(t))

	names := map[int16]string{2: "made-with-v2", 3: "made-with-v3", 4: "made-with-v4"}
	for version, name := range names {
		send(t, conn, createTopicsRequest(version, name, 2, 1, false))
		results := decodeCreateTopics(t, receive(t, conn))
		if len(results) != 1 || results[0].errorCode != errorNone {
			t.Fatalf("version %d: creating %q gave %+v", version, name, results)
		}
	}

	send(t, conn, metadataRequest(6, nil))
	decoded := decodeMetadata(t, 6, receive(t, conn))

	want := []decodedTopic{
		{errorNone, "made-with-v2", 2},
		{errorNone, "made-with-v3", 2},
		{errorNone, "made-with-v4", 2},
	}
	if len(decoded.topics) != len(want) {
		t.Fatalf("got topics %+v, want %+v", decoded.topics, want)
	}
	for i := range want {
		if decoded.topics[i] != want[i] {
			t.Errorf("topic %d: got %+v, want %+v", i, decoded.topics[i], want[i])
		}
	}
}
