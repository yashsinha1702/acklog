package main

import (
	"bytes"
	"slices"
	"testing"
)

// ---- helpers ----

// shareHeartbeatRequest builds a ShareGroupHeartbeat request. With sendTopics
// false, the request carries no list of topics at all.
func shareHeartbeatRequest(group, memberID string, epoch int32, sendTopics bool, topics ...string) []byte {
	w := newRequestFor(apiKeyShareGroupHeartbeat, 1, 7)
	w.string(group)
	w.string(memberID)
	w.int32(epoch)
	w.nullableString("") // no rack
	if sendTopics {
		w.arrayLength(len(topics))
		for _, topic := range topics {
			w.string(topic)
		}
	} else {
		w.uvarint(0) // no array
	}
	w.noTaggedFields()
	return w.buf
}

type decodedShareHeartbeat struct {
	errorCode      int16
	errorMessage   string
	memberID       string
	epoch          int32
	intervalMs     int32
	assignmentSent bool
	assignment     []sharedTopic
}

func decodeShareHeartbeat(t *testing.T, response []byte) decodedShareHeartbeat {
	t.Helper()
	r := &reader{buf: response, flexible: true}
	if correlationID := r.int32(); correlationID != 7 {
		t.Fatalf("correlation ID is %d, want 7", correlationID)
	}
	r.skipTaggedFields() // the header's
	if throttle := r.int32(); throttle != 0 {
		t.Errorf("throttle time is %d, want 0", throttle)
	}

	var decoded decodedShareHeartbeat
	decoded.errorCode = r.int16()
	decoded.errorMessage = r.string()
	decoded.memberID = r.string()
	decoded.epoch = r.int32()
	decoded.intervalMs = r.int32()

	switch marker := r.int8(); marker {
	case 1:
		decoded.assignmentSent = true
		topics := r.arrayLength()
		for i := 0; i < topics; i++ {
			shared := sharedTopic{id: r.uuid()}
			partitions := r.arrayLength()
			for j := 0; j < partitions; j++ {
				shared.partitions = append(shared.partitions, r.int32())
			}
			r.skipTaggedFields()
			decoded.assignment = append(decoded.assignment, shared)
		}
		r.skipTaggedFields()
	case -1:
		// no list of partitions
	default:
		t.Fatalf("the byte in front of the partitions is %d, want 1 or -1", marker)
	}
	r.skipTaggedFields()

	if r.err != nil {
		t.Fatalf("the response is too short: %v", r.err)
	}
	if len(r.buf) != 0 {
		t.Fatalf("%d bytes are left over at the end of the response", len(r.buf))
	}
	return decoded
}

// ---- the formats, byte by byte ----

func TestShareGroupHeartbeatBytesOfJoining(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 2, false)
	orders, _ := server.topics.get("orders")

	got, err := server.handleRequest([]byte{
		0, 76, // api key: ShareGroupHeartbeat
		0, 1, // api version 1
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID (in the old style, as always)
		0, // header: no tagged fields

		8, 'w', 'o', 'r', 'k', 'e', 'r', 's', // group: "workers" (7 + 1, then the text)
		4, 'a', 'n', 'a', // member ID: "ana"
		0, 0, 0, 0, // member epoch 0: "let me in"
		0,                               // rack: none
		2,                               // topics: 1 (stored as 1 + 1)
		7, 'o', 'r', 'd', 'e', 'r', 's', // ..."orders"
		0, // no tagged fields
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0,          // header: no tagged fields
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, // no error
		0,                // error message: none
		4, 'a', 'n', 'a', // member ID
		0, 0, 0, 1, // member epoch 1
		0, 0, 0x13, 0x88, // next heartbeat in 5000 ms
		1, // the partitions follow
		2, // 1 topic
	}
	want = append(want, orders.id[:]...) // ...its ID
	want = append(want,
		3,          // ...2 partitions
		0, 0, 0, 0, // ......number 0
		0, 0, 0, 1, // ......number 1
		0, // ...topic: no tagged fields
		0, // partitions: no tagged fields
		0, // response: no tagged fields
	)
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// A heartbeat that changes nothing is answered without partitions.
func TestShareGroupHeartbeatBytesOfALaterHeartbeat(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 2, false)
	if _, err := server.handleRequest(shareHeartbeatRequest("workers", "ana", 0, true, "orders")); err != nil {
		t.Fatalf("joining: %v", err)
	}

	got, err := server.handleRequest([]byte{
		0, 76, 0, 1, 0, 0, 0, 7, 0, 4, 't', 'e', 's', 't', 0, // the header, as above
		8, 'w', 'o', 'r', 'k', 'e', 'r', 's', // group
		4, 'a', 'n', 'a', // member ID
		0, 0, 0, 1, // member epoch 1
		0, // rack: none
		0, // topics: no list, "the same as before"
		0, // no tagged fields
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0,          // header: no tagged fields
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, // no error
		0,                // error message: none
		4, 'a', 'n', 'a', // member ID
		0, 0, 0, 1, // member epoch 1
		0, 0, 0x13, 0x88, // next heartbeat in 5000 ms
		0xff, // partitions: left out, "the same as before"
		0,    // no tagged fields
	}
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

func TestShareGroupHeartbeatBytesOfLeaving(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 2, false)
	if _, err := server.handleRequest(shareHeartbeatRequest("workers", "ana", 0, true, "orders")); err != nil {
		t.Fatalf("joining: %v", err)
	}

	got, err := server.handleRequest([]byte{
		0, 76, 0, 1, 0, 0, 0, 7, 0, 4, 't', 'e', 's', 't', 0, // the header, as above
		8, 'w', 'o', 'r', 'k', 'e', 'r', 's', // group
		4, 'a', 'n', 'a', // member ID
		0xff, 0xff, 0xff, 0xff, // member epoch -1: "I am leaving"
		0, // rack: none
		0, // topics: no list
		0, // no tagged fields
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0,          // header: no tagged fields
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, // no error
		0,                // error message: none
		4, 'a', 'n', 'a', // member ID
		0xff, 0xff, 0xff, 0xff, // member epoch -1
		0, 0, 0, 0, // no next heartbeat
		0xff, // partitions: left out
		0,    // no tagged fields
	}
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
	if len(server.groups.shareGroups) != 0 {
		t.Errorf("the member is still in its group")
	}
}

// A refusal carries the error code and a sentence that says what is wrong,
// and nothing else.
func TestShareGroupHeartbeatBytesOfARefusal(t *testing.T) {
	server := newTestServer(t)

	got, err := server.handleRequest(shareHeartbeatRequest("workers", "ana", 5, false))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	message := "the group has no such member (any more); join again"
	want := []byte{
		0, 0, 0, 7, // correlation ID
		0,          // header: no tagged fields
		0, 0, 0, 0, // throttle time: 0 ms
		0, 25, // error: the group has no member with that ID
		byte(len(message) + 1),
	}
	want = append(want, message...)
	want = append(want,
		0,          // member ID: none
		0, 0, 0, 0, // member epoch: none
		0, 0, 0, 0, // no next heartbeat
		0xff, // partitions: left out
		0,    // no tagged fields
	)
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// ---- reading the request ----

// A member that is given nothing still gets a list: an empty one.
func TestShareGroupHeartbeatCanHandOutNothing(t *testing.T) {
	server := newTestServer(t)

	response, err := server.handleRequest(shareHeartbeatRequest("workers", "ana", 0, true, "not-created-yet"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	decoded := decodeShareHeartbeat(t, response)

	if decoded.errorCode != errorNone || decoded.epoch != 1 || !decoded.assignmentSent || len(decoded.assignment) != 0 {
		t.Errorf("got %+v, want no error, epoch 1 and an empty list of partitions", decoded)
	}
}

// An empty list of topics is not the same as no list. No list means "the same
// topics as before". An empty one means "no topics any more".
func TestShareGroupHeartbeatWithAnEmptyListOfTopics(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 2, false)
	if _, err := server.handleRequest(shareHeartbeatRequest("workers", "ana", 0, true, "orders")); err != nil {
		t.Fatalf("joining: %v", err)
	}

	response, err := server.handleRequest(shareHeartbeatRequest("workers", "ana", 1, true))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	decoded := decodeShareHeartbeat(t, response)

	if decoded.errorCode != errorNone || decoded.epoch != 2 || !decoded.assignmentSent || len(decoded.assignment) != 0 {
		t.Errorf("got %+v, want epoch 2 and an empty list of partitions", decoded)
	}
}

// A member can say which rack it is in, and newer clients may add tagged
// fields. Both are stepped over.
func TestShareGroupHeartbeatStepsOverWhatItDoesNotUse(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 1, false)
	orders, _ := server.topics.get("orders")

	response, err := server.handleRequest([]byte{
		0, 76, 0, 1, 0, 0, 0, 7, 0, 4, 't', 'e', 's', 't',
		1, 0, 2, 'x', 'y', // header: one tagged field, tag 0, 2 bytes of data
		8, 'w', 'o', 'r', 'k', 'e', 'r', 's', // group
		4, 'a', 'n', 'a', // member ID
		0, 0, 0, 0, // member epoch 0
		7, 'r', 'a', 'c', 'k', '-', '1', // rack: "rack-1"
		2, 7, 'o', 'r', 'd', 'e', 'r', 's', // topics: "orders"
		1, 9, 1, 'z', // one tagged field, tag 9, 1 byte of data
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	decoded := decodeShareHeartbeat(t, response)

	if decoded.errorCode != errorNone || decoded.memberID != "ana" || decoded.epoch != 1 {
		t.Errorf("got %+v, want no error, member ana, epoch 1", decoded)
	}
	if !sameAssignment(decoded.assignment, []sharedTopic{{id: orders.id, partitions: []int32{0}}}) {
		t.Errorf("got the partitions %v, want partition 0 of orders", decoded.assignment)
	}
}

func TestShareGroupHeartbeatRequestThatIsCutOff(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 1, false)

	whole := shareHeartbeatRequest("workers", "ana", 0, true, "orders", "payments")
	headerLength := 14 // api key, version, correlation ID and the client ID "test"
	for cut := len(whole) - 1; cut >= headerLength; cut-- {
		if _, err := server.handleRequest(whole[:cut]); err == nil {
			t.Errorf("a request cut off after %d of %d bytes was answered", cut, len(whole))
		}
	}
	if len(server.groups.shareGroups) != 0 {
		t.Errorf("a request that was cut off let a member in")
	}

	if _, err := server.handleRequest(whole); err != nil {
		t.Errorf("the whole request was refused: %v", err)
	}
}

// Version 0 was a preview that Kafka removed, and there is no version 2.
func TestShareGroupHeartbeatHasOneVersion(t *testing.T) {
	server := newTestServer(t)

	for _, version := range []byte{0, 2} {
		request := shareHeartbeatRequest("workers", "ana", 0, true, "orders")
		request[3] = version
		if _, err := server.handleRequest(request); err == nil {
			t.Errorf("version %d was answered", version)
		}
	}
	if !isSupported(apiKeyShareGroupHeartbeat, 1) || !isFlexible(apiKeyShareGroupHeartbeat, 1) {
		t.Errorf("version 1 is not offered in the flexible format")
	}
}

// ---- what a real client sends ----

// These requests were recorded from the share consumer of librdkafka 2.16.0.
// It asked for a topic that did not exist yet, and the topic was created
// while it waited.
func TestShareGroupHeartbeatRequestsOfARealClient(t *testing.T) {
	server := newTestServer(t)

	// Every request starts the same way: ShareGroupHeartbeat, version 1,
	// correlation ID 7, the client ID "rdkafka", no tagged fields. Then the
	// group "workers" and the member ID that the client made up.
	start := []byte{0, 76, 0, 1, 0, 0, 0, 7, 0, 7, 'r', 'd', 'k', 'a', 'f', 'k', 'a', 0}
	start = append(start, 8, 'w', 'o', 'r', 'k', 'e', 'r', 's')
	start = append(start, 23)
	start = append(start, "qpKdW7fXRZu9rhfHFvbjZA"...)

	// After the member epoch a request ends in one of two ways. With the
	// topic: no rack, one topic, "later-topic", no tagged fields. Or without
	// topics: no rack, no list, no tagged fields.
	withTopic := []byte{0, 2, 12, 'l', 'a', 't', 'e', 'r', '-', 't', 'o', 'p', 'i', 'c', 0}
	withoutTopics := []byte{0, 0, 0}

	ask := func(epoch []byte, rest []byte) decodedShareHeartbeat {
		t.Helper()
		request := slices.Concat(start, epoch, rest)
		response, err := server.handleRequest(request)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return decodeShareHeartbeat(t, response)
	}

	// It joins. The topic is not there, so it is given nothing.
	if got := ask([]byte{0, 0, 0, 0}, withTopic); got.errorCode != errorNone || got.memberID != "qpKdW7fXRZu9rhfHFvbjZA" || got.epoch != 1 || !got.assignmentSent || len(got.assignment) != 0 {
		t.Errorf("joining got %+v, want epoch 1 and an empty list of partitions", got)
	}
	// While it has nothing, it sends its topic with every heartbeat.
	if got := ask([]byte{0, 0, 0, 1}, withTopic); got.errorCode != errorNone || got.epoch != 1 || !got.assignmentSent || len(got.assignment) != 0 {
		t.Errorf("the second heartbeat got %+v, want epoch 1 and an empty list of partitions", got)
	}

	server.topics.create("later-topic", 3, false)
	later, _ := server.topics.get("later-topic")

	if got := ask([]byte{0, 0, 0, 1}, withTopic); got.errorCode != errorNone || got.epoch != 2 ||
		!sameAssignment(got.assignment, []sharedTopic{{id: later.id, partitions: []int32{0, 1, 2}}}) {
		t.Errorf("the heartbeat after the topic was created got %+v, want epoch 2 and the topic's 3 partitions", got)
	}
	// Now that it has partitions, it stops sending the topic.
	if got := ask([]byte{0, 0, 0, 2}, withoutTopics); got.errorCode != errorNone || got.epoch != 2 || got.assignmentSent {
		t.Errorf("the next heartbeat got %+v, want epoch 2 and no partitions", got)
	}
	// It leaves when its program closes it.
	if got := ask([]byte{0xff, 0xff, 0xff, 0xff}, withoutTopics); got.errorCode != errorNone || got.epoch != -1 || got.assignmentSent {
		t.Errorf("leaving got %+v, want epoch -1", got)
	}
	if len(server.groups.shareGroups) != 0 {
		t.Errorf("the member is still in its group")
	}
}

// ---- over a real TCP connection ----

// The whole life of a member: it joins, sends a heartbeat, another member
// joins, it is moved to the new epoch, and it leaves.
func TestAShareConsumerJoinsAndLeavesOverTCP(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	server.topics.create("orders", 3, false)
	orders, _ := server.topics.get("orders")
	all := []sharedTopic{{id: orders.id, partitions: []int32{0, 1, 2}}}

	ana := connect(t, server.Addr())
	ben := connect(t, server.Addr())
	ask := func(who string, epoch int32, sendTopics bool, topics ...string) decodedShareHeartbeat {
		conn := ana
		if who == "ben" {
			conn = ben
		}
		send(t, conn, shareHeartbeatRequest("workers", who, epoch, sendTopics, topics...))
		return decodeShareHeartbeat(t, receive(t, conn))
	}

	joined := ask("ana", 0, true, "orders")
	if joined.errorCode != errorNone || joined.memberID != "ana" || joined.epoch != 1 || joined.intervalMs != 5000 || !sameAssignment(joined.assignment, all) {
		t.Fatalf("ana joined and got %+v", joined)
	}
	if beat := ask("ana", 1, false); beat.errorCode != errorNone || beat.epoch != 1 || beat.assignmentSent {
		t.Errorf("ana's heartbeat got %+v, want epoch 1 and no partitions", beat)
	}

	if joined := ask("ben", 0, true, "orders"); joined.errorCode != errorNone || joined.epoch != 2 || !sameAssignment(joined.assignment, all) {
		t.Errorf("ben joined and got %+v", joined)
	}
	if beat := ask("ana", 1, false); beat.errorCode != errorNone || beat.epoch != 2 || beat.assignmentSent {
		t.Errorf("ana's heartbeat after ben joined got %+v, want epoch 2 and no partitions", beat)
	}

	if left := ask("ana", -1, false); left.errorCode != errorNone || left.memberID != "ana" || left.epoch != -1 || left.intervalMs != 0 || left.assignmentSent {
		t.Errorf("ana left and got %+v", left)
	}
	if beat := ask("ana", 2, false); beat.errorCode != errorUnknownMemberID || beat.memberID != "" {
		t.Errorf("ana's heartbeat after leaving got %+v, want error code %d", beat, errorUnknownMemberID)
	}
	if beat := ask("ben", 2, false); beat.errorCode != errorNone || beat.epoch != 3 {
		t.Errorf("ben's heartbeat after ana left got %+v, want epoch 3", beat)
	}
}

// Clients decide what to send by what the broker says it understands.
func TestApiVersionsOffersShareGroupHeartbeat(t *testing.T) {
	api, found := findAPI(apiKeyShareGroupHeartbeat)
	if !found || api.minVersion != 1 || api.maxVersion != 1 {
		t.Errorf("ShareGroupHeartbeat is offered as %+v (found: %v), want version 1 only", api, found)
	}
}
