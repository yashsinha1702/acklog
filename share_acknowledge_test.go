package main

import (
	"bytes"
	"reflect"
	"slices"
	"testing"
	"time"
)

// ---- helpers ----

// shareAcknowledgeBytes builds a ShareAcknowledge request. The partitions
// are named like in the tests of ShareFetch, with of.
func shareAcknowledgeBytes(group, member string, epoch int32, partitions ...testSharePartition) []byte {
	w := newRequestFor(apiKeyShareAcknowledge, 1, 7)
	w.string(group)
	w.string(member)
	w.int32(epoch)

	// One topic entry for every partition, which is allowed.
	w.arrayLength(len(partitions))
	for _, p := range partitions {
		w.uuid(p.topic)
		w.arrayLength(1)
		w.int32(p.index)
		w.arrayLength(len(p.acks))
		for _, ack := range p.acks {
			w.int64(ack.first)
			w.int64(ack.last)
			w.arrayLength(len(ack.types))
			for _, what := range ack.types {
				w.int8(what)
			}
			w.noTaggedFields()
		}
		w.noTaggedFields()
		w.noTaggedFields()
	}
	w.noTaggedFields()
	return w.buf
}

type decodedShareAcknowledge struct {
	errorCode    int16
	errorMessage string
	topics       int // how many topic entries the response has
	partitions   []decodedAcknowledgedPartition
}

type decodedAcknowledgedPartition struct {
	topic     topicID
	index     int32
	errorCode int16
}

// errorOf returns the error code that the answer has for a partition. It
// fails the test if the answer does not mention the partition.
func (d decodedShareAcknowledge) errorOf(t *testing.T, topic *topic, index int32) int16 {
	t.Helper()
	for _, p := range d.partitions {
		if p.topic == topic.id && p.index == index {
			return p.errorCode
		}
	}
	t.Errorf("the answer says nothing about partition %d", index)
	return -1
}

func decodeShareAcknowledge(t *testing.T, response []byte) decodedShareAcknowledge {
	t.Helper()
	r := &reader{buf: response, flexible: true}
	if correlationID := r.int32(); correlationID != 7 {
		t.Fatalf("correlation ID is %d, want 7", correlationID)
	}
	r.skipTaggedFields() // the header's
	if throttle := r.int32(); throttle != 0 {
		t.Errorf("throttle time is %d, want 0", throttle)
	}

	var decoded decodedShareAcknowledge
	decoded.errorCode = r.int16()
	decoded.errorMessage = r.string()

	decoded.topics = r.arrayLength()
	seen := make(map[topicID]bool)
	for i := 0; i < decoded.topics; i++ {
		topic := topicID(r.uuid())
		if seen[topic] {
			t.Errorf("topic %s has two entries in the response", topic)
		}
		seen[topic] = true

		partitions := r.arrayLength()
		if partitions < 1 {
			t.Errorf("topic %s is in the response with %d partitions", topic, partitions)
		}
		for j := 0; j < partitions; j++ {
			p := decodedAcknowledgedPartition{topic: topic, index: r.int32(), errorCode: r.int16()}
			if message := r.string(); message != "" {
				t.Errorf("partition %d has the error message %q, want none", p.index, message)
			}
			if leader, epoch := r.int32(), r.int32(); leader != -1 || epoch != -1 {
				t.Errorf("partition %d: leader %d at epoch %d, want that it says nothing about that (-1 and -1)", p.index, leader, epoch)
			}
			r.skipTaggedFields() // the leader's
			r.skipTaggedFields()
			decoded.partitions = append(decoded.partitions, p)
		}
		r.skipTaggedFields()
	}

	if endpoints := r.arrayLength(); endpoints != 0 {
		t.Errorf("the response lists %d brokers that partitions moved to, want none", endpoints)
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

// shareAcknowledge sends a ShareAcknowledge request and returns the decoded
// answer.
func shareAcknowledge(t *testing.T, server *Server, group, member string, epoch int32, partitions ...testSharePartition) decodedShareAcknowledge {
	t.Helper()
	response, err := server.handleRequest(shareAcknowledgeBytes(group, member, epoch, partitions...))
	if err != nil {
		t.Fatalf("ShareAcknowledge: %v", err)
	}
	return decodeShareAcknowledge(t, response)
}

// stateOf draws what a share group knows about a partition, see picture in
// share_partitions_test.go.
func stateOf(server *Server, group string, topic *topic, index int32) string {
	server.shares.mu.Lock()
	defer server.shares.mu.Unlock()
	return picture(server.shares.partitionFor(group, topicPartition{topic, index}))
}

// ---- the formats, byte by byte ----

func TestShareAcknowledgeBytes(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	request := slices.Concat([]byte{
		0, 79, // api key: ShareAcknowledge
		0, 1, // api version 1
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID (in the old style, as always)
		0, // header: no tagged fields

		8, 'w', 'o', 'r', 'k', 'e', 'r', 's', // group: "workers"
		4, 'a', 'n', 'a', // member ID: "ana"
		0, 0, 0, 1, // session epoch 1
		2, // topics: 1
	}, orders.id[:], []byte{
		2,          // ...partitions: 1
		0, 0, 0, 0, // ......partition 0
		3,                      // ......acknowledgements: 2
		0, 0, 0, 0, 0, 0, 0, 0, // .........from offset 0
		0, 0, 0, 0, 0, 0, 0, 0, // .........to offset 0
		2, 1, // .........one thing to say about all of them: 1, "processed"
		0,                      // .........no tagged fields
		0, 0, 0, 0, 0, 0, 0, 1, // .........from offset 1
		0, 0, 0, 0, 0, 0, 0, 2, // .........to offset 2
		3, 3, 2, // .........one thing each: 3, "cannot be processed", and 2, "give it to someone else"
		0, // .........no tagged fields
		0, // ......no tagged fields
		0, // ...no tagged fields
		0, // no tagged fields
	})
	got, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("handleRequest: %v", err)
	}

	want := slices.Concat([]byte{
		0, 0, 0, 7, // correlation ID
		0, // header: no tagged fields

		0, 0, 0, 0, // throttle time
		0, 0, // error code: none
		0, // error message: none
		2, // topics: 1
	}, orders.id[:], []byte{
		2,          // ...partitions: 1
		0, 0, 0, 0, // ......partition 0
		0, 0, // ......error code: none, the acknowledgements were taken in
		0,                  // ......error message: none
		255, 255, 255, 255, // ......the broker that leads now: -1, nothing about that
		255, 255, 255, 255, // ......and its leader epoch: the same
		0, // ......no tagged fields
		0, // ......no tagged fields
		0, // ...no tagged fields
		1, // brokers that partitions moved to: 0
		0, // no tagged fields
	})
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}

	// Offsets 0 and 1 are done, offset 2 is free again.
	if got := stateOf(server, "workers", orders, 0); got != "2|." {
		t.Errorf("the partition is %q, want %q", got, "2|.")
	}
}

func TestShareAcknowledgeBytesOfARefusal(t *testing.T) {
	server := newTestServer(t)

	// A request for a session that does not exist.
	got, err := server.handleRequest([]byte{
		0, 79, // api key: ShareAcknowledge
		0, 1, // api version 1
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, // header: no tagged fields

		8, 'w', 'o', 'r', 'k', 'e', 'r', 's', // group: "workers"
		4, 'a', 'n', 'a', // member ID: "ana"
		0, 0, 0, 5, // session epoch 5
		1, // topics: 0
		0, // no tagged fields
	})
	if err != nil {
		t.Fatalf("handleRequest: %v", err)
	}

	message := "the member has no share session (any more); open one with epoch 0"
	want := slices.Concat([]byte{
		0, 0, 0, 7, // correlation ID
		0, // header: no tagged fields

		0, 0, 0, 0, // throttle time
		0, 122, // error code: SHARE_SESSION_NOT_FOUND
		byte(len(message) + 1), // error message
	}, []byte(message), []byte{
		1, // topics: 0
		1, // brokers that partitions moved to: 0
		0, // no tagged fields
	})
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// ---- taking in acknowledgements ----

func TestShareAcknowledgeTakesInWhatBecameOfMessages(t *testing.T) {
	server, orders := serverWithOrders(t, 4)
	produceTo(t, server, "orders", 1, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1)))

	// Partition 0: one processed, one given back, one rejected, one not
	// mentioned. Partition 1: all processed.
	answer := shareAcknowledge(t, server, "workers", "ana", 1,
		of(orders, 0, one(0, 0, ackAccept), one(1, 1, ackRelease), one(2, 2, ackReject)),
		of(orders, 1, one(0, 2, ackAccept)))
	if answer.errorCode != errorNone || len(answer.partitions) != 2 || answer.topics != 1 {
		t.Fatalf("error %d, %d partitions in %d topics; want no error and both partitions of the one topic",
			answer.errorCode, len(answer.partitions), answer.topics)
	}
	for index := int32(0); index <= 1; index++ {
		if code := answer.errorOf(t, orders, index); code != errorNone {
			t.Errorf("partition %d: error %d", index, code)
		}
	}
	if got := stateOf(server, "workers", orders, 0); got != "1|.xa" {
		t.Errorf("partition 0 is %q, want %q", got, "1|.xa")
	}
	if got := stateOf(server, "workers", orders, 1); got != "3|" {
		t.Errorf("partition 1 is %q, want %q", got, "3|")
	}

	// The message that was given back is handed out again, to anyone.
	answerToBo := shareFetch(t, server, 2, shareFetchFor("workers", "bo", 0, of(orders, 0)))
	expectLocked(t, answerToBo, orders, 0, lockedRange{first: 1, last: 1, deliveries: 2})
}

// What goes wrong in one partition is that partition's business.
func TestShareAcknowledgeReportsEveryPartitionOnItsOwn(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	produceTo(t, server, "orders", 1, 3)
	produceTo(t, server, "orders", 2, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1), of(orders, 2)))

	answer := shareAcknowledge(t, server, "workers", "ana", 1,
		of(orders, 0, one(0, 0, ackAccept), one(7, 7, ackAccept)), // offset 7 was never handed out
		of(orders, 1, one(0, 2, 9)),                               // 9 says nothing
		of(orders, 2, one(0, 2, ackAccept)))
	if answer.errorCode != errorNone {
		t.Fatalf("the whole request was refused: error %d", answer.errorCode)
	}
	if code := answer.errorOf(t, orders, 0); code != errorInvalidRecordState {
		t.Errorf("partition 0: error %d, want %d", code, errorInvalidRecordState)
	}
	if code := answer.errorOf(t, orders, 1); code != errorInvalidRequest {
		t.Errorf("partition 1: error %d, want %d", code, errorInvalidRequest)
	}
	if code := answer.errorOf(t, orders, 2); code != errorNone {
		t.Errorf("partition 2: error %d", code)
	}

	// All or nothing, for each partition.
	for index, want := range []string{"0|aaa", "0|aaa", "3|"} {
		if got := stateOf(server, "workers", orders, int32(index)); got != want {
			t.Errorf("partition %d is %q, want %q", index, got, want)
		}
	}
}

func TestShareAcknowledgeOfPartitionsThatDoNotExist(t *testing.T) {
	server, orders := serverWithOrders(t, 2)
	noSuchTopic := &topic{id: topicID{1, 2, 3}}
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	// With something to acknowledge and without.
	answer := shareAcknowledge(t, server, "workers", "ana", 1,
		of(noSuchTopic, 0, one(0, 0, ackAccept)), of(noSuchTopic, 1),
		of(orders, 3, one(0, 0, ackAccept)), of(orders, -1),
		of(orders, 0, one(0, 1, ackAccept)))
	if answer.errorCode != errorNone || len(answer.partitions) != 5 || answer.topics != 2 {
		t.Fatalf("error %d, %d partitions in %d topics; want no error, 5 partitions in 2 topics",
			answer.errorCode, len(answer.partitions), answer.topics)
	}
	for _, index := range []int32{0, 1} {
		if code := answer.errorOf(t, noSuchTopic, index); code != errorUnknownTopicID {
			t.Errorf("partition %d of a topic that does not exist: error %d, want %d", index, code, errorUnknownTopicID)
		}
	}
	for _, index := range []int32{3, -1} {
		if code := answer.errorOf(t, orders, index); code != errorUnknownTopicOrPartition {
			t.Errorf("partition %d of a topic with 3: error %d, want %d", index, code, errorUnknownTopicOrPartition)
		}
	}
	// The partition that does exist is served as usual.
	if code := answer.errorOf(t, orders, 0); code != errorNone {
		t.Errorf("the partition that exists: error %d", code)
	}
	if got := stateOf(server, "workers", orders, 0); got != "2|" {
		t.Errorf("the partition is %q, want %q", got, "2|")
	}
}

// The answer has an entry for every partition that the request names, also
// one without acknowledgements. A real client takes a missing entry for a
// refusal.
func TestShareAcknowledgeAnswersForEveryPartitionItIsAskedAbout(t *testing.T) {
	server, orders := serverWithOrders(t, 4)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1)))

	answer := shareAcknowledge(t, server, "workers", "ana", 1, of(orders, 1), of(orders, 2))
	if len(answer.partitions) != 2 || answer.errorOf(t, orders, 1) != errorNone || answer.errorOf(t, orders, 2) != errorNone {
		t.Errorf("the answer is %+v, want partitions 1 and 2 without errors", answer.partitions)
	}
	// Being asked about a partition is no reason to start keeping track of
	// it. The group has never taken a message from partition 2.
	if _, kept := server.shares.partitions[sharedPartitionKey{"workers", orders.id, 2}]; kept {
		t.Error("the broker keeps track of partition 2 for the group now")
	}

	// A partition that is named more than once is one entry, and what is
	// said about it in different places is one set of acknowledgements.
	answer = shareAcknowledge(t, server, "workers", "ana", 2,
		of(orders, 0, one(0, 1, ackAccept)), of(orders, 0), of(orders, 0, one(3, 3, ackAccept)), of(orders, 0, one(2, 2, ackRelease)))
	if len(answer.partitions) != 1 || answer.errorOf(t, orders, 0) != errorNone {
		t.Errorf("the answer is %+v, want one entry for partition 0 without an error", answer.partitions)
	}
	if got := stateOf(server, "workers", orders, 0); got != "2|.x" {
		t.Errorf("the partition is %q, want %q", got, "2|.x")
	}

	// All or nothing holds for the set: the second entry is wrong, so the
	// first is not taken in either.
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 3))
	answer = shareAcknowledge(t, server, "workers", "ana", 4, of(orders, 0, one(2, 2, ackAccept)), of(orders, 0, one(2, 2, ackAccept)))
	if code := answer.errorOf(t, orders, 0); code != errorInvalidRecordState {
		t.Errorf("the same message acknowledged in two entries: error %d, want %d", code, errorInvalidRecordState)
	}
	if got := stateOf(server, "workers", orders, 0); got != "2|ax" {
		t.Errorf("the partition is %q, want %q", got, "2|ax")
	}
}

// When more than one thing is wrong with what a request says about a
// partition, the consumer is told about the first, in the order it wrote
// them.
func TestShareAcknowledgeReportsTheFirstThingThatIsWrong(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))
	neverHandedOut := one(7, 7, ackAccept) // refused with "not yours to acknowledge"
	makesNoSense := one(2, 1, ackAccept)   // refused with "invalid request": it ends before it starts

	answer := shareAcknowledge(t, server, "workers", "ana", 1, of(orders, 0, one(0, 0, ackAccept), neverHandedOut, makesNoSense))
	if code := answer.errorOf(t, orders, 0); code != errorInvalidRecordState {
		t.Errorf("error %d, want %d", code, errorInvalidRecordState)
	}
	answer = shareAcknowledge(t, server, "workers", "ana", 2, of(orders, 0, one(0, 0, ackAccept), makesNoSense, neverHandedOut))
	if code := answer.errorOf(t, orders, 0); code != errorInvalidRequest {
		t.Errorf("error %d, want %d", code, errorInvalidRequest)
	}
	if got := stateOf(server, "workers", orders, 0); got != "0|aaa" {
		t.Errorf("the partition is %q, want %q: nothing taken in", got, "0|aaa")
	}
}

func TestShareAcknowledgeAfterTheLockRanOut(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	now := time.Now()
	server.shares.now = func() time.Time { return now }
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	now = now.Add(shareLockTime - time.Millisecond)
	if code := shareAcknowledge(t, server, "workers", "ana", 1, of(orders, 0, one(0, 0, ackAccept))).errorOf(t, orders, 0); code != errorNone {
		t.Errorf("acknowledging in time: error %d", code)
	}
	now = now.Add(time.Millisecond)
	if code := shareAcknowledge(t, server, "workers", "ana", 2, of(orders, 0, one(1, 2, ackAccept))).errorOf(t, orders, 0); code != errorInvalidRecordState {
		t.Errorf("acknowledging too late: error %d, want %d", code, errorInvalidRecordState)
	}
	if got := stateOf(server, "workers", orders, 0); got != "1|.." {
		t.Errorf("the partition is %q, want %q", got, "1|..")
	}
}

// ---- the share session ----

// ShareFetch and ShareAcknowledge are counted together: whichever comes, it
// has to carry the next epoch of the session.
func TestShareAcknowledgeIsCountedWithShareFetch(t *testing.T) {
	server, orders := serverWithOrders(t, 6)
	fetch := func(epoch int32) decodedShareFetch {
		request := shareFetchFor("workers", "ana", epoch, of(orders, 0))
		request.maxRecords = 1
		return shareFetch(t, server, 1, request)
	}
	acknowledge := func(epoch int32, offset int64) decodedShareAcknowledge {
		return shareAcknowledge(t, server, "workers", "ana", epoch, of(orders, 0, one(offset, offset, ackAccept)))
	}

	expectLocked(t, fetch(0), orders, 0, lockedRange{first: 0, last: 0, deliveries: 1})
	if answer := acknowledge(1, 0); answer.errorCode != errorNone {
		t.Fatalf("ShareAcknowledge with epoch 1: error %d (%s)", answer.errorCode, answer.errorMessage)
	}
	expectLocked(t, fetch(2), orders, 0, lockedRange{first: 1, last: 1, deliveries: 1})
	expectLocked(t, fetch(3), orders, 0, lockedRange{first: 2, last: 2, deliveries: 1})
	if answer := acknowledge(4, 1); answer.errorCode != errorNone {
		t.Fatalf("ShareAcknowledge with epoch 4: error %d (%s)", answer.errorCode, answer.errorMessage)
	}
	if answer := acknowledge(5, 2); answer.errorCode != errorNone {
		t.Fatalf("ShareAcknowledge with epoch 5: error %d (%s)", answer.errorCode, answer.errorMessage)
	}

	// The session expects 6 now. Anything else is refused, and its
	// acknowledgements are not taken in.
	expectLocked(t, fetch(6), orders, 0, lockedRange{first: 3, last: 3, deliveries: 1})
	for _, epoch := range []int32{6, 5, 1, 8, 99, -2} {
		answer := acknowledge(epoch, 3)
		if answer.errorCode != errorInvalidShareSessionEpoch || answer.errorMessage == "" || len(answer.partitions) != 0 {
			t.Errorf("epoch %d when 7 is expected: error %d (%q) and %d partitions; want error %d, a message and no partitions",
				epoch, answer.errorCode, answer.errorMessage, len(answer.partitions), errorInvalidShareSessionEpoch)
		}
	}
	if got := stateOf(server, "workers", orders, 0); got != "3|a" {
		t.Errorf("the partition is %q, want %q", got, "3|a")
	}

	// A refused request does not count: 7 is still the next, for either
	// kind of request.
	if answer := acknowledge(7, 3); answer.errorCode != errorNone {
		t.Errorf("ShareAcknowledge with epoch 7 after refused requests: error %d", answer.errorCode)
	}
	if answer := fetch(7); answer.errorCode != errorInvalidShareSessionEpoch {
		t.Errorf("ShareFetch with epoch 7 again: error %d, want %d", answer.errorCode, errorInvalidShareSessionEpoch)
	}
	expectLocked(t, fetch(8), orders, 0, lockedRange{first: 4, last: 4, deliveries: 1})
}

// A session is a list of partitions to take messages from, and it is opened
// by asking for messages.
func TestShareAcknowledgeCannotOpenASession(t *testing.T) {
	server, orders := serverWithOrders(t, 3)

	answer := shareAcknowledge(t, server, "workers", "ana", 0, of(orders, 0))
	if answer.errorCode != errorInvalidShareSessionEpoch || answer.errorMessage == "" || len(answer.partitions) != 0 {
		t.Errorf("error %d (%q) and %d partitions; want error %d, a message and no partitions",
			answer.errorCode, answer.errorMessage, len(answer.partitions), errorInvalidShareSessionEpoch)
	}
	if sessions := len(server.shares.sessions); sessions != 0 {
		t.Errorf("the refused request left %d sessions behind", sessions)
	}

	// With a session that is there, epoch 0 is refused just the same. It
	// does not start the session again, and takes nothing in.
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 1))
	answer = shareAcknowledge(t, server, "workers", "ana", 0, of(orders, 0, one(0, 2, ackAccept)))
	if answer.errorCode != errorInvalidShareSessionEpoch {
		t.Errorf("epoch 0 with a session: error %d, want %d", answer.errorCode, errorInvalidShareSessionEpoch)
	}
	if got := stateOf(server, "workers", orders, 0); got != "0|aaa" {
		t.Errorf("the partition is %q, want %q", got, "0|aaa")
	}
	if answer := shareAcknowledge(t, server, "workers", "ana", 2, of(orders, 0, one(0, 2, ackAccept))); answer.errorCode != errorNone {
		t.Errorf("the session's next request, epoch 2: error %d", answer.errorCode)
	}
}

func TestShareAcknowledgeRequestsThatAreRefused(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))
	all := of(orders, 0, one(0, 2, ackAccept))

	cases := []struct {
		what          string
		group, member string
		epoch         int32
		want          int16
	}{
		{"no group", "", "ana", 1, errorInvalidRequest},
		{"no member", "workers", "", 1, errorInvalidRequest},
		{"a member without a session", "workers", "bo", 1, errorShareSessionNotFound},
		{"a group without that session", "auditors", "ana", 1, errorShareSessionNotFound},
		{"closing a session that is not there", "workers", "bo", closeSessionEpoch, errorShareSessionNotFound},
		{"opening a session", "workers", "bo", 0, errorInvalidShareSessionEpoch},
		{"an epoch from the future", "workers", "ana", 2, errorInvalidShareSessionEpoch},
		{"an epoch that makes no sense", "workers", "ana", -7, errorInvalidShareSessionEpoch},
	}
	for _, c := range cases {
		answer := shareAcknowledge(t, server, c.group, c.member, c.epoch, all)
		if answer.errorCode != c.want || answer.errorMessage == "" || len(answer.partitions) != 0 {
			t.Errorf("%s: error %d (%q) and %d partitions; want error %d, a message and no partitions",
				c.what, answer.errorCode, answer.errorMessage, len(answer.partitions), c.want)
		}
	}

	// None of that has touched Ana's session or her messages.
	if got := stateOf(server, "workers", orders, 0); got != "0|aaa" {
		t.Errorf("the partition is %q, want %q", got, "0|aaa")
	}
	if answer := shareAcknowledge(t, server, "workers", "ana", 1, all); answer.errorCode != errorNone || answer.errorOf(t, orders, 0) != errorNone {
		t.Errorf("Ana's own next request: %+v", answer)
	}
}

// Which partitions a session takes messages from is ShareFetch's business.
func TestShareAcknowledgeLeavesThePartitionsOfTheSessionAlone(t *testing.T) {
	server, orders := serverWithOrders(t, 2)
	produceTo(t, server, "orders", 1, 2)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	// Partition 1 exists, and the session does not have it. Nothing of it
	// is locked for Ana, so there is nothing for her to acknowledge there.
	answer := shareAcknowledge(t, server, "workers", "ana", 1, of(orders, 1, one(0, 0, ackAccept)), of(orders, 2))
	if code := answer.errorOf(t, orders, 1); code != errorInvalidRecordState {
		t.Errorf("a partition that is not in the session: error %d, want %d", code, errorInvalidRecordState)
	}
	session := server.shares.sessions[sessionKey{"workers", "ana"}]
	if !reflect.DeepEqual(session.partitions, []topicPartition{{orders, 0}}) {
		t.Errorf("the session has the partitions %v, want only partition 0", session.partitions)
	}

	// And the next ShareFetch still takes from partition 0 only.
	answerToFetch := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 2, of(orders, 0, one(0, 1, ackAccept))))
	if len(answerToFetch.partitions) != 1 || answerToFetch.partition(orders, 1) != nil {
		t.Errorf("the next ShareFetch answers about %d partitions, want only partition 0", len(answerToFetch.partitions))
	}
}

// ---- closing a session ----

func TestShareAcknowledgeClosesASession(t *testing.T) {
	server, orders := serverWithOrders(t, 6)
	produceTo(t, server, "orders", 1, 2)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1)).with(func(f *testShareFetch) { f.maxRecords = 6 }))
	if got := stateOf(server, "workers", orders, 0) + " " + stateOf(server, "workers", orders, 1); got != "0|aaaaaa 0|" {
		t.Fatalf("before closing, the partitions are %q", got)
	}
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 1))

	// The last request says what became of four messages: three are
	// processed, one cannot be. The rest goes back to the group.
	answer := shareAcknowledge(t, server, "workers", "ana", closeSessionEpoch,
		of(orders, 0, one(0, 2, ackAccept), one(3, 3, ackReject)))
	if answer.errorCode != errorNone || answer.errorOf(t, orders, 0) != errorNone || len(answer.partitions) != 1 {
		t.Errorf("the answer is %+v, want no error and one partition", answer)
	}
	if got := stateOf(server, "workers", orders, 0); got != "4|.." {
		t.Errorf("partition 0 is %q, want %q", got, "4|..")
	}
	if got := stateOf(server, "workers", orders, 1); got != "0|.." {
		t.Errorf("partition 1 is %q, want %q", got, "0|..")
	}
	if sessions := len(server.shares.sessions); sessions != 0 {
		t.Errorf("%d sessions are left", sessions)
	}

	// The session is gone, for both kinds of request.
	if answer := shareAcknowledge(t, server, "workers", "ana", 3); answer.errorCode != errorShareSessionNotFound {
		t.Errorf("ShareAcknowledge after the closing one: error %d, want %d", answer.errorCode, errorShareSessionNotFound)
	}
	if answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 3)); answer.errorCode != errorShareSessionNotFound {
		t.Errorf("ShareFetch after the closing one: error %d, want %d", answer.errorCode, errorShareSessionNotFound)
	}
}

// What a real client sends when its program has nothing left to say: a
// closing request without partitions. Its answer has none either.
func TestShareAcknowledgeClosesASessionWithNothingToSay(t *testing.T) {
	server, orders := serverWithOrders(t, 3)

	// A session can be closed whatever epoch it is at: the closing request
	// is not counted like the others.
	for earlier := int32(0); earlier < 3; earlier++ {
		shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))
		for epoch := int32(1); epoch <= earlier; epoch++ {
			shareFetch(t, server, 1, shareFetchFor("workers", "ana", epoch))
		}
		answer := shareAcknowledge(t, server, "workers", "ana", closeSessionEpoch)
		if answer.errorCode != errorNone || answer.topics != 0 {
			t.Errorf("error %d and %d topics, want an empty answer", answer.errorCode, answer.topics)
		}
		if got := stateOf(server, "workers", orders, 0); got != "0|..." {
			t.Errorf("the partition is %q, want %q: everything given back", got, "0|...")
		}
	}
}

// A closing request with an acknowledgement that is refused still closes the
// session. The consumer is going away either way.
func TestShareAcknowledgeClosesASessionEvenIfAnAcknowledgementIsRefused(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	answer := shareAcknowledge(t, server, "workers", "ana", closeSessionEpoch, of(orders, 0, one(0, 5, ackAccept)))
	if answer.errorCode != errorNone || answer.errorOf(t, orders, 0) != errorInvalidRecordState {
		t.Errorf("the answer is %+v, want the partition's error %d", answer, errorInvalidRecordState)
	}
	if got := stateOf(server, "workers", orders, 0); got != "0|..." {
		t.Errorf("the partition is %q, want %q", got, "0|...")
	}
	if sessions := len(server.shares.sessions); sessions != 0 {
		t.Errorf("%d sessions are left", sessions)
	}
}

// ---- consumers that wait ----

func TestAWaitingConsumerGetsAMessageGivenBackWithShareAcknowledge(t *testing.T) {
	server, orders := serverWithOrders(t, 2)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	done := shareFetchLater(server, 2, waiting(shareFetchFor("workers", "bo", 0, of(orders, 0))))
	expectStillWaiting(t, done)

	shareAcknowledge(t, server, "workers", "ana", 1, of(orders, 0, one(1, 1, ackRelease)))
	answer := expectAnswer(t, done)
	expectLocked(t, answer, orders, 0, lockedRange{first: 1, last: 1, deliveries: 2})
}

func TestAWaitingConsumerGetsTheMessagesOfASessionClosedWithShareAcknowledge(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	done := shareFetchLater(server, 2, waiting(shareFetchFor("workers", "bo", 0, of(orders, 0))))
	expectStillWaiting(t, done)

	// Ana closes, and says that the first message is processed.
	shareAcknowledge(t, server, "workers", "ana", closeSessionEpoch, of(orders, 0, one(0, 0, ackAccept)))
	answer := expectAnswer(t, done)
	expectLocked(t, answer, orders, 0, lockedRange{first: 1, last: 2, deliveries: 2})
}

// ---- over a real TCP connection ----

// A consumer closes the way a real client does: its last request says what
// became of some messages, and then its connection ends. The session is gone
// by then, and the connection ending must not disturb anything.
func TestAConsumerClosesWithShareAcknowledgeAndDisconnects(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	server.topics.create("orders", 1, false)
	orders, _ := server.topics.get("orders")
	produceTo(t, server, "orders", 0, 4)

	ana := connect(t, server.Addr())
	send(t, ana, shareFetchFor("workers", "ana", 0, of(orders, 0)).bytes())
	expectLocked(t, receiveShareFetch(t, ana), orders, 0, lockedRange{first: 0, last: 3, deliveries: 1})

	bo := connect(t, server.Addr())
	send(t, bo, waiting(shareFetchFor("workers", "bo", 0, of(orders, 0))).bytes())
	time.Sleep(100 * time.Millisecond) // Bo's request is waiting now

	// Ana: the first two are processed, and that is all.
	send(t, ana, shareAcknowledgeBytes("workers", "ana", closeSessionEpoch, of(orders, 0, one(0, 1, ackAccept))))
	response, err := readFrame(ana)
	if err != nil {
		t.Fatalf("reading Ana's answer: %v", err)
	}
	if answer := decodeShareAcknowledge(t, response); answer.errorCode != errorNone || answer.errorOf(t, orders, 0) != errorNone {
		t.Errorf("Ana's answer is %+v", answer)
	}

	// Bo is handed the two that she did not mention, at once.
	expectLocked(t, receiveShareFetch(t, bo), orders, 0, lockedRange{first: 2, last: 3, deliveries: 2})

	// Ana's connection ends. Bo's messages stay Bo's.
	ana.Close()
	time.Sleep(100 * time.Millisecond)
	if got := stateOf(server, "workers", orders, 0); got != "2|bb" {
		t.Errorf("the partition is %q, want %q", got, "2|bb")
	}
	send(t, bo, shareAcknowledgeBytes("workers", "bo", 1, of(orders, 0, one(2, 3, ackAccept))))
	if response, err = readFrame(bo); err != nil {
		t.Fatalf("reading Bo's answer: %v", err)
	}
	if answer := decodeShareAcknowledge(t, response); answer.errorCode != errorNone || answer.errorOf(t, orders, 0) != errorNone {
		t.Errorf("Bo's answer is %+v", answer)
	}
	if got := stateOf(server, "workers", orders, 0); got != "4|" {
		t.Errorf("the partition is %q, want %q", got, "4|")
	}
}

// ---- reading requests ----

// These requests were recorded from librdkafka 2.16.0: a share consumer
// whose program calls commit_sync and then closes, and one that acknowledges
// message by message and closes. Only the topic ID and the correlation ID are
// the test's own. The answers are compared byte for byte with the ones that
// acklog gave at the time, which the client took without complaint.
func TestShareAcknowledgeRequestsOfARealClient(t *testing.T) {
	server, orders := serverWithOrders(t, 5)
	server.topics.create("payments", 1, false)
	payments, _ := server.topics.get("payments")
	produceTo(t, server, "payments", 0, 6)

	// Every request starts the same way: ShareAcknowledge, version 1,
	// correlation ID 7, the client ID "rdkafka", no tagged fields. Then the
	// group, and the member ID that the client made up.
	header := []byte{0, 79, 0, 1, 0, 0, 0, 7, 0, 7, 'r', 'd', 'k', 'a', 'f', 'k', 'a', 0}
	group := append([]byte{22}, "share-ack-sync-f89409"...)
	member := append([]byte{23}, "gW7vm1jtQRKXHiLWYyH4ZQ"...)

	// What the broker answers when all went well for partition 0 of a topic:
	// no error for the request, no error for the partition, and nothing about
	// another broker.
	allWell := func(topic *topic) []byte {
		return slices.Concat([]byte{0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 2}, topic.id[:],
			[]byte{2, 0, 0, 0, 0, 0, 0, 0, 255, 255, 255, 255, 255, 255, 255, 255, 0, 0, 0, 1, 0})
	}
	// And the answer to a request that named no partitions.
	nothingToSay := []byte{0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0}

	ask := func(want []byte, parts ...[]byte) {
		t.Helper()
		got, err := server.handleRequestOn(1, slices.Concat(parts...))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("got  %v\nwant %v", got, want)
		}
	}

	// The consumer has been handed five messages. commit_sync says that all
	// five are processed: one acknowledgement for offsets 0 to 4, of type 1.
	shareFetch(t, server, 1, shareFetchFor("share-ack-sync-f89409", "gW7vm1jtQRKXHiLWYyH4ZQ", 0, of(orders, 0)))
	ask(allWell(orders), header, group, member, []byte{0, 0, 0, 1}, []byte{2}, orders.id[:], []byte{
		2,          // partitions: 1
		0, 0, 0, 0, // ...partition 0
		2,                      // ...acknowledgements: 1
		0, 0, 0, 0, 0, 0, 0, 0, // ......from offset 0
		0, 0, 0, 0, 0, 0, 0, 4, // ......to offset 4
		2, 1, // ......one type for all of them: 1, "processed"
		0, // ......no tagged fields
		0, // ...no tagged fields
		0, // no tagged fields
		0, // no tagged fields
	})
	if got := stateOf(server, "share-ack-sync-f89409", orders, 0); got != "5|" {
		t.Errorf("after commit_sync the partition is %q, want %q", got, "5|")
	}

	// Then it closes: epoch -1, and no topics.
	ask(nothingToSay, header, group, member, []byte{255, 255, 255, 255}, []byte{1, 0})
	if sessions := len(server.shares.sessions); sessions != 0 {
		t.Errorf("%d sessions are left after the closing request", sessions)
	}

	// The second consumer acknowledges message by message, and closes with
	// what it has said so far: offsets 0 to 2 processed (type 1), offset 3
	// to be given to someone else (type 2), offset 4 cannot be processed
	// (type 3). It was handed six messages, and says nothing about the last.
	group = append([]byte{26}, "share-ack-explicit-f89409"...)
	member = append([]byte{23}, "xbTTNpI/QMajrFfwooSUmA"...)
	shareFetch(t, server, 1, shareFetchFor("share-ack-explicit-f89409", "xbTTNpI/QMajrFfwooSUmA", 0, of(payments, 0)))
	ask(allWell(payments), header, group, member, []byte{255, 255, 255, 255}, []byte{2}, payments.id[:], []byte{
		2,          // partitions: 1
		0, 0, 0, 0, // ...partition 0
		4,                      // ...acknowledgements: 3
		0, 0, 0, 0, 0, 0, 0, 0, // ......from offset 0
		0, 0, 0, 0, 0, 0, 0, 2, // ......to offset 2
		2, 1, // ......type 1
		0,
		0, 0, 0, 0, 0, 0, 0, 3, // ......offset 3
		0, 0, 0, 0, 0, 0, 0, 3,
		2, 2, // ......type 2
		0,
		0, 0, 0, 0, 0, 0, 0, 4, // ......offset 4
		0, 0, 0, 0, 0, 0, 0, 4,
		2, 3, // ......type 3
		0,
		0, // ...no tagged fields
		0, // no tagged fields
		0, // no tagged fields
	})

	// Offsets 3 and 5 are free for the next consumer, as they were at the
	// time. The others are done.
	if got := stateOf(server, "share-ack-explicit-f89409", payments, 0); got != "3|.x." {
		t.Errorf("after the closing request the partition is %q, want %q", got, "3|.x.")
	}
}

// The parts of a request that acklog does not use are stepped over, not
// tripped over.
func TestShareAcknowledgeStepsOverTaggedFields(t *testing.T) {
	server, orders := serverWithOrders(t, 2)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	tagged := []byte{1, 5, 2, 'h', 'i'} // one tagged field: number 5, two bytes
	w := newRequestFor(apiKeyShareAcknowledge, 1, 7)
	w.string("workers")
	w.string("ana")
	w.int32(1) // session epoch
	w.arrayLength(1)
	w.uuid(orders.id)
	w.arrayLength(1)
	w.int32(0)
	w.arrayLength(2)
	for offset := int64(0); offset <= 1; offset++ {
		w.int64(offset)
		w.int64(offset)
		w.arrayLength(1)
		w.int8(ackAccept)
		w.buf = append(w.buf, tagged...) // after an acknowledgement
	}
	w.buf = append(w.buf, tagged...) // after a partition
	w.buf = append(w.buf, tagged...) // after a topic
	w.buf = append(w.buf, tagged...) // at the end

	response, err := server.handleRequest(w.buf)
	if err != nil {
		t.Fatalf("handleRequest: %v", err)
	}
	if answer := decodeShareAcknowledge(t, response); answer.errorCode != errorNone || answer.errorOf(t, orders, 0) != errorNone {
		t.Errorf("the answer is %+v", answer)
	}
	if got := stateOf(server, "workers", orders, 0); got != "2|" {
		t.Errorf("the partition is %q, want %q", got, "2|")
	}
}

// A request that is cut off anywhere is refused, and never half carried out.
func TestShareAcknowledgeRequestsThatAreCutOff(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	whole := shareAcknowledgeBytes("workers", "ana", 1, of(orders, 0, one(0, 0, ackAccept), one(1, 2, ackRelease)), of(orders, 1))
	for length := 0; length < len(whole); length++ {
		if _, err := server.handleRequest(whole[:length]); err == nil {
			t.Fatalf("the first %d of %d bytes were taken for a whole request", length, len(whole))
		}
	}

	// Nothing has happened to the session or to the messages.
	if session := server.shares.sessions[sessionKey{"workers", "ana"}]; session.epoch != 1 {
		t.Errorf("after the cut-off requests the session expects epoch %d, want 1", session.epoch)
	}
	if got := stateOf(server, "workers", orders, 0); got != "0|aaa" {
		t.Errorf("the partition is %q, want %q", got, "0|aaa")
	}
	if _, err := server.handleRequest(whole); err != nil {
		t.Errorf("the whole request: %v", err)
	}
}

// Like ShareFetch, a request can name far more partitions than a broker has
// and still has to be answered in a time that fits its size.
func TestShareAcknowledgeWithVeryManyPartitions(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))
	const many = 100_000

	partitions := []testSharePartition{of(orders, 0, one(0, 2, ackAccept))}
	for i := 0; i < many; i++ {
		noSuchTopic := topicID{9, byte(i >> 16), byte(i >> 8), byte(i)}
		partitions = append(partitions, testSharePartition{topic: noSuchTopic, index: 0})
		partitions = append(partitions, of(orders, 1)) // the same one, over and over
	}
	request := shareAcknowledgeBytes("workers", "ana", 1, partitions...)

	start := time.Now()
	response, err := server.handleRequest(request)
	if took := time.Since(start); took > 10*time.Second || err != nil {
		t.Errorf("answering took %v (error: %v)", took, err)
	}
	answer := decodeShareAcknowledge(t, response)
	if answer.topics != many+1 || len(answer.partitions) != many+2 {
		t.Errorf("the answer has %d partitions in %d topics, want %d in %d", len(answer.partitions), answer.topics, many+2, many+1)
	}
	if got := stateOf(server, "workers", orders, 0); got != "3|" {
		t.Errorf("the partition is %q, want %q", got, "3|")
	}
}

func TestShareAcknowledgeOnlyInVersion1(t *testing.T) {
	server := newTestServer(t)
	for _, version := range []int16{0, 2, 3} {
		request := newRequest(apiKeyShareAcknowledge, version, 7)
		if _, err := server.handleRequest(request.buf); err == nil {
			t.Errorf("version %d was not refused", version)
		}
	}
}

func TestApiVersionsOffersShareAcknowledge(t *testing.T) {
	api, found := findAPI(apiKeyShareAcknowledge)
	if !found || api.minVersion != 1 || api.maxVersion != 1 || !isFlexible(apiKeyShareAcknowledge, 1) {
		t.Errorf("ShareAcknowledge is offered as %+v (found: %v), want version 1 only, in the flexible format", api, found)
	}
}
