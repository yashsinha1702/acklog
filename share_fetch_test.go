package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// ---- helpers ----

// testSharePartition is one partition in a test's ShareFetch request.
type testSharePartition struct {
	topic topicID
	index int32
	acks  []acknowledgement
}

// testShareFetch is a ShareFetch request that a test puts together.
type testShareFetch struct {
	group, member string
	epoch         int32
	maxWaitMs     int32
	minBytes      int32
	maxBytes      int32
	maxRecords    int32
	partitions    []testSharePartition
	forgotten     []testSharePartition
}

// shareFetchFor starts a ShareFetch request with settings that suit most
// tests: no waiting, and room for everything.
func shareFetchFor(group, member string, epoch int32, partitions ...testSharePartition) testShareFetch {
	return testShareFetch{group: group, member: member, epoch: epoch,
		maxWaitMs: 0, minBytes: 1, maxBytes: 1 << 20, maxRecords: 500, partitions: partitions}
}

// of names a partition of a topic in a request, with what the consumer says
// about messages it was handed from it.
func of(t *topic, index int32, acks ...acknowledgement) testSharePartition {
	return testSharePartition{topic: t.id, index: index, acks: acks}
}

func (f testShareFetch) bytes() []byte {
	w := newRequestFor(apiKeyShareFetch, 1, 7)
	w.string(f.group)
	w.string(f.member)
	w.int32(f.epoch)
	w.int32(f.maxWaitMs)
	w.int32(f.minBytes)
	w.int32(f.maxBytes)
	w.int32(f.maxRecords)
	w.int32(4096) // batch size: acklog has no use for it, so any number that is not the one before will do

	// One topic entry for every partition, which is allowed.
	w.arrayLength(len(f.partitions))
	for _, p := range f.partitions {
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
	w.arrayLength(len(f.forgotten))
	for _, p := range f.forgotten {
		w.uuid(p.topic)
		w.arrayLength(1)
		w.int32(p.index)
		w.noTaggedFields()
	}
	w.noTaggedFields()
	return w.buf
}

type decodedShareFetch struct {
	errorCode    int16
	errorMessage string
	lockMs       int32
	topics       int // how many topic entries the response has
	partitions   []decodedSharePartition
}

type decodedSharePartition struct {
	topic        topicID
	index        int32
	errorCode    int16
	ackErrorCode int16
	batches      []byte
	ranges       []lockedRange
}

// partition returns what the answer says about a partition, or nil if it
// says nothing.
func (d decodedShareFetch) partition(t *topic, index int32) *decodedSharePartition {
	for i := range d.partitions {
		if d.partitions[i].topic == t.id && d.partitions[i].index == index {
			return &d.partitions[i]
		}
	}
	return nil
}

func decodeShareFetch(t testing.TB, response []byte) decodedShareFetch {
	t.Helper()
	r := &reader{buf: response, flexible: true}
	if correlationID := r.int32(); correlationID != 7 {
		t.Fatalf("correlation ID is %d, want 7", correlationID)
	}
	r.skipTaggedFields() // the header's
	if throttle := r.int32(); throttle != 0 {
		t.Errorf("throttle time is %d, want 0", throttle)
	}

	var decoded decodedShareFetch
	decoded.errorCode = r.int16()
	decoded.errorMessage = r.string()
	decoded.lockMs = r.int32()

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
			p := decodedSharePartition{topic: topic, index: r.int32()}
			p.errorCode = r.int16()
			if message := r.string(); message != "" {
				t.Errorf("partition %d has the error message %q, want none", p.index, message)
			}
			p.ackErrorCode = r.int16()
			if message := r.string(); message != "" {
				t.Errorf("partition %d has the acknowledgement error message %q, want none", p.index, message)
			}
			if leader, epoch := r.int32(), r.int32(); leader != -1 || epoch != -1 {
				t.Errorf("partition %d: leader %d at epoch %d, want that it says nothing about that (-1 and -1)", p.index, leader, epoch)
			}
			r.skipTaggedFields()

			lengthPlusOne := r.uvarint()
			if lengthPlusOne == 0 {
				t.Errorf("partition %d has no record batches at all; an empty answer has to carry 0 bytes of them", p.index)
			} else {
				p.batches = r.take(int(lengthPlusOne - 1))
			}

			ranges := r.arrayLength()
			for k := 0; k < ranges; k++ {
				p.ranges = append(p.ranges, lockedRange{first: r.int64(), last: r.int64(), deliveries: r.int16()})
				r.skipTaggedFields()
			}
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

	// What holds for every answer: a consumer is only promised messages that
	// are in the batches it is sent.
	for _, p := range decoded.partitions {
		inBatches := offsetsIn(t, p.batches)
		for _, locked := range p.ranges {
			for offset := locked.first; offset <= locked.last; offset++ {
				if !slices.Contains(inBatches, offset) {
					t.Errorf("partition %d: offset %d is locked for the consumer, and the batches only carry %v", p.index, offset, inBatches)
				}
			}
		}
		if len(p.ranges) == 0 && len(p.batches) > 0 {
			t.Errorf("partition %d: %d bytes of batches were sent, and nothing in them is for the consumer", p.index, len(p.batches))
		}
	}
	return decoded
}

// offsetsIn returns the offsets of the messages in a run of record batches.
func offsetsIn(t testing.TB, batches []byte) []int64 {
	t.Helper()
	var offsets []int64
	for len(batches) > 0 {
		if len(batches) < batchHeaderSize {
			t.Fatalf("%d bytes are left of the batches, which is less than a batch header", len(batches))
		}
		size := batchLengthCountsFrom + int(binary.BigEndian.Uint32(batches[8:12]))
		if size > len(batches) {
			t.Fatalf("a batch claims %d bytes and only %d are left: a batch was cut", size, len(batches))
		}
		info, err := checkBatch(batches[:size])
		if err != nil {
			t.Fatalf("a batch in the response is not valid: %v", err)
		}
		for i := int64(0); i < info.messages; i++ {
			offsets = append(offsets, info.baseOffset+i)
		}
		batches = batches[size:]
	}
	return offsets
}

// shareFetch sends a ShareFetch request on a connection and returns the
// decoded answer.
func shareFetch(t *testing.T, server *Server, connection connectionID, f testShareFetch) decodedShareFetch {
	t.Helper()
	response, err := server.handleRequestOn(connection, f.bytes())
	if err != nil {
		t.Fatalf("ShareFetch: %v", err)
	}
	return decodeShareFetch(t, response)
}

// expectLocked checks that an answer hands out exactly these offsets of a
// partition. With no offsets, the answer must say nothing about the
// partition.
func expectLocked(t *testing.T, answer decodedShareFetch, topic *topic, index int32, want ...lockedRange) {
	t.Helper()
	if answer.errorCode != errorNone {
		t.Fatalf("the request was refused: error %d (%s)", answer.errorCode, answer.errorMessage)
	}
	p := answer.partition(topic, index)
	switch {
	case p == nil && len(want) == 0:
	case p == nil:
		t.Errorf("the answer says nothing about partition %d, want it to hand out %v", index, want)
	case p.errorCode != errorNone:
		t.Errorf("partition %d: error %d", index, p.errorCode)
	case !reflect.DeepEqual(p.ranges, want) && len(p.ranges)+len(want) > 0:
		t.Errorf("partition %d: handed out %v, want %v", index, p.ranges, want)
	}
}

// serverWithOrders makes a test server with a topic "orders" that has three
// partitions. Partition 0 holds the batches that are asked for: a batch for
// every number, with that many messages.
func serverWithOrders(t *testing.T, batchSizes ...int) (*Server, *topic) {
	t.Helper()
	server := newTestServer(t)
	server.topics.create("orders", 3, false)
	orders, _ := server.topics.get("orders")
	for _, size := range batchSizes {
		produceTo(t, server, "orders", 0, size)
	}
	return server, orders
}

// produceTo sends a batch of messages to a partition, with a Produce request
// like a producer would.
func produceTo(t *testing.T, server *Server, topic string, partition int32, messages int) {
	t.Helper()
	batch := makeBatch(strings.Split(strings.Repeat("m", messages), "")...)
	if result := produceOne(t, server, 7, produceRequest(7, 1, topic, partition, batch)); result.errorCode != errorNone {
		t.Fatalf("producing: error %d", result.errorCode)
	}
}

// ---- the formats, byte by byte ----

func TestShareFetchBytesOfOpeningASession(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 1, false)
	orders, _ := server.topics.get("orders")
	batch := makeBatch("a", "b")
	produceOne(t, server, 7, produceRequest(7, 1, "orders", 0, batch))

	request := slices.Concat([]byte{
		0, 78, // api key: ShareFetch
		0, 1, // api version 1
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID (in the old style, as always)
		0, // header: no tagged fields

		8, 'w', 'o', 'r', 'k', 'e', 'r', 's', // group: "workers"
		4, 'a', 'n', 'a', // member ID: "ana"
		0, 0, 0, 0, // session epoch 0: "open a session"
		0, 0, 1, 244, // wait at most 500 ms
		0, 0, 0, 1, // for at least 1 byte
		0, 16, 0, 0, // at most 1,048,576 bytes
		0, 0, 1, 244, // at most 500 messages
		0, 0, 1, 244, // batch size 500
		2, // topics: 1
	}, orders.id[:], []byte{
		2,          // ...partitions: 1
		0, 0, 0, 0, // ......partition 0
		1, // ......acknowledgements: 0
		0, // ......no tagged fields
		0, // ...no tagged fields
		1, // forgotten topics: 0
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
		0,             // error message: none
		0, 0, 117, 48, // the messages are locked for 30,000 ms
		2, // topics: 1
	}, orders.id[:], []byte{
		2,          // ...partitions: 1
		0, 0, 0, 0, // ......partition 0
		0, 0, // ......error code: none
		0,    // ......error message: none
		0, 0, // ......acknowledgement error code: none
		0,                  // ......acknowledgement error message: none
		255, 255, 255, 255, // ......the broker that leads now: -1, nothing about that
		255, 255, 255, 255, // ......and its leader epoch: the same
		0,                    // ......no tagged fields
		byte(len(batch) + 1), // ......record batches: this many bytes, plus 1
	}, batch, []byte{
		2,                      // ......locked ranges: 1
		0, 0, 0, 0, 0, 0, 0, 0, // .........from offset 0
		0, 0, 0, 0, 0, 0, 0, 1, // .........to offset 1
		0, 1, // .........handed out for the 1st time
		0, // .........no tagged fields
		0, // ......no tagged fields
		0, // ...no tagged fields
		1, // brokers that partitions moved to: 0
		0, // no tagged fields
	})
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// The second request of a session: it acknowledges, takes a partition out,
// and finds nothing new to hand out.
func TestShareFetchBytesOfAcknowledging(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1)))

	request := slices.Concat([]byte{
		0, 78, // api key: ShareFetch
		0, 1, // api version 1
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, // header: no tagged fields

		8, 'w', 'o', 'r', 'k', 'e', 'r', 's', // group: "workers"
		4, 'a', 'n', 'a', // member ID: "ana"
		0, 0, 0, 1, // session epoch 1
		0, 0, 0, 0, // do not wait
		0, 0, 0, 1, // min bytes
		0, 16, 0, 0, // max bytes
		0, 0, 1, 244, // at most 500 messages
		0, 0, 1, 244, // batch size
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
		3, 3, 1, // .........one thing each: 3, "cannot be processed", and 1
		0, // .........no tagged fields
		0, // ......no tagged fields
		0, // ...no tagged fields
		2, // forgotten topics: 1
	}, orders.id[:], []byte{
		2,          // ...partitions: 1
		0, 0, 0, 1, // ......partition 1
		0, // ...no tagged fields
		0, // no tagged fields
	})
	got, err := server.handleRequestOn(1, request)
	if err != nil {
		t.Fatalf("handleRequest: %v", err)
	}

	want := slices.Concat([]byte{
		0, 0, 0, 7, // correlation ID
		0, // header: no tagged fields

		0, 0, 0, 0, // throttle time
		0, 0, // error code: none
		0,             // error message: none
		0, 0, 117, 48, // lock time
		2, // topics: 1
	}, orders.id[:], []byte{
		2,          // ...partitions: 1
		0, 0, 0, 0, // ......partition 0
		0, 0, // ......error code: none
		0,    // ......error message: none
		0, 0, // ......acknowledgement error code: none, they were taken in
		0,                  // ......acknowledgement error message: none
		255, 255, 255, 255, // ......leader
		255, 255, 255, 255, // ......leader epoch
		0, // ......no tagged fields
		1, // ......record batches: 0 bytes
		1, // ......locked ranges: 0
		0, // ......no tagged fields
		0, // ...no tagged fields
		1, // brokers that partitions moved to: 0
		0, // no tagged fields
	})
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}

	// All three messages are done, and partition 1 is out of the session.
	server.shares.mu.Lock()
	defer server.shares.mu.Unlock()
	if got := picture(server.shares.partitionFor("workers", topicPartition{orders, 0})); got != "3|" {
		t.Errorf("partition 0 is %q, want %q", got, "3|")
	}
	session := server.shares.sessions[sessionKey{"workers", "ana"}]
	if !reflect.DeepEqual(session.partitions, []topicPartition{{orders, 0}}) {
		t.Errorf("the session has the partitions %v, want only partition 0", session.partitions)
	}
}

func TestShareFetchBytesOfARefusal(t *testing.T) {
	server := newTestServer(t)

	// A request for a session that does not exist.
	got, err := server.handleRequest([]byte{
		0, 78, // api key: ShareFetch
		0, 1, // api version 1
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, // header: no tagged fields

		8, 'w', 'o', 'r', 'k', 'e', 'r', 's', // group: "workers"
		4, 'a', 'n', 'a', // member ID: "ana"
		0, 0, 0, 5, // session epoch 5
		0, 0, 1, 244, // max wait
		0, 0, 0, 1, // min bytes
		0, 16, 0, 0, // max bytes
		0, 0, 1, 244, // max messages
		0, 0, 1, 244, // batch size
		1, // topics: 0
		1, // forgotten topics: 0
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
		0, 0, 117, 48, // lock time
		1, // topics: 0
		1, // brokers that partitions moved to: 0
		0, // no tagged fields
	})
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// ---- handing out and acknowledging ----

// The exchange that is drawn at the top of share_fetch.go.
func TestShareFetchHandsOutAndTakesInAcknowledgements(t *testing.T) {
	server, orders := serverWithOrders(t, 5) // one batch with offsets 0-4

	first := shareFetchFor("workers", "ana", 0, of(orders, 0))
	first.maxRecords = 3
	answer := shareFetch(t, server, 1, first)
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 2, deliveries: 1})
	if answer.lockMs != 30000 {
		t.Errorf("the answer says the messages are locked for %d ms, want 30000", answer.lockMs)
	}
	batches := answer.partition(orders, 0).batches

	// The next request says the three are processed. The answer carries the
	// same batch again, and this time offsets 3-4 are for the consumer.
	second := shareFetchFor("workers", "ana", 1, of(orders, 0, one(0, 2, ackAccept)))
	second.maxRecords = 3
	answer = shareFetch(t, server, 1, second)
	expectLocked(t, answer, orders, 0, lockedRange{first: 3, last: 4, deliveries: 1})
	if p := answer.partition(orders, 0); p.ackErrorCode != errorNone || !bytes.Equal(p.batches, batches) {
		t.Errorf("acknowledgement error %d, and the batches are the same as before: %v", p.ackErrorCode, bytes.Equal(p.batches, batches))
	}

	// Once those are acknowledged, nothing is left. The answer still has the
	// partition in it, to say that the acknowledgement went well.
	answer = shareFetch(t, server, 1, shareFetchFor("workers", "ana", 2, of(orders, 0, one(3, 4, ackAccept))))
	expectLocked(t, answer, orders, 0)
	if answer.partition(orders, 0) == nil {
		t.Error("the answer says nothing about the partition whose messages were acknowledged")
	}

	// And an answer with nothing to say is empty.
	answer = shareFetch(t, server, 1, shareFetchFor("workers", "ana", 3))
	if answer.errorCode != errorNone || answer.topics != 0 {
		t.Errorf("error %d and %d topics, want an empty answer", answer.errorCode, answer.topics)
	}
}

func TestTwoConsumersGetDifferentMessages(t *testing.T) {
	server, orders := serverWithOrders(t, 4, 4)

	ana := shareFetchFor("workers", "ana", 0, of(orders, 0))
	ana.maxRecords = 3
	expectLocked(t, shareFetch(t, server, 1, ana), orders, 0, lockedRange{first: 0, last: 2, deliveries: 1})

	bo := shareFetchFor("workers", "bo", 0, of(orders, 0))
	bo.maxRecords = 3
	expectLocked(t, shareFetch(t, server, 2, bo), orders, 0, lockedRange{first: 3, last: 5, deliveries: 1})

	ana.epoch = 1
	expectLocked(t, shareFetch(t, server, 1, ana), orders, 0, lockedRange{first: 6, last: 7, deliveries: 1})

	// Another group starts from the first message again.
	other := shareFetchFor("auditors", "ana", 0, of(orders, 0))
	expectLocked(t, shareFetch(t, server, 3, other), orders, 0, lockedRange{first: 0, last: 7, deliveries: 1})
}

func TestAMessageThatIsGivenBackComesAgainWithItsCount(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	// Ana gives offset 1 back. The same request hands it out to her again,
	// because acknowledgements are taken in first.
	answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 1, of(orders, 0, one(1, 1, ackRelease))))
	expectLocked(t, answer, orders, 0, lockedRange{first: 1, last: 1, deliveries: 2})

	// She rejects it, and gives the other two back. Bo gets those two.
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 2, of(orders, 0,
		acknowledgement{first: 0, last: 2, types: []int8{ackRelease, ackReject, ackRelease}})).with(func(f *testShareFetch) { f.maxRecords = 0 }))
	answer = shareFetch(t, server, 2, shareFetchFor("workers", "bo", 0, of(orders, 0)))
	expectLocked(t, answer, orders, 0,
		lockedRange{first: 0, last: 0, deliveries: 2})

	// One run of free messages at a time: offset 2 is the next run.
	answer = shareFetch(t, server, 2, shareFetchFor("workers", "bo", 1))
	expectLocked(t, answer, orders, 0, lockedRange{first: 2, last: 2, deliveries: 2})
}

// with changes a request and returns it, for requests that are built in one
// expression.
func (f testShareFetch) with(change func(f *testShareFetch)) testShareFetch {
	change(&f)
	return f
}

func TestAnAcknowledgementThatIsRefusedIsReportedForItsPartition(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	produceTo(t, server, "orders", 1, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1)))

	// Partition 0: offset 7 was never handed out. Partition 1: fine.
	answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 1,
		of(orders, 0, one(0, 0, ackAccept), one(7, 7, ackAccept)),
		of(orders, 1, one(0, 2, ackAccept))))
	if answer.errorCode != errorNone {
		t.Fatalf("the whole request was refused: error %d", answer.errorCode)
	}
	if p := answer.partition(orders, 0); p == nil || p.ackErrorCode != errorInvalidRecordState || p.errorCode != errorNone {
		t.Errorf("partition 0: %+v, want the acknowledgement error %d", p, errorInvalidRecordState)
	}
	if p := answer.partition(orders, 1); p == nil || p.ackErrorCode != errorNone {
		t.Errorf("partition 1: %+v, want no acknowledgement error", p)
	}

	// Nothing of partition 0's acknowledgements was taken in.
	server.shares.mu.Lock()
	defer server.shares.mu.Unlock()
	if got := picture(server.shares.partitionFor("workers", topicPartition{orders, 0})); got != "0|aaa" {
		t.Errorf("partition 0 is %q, want %q", got, "0|aaa")
	}
	if got := picture(server.shares.partitionFor("workers", topicPartition{orders, 1})); got != "3|" {
		t.Errorf("partition 1 is %q, want %q", got, "3|")
	}
}

// A real client names a partition twice when it both asks for messages and
// acknowledges: once plainly, once with the acknowledgements. And it can
// split the acknowledgements of one partition over several entries.
func TestAPartitionCanBeNamedMoreThanOnce(t *testing.T) {
	server, orders := serverWithOrders(t, 4)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 1,
		of(orders, 0),
		of(orders, 0, one(0, 1, ackAccept)),
		of(orders, 0, one(3, 3, ackAccept)),
		of(orders, 0, one(2, 2, ackRelease))))
	if len(answer.partitions) != 1 {
		t.Fatalf("the answer has %d entries for one partition", len(answer.partitions))
	}
	if p := answer.partition(orders, 0); p.ackErrorCode != errorNone {
		t.Errorf("acknowledgement error %d", p.ackErrorCode)
	}
	expectLocked(t, answer, orders, 0, lockedRange{first: 2, last: 2, deliveries: 2})

	// Together they are one set of acknowledgements: all or nothing.
	answer = shareFetch(t, server, 1, shareFetchFor("workers", "ana", 2,
		of(orders, 0, one(2, 2, ackAccept)),
		of(orders, 0, one(2, 2, ackAccept))))
	if p := answer.partition(orders, 0); p.ackErrorCode != errorInvalidRecordState {
		t.Errorf("the same message acknowledged in two entries: error %d, want %d", p.ackErrorCode, errorInvalidRecordState)
	}
	if session := server.shares.sessions[sessionKey{"workers", "ana"}]; len(session.partitions) != 1 {
		t.Errorf("the session has %d partitions, want 1", len(session.partitions))
	}
}

// ---- partitions that do not exist ----

func TestShareFetchFromPartitionsThatDoNotExist(t *testing.T) {
	server, orders := serverWithOrders(t, 2)
	noSuchTopic := &topic{id: topicID{1, 2, 3}}

	answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0,
		of(noSuchTopic, 0), of(orders, 3), of(orders, -1), of(orders, 0)))
	if answer.errorCode != errorNone {
		t.Fatalf("the whole request was refused: error %d", answer.errorCode)
	}
	// Nothing was acknowledged in them, so there is no error about that.
	if p := answer.partition(noSuchTopic, 0); p == nil || p.errorCode != errorUnknownTopicID || p.ackErrorCode != errorNone {
		t.Errorf("a topic that does not exist: %+v, want error %d and no acknowledgement error", p, errorUnknownTopicID)
	}
	for _, index := range []int32{3, -1} {
		if p := answer.partition(orders, index); p == nil || p.errorCode != errorUnknownTopicOrPartition || p.ackErrorCode != errorNone {
			t.Errorf("partition %d of a topic with 3: %+v, want error %d and no acknowledgement error", index, p, errorUnknownTopicOrPartition)
		}
	}
	// The partition that does exist is served as usual.
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 1, deliveries: 1})
	if answer.topics != 2 {
		t.Errorf("the answer has %d topic entries, want 2", answer.topics)
	}

	// Only that one is in the session.
	session := server.shares.sessions[sessionKey{"workers", "ana"}]
	if !reflect.DeepEqual(session.partitions, []topicPartition{{orders, 0}}) {
		t.Errorf("the session has the partitions %v, want only partition 0", session.partitions)
	}

	// Acknowledging something in a partition that does not exist: the
	// partition's error is reported as the acknowledgement's error too.
	answer = shareFetch(t, server, 1, shareFetchFor("workers", "ana", 1,
		of(noSuchTopic, 0, one(0, 0, ackAccept)), of(orders, 5, one(0, 0, ackAccept))))
	if p := answer.partition(noSuchTopic, 0); p == nil || p.errorCode != errorUnknownTopicID || p.ackErrorCode != errorUnknownTopicID {
		t.Errorf("acknowledging in a topic that does not exist: %+v, want error %d twice", p, errorUnknownTopicID)
	}
	if p := answer.partition(orders, 5); p == nil || p.errorCode != errorUnknownTopicOrPartition || p.ackErrorCode != errorUnknownTopicOrPartition {
		t.Errorf("acknowledging in a partition that does not exist: %+v, want error %d twice", p, errorUnknownTopicOrPartition)
	}
	if len(answer.partitions) != 2 {
		t.Errorf("the answer has %d partitions, want 2", len(answer.partitions))
	}

	// Taking out a partition that does not exist changes nothing.
	forget := shareFetchFor("workers", "ana", 2)
	forget.forgotten = []testSharePartition{of(noSuchTopic, 0), of(orders, 9)}
	if answer := shareFetch(t, server, 1, forget); answer.errorCode != errorNone || len(answer.partitions) != 0 {
		t.Errorf("forgetting partitions that do not exist: error %d, %d partitions in the answer", answer.errorCode, len(answer.partitions))
	}
}

// ---- requests that are refused as a whole ----

func TestShareFetchRequestsThatAreRefused(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	cases := []struct {
		what    string
		request testShareFetch
		want    int16
	}{
		{"no group", shareFetchFor("", "ana", 1), errorInvalidRequest},
		{"no member", shareFetchFor("workers", "", 1), errorInvalidRequest},
		{"fewer than no messages", shareFetchFor("workers", "ana", 1).with(func(f *testShareFetch) { f.maxRecords = -1 }), errorInvalidRequest},
		{"no session", shareFetchFor("workers", "bo", 1), errorShareSessionNotFound},
		{"closing a session that is not there", shareFetchFor("workers", "bo", -1), errorShareSessionNotFound},
		{"an epoch from the future", shareFetchFor("workers", "ana", 2), errorInvalidShareSessionEpoch},
		{"an epoch that makes no sense", shareFetchFor("workers", "ana", -7), errorInvalidShareSessionEpoch},
		{"acknowledging while opening", shareFetchFor("workers", "ana", 0, of(orders, 0, one(0, 0, ackAccept))), errorInvalidRequest},
		// The partition's own error does not count when the request is refused.
		{"no session, and a partition that does not exist", shareFetchFor("workers", "bo", 1, of(orders, 9)), errorShareSessionNotFound},
	}
	for _, c := range cases {
		answer := shareFetch(t, server, 1, c.request)
		if answer.errorCode != c.want || answer.errorMessage == "" || len(answer.partitions) != 0 {
			t.Errorf("%s: error %d (%q) and %d partitions; want error %d, a message and no partitions",
				c.what, answer.errorCode, answer.errorMessage, len(answer.partitions), c.want)
		}
	}

	// None of that has touched Ana's session or her messages.
	answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 1, of(orders, 0, one(0, 2, ackAccept))))
	if p := answer.partition(orders, 0); answer.errorCode != errorNone || p == nil || p.ackErrorCode != errorNone {
		t.Errorf("after the refused requests: error %d, partition %+v", answer.errorCode, p)
	}
}

// ---- closing a session ----

func TestShareFetchClosesASession(t *testing.T) {
	server, orders := serverWithOrders(t, 6)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)).with(func(f *testShareFetch) { f.maxRecords = 4 }))

	// The last request says what became of two messages. The other two go
	// back, and nothing is handed out, although two more are free.
	answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", closeSessionEpoch, of(orders, 0, one(0, 1, ackAccept))))
	if p := answer.partition(orders, 0); answer.errorCode != errorNone || p == nil || p.ackErrorCode != errorNone || len(p.ranges) != 0 {
		t.Errorf("error %d, partition %+v; want the acknowledgement taken and nothing handed out", answer.errorCode, p)
	}

	server.shares.mu.Lock()
	if got := picture(server.shares.partitionFor("workers", topicPartition{orders, 0})); got != "2|.." {
		t.Errorf("the partition is %q, want %q", got, "2|..")
	}
	sessions := len(server.shares.sessions)
	server.shares.mu.Unlock()
	if sessions != 0 {
		t.Errorf("%d sessions are left", sessions)
	}

	// The session is gone.
	if answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 1)); answer.errorCode != errorShareSessionNotFound {
		t.Errorf("a request after the closing one: error %d, want %d", answer.errorCode, errorShareSessionNotFound)
	}

	// A closing request with nothing to acknowledge has an empty answer.
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))
	answer = shareFetch(t, server, 1, shareFetchFor("workers", "ana", closeSessionEpoch))
	if answer.errorCode != errorNone || answer.topics != 0 {
		t.Errorf("error %d and %d topics, want an empty answer", answer.errorCode, answer.topics)
	}
}

// ---- limits ----

func TestShareFetchKeepsToTheConsumersLimits(t *testing.T) {
	server, orders := serverWithOrders(t, 3, 3, 3)
	produceTo(t, server, "orders", 1, 4)
	batchBytes := int32(len(makeBatch("m", "m", "m")))

	// Seven messages, from the partitions in the order of the session: the
	// first gives 7 of its 9.
	request := shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1))
	request.maxRecords = 7
	answer := shareFetch(t, server, 1, request)
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 6, deliveries: 1})
	expectLocked(t, answer, orders, 1)

	// The next request starts with the other partition, takes its 4, and
	// goes on to the first one for the rest.
	request.epoch, request.partitions = 1, nil
	answer = shareFetch(t, server, 1, request)
	expectLocked(t, answer, orders, 1, lockedRange{first: 0, last: 3, deliveries: 1})
	expectLocked(t, answer, orders, 0, lockedRange{first: 7, last: 8, deliveries: 1})
	if answer.partitions[0].index != 1 {
		t.Errorf("the answer starts with partition %d, want 1", answer.partitions[0].index)
	}

	// Bytes: room for two of the three batches.
	bo := shareFetchFor("auditors", "bo", 0, of(orders, 0))
	bo.maxBytes = 2*batchBytes + 1
	answer = shareFetch(t, server, 2, bo)
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 5, deliveries: 1})
	if got := len(answer.partition(orders, 0).batches); got != int(2*batchBytes) {
		t.Errorf("%d bytes of batches, want two batches, %d", got, 2*batchBytes)
	}

	// No room at all still gets one batch, or the consumer would be stuck.
	bo.epoch, bo.partitions, bo.maxBytes = 1, nil, 0
	answer = shareFetch(t, server, 2, bo)
	expectLocked(t, answer, orders, 0, lockedRange{first: 6, last: 8, deliveries: 1})

	// And a consumer that wants no messages gets none.
	cy := shareFetchFor("testers", "cy", 0, of(orders, 0))
	cy.maxRecords = 0
	answer = shareFetch(t, server, 3, cy)
	if answer.errorCode != errorNone || len(answer.partitions) != 0 {
		t.Errorf("wanting no messages: error %d and %d partitions in the answer", answer.errorCode, len(answer.partitions))
	}
}

// However much a consumer says it can take, an answer has a size limit of
// the broker's own.
func TestShareFetchAnswersStayUnderTheBrokersSizeLimit(t *testing.T) {
	server, orders := serverWithOrders(t)
	big := strings.Repeat("x", 1024*1024)
	for i := 0; i < 6; i++ {
		if result := produceOne(t, server, 7, produceRequest(7, 1, "orders", 0, makeBatch(big))); result.errorCode != errorNone {
			t.Fatalf("producing: error %d", result.errorCode)
		}
	}

	request := shareFetchFor("workers", "ana", 0, of(orders, 0))
	request.maxBytes = 50 * 1024 * 1024
	answer := shareFetch(t, server, 1, request)

	// Three batches of a megabyte and a bit fit in 4 megabytes.
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 2, deliveries: 1})
	if got := len(answer.partition(orders, 0).batches); got > maxFetchBytes {
		t.Errorf("the answer carries %d bytes of batches, more than the limit of %d", got, maxFetchBytes)
	}
}

// The disk fails when the broker reads the messages it has just locked.
func TestShareFetchWhenTheLogCannotBeRead(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	produceTo(t, server, "orders", 1, 2)
	orders.partitions[0].file.Close() // every read from partition 0 fails from now on

	answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1)))
	if p := answer.partition(orders, 0); p == nil || p.errorCode != errorKafkaStorage || len(p.ranges) != 0 || len(p.batches) != 0 {
		t.Errorf("the partition that cannot be read: %+v, want error %d and no messages", p, errorKafkaStorage)
	}
	// The other partition is served as usual.
	if p := answer.partition(orders, 1); p == nil || p.errorCode != errorNone || !reflect.DeepEqual(p.ranges, []lockedRange{{first: 0, last: 1, deliveries: 1}}) {
		t.Errorf("the partition that can be read: %+v, want offsets 0-1", p)
	}

	// The messages are locked for a consumer that did not get them. They
	// are not lost: when the lock has run out, they are handed out again.
	server.shares.mu.Lock()
	state := picture(server.shares.partitionFor("workers", topicPartition{orders, 0}))
	server.shares.mu.Unlock()
	if state != "0|aaa" {
		t.Errorf("the partition is %q, want %q", state, "0|aaa")
	}
}

// ---- waiting ----

// timedResponse is the response to a request that was sent in the
// background, and how long it took.
type timedResponse struct {
	response []byte
	err      error
	took     time.Duration
}

// shareFetchLater sends a ShareFetch request in the background. The response
// arrives on the channel it returns.
func shareFetchLater(server *Server, connection connectionID, f testShareFetch) <-chan timedResponse {
	done := make(chan timedResponse, 1)
	request := f.bytes()
	start := time.Now()
	go func() {
		response, err := server.handleRequestOn(connection, request)
		done <- timedResponse{response, err, time.Since(start)}
	}()
	return done
}

// waiting asks for up to ten seconds of waiting.
func waiting(f testShareFetch) testShareFetch {
	f.maxWaitMs = 10000
	return f
}

// expectStillWaiting fails the test if the answer arrives within a tenth of
// a second.
func expectStillWaiting(t *testing.T, done <-chan timedResponse) {
	t.Helper()
	select {
	case <-done:
		t.Fatal("the request was answered, want it to be waiting")
	case <-time.After(100 * time.Millisecond):
	}
}

// expectAnswer waits for the answer, which has to come well before the ten
// seconds that the consumer is willing to wait.
func expectAnswer(t *testing.T, done <-chan timedResponse) decodedShareFetch {
	t.Helper()
	select {
	case result := <-done:
		if result.err != nil {
			t.Fatalf("ShareFetch: %v", result.err)
		}
		if result.took > 5*time.Second {
			t.Errorf("the answer came after %v: the consumer was not woken up", result.took)
		}
		return decodeShareFetch(t, result.response)
	case <-time.After(15 * time.Second):
		t.Fatal("no answer at all")
		panic("not reached")
	}
}

func TestShareFetchWaitsForNewMessages(t *testing.T) {
	server, orders := serverWithOrders(t)

	done := shareFetchLater(server, 1, waiting(shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1))))
	expectStillWaiting(t, done)

	produceTo(t, server, "orders", 1, 2)
	answer := expectAnswer(t, done)
	expectLocked(t, answer, orders, 1, lockedRange{first: 0, last: 1, deliveries: 1})
}

func TestShareFetchStopsWaitingWhenTheTimeIsUp(t *testing.T) {
	server, orders := serverWithOrders(t)

	request := shareFetchFor("workers", "ana", 0, of(orders, 0))
	request.maxWaitMs = 200
	start := time.Now()
	answer := shareFetch(t, server, 1, request)
	waited := time.Since(start)

	if answer.errorCode != errorNone || answer.topics != 0 {
		t.Errorf("error %d and %d topics, want an empty answer", answer.errorCode, answer.topics)
	}
	if waited < 150*time.Millisecond || waited > 5*time.Second {
		t.Errorf("the answer came after %v, want about 200 ms", waited)
	}
}

// The broker has its own limit on how long it holds a request.
func TestShareFetchWaitsNoLongerThanTheBrokerAllows(t *testing.T) {
	server, orders := serverWithOrders(t)
	server.maxFetchWait = 100 * time.Millisecond

	start := time.Now()
	shareFetch(t, server, 1, waiting(shareFetchFor("workers", "ana", 0, of(orders, 0))))
	if waited := time.Since(start); waited < 50*time.Millisecond || waited > 5*time.Second {
		t.Errorf("the answer came after %v, want about 100 ms", waited)
	}
}

func TestShareFetchRequestsThatDoNotWait(t *testing.T) {
	server, orders := serverWithOrders(t)
	shareFetch(t, server, 9, shareFetchFor("workers", "zed", 0, of(orders, 0)))

	cases := []struct {
		what    string
		request testShareFetch
	}{
		{"it asks for at least 0 bytes", shareFetchFor("workers", "ana", 0, of(orders, 0)).with(func(f *testShareFetch) { f.minBytes = 0 })},
		{"it wants no messages", shareFetchFor("workers", "ana", 0, of(orders, 0)).with(func(f *testShareFetch) { f.maxRecords = 0 })},
		{"it names a partition that does not exist", shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 7))},
		{"it is refused", shareFetchFor("workers", "ana", 3, of(orders, 0))},
		{"it closes its session", shareFetchFor("workers", "zed", closeSessionEpoch)},
		{"it gives no time to wait", shareFetchFor("workers", "ana", 0, of(orders, 0)).with(func(f *testShareFetch) { f.maxWaitMs = 0 })},
		{"it gives less than no time to wait", shareFetchFor("workers", "ana", 0, of(orders, 0)).with(func(f *testShareFetch) { f.maxWaitMs = -5 })},
	}
	for _, c := range cases {
		request := c.request
		if request.maxWaitMs == 0 && !strings.Contains(c.what, "no time") {
			request.maxWaitMs = 10000
		}
		start := time.Now()
		shareFetch(t, server, 1, request)
		if waited := time.Since(start); waited > 5*time.Second {
			t.Errorf("a request waited %v although %s", waited, c.what)
		}
	}
}

// An answer that brings the result of an acknowledgement waits all the same,
// if there is nothing to hand out. The consumer asked for messages too.
func TestShareFetchWithAcknowledgementsStillWaitsForMessages(t *testing.T) {
	server, orders := serverWithOrders(t, 2)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	done := shareFetchLater(server, 1, waiting(shareFetchFor("workers", "ana", 1, of(orders, 0, one(0, 1, ackAccept)))))
	expectStillWaiting(t, done)

	produceTo(t, server, "orders", 0, 1)
	answer := expectAnswer(t, done)
	expectLocked(t, answer, orders, 0, lockedRange{first: 2, last: 2, deliveries: 1})
	if p := answer.partition(orders, 0); p.ackErrorCode != errorNone {
		t.Errorf("acknowledgement error %d", p.ackErrorCode)
	}
}

func TestAWaitingConsumerGetsAMessageThatAnotherGivesBack(t *testing.T) {
	server, orders := serverWithOrders(t, 2)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	done := shareFetchLater(server, 2, waiting(shareFetchFor("workers", "bo", 0, of(orders, 0))))
	expectStillWaiting(t, done)

	// Ana gives one back, and wants nothing herself.
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 1, of(orders, 0, one(1, 1, ackRelease))).with(func(f *testShareFetch) { f.maxRecords = 0 }))
	answer := expectAnswer(t, done)
	expectLocked(t, answer, orders, 0, lockedRange{first: 1, last: 1, deliveries: 2})
}

func TestAWaitingConsumerGetsTheMessagesOfASessionThatCloses(t *testing.T) {
	server, orders := serverWithOrders(t, 2)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	done := shareFetchLater(server, 2, waiting(shareFetchFor("workers", "bo", 0, of(orders, 0))))
	expectStillWaiting(t, done)

	shareFetch(t, server, 1, shareFetchFor("workers", "ana", closeSessionEpoch))
	answer := expectAnswer(t, done)
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 1, deliveries: 2})
}

// Nothing else happens: no message arrives, nobody gives anything back. The
// waiting consumer is woken by the lock itself running out.
func TestAWaitingConsumerGetsAMessageWhenItsLockRunsOut(t *testing.T) {
	server, orders := serverWithOrders(t, 2)
	server.shares.lockTime = 300 * time.Millisecond
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	start := time.Now()
	done := shareFetchLater(server, 2, waiting(shareFetchFor("workers", "bo", 0, of(orders, 0))))
	expectStillWaiting(t, done)

	answer := expectAnswer(t, done)
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 1, deliveries: 2})
	if waited := time.Since(start); waited < 250*time.Millisecond {
		t.Errorf("the messages were handed out again after %v, before their lock of 300 ms ran out", waited)
	}
	if answer.lockMs != 300 {
		t.Errorf("the answer says the messages are locked for %d ms, want 300", answer.lockMs)
	}
}

// When the broker is told to stop, a request that is waiting ends without an
// answer, and the connection is closed. An empty answer would tell the
// consumer that all is well and that it can ask again.
func TestAWaitingShareFetchEndsWhenTheServerCloses(t *testing.T) {
	server, orders := serverWithOrders(t)

	done := shareFetchLater(server, 1, waiting(shareFetchFor("workers", "ana", 0, of(orders, 0))))
	expectStillWaiting(t, done)

	close(server.closing)
	select {
	case result := <-done:
		if result.err == nil {
			t.Errorf("the request was answered with %d bytes, want it to end with an error", len(result.response))
		}
		if result.took > 5*time.Second {
			t.Errorf("the request ended after %v, want at once", result.took)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the request is still waiting")
	}
}

// ---- over real TCP connections ----

// receiveShareFetch reads a ShareFetch answer from a connection.
func receiveShareFetch(t *testing.T, conn interface{ Read([]byte) (int, error) }) decodedShareFetch {
	t.Helper()
	response, err := readFrame(conn)
	if err != nil {
		t.Fatalf("reading response: %v", err)
	}
	return decodeShareFetch(t, response)
}

// A consumer that crashes takes its connection down with it. The broker
// notices, and its messages go to the next consumer at once, long before
// their locks run out.
func TestAConsumerThatDisconnectsGivesItsMessagesBack(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	server.topics.create("orders", 1, false)
	orders, _ := server.topics.get("orders")
	produceTo(t, server, "orders", 0, 3)

	ana := connect(t, server.Addr())
	send(t, ana, shareFetchFor("workers", "ana", 0, of(orders, 0)).bytes())
	expectLocked(t, receiveShareFetch(t, ana), orders, 0, lockedRange{first: 0, last: 2, deliveries: 1})

	bo := connect(t, server.Addr())
	send(t, bo, waiting(shareFetchFor("workers", "bo", 0, of(orders, 0))).bytes())
	time.Sleep(100 * time.Millisecond) // Bo's request is waiting now

	start := time.Now()
	ana.Close()
	answer := receiveShareFetch(t, bo)
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 2, deliveries: 2})
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("Bo got the messages %v after Ana disconnected, want at once", took)
	}

	// Ana's session went with her connection.
	again := connect(t, server.Addr())
	send(t, again, shareFetchFor("workers", "ana", 1).bytes())
	if answer := receiveShareFetch(t, again); answer.errorCode != errorShareSessionNotFound {
		t.Errorf("Ana's old session on a new connection: error %d, want %d", answer.errorCode, errorShareSessionNotFound)
	}
}

// Sessions on the same connection end together, and other connections keep
// theirs.
func TestEveryConnectionHasItsOwnSessions(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	server.topics.create("orders", 1, false)
	orders, _ := server.topics.get("orders")
	produceTo(t, server, "orders", 0, 3)

	one := connect(t, server.Addr())
	two := connect(t, server.Addr())
	for i, member := range []string{"ana", "bo"} {
		request := shareFetchFor("workers", member, 0, of(orders, 0))
		request.maxRecords = 1
		send(t, one, request.bytes())
		expectLocked(t, receiveShareFetch(t, one), orders, 0, lockedRange{first: int64(i), last: int64(i), deliveries: 1})
	}
	request := shareFetchFor("workers", "cy", 0, of(orders, 0))
	request.maxRecords = 1
	send(t, two, request.bytes())
	expectLocked(t, receiveShareFetch(t, two), orders, 0, lockedRange{first: 2, last: 2, deliveries: 1})

	one.Close()

	// Cy asks again and waits. The two messages of the closed connection
	// come to it; its own session and its own message are as they were.
	request = waiting(shareFetchFor("workers", "cy", 1))
	request.maxRecords = 2
	send(t, two, request.bytes())
	expectLocked(t, receiveShareFetch(t, two), orders, 0, lockedRange{first: 0, last: 1, deliveries: 2})

	server.shares.mu.Lock()
	defer server.shares.mu.Unlock()
	if got := picture(server.shares.partitionFor("workers", topicPartition{orders, 0})); got != "0|ccc" {
		t.Errorf("the partition is %q, want %q", got, "0|ccc")
	}
	if len(server.shares.sessions) != 1 {
		t.Errorf("%d sessions are left, want Cy's", len(server.shares.sessions))
	}
}

// A share consumer is waiting when the broker is told to stop. Close must
// not sit there until the consumer's wait runs out.
func TestCloseDoesNotWaitForWaitingShareConsumers(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	server.topics.create("orders", 1, false)
	orders, _ := server.topics.get("orders")
	conn := connect(t, server.Addr())
	send(t, conn, waiting(shareFetchFor("workers", "ana", 0, of(orders, 0))).bytes())
	time.Sleep(100 * time.Millisecond) // give the request time to arrive

	start := time.Now()
	server.Close()
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("Close took %v, want it to return at once", took)
	}
	expectClosed(t, conn)
}

// ---- reading requests ----

// The parts of a request that acklog does not use are stepped over, not
// tripped over.
func TestShareFetchStepsOverTaggedFields(t *testing.T) {
	server, orders := serverWithOrders(t, 2)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1)))

	tagged := []byte{1, 5, 2, 'h', 'i'} // one tagged field: number 5, two bytes
	w := newRequestFor(apiKeyShareFetch, 1, 7)
	w.string("workers")
	w.string("ana")
	w.int32(1)       // session epoch
	w.int32(0)       // max wait
	w.int32(1)       // min bytes
	w.int32(1 << 20) // max bytes
	w.int32(500)     // max messages
	w.int32(77)      // batch size
	w.arrayLength(1)
	w.uuid(orders.id)
	w.arrayLength(1)
	w.int32(0)
	w.arrayLength(1)
	w.int64(0)
	w.int64(1)
	w.arrayLength(1)
	w.int8(ackAccept)
	w.buf = append(w.buf, tagged...) // after an acknowledgement
	w.buf = append(w.buf, tagged...) // after a partition
	w.buf = append(w.buf, tagged...) // after a topic
	w.arrayLength(1)
	w.uuid(orders.id)
	w.arrayLength(1)
	w.int32(1)
	w.buf = append(w.buf, tagged...) // after a forgotten topic
	w.buf = append(w.buf, tagged...) // at the end

	response, err := server.handleRequestOn(1, w.buf)
	if err != nil {
		t.Fatalf("handleRequest: %v", err)
	}
	answer := decodeShareFetch(t, response)
	if p := answer.partition(orders, 0); answer.errorCode != errorNone || p == nil || p.ackErrorCode != errorNone {
		t.Errorf("error %d, partition %+v", answer.errorCode, p)
	}
	if session := server.shares.sessions[sessionKey{"workers", "ana"}]; !reflect.DeepEqual(session.partitions, []topicPartition{{orders, 0}}) {
		t.Errorf("the session has the partitions %v, want only partition 0", session.partitions)
	}
}

// The requests in this test were recorded from librdkafka 2.16.0. Two share
// consumers of one group read a topic with three partitions, one after the
// other; the first one took at most 8 messages per poll. Only the topic ID
// and the correlation ID are the test's own. The answers that the test
// expects are what the broker answered at the time.
func TestShareFetchRequestsOfARealClient(t *testing.T) {
	server, orders := serverWithOrders(t, 4, 4, 4) // partition 0: offsets 0-11
	for partition := int32(1); partition <= 2; partition++ {
		for i := 0; i < 3; i++ {
			produceTo(t, server, "orders", partition, 3) // offsets 0-8
		}
	}
	server.maxFetchWait = 50 * time.Millisecond // the client asks for 500 ms

	// Every request starts the same way: ShareFetch, version 1, correlation
	// ID 7, the client ID "rdkafka", no tagged fields. Then the group, and
	// the member ID that the client made up.
	header := []byte{0, 78, 0, 1, 0, 0, 0, 7, 0, 7, 'r', 'd', 'k', 'a', 'f', 'k', 'a', 0}
	group := append([]byte{18}, "share-read-6900f4"...)
	firstMember := append([]byte{23}, "bw5EM0lhRvWFBu+qir4blg"...)
	secondMember := append([]byte{23}, "csjixnj7QGa4fnQu0EmA0g"...)

	// After the session epoch: wait at most 500 ms, for at least 1 byte, at
	// most 52,428,800 bytes, and then the most messages and the batch size,
	// which are 8 for the first consumer and 500 for the second.
	limits := []byte{0, 0, 1, 244, 0, 0, 0, 1, 3, 32, 0, 0}
	eight := []byte{0, 0, 0, 8, 0, 0, 0, 8}
	fiveHundred := []byte{0, 0, 1, 244, 0, 0, 1, 244}

	// The opening request names the three partitions of one topic, none of
	// them with acknowledgements. No forgotten topics, no tagged fields.
	threePartitions := []byte{4, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 2, 1, 0, 0, 1, 0}

	// A later request names one partition, and says that the offsets 0 to 7
	// of it are processed (one acknowledgement, of type 1).
	accepting0to7 := func(partition byte) []byte {
		return []byte{2, 0, 0, 0, partition, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 7, 2, 1, 0, 0, 0, 1, 0}
	}

	ask := func(connection connectionID, parts ...[]byte) decodedShareFetch {
		t.Helper()
		response, err := server.handleRequestOn(connection, slices.Concat(parts...))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		answer := decodeShareFetch(t, response)
		if answer.errorCode != errorNone {
			t.Fatalf("refused with error %d (%s)", answer.errorCode, answer.errorMessage)
		}
		for _, p := range answer.partitions {
			if p.errorCode != errorNone || p.ackErrorCode != errorNone {
				t.Errorf("partition %d: error %d, acknowledgement error %d", p.index, p.errorCode, p.ackErrorCode)
			}
		}
		return answer
	}
	// order lists the partitions of an answer in the order they come in.
	order := func(answer decodedShareFetch) (indexes []int32) {
		for _, p := range answer.partitions {
			indexes = append(indexes, p.index)
		}
		return indexes
	}

	// The first consumer opens its session and is handed 8 messages.
	answer := ask(1, header, group, firstMember, []byte{0, 0, 0, 0}, limits, eight, []byte{2}, orders.id[:], threePartitions)
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 7, deliveries: 1})
	if got := order(answer); !slices.Equal(got, []int32{0}) {
		t.Errorf("the answer is about the partitions %v, want only 0", got)
	}

	// With every poll it acknowledges the 8 it had and is handed 8 more,
	// from the next partition.
	answer = ask(1, header, group, firstMember, []byte{0, 0, 0, 1}, limits, eight, []byte{2}, orders.id[:], accepting0to7(0))
	expectLocked(t, answer, orders, 1, lockedRange{first: 0, last: 7, deliveries: 1})
	if got := order(answer); !slices.Equal(got, []int32{0, 1}) {
		t.Errorf("the answer is about the partitions %v, want 0 and then 1", got)
	}
	answer = ask(1, header, group, firstMember, []byte{0, 0, 0, 2}, limits, eight, []byte{2}, orders.id[:], accepting0to7(1))
	expectLocked(t, answer, orders, 2, lockedRange{first: 0, last: 7, deliveries: 1})

	// The fourth answer has the 6 messages that are left.
	answer = ask(1, header, group, firstMember, []byte{0, 0, 0, 3}, limits, eight, []byte{2}, orders.id[:], accepting0to7(2))
	expectLocked(t, answer, orders, 2, lockedRange{first: 8, last: 8, deliveries: 1})
	expectLocked(t, answer, orders, 0, lockedRange{first: 8, last: 11, deliveries: 1})
	expectLocked(t, answer, orders, 1, lockedRange{first: 8, last: 8, deliveries: 1})
	if got := order(answer); !slices.Equal(got, []int32{2, 0, 1}) {
		t.Errorf("the answer is about the partitions %v, want 2, 0 and 1", got)
	}

	// The first consumer closes without acknowledging them, and its
	// connection ends. The second consumer is handed the same 6 messages.
	server.shares.connectionClosed(1)
	answer = ask(2, header, group, secondMember, []byte{0, 0, 0, 0}, limits, fiveHundred, []byte{2}, orders.id[:], threePartitions)
	expectLocked(t, answer, orders, 0, lockedRange{first: 8, last: 11, deliveries: 2})
	expectLocked(t, answer, orders, 1, lockedRange{first: 8, last: 8, deliveries: 2})
	expectLocked(t, answer, orders, 2, lockedRange{first: 8, last: 8, deliveries: 2})

	// It acknowledges all of them in one request: offset 8 of partition 2,
	// offset 8 of partition 1, and offsets 8 to 11 of partition 0.
	answer = ask(2, header, group, secondMember, []byte{0, 0, 0, 1}, limits, fiveHundred, []byte{2}, orders.id[:], []byte{
		4,          // partitions: 3
		0, 0, 0, 2, // ...partition 2
		2,                      // ...acknowledgements: 1
		0, 0, 0, 0, 0, 0, 0, 8, // ......from offset 8
		0, 0, 0, 0, 0, 0, 0, 8, // ......to offset 8
		2, 1, // ......one type for all of them: 1, "processed"
		0,          // ......no tagged fields
		0,          // ...no tagged fields
		0, 0, 0, 1, // ...partition 1
		2,
		0, 0, 0, 0, 0, 0, 0, 8,
		0, 0, 0, 0, 0, 0, 0, 8,
		2, 1,
		0,
		0,
		0, 0, 0, 0, // ...partition 0
		2,
		0, 0, 0, 0, 0, 0, 0, 8,
		0, 0, 0, 0, 0, 0, 0, 11,
		2, 1,
		0,
		0,
		0, // no tagged fields
		1, // forgotten topics: 0
		0, // no tagged fields
	})
	if got := order(answer); !slices.Equal(got, []int32{2, 1, 0}) {
		t.Errorf("the answer is about the partitions %v, want 2, 1 and 0", got)
	}

	// Every message of the topic is done.
	server.shares.mu.Lock()
	defer server.shares.mu.Unlock()
	for partition, want := range []string{"12|", "9|", "9|"} {
		if got := picture(server.shares.partitionFor("share-read-6900f4", topicPartition{orders, int32(partition)})); got != want {
			t.Errorf("partition %d ends as %q, want %q", partition, got, want)
		}
	}
}

// A request that is cut off anywhere is refused, and never half carried out.
func TestShareFetchRequestsThatAreCutOff(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))

	request := shareFetchFor("workers", "ana", 1, of(orders, 0, one(0, 0, ackAccept), one(1, 2, ackRelease)))
	request.forgotten = []testSharePartition{of(orders, 0)}
	whole := request.bytes()

	for length := 0; length < len(whole); length++ {
		if _, err := server.handleRequestOn(1, whole[:length]); err == nil {
			t.Fatalf("the first %d of %d bytes were taken for a whole request", length, len(whole))
		}
	}

	// Nothing has happened to the session or to the messages.
	server.shares.mu.Lock()
	session := server.shares.sessions[sessionKey{"workers", "ana"}]
	state := picture(server.shares.partitionFor("workers", topicPartition{orders, 0}))
	server.shares.mu.Unlock()
	if session.epoch != 1 || len(session.partitions) != 1 || state != "0|aaa" {
		t.Errorf("after the cut-off requests the session expects epoch %d and has %d partitions, and the partition is %q",
			session.epoch, len(session.partitions), state)
	}

	if _, err := server.handleRequestOn(1, whole); err != nil {
		t.Errorf("the whole request: %v", err)
	}
}

// A request can name far more partitions than a broker has. Answering it
// must take time in proportion to its size, and not to the square of it,
// which is what looking through a list for every entry would cost.
func TestShareFetchWithVeryManyPartitions(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	const many = 100_000

	// 100,000 partitions that do not exist, each of another topic.
	request := shareFetchFor("workers", "ana", 0, of(orders, 0))
	for i := 0; i < many; i++ {
		noSuchTopic := topicID{9, byte(i >> 16), byte(i >> 8), byte(i)}
		request.partitions = append(request.partitions, testSharePartition{topic: noSuchTopic, index: 0})
	}
	bytes := request.bytes()
	start := time.Now()
	response, err := server.handleRequestOn(1, bytes)
	if took := time.Since(start); took > 10*time.Second || err != nil {
		t.Errorf("answering took %v (error: %v)", took, err)
	}
	answer := decodeShareFetch(t, response)
	if answer.topics != many+1 {
		t.Errorf("the answer has %d topics, want %d", answer.topics, many+1)
	}
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 2, deliveries: 1})

	// The same partition 100,000 times over, to acknowledge and to forget.
	request = shareFetchFor("workers", "ana", 1)
	for i := 0; i < many; i++ {
		request.partitions = append(request.partitions, of(orders, 0, one(0, 0, ackAccept)))
		request.forgotten = append(request.forgotten, of(orders, 0))
	}
	bytes = request.bytes()
	start = time.Now()
	response, err = server.handleRequestOn(1, bytes)
	if took := time.Since(start); took > 10*time.Second || err != nil {
		t.Errorf("answering took %v (error: %v)", took, err)
	}
	answer = decodeShareFetch(t, response)
	// One message cannot be acknowledged 100,000 times.
	if p := answer.partition(orders, 0); len(answer.partitions) != 1 || p == nil || p.ackErrorCode != errorInvalidRecordState {
		t.Errorf("the answer has %d partitions, and says %+v about partition 0", len(answer.partitions), p)
	}
	if session := server.shares.sessions[sessionKey{"workers", "ana"}]; len(session.partitions) != 0 {
		t.Errorf("the session still has %d partitions", len(session.partitions))
	}
}

func TestShareFetchOnlyInVersion1(t *testing.T) {
	server := newTestServer(t)
	for _, version := range []int16{0, 2, 3} {
		request := newRequest(apiKeyShareFetch, version, 7)
		if _, err := server.handleRequest(request.buf); err == nil {
			t.Errorf("version %d was not refused", version)
		}
	}
}

// Clients act on the numbers: librdkafka opens a new session when it is told
// 122 or 123, and reports 121 to its program.
func TestTheErrorCodesOfShareFetchAreKafkas(t *testing.T) {
	if errorInvalidRecordState != 121 || errorShareSessionNotFound != 122 || errorInvalidShareSessionEpoch != 123 {
		t.Errorf("the error codes are %d, %d and %d; want 121, 122 and 123",
			errorInvalidRecordState, errorShareSessionNotFound, errorInvalidShareSessionEpoch)
	}
}

func TestApiVersionsOffersShareFetch(t *testing.T) {
	api, found := findAPI(apiKeyShareFetch)
	if !found || api.minVersion != 1 || api.maxVersion != 1 || !isFlexible(apiKeyShareFetch, 1) {
		t.Errorf("ShareFetch is offered as %+v (found: %v), want version 1 only, in the flexible format", api, found)
	}
}

// ---- a whole queue ----

// Three consumers work through a topic together, each with its own habits.
// Ana and Bo say what became of their messages when they ask for more. Cy
// says it at once, with a ShareAcknowledge request of its own. At the end
// every message must have been processed exactly once, or be one of those
// that were rejected.
func TestThreeConsumersWorkThroughATopic(t *testing.T) {
	server, orders := serverWithOrders(t)
	const total = 600
	for partition := int32(0); partition < 3; partition++ {
		for sent := 0; sent < total/3; sent += 25 {
			produceTo(t, server, "orders", partition, 25)
		}
	}

	type key struct {
		partition int32
		offset    int64
	}
	processed := map[key]int{}
	rejected := map[key]bool{}
	type consumer struct {
		name    string
		epoch   int32
		pending []testSharePartition // what it says in its next request
	}
	consumers := []*consumer{{name: "ana"}, {name: "bo"}, {name: "cy"}}

	for round := 0; round < 400 && len(processed)+len(rejected) < total; round++ {
		c := consumers[round%3]
		request := shareFetchFor("workers", c.name, c.epoch, c.pending...)
		if c.epoch == 0 {
			request.partitions = []testSharePartition{of(orders, 0), of(orders, 1), of(orders, 2)}
		}
		request.maxRecords = int32(7 + 11*(round%5))
		answer := shareFetch(t, server, connectionID(1+round%3), request)
		if answer.errorCode != errorNone {
			t.Fatalf("round %d: %s was refused: error %d (%s)", round, c.name, answer.errorCode, answer.errorMessage)
		}
		c.epoch++
		c.pending = nil

		handed := 0
		for _, p := range answer.partitions {
			if p.errorCode != errorNone || p.ackErrorCode != errorNone {
				t.Fatalf("round %d: partition %d: error %d, acknowledgement error %d", round, p.index, p.errorCode, p.ackErrorCode)
			}
			var acks []acknowledgement
			for _, locked := range p.ranges {
				for offset := locked.first; offset <= locked.last; offset++ {
					handed++
					k := key{p.index, offset}
					// Ana processes everything. Bo gives every third message
					// back the first time he sees it. Cy rejects every tenth.
					switch {
					case c.name == "bo" && offset%3 == 0 && locked.deliveries == 1:
						acks = append(acks, one(offset, offset, ackRelease))
					case c.name == "cy" && offset%10 == 0:
						rejected[k] = true
						acks = append(acks, one(offset, offset, ackReject))
					default:
						processed[k]++
						acks = append(acks, one(offset, offset, ackAccept))
					}
				}
			}
			if len(acks) > 0 {
				c.pending = append(c.pending, testSharePartition{topic: p.topic, index: p.index, acks: acks})
			}
		}
		if handed > int(request.maxRecords) {
			t.Fatalf("round %d: %s asked for %d messages and was handed %d", round, c.name, request.maxRecords, handed)
		}

		if c.name == "cy" && len(c.pending) > 0 {
			answer := shareAcknowledge(t, server, "workers", c.name, c.epoch, c.pending...)
			if answer.errorCode != errorNone {
				t.Fatalf("round %d: cy's acknowledgements were refused: error %d (%s)", round, answer.errorCode, answer.errorMessage)
			}
			for _, p := range answer.partitions {
				if p.errorCode != errorNone {
					t.Fatalf("round %d: cy's acknowledgements for partition %d: error %d", round, p.index, p.errorCode)
				}
			}
			c.epoch++
			c.pending = nil
		}
	}

	// The last acknowledgements are still to be sent. Ana closes her session
	// with a ShareAcknowledge, like a real client. Bo and Cy use a ShareFetch.
	for i, c := range consumers {
		if c.name == "ana" {
			answer := shareAcknowledge(t, server, "workers", c.name, closeSessionEpoch, c.pending...)
			for _, p := range answer.partitions {
				if p.errorCode != errorNone {
					t.Errorf("ana closing: partition %d: error %d", p.index, p.errorCode)
				}
			}
			continue
		}
		answer := shareFetch(t, server, connectionID(1+i), shareFetchFor("workers", c.name, closeSessionEpoch, c.pending...))
		for _, p := range answer.partitions {
			if p.ackErrorCode != errorNone {
				t.Errorf("%s closing: partition %d: acknowledgement error %d", c.name, p.index, p.ackErrorCode)
			}
		}
	}

	for partition := int32(0); partition < 3; partition++ {
		for offset := int64(0); offset < total/3; offset++ {
			k := key{partition, offset}
			switch {
			case rejected[k] && processed[k] > 0:
				t.Errorf("partition %d offset %d was both rejected and processed", partition, offset)
			case !rejected[k] && processed[k] != 1:
				t.Errorf("partition %d offset %d was processed %d times", partition, offset, processed[k])
			}
		}
		server.shares.mu.Lock()
		state := picture(server.shares.partitionFor("workers", topicPartition{orders, partition}))
		server.shares.mu.Unlock()
		if want := fmt.Sprintf("%d|", total/3); state != want {
			t.Errorf("partition %d ends as %q, want %q: everything done", partition, state, want)
		}
	}
	if len(rejected) == 0 {
		t.Error("no message was rejected: the test did not do what it set out to")
	}
}
