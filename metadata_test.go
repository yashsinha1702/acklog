package main

import (
	"bytes"
	"fmt"
	"net"
	"slices"
	"strconv"
	"testing"
)

// ---- helpers ----

// metadataRequest builds a Metadata request for topics by name, in the format
// of the given version. Passing nil for the names asks for all topics;
// passing an empty list asks for none.
func metadataRequest(version int16, names []string) []byte {
	if names == nil {
		return metadataRequestFor(version, nil)
	}
	wanted := []wantedTopic{}
	for _, name := range names {
		wanted = append(wanted, wantedTopic{name: name})
	}
	return metadataRequestFor(version, wanted)
}

// metadataRequestFor builds a Metadata request for topics by name or by ID.
// Passing nil asks for all topics.
func metadataRequestFor(version int16, wanted []wantedTopic) []byte {
	w := newRequestFor(apiKeyMetadata, version, 7)
	if wanted == nil {
		if w.flexible {
			w.uvarint(0) // no array
		} else {
			w.arrayLength(-1)
		}
	} else {
		w.arrayLength(len(wanted))
		for _, want := range wanted {
			if version >= 10 {
				w.uuid(want.id)
			}
			if version >= 10 {
				w.nullableString(want.name) // from version 10 on, the name may be left out
			} else {
				w.string(want.name)
			}
			w.noTaggedFields()
		}
	}
	w.bool(true) // allow auto topic creation
	if version >= 8 && version <= 10 {
		w.bool(false) // include what the client may do with the cluster
	}
	if version >= 8 {
		w.bool(false) // include what the client may do with each topic
	}
	w.noTaggedFields()
	return w.buf
}

// decodedMetadata holds the parts of a Metadata response that the tests check.
type decodedMetadata struct {
	host       string // of the last broker in the list, and in most tests there is only one
	port       int32
	brokers    []string // all of them: the ID and the address
	controller int32
	topics     []decodedTopic
	whoLeads   []whoLeads // about every partition of every topic, one after another
	errorCode  int16      // for the request as a whole; only from version 13 on
}

type decodedTopic struct {
	errorCode  int16
	name       string
	partitions int
}

// decodeMetadata reads a Metadata response. It fails the test if the bytes do
// not have exactly the shape that this version of the response should have.
func decodeMetadata(t *testing.T, version int16, response []byte) decodedMetadata {
	t.Helper()
	decoded, _ := decodeMetadataWithIDs(t, version, response)
	return decoded
}

// decodeMetadataWithIDs also returns the ID of each topic, in the order of the
// response. Before version 10 there are none, and every ID comes back as
// noTopicID.
func decodeMetadataWithIDs(t *testing.T, version int16, response []byte) (decodedMetadata, []topicID) {
	t.Helper()
	r := &reader{buf: response}
	var decoded decodedMetadata
	var ids []topicID

	r.int32() // correlation ID
	r.flexible = version >= 9
	r.skipTaggedFields() // the end of the response header
	r.int32()            // throttle time

	brokers := r.arrayLength()
	for i := 0; i < brokers; i++ {
		id := r.int32()
		decoded.host = r.string()
		decoded.port = r.int32()
		decoded.brokers = append(decoded.brokers, fmt.Sprintf("%d %s:%d", id, decoded.host, decoded.port))
		r.string() // rack
		r.skipTaggedFields()
	}
	r.string() // cluster ID
	decoded.controller = r.int32()

	topics := r.arrayLength()
	for i := 0; i < topics; i++ {
		var topic decodedTopic
		var id topicID
		topic.errorCode = r.int16()
		topic.name = r.string()
		if version >= 10 {
			id = r.uuid()
		}
		r.bool() // is internal
		topic.partitions = r.arrayLength()
		for j := 0; j < topic.partitions; j++ {
			if code, index := r.int16(), r.int32(); code != errorNone || index != int32(j) {
				t.Errorf("version %d: partition %d of %q has the number %d and error %d", version, j, topic.name, index, code)
			}
			who := whoLeads{leader: r.int32()}
			if version >= 7 {
				if epoch := r.int32(); epoch != -1 {
					t.Errorf("version %d: partition %d of %q has leader epoch %d, want -1 for \"not known\"", version, j, topic.name, epoch)
				}
			}
			brokers := func() (ids []int32) {
				for k, n := 0, r.arrayLength(); k < n; k++ {
					ids = append(ids, r.int32())
				}
				return ids
			}
			who.replicas, who.inSync = brokers(), brokers()
			if version >= 5 {
				who.offline = brokers()
			}
			decoded.whoLeads = append(decoded.whoLeads, who)
			r.skipTaggedFields()
		}
		if version >= 8 {
			if operations := r.int32(); operations != -2147483648 {
				t.Errorf("version %d: topic %q reports the allowed operations %d, want the number for \"not reported\"", version, topic.name, operations)
			}
		}
		r.skipTaggedFields()
		decoded.topics = append(decoded.topics, topic)
		ids = append(ids, id)
	}
	if version >= 8 && version <= 10 {
		if operations := r.int32(); operations != -2147483648 {
			t.Errorf("version %d: the cluster reports the allowed operations %d, want the number for \"not reported\"", version, operations)
		}
	}
	if version >= 13 {
		decoded.errorCode = r.int16()
	}
	r.skipTaggedFields()

	if r.err != nil {
		t.Fatalf("version %d response is too short: %v", version, r.err)
	}
	if len(r.buf) != 0 {
		t.Fatalf("version %d response has %d bytes left over", version, len(r.buf))
	}
	return decoded, ids
}

// ---- the response format, byte by byte ----

func TestMetadataResponseBytes(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 2, false)

	got, err := server.handleRequest([]byte{
		0, 3, // api key: Metadata
		0, 6, // api version 6
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0xff, 0xff, 0xff, 0xff, // topics: no array, which means "all topics"
		1, // allow auto topic creation: yes
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms

		0, 0, 0, 1, // 1 broker
		0, 0, 0, 1, // ...node ID 1
		0, 9, '1', '2', '7', '.', '0', '.', '0', '.', '1', // ...host
		0, 0, 0x23, 0x84, // ...port 9092
		0xff, 0xff, // ...rack: not set

		0, 6, 'a', 'c', 'k', 'l', 'o', 'g', // cluster ID
		0, 0, 0, 1, // controller: node 1

		0, 0, 0, 1, // 1 topic
		0, 0, // ...no error
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0,          // ...not an internal topic
		0, 0, 0, 2, // ...2 partitions

		0, 0, // partition: no error
		0, 0, 0, 0, // ...number 0
		0, 0, 0, 1, // ...leader: node 1
		0, 0, 0, 1, 0, 0, 0, 1, // ...replicas: 1 item, node 1
		0, 0, 0, 1, 0, 0, 0, 1, // ...in-sync replicas: 1 item, node 1
		0, 0, 0, 0, // ...offline replicas: none

		0, 0, // partition: no error
		0, 0, 0, 1, // ...number 1
		0, 0, 0, 1, // ...leader: node 1
		0, 0, 0, 1, 0, 0, 0, 1, // ...replicas: 1 item, node 1
		0, 0, 0, 1, 0, 0, 0, 1, // ...in-sync replicas: 1 item, node 1
		0, 0, 0, 0, // ...offline replicas: none
	}
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// Version 8 is still in the old format, with the fields that versions 7 and 8
// added.
func TestMetadataVersion8ResponseBytes(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 1, false)

	got, err := server.handleRequest([]byte{
		0, 3, // api key: Metadata
		0, 8, // api version 8
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, 0, 0, 1, // topics: 1
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...by name
		1, // allow auto topic creation: yes
		1, // say what I may do with the cluster: yes
		1, // say what I may do with each topic: yes
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms

		0, 0, 0, 1, // 1 broker
		0, 0, 0, 1, // ...node ID 1
		0, 9, '1', '2', '7', '.', '0', '.', '0', '.', '1', // ...host
		0, 0, 0x23, 0x84, // ...port 9092
		0xff, 0xff, // ...rack: not set

		0, 6, 'a', 'c', 'k', 'l', 'o', 'g', // cluster ID
		0, 0, 0, 1, // controller: node 1

		0, 0, 0, 1, // 1 topic
		0, 0, // ...no error
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0,          // ...not an internal topic
		0, 0, 0, 1, // ...1 partition

		0, 0, // partition: no error
		0, 0, 0, 0, // ...number 0
		0, 0, 0, 1, // ...leader: node 1
		0xff, 0xff, 0xff, 0xff, // ...leader epoch: not known (new in version 7)
		0, 0, 0, 1, 0, 0, 0, 1, // ...replicas: 1 item, node 1
		0, 0, 0, 1, 0, 0, 0, 1, // ...in-sync replicas: 1 item, node 1
		0, 0, 0, 0, // ...offline replicas: none

		0x80, 0, 0, 0, // what the client may do with the topic: not reported (new in version 8)
		0x80, 0, 0, 0, // what the client may do with the cluster: not reported (new in version 8)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// Version 12 is in the flexible format and carries the topic's ID.
func TestMetadataVersion12ResponseBytes(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 2, false)
	orders, _ := server.topics.get("orders")

	got, err := server.handleRequest([]byte{
		0, 3, // api key: Metadata
		0, 12, // api version 12
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID (in the old style, as always)
		0, // header: no tagged fields

		2,                                              // topics: 1 (stored as 1 + 1)
		0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, // ...no ID: this one is asked for by name
		7, 'o', 'r', 'd', 'e', 'r', 's', // ...name (6 + 1 bytes)
		0, // ...no tagged fields
		1, // allow auto topic creation: yes
		0, // say what I may do with each topic: no
		0, // request: no tagged fields
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0,          // header: no tagged fields
		0, 0, 0, 0, // throttle time: 0 ms

		2,          // 1 broker
		0, 0, 0, 1, // ...node ID 1
		10, '1', '2', '7', '.', '0', '.', '0', '.', '1', // ...host
		0, 0, 0x23, 0x84, // ...port 9092
		0, // ...rack: not set
		0, // ...no tagged fields

		7, 'a', 'c', 'k', 'l', 'o', 'g', // cluster ID
		0, 0, 0, 1, // controller: node 1

		2,    // 1 topic
		0, 0, // ...no error
		7, 'o', 'r', 'd', 'e', 'r', 's', // ...name
	}
	want = append(want, orders.id[:]...) // ...its ID (new in version 10)
	want = append(want,
		0, // ...not an internal topic
		3, // ...2 partitions

		0, 0, // partition: no error
		0, 0, 0, 0, // ...number 0
		0, 0, 0, 1, // ...leader: node 1
		0xff, 0xff, 0xff, 0xff, // ...leader epoch: not known
		2, 0, 0, 0, 1, // ...replicas: 1 item, node 1
		2, 0, 0, 0, 1, // ...in-sync replicas: 1 item, node 1
		1, // ...offline replicas: none
		0, // ...no tagged fields

		0, 0, // partition: no error
		0, 0, 0, 1, // ...number 1
		0, 0, 0, 1, // ...leader: node 1
		0xff, 0xff, 0xff, 0xff, // ...leader epoch: not known
		2, 0, 0, 0, 1, // ...replicas: 1 item, node 1
		2, 0, 0, 0, 1, // ...in-sync replicas: 1 item, node 1
		1, // ...offline replicas: none
		0, // ...no tagged fields

		0x80, 0, 0, 0, // what the client may do with the topic: not reported
		0, // topic: no tagged fields
		0, // response: no tagged fields
	)
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// A topic that was not found by its ID has no name. From version 12 on a
// response can say "no name". Before that it can only give an empty one.
func TestMetadataWritesATopicWithoutAName(t *testing.T) {
	id := topicID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	w := &writer{flexible: true}
	writeTopicMetadata(w, 12, topicAnswer{errorCode: errorUnknownTopicID, id: id}, whoLeads{})
	want := []byte{
		0, 100, // error: no topic has this ID
		0,                                                     // name: none
		1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, // the ID that was asked for
		0,             // not an internal topic
		1,             // no partitions
		0x80, 0, 0, 0, // what the client may do with the topic: not reported
		0, // no tagged fields
	}
	if !bytes.Equal(w.buf, want) {
		t.Errorf("version 12:\ngot  %v\nwant %v", w.buf, want)
	}

	w = &writer{flexible: true}
	writeTopicMetadata(w, 11, topicAnswer{errorCode: errorInvalidRequest, id: id}, whoLeads{})
	want = []byte{
		0, 42, // error: the request makes no sense
		1,                                                     // name: empty (stored as 0 + 1)
		1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, // the ID that was sent
		0,             // not an internal topic
		1,             // no partitions
		0x80, 0, 0, 0, // what the client may do with the topic: not reported
		0, // no tagged fields
	}
	if !bytes.Equal(w.buf, want) {
		t.Errorf("version 11:\ngot  %v\nwant %v", w.buf, want)
	}
}

// ---- which topics come back ----

func TestMetadataForAllTopics(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("payments", 1, false)
	server.topics.create("orders", 3, false)

	orders, _ := server.topics.get("orders")
	payments, _ := server.topics.get("payments")

	// Every version we support must give the same answer.
	for version := int16(4); version <= 13; version++ {
		response, err := server.handleRequest(metadataRequest(version, nil))
		if err != nil {
			t.Fatalf("version %d: unexpected error: %v", version, err)
		}
		decoded, ids := decodeMetadataWithIDs(t, version, response)

		if decoded.host != "127.0.0.1" || decoded.port != 9092 || decoded.controller != 1 || decoded.errorCode != errorNone {
			t.Errorf("version %d: broker is %s:%d, controller %d, error %d", version, decoded.host, decoded.port, decoded.controller, decoded.errorCode)
		}
		want := []decodedTopic{{errorNone, "orders", 3}, {errorNone, "payments", 1}}
		if len(decoded.topics) != 2 || decoded.topics[0] != want[0] || decoded.topics[1] != want[1] {
			t.Fatalf("version %d: got topics %+v, want %+v", version, decoded.topics, want)
		}

		// From version 10 on, each topic comes with its ID.
		wantIDs := []topicID{noTopicID, noTopicID}
		if version >= 10 {
			wantIDs = []topicID{orders.id, payments.id}
		}
		if ids[0] != wantIDs[0] || ids[1] != wantIDs[1] {
			t.Errorf("version %d: got the topic IDs %v, want %v", version, ids, wantIDs)
		}
	}
}

func TestMetadataForNamedTopics(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 3, false)
	server.topics.create("payments", 1, false)
	orders, _ := server.topics.get("orders")

	for version := int16(4); version <= 13; version++ {
		response, err := server.handleRequest(metadataRequest(version, []string{"orders", "missing"}))
		if err != nil {
			t.Fatalf("version %d: unexpected error: %v", version, err)
		}
		decoded, ids := decodeMetadataWithIDs(t, version, response)

		want := []decodedTopic{
			{errorNone, "orders", 3},
			{errorUnknownTopicOrPartition, "missing", 0},
		}
		if len(decoded.topics) != 2 || decoded.topics[0] != want[0] || decoded.topics[1] != want[1] {
			t.Fatalf("version %d: got topics %+v, want %+v", version, decoded.topics, want)
		}
		if version >= 10 && (ids[0] != orders.id || ids[1] != noTopicID) {
			t.Errorf("version %d: got the topic IDs %v, want the ID of orders and none for the missing topic", version, ids)
		}
	}
}

// An empty list is not the same as no list: the client wants the brokers only.
func TestMetadataForNoTopics(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 3, false)

	for version := int16(4); version <= 13; version++ {
		response, err := server.handleRequest(metadataRequest(version, []string{}))
		if err != nil {
			t.Fatalf("version %d: unexpected error: %v", version, err)
		}
		decoded := decodeMetadata(t, version, response)

		if len(decoded.topics) != 0 {
			t.Errorf("version %d: got topics %+v, want none", version, decoded.topics)
		}
		if decoded.host != "127.0.0.1" || decoded.port != 9092 {
			t.Errorf("version %d: the broker is %s:%d, want 127.0.0.1:9092", version, decoded.host, decoded.port)
		}
	}
}

// ---- asking for a topic by its ID ----

func TestMetadataForTopicsByID(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 3, false)
	server.topics.create("payments", 1, false)
	orders, _ := server.topics.get("orders")
	payments, _ := server.topics.get("payments")
	nobodys := newTopicID()

	for _, version := range []int16{12, 13} {
		// The second topic is asked for by an ID that no topic has. The name
		// that comes with it does not help: only the ID counts.
		wanted := []wantedTopic{{id: payments.id}, {id: nobodys, name: "orders"}, {id: orders.id}}
		response, err := server.handleRequest(metadataRequestFor(version, wanted))
		if err != nil {
			t.Fatalf("version %d: unexpected error: %v", version, err)
		}
		decoded, ids := decodeMetadataWithIDs(t, version, response)

		want := []decodedTopic{
			{errorNone, "payments", 1},
			{errorUnknownTopicID, "", 0}, // no name can be given, not even the one that was sent
			{errorNone, "orders", 3},
		}
		if len(decoded.topics) != 3 || decoded.topics[0] != want[0] || decoded.topics[1] != want[1] || decoded.topics[2] != want[2] {
			t.Fatalf("version %d: got topics %+v, want %+v", version, decoded.topics, want)
		}
		if ids[0] != payments.id || ids[1] != nobodys || ids[2] != orders.id {
			t.Errorf("version %d: got the topic IDs %v, want the three that were asked for", version, ids)
		}
		if decoded.errorCode != errorNone {
			t.Errorf("version %d: the request as a whole got error %d, want none", version, decoded.errorCode)
		}
	}
}

// Kafka's rule: when a request names any topic by ID, only the IDs count. A
// topic named without an ID is left out of the answer.
func TestMetadataByIDLeavesOutTopicsWithoutOne(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 3, false)
	server.topics.create("payments", 1, false)
	payments, _ := server.topics.get("payments")

	// The first topic is asked for by name, the second by ID. The third has
	// both: its ID decides, even though the name is another topic's.
	wanted := []wantedTopic{{name: "orders"}, {id: payments.id}, {id: payments.id, name: "orders"}}
	response, err := server.handleRequest(metadataRequestFor(12, wanted))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	decoded, ids := decodeMetadataWithIDs(t, 12, response)

	want := decodedTopic{errorNone, "payments", 1}
	if len(decoded.topics) != 2 || decoded.topics[0] != want || decoded.topics[1] != want {
		t.Fatalf("got topics %+v, want payments twice", decoded.topics)
	}
	if ids[0] != payments.id || ids[1] != payments.id {
		t.Errorf("got the topic IDs %v, want the ID of payments twice", ids)
	}
}

// Versions 10 and 11 have room for a topic's ID in the request but may not use
// it. And a topic that comes with neither a name nor an ID cannot be found.
func TestMetadataRefusesTopicsItCannotIdentify(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 3, false)
	orders, _ := server.topics.get("orders")

	cases := []struct {
		version int16
		wanted  wantedTopic
	}{
		{10, wantedTopic{id: orders.id}},
		{11, wantedTopic{id: orders.id}},
		{11, wantedTopic{id: orders.id, name: "orders"}},
		{10, wantedTopic{}},
		{11, wantedTopic{}},
		{12, wantedTopic{}},
		{13, wantedTopic{}},
	}
	for _, c := range cases {
		// A topic that is fine is asked for in the same request. It is answered as usual.
		response, err := server.handleRequest(metadataRequestFor(c.version, []wantedTopic{c.wanted, {name: "orders"}}))
		if err != nil {
			t.Fatalf("version %d: unexpected error: %v", c.version, err)
		}
		decoded, ids := decodeMetadataWithIDs(t, c.version, response)

		if len(decoded.topics) != 2 {
			t.Fatalf("version %d, asking for %+v: got %d topics, want 2", c.version, c.wanted, len(decoded.topics))
		}
		if refused := (decodedTopic{errorInvalidRequest, c.wanted.name, 0}); decoded.topics[0] != refused || ids[0] != c.wanted.id {
			t.Errorf("version %d, asking for %+v: got %+v with ID %v, want error %d with the name and ID that were sent",
				c.version, c.wanted, decoded.topics[0], ids[0], errorInvalidRequest)
		}
		if fine := (decodedTopic{errorNone, "orders", 3}); decoded.topics[1] != fine || ids[1] != orders.id {
			t.Errorf("version %d: the topic that was asked for properly came back as %+v", c.version, decoded.topics[1])
		}
	}

	// Before version 10 a name cannot be left out, only be empty. No topic has
	// an empty name.
	response, err := server.handleRequest(metadataRequest(9, []string{""}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if decoded := decodeMetadata(t, 9, response); len(decoded.topics) != 1 || decoded.topics[0] != (decodedTopic{errorUnknownTopicOrPartition, "", 0}) {
		t.Errorf("version 9, asking for the empty name: got %+v, want an unknown topic", decoded.topics)
	}
}

// ---- what real clients send ----

// These request bodies were recorded from librdkafka 2.16.0 and kafka-python
// 3.0.13 while they talked to this broker.
func TestMetadataRequestsOfRealClients(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("ids-a", 2, false)
	server.topics.create("ids-b", 2, false)

	// Asking for the topic "ids-a" by name: one topic, with no ID, the name,
	// and no tagged fields. Then "create it if it is missing": no, "say what I
	// may do with it": yes, and no tagged fields. Both clients send the same.
	byName := []byte{2}
	byName = append(byName, make([]byte, 16)...)
	byName = append(byName, 6, 'i', 'd', 's', '-', 'a', 0)
	byName = append(byName, 0, 1, 0)

	// Asking for the same topic by its ID: one topic, with its ID, no name,
	// and no tagged fields. Then two times "no", and no tagged fields. This
	// is what librdkafka's share consumer sends when the broker has told it
	// which partitions it may read, because the broker names them by ID.
	idsA, _ := server.topics.get("ids-a")
	byID := []byte{2}
	byID = append(byID, idsA.id[:]...)
	byID = append(byID, 0, 0)
	byID = append(byID, 0, 0, 0)

	cases := []struct {
		client  string
		version byte
		body    []byte
		want    []string // the topics in the answer
	}{
		{"librdkafka, brokers only", 13, []byte{1, 0, 0, 0}, nil},
		{"kafka-python, brokers only", 13, []byte{1, 1, 0, 0}, nil},
		{"kafka-python, all topics", 13, []byte{0, 0, 1, 0}, []string{"ids-a", "ids-b"}},
		{"both clients, one topic by name", 13, byName, []string{"ids-a"}},
		{"librdkafka, one topic by ID", 13, byID, []string{"ids-a"}},

		// "Describe the cluster" is sent in version 10, the last one that can
		// ask what the client may do with the cluster. It asks for no topics.
		{"librdkafka, describing the cluster", 10, []byte{1, 0, 1, 0, 0}, nil},

		// For "all topics" librdkafka sends four zero bytes where the format has
		// one. Kafka reads the first as "all topics" and the next three as the
		// fields that follow, and does not look at the bytes that are left
		// over: the real fields. A broker that refused left-over bytes would
		// lose this client.
		{"librdkafka, all topics", 13, []byte{0, 0, 0, 0, 1, 0, 0}, []string{"ids-a", "ids-b"}},
	}
	for _, c := range cases {
		// The header: Metadata, the version, correlation ID 7, the client ID
		// "compat-check", and no tagged fields.
		request := []byte{0, 3, 0, c.version, 0, 0, 0, 7, 0, 12}
		request = append(request, "compat-check"...)
		request = append(request, 0)
		request = append(request, c.body...)

		response, err := server.handleRequest(request)
		if err != nil {
			t.Errorf("%s: unexpected error: %v", c.client, err)
			continue
		}
		decoded, ids := decodeMetadataWithIDs(t, int16(c.version), response)

		if len(decoded.topics) != len(c.want) {
			t.Errorf("%s: got the topics %+v, want %v", c.client, decoded.topics, c.want)
			continue
		}
		for i, name := range c.want {
			topic, _ := server.topics.get(name)
			if decoded.topics[i] != (decodedTopic{errorNone, name, 2}) || ids[i] != topic.id {
				t.Errorf("%s: topic %d came back as %+v with ID %v, want %s with its ID", c.client, i, decoded.topics[i], ids[i], name)
			}
		}
	}
}

// ---- requests that are cut off ----

func TestMetadataRequestThatIsCutOff(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 3, false)
	orders, _ := server.topics.get("orders")

	for _, version := range []int16{4, 8, 9, 10, 12, 13} {
		whole := metadataRequestFor(version, []wantedTopic{{name: "orders"}, {name: "payments"}})
		if version >= 12 {
			whole = metadataRequestFor(version, []wantedTopic{{id: orders.id}, {id: newTopicID()}})
		}
		if _, err := server.handleRequest(whole); err != nil {
			t.Fatalf("version %d: the whole request was refused: %v", version, err)
		}

		headerLength := 14 // api key, version, correlation ID and the client ID "test"
		for cut := len(whole) - 1; cut >= headerLength; cut-- {
			if _, err := server.handleRequest(whole[:cut]); err == nil {
				t.Errorf("version %d: a request cut off after %d of %d bytes was answered", version, cut, len(whole))
			}
		}
	}
}

// ---- over a real TCP connection ----

// The address in the response must be the one the server is listening on,
// because clients use it for their next connection.
func TestMetadataGivesTheListeningAddress(t *testing.T) {
	address := startServer(t)
	conn := connect(t, address)

	// Once in the old format and once in the flexible one, on one connection.
	for _, version := range []int16{6, 13} {
		send(t, conn, metadataRequest(version, nil))
		decoded := decodeMetadata(t, version, receive(t, conn))

		advertised := net.JoinHostPort(decoded.host, strconv.Itoa(int(decoded.port)))
		if advertised != address {
			t.Errorf("version %d: the response says the broker is at %s, but it listens on %s", version, advertised, address)
		}
	}
}

// With an advertised address, that is where clients are sent: in the list of
// brokers, and when a consumer group asks for its coordinator.
func TestClientsAreToldTheAdvertisedAddress(t *testing.T) {
	server := newTestServer(t) // it says it is at 127.0.0.1:9092
	if err := server.Advertise([]string{"broker.example.com:19092"}); err != nil {
		t.Fatalf("advertising an address: %v", err)
	}

	response, err := server.handleRequest(metadataRequest(6, nil))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if decoded := decodeMetadata(t, 6, response); decoded.host != "broker.example.com" || decoded.port != 19092 {
		t.Errorf("Metadata says the broker is at %s:%d, want broker.example.com:19092", decoded.host, decoded.port)
	}

	findCoordinator := newRequest(apiKeyFindCoordinator, 2, 7)
	findCoordinator.string("billing")
	findCoordinator.buf = append(findCoordinator.buf, 0) // for a consumer group
	response, err = server.handleRequest(findCoordinator.buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	r := &reader{buf: response}
	r.int32()  // correlation ID
	r.int32()  // throttle time
	r.int16()  // error code
	r.string() // error message
	r.int32()  // the coordinator's node ID
	if host, port := r.string(), r.int32(); host != "broker.example.com" || port != 19092 {
		t.Errorf("FindCoordinator says the coordinator is at %s:%d, want broker.example.com:19092", host, port)
	}

	// An IPv6 address is written in square brackets, and handed out without.
	if err := server.Advertise([]string{"[::1]:9093"}); err != nil || server.addresses[0] != (brokerAddress{"::1", 9093}) {
		t.Errorf("advertising [::1]:9093: got %v and error %v", server.addresses, err)
	}
}

func TestAdvertiseRefusesWhatIsNotAnAddress(t *testing.T) {
	server := newTestServer(t) // it says it is at 127.0.0.1:9092

	for _, addresses := range [][]string{
		{""},
		{"broker.example.com"},
		{":9092"},
		{"broker.example.com:"},
		{"broker.example.com:kafka"},
		{"broker.example.com:0"},
		{"broker.example.com:-1"},
		{"broker.example.com:65536"},
		{}, // there is one broker, so there has to be one address
		{"broker.example.com:19092", "broker.example.com:19093"},
	} {
		if err := server.Advertise(addresses); err == nil {
			t.Errorf("%q was accepted", addresses)
		}
	}
	if !slices.Equal(server.addresses, []brokerAddress{{"127.0.0.1", 9092}}) {
		t.Errorf("after only refused addresses the broker says it is at %v, want 127.0.0.1:9092", server.addresses)
	}
}

// A version we did not list in ApiVersions is a client mistake. We close the
// connection, as Kafka does.
func TestUnsupportedMetadataVersionClosesConnection(t *testing.T) {
	for _, version := range []int16{3, 14} { // one too old, one that does not exist yet
		conn := connect(t, startServer(t))

		send(t, conn, metadataRequest(version, nil))
		expectClosed(t, conn)
	}
}
