package main

import (
	"bytes"
	"net"
	"strconv"
	"testing"
)

// ---- helpers ----

// metadataRequest builds a Metadata request. Passing nil for the names asks
// for all topics; passing an empty list asks for none.
func metadataRequest(version int16, names []string) []byte {
	w := newRequest(apiKeyMetadata, version, 7)
	if names == nil {
		w.arrayLength(-1)
	} else {
		w.arrayLength(len(names))
		for _, name := range names {
			w.string(name)
		}
	}
	w.bool(true) // allow auto topic creation
	return w.buf
}

// decodedMetadata holds the parts of a Metadata response that the tests check.
type decodedMetadata struct {
	host       string
	port       int32
	controller int32
	topics     []decodedTopic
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
	r := &reader{buf: response}
	var decoded decodedMetadata

	r.int32() // correlation ID
	r.int32() // throttle time

	brokers := r.arrayLength()
	for i := 0; i < brokers; i++ {
		r.int32() // node ID
		decoded.host = r.string()
		decoded.port = r.int32()
		r.string() // rack
	}
	r.string() // cluster ID
	decoded.controller = r.int32()

	topics := r.arrayLength()
	for i := 0; i < topics; i++ {
		var topic decodedTopic
		topic.errorCode = r.int16()
		topic.name = r.string()
		r.bool() // is internal
		topic.partitions = r.arrayLength()
		for j := 0; j < topic.partitions; j++ {
			r.int16()                            // error code
			r.int32()                            // partition index
			r.int32()                            // leader
			for lists := 0; lists < 2; lists++ { // replicas, then in-sync replicas
				for k, n := 0, r.arrayLength(); k < n; k++ {
					r.int32()
				}
			}
			if version >= 5 {
				for k, n := 0, r.arrayLength(); k < n; k++ { // offline replicas
					r.int32()
				}
			}
		}
		decoded.topics = append(decoded.topics, topic)
	}

	if r.err != nil {
		t.Fatalf("version %d response is too short: %v", version, r.err)
	}
	if len(r.buf) != 0 {
		t.Fatalf("version %d response has %d bytes left over", version, len(r.buf))
	}
	return decoded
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

// ---- which topics come back ----

func TestMetadataForAllTopics(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("payments", 1, false)
	server.topics.create("orders", 3, false)

	// Every version we support must give the same answer.
	for version := int16(4); version <= 6; version++ {
		response, err := server.handleRequest(metadataRequest(version, nil))
		if err != nil {
			t.Fatalf("version %d: unexpected error: %v", version, err)
		}
		decoded := decodeMetadata(t, version, response)

		if decoded.host != "127.0.0.1" || decoded.port != 9092 || decoded.controller != nodeID {
			t.Errorf("version %d: broker is %s:%d, controller %d", version, decoded.host, decoded.port, decoded.controller)
		}
		want := []decodedTopic{{errorNone, "orders", 3}, {errorNone, "payments", 1}}
		if len(decoded.topics) != 2 || decoded.topics[0] != want[0] || decoded.topics[1] != want[1] {
			t.Errorf("version %d: got topics %+v, want %+v", version, decoded.topics, want)
		}
	}
}

func TestMetadataForNamedTopics(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 3, false)
	server.topics.create("payments", 1, false)

	response, err := server.handleRequest(metadataRequest(6, []string{"orders", "missing"}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	decoded := decodeMetadata(t, 6, response)

	want := []decodedTopic{
		{errorNone, "orders", 3},
		{errorUnknownTopicOrPartition, "missing", 0},
	}
	if len(decoded.topics) != 2 || decoded.topics[0] != want[0] || decoded.topics[1] != want[1] {
		t.Errorf("got topics %+v, want %+v", decoded.topics, want)
	}
}

// An empty list is not the same as no list: the client wants the brokers only.
func TestMetadataForNoTopics(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 3, false)

	response, err := server.handleRequest(metadataRequest(6, []string{}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	decoded := decodeMetadata(t, 6, response)

	if len(decoded.topics) != 0 {
		t.Errorf("got topics %+v, want none", decoded.topics)
	}
}

// ---- over a real TCP connection ----

// The address in the response must be the one the server is listening on,
// because clients use it for their next connection.
func TestMetadataGivesTheListeningAddress(t *testing.T) {
	address := startServer(t)
	conn := connect(t, address)

	send(t, conn, metadataRequest(6, nil))
	decoded := decodeMetadata(t, 6, receive(t, conn))

	advertised := net.JoinHostPort(decoded.host, strconv.Itoa(int(decoded.port)))
	if advertised != address {
		t.Errorf("response says the broker is at %s, but it listens on %s", advertised, address)
	}
}

// With an advertised address, that is where clients are sent: in the list of
// brokers, and when a consumer group asks for its coordinator.
func TestClientsAreToldTheAdvertisedAddress(t *testing.T) {
	server := newTestServer(t) // it says it is at 127.0.0.1:9092
	if err := server.Advertise("broker.example.com:19092"); err != nil {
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
	if err := server.Advertise("[::1]:9093"); err != nil || server.host != "::1" || server.port != 9093 {
		t.Errorf("advertising [::1]:9093: got host %q, port %d and error %v", server.host, server.port, err)
	}
}

func TestAdvertiseRefusesWhatIsNotAnAddress(t *testing.T) {
	server := newTestServer(t) // it says it is at 127.0.0.1:9092

	for _, address := range []string{
		"",
		"broker.example.com",
		":9092",
		"broker.example.com:",
		"broker.example.com:kafka",
		"broker.example.com:0",
		"broker.example.com:-1",
		"broker.example.com:65536",
	} {
		if err := server.Advertise(address); err == nil {
			t.Errorf("%q was accepted as an address", address)
		}
	}
	if server.host != "127.0.0.1" || server.port != 9092 {
		t.Errorf("after only refused addresses the broker says it is at %s:%d, want 127.0.0.1:9092", server.host, server.port)
	}
}

// A version we did not list in ApiVersions is a client mistake. We close the
// connection, as Kafka does.
func TestUnsupportedMetadataVersionClosesConnection(t *testing.T) {
	conn := connect(t, startServer(t))

	send(t, conn, metadataRequest(9, nil))
	expectClosed(t, conn)
}
