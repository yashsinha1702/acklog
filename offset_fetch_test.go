package main

import (
	"bytes"
	"testing"
)

// ---- helpers ----

// offsetFetchRequest builds an OffsetFetch request for partitions of one
// topic.
func offsetFetchRequest(version int16, group, topic string, partitions ...int32) []byte {
	w := newRequest(apiKeyOffsetFetch, version, 7)
	w.string(group)
	w.arrayLength(1) // one topic
	w.string(topic)
	w.arrayLength(len(partitions))
	for _, partition := range partitions {
		w.int32(partition)
	}
	return w.buf
}

// fetchedOffset is what an OffsetFetch response says about one partition.
type fetchedOffset struct {
	topic     string
	partition int32
	offset    int64
	metadata  string
	errorCode int16
}

// fetchOffsets hands an OffsetFetch request to the handler and returns what
// the response says, partition by partition.
func fetchOffsets(t *testing.T, server *Server, request []byte) []fetchedOffset {
	t.Helper()
	response, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return decodeOffsetFetch(t, response)
}

func decodeOffsetFetch(t *testing.T, response []byte) []fetchedOffset {
	t.Helper()
	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time

	var results []fetchedOffset
	for i, topics := 0, r.arrayLength(); i < topics; i++ {
		topic := r.string()
		for j, partitions := 0, r.arrayLength(); j < partitions; j++ {
			results = append(results, fetchedOffset{topic: topic, partition: r.int32(), offset: r.int64(), metadata: r.string(), errorCode: r.int16()})
		}
	}
	if errorCode := r.int16(); errorCode != errorNone {
		t.Fatalf("the response as a whole has error code %d", errorCode)
	}
	if r.err != nil || len(r.buf) != 0 {
		t.Fatalf("the response does not have the expected shape (error %v, %d bytes left)", r.err, len(r.buf))
	}
	return results
}

// ---- the format, byte by byte ----

func TestOffsetFetchBytes(t *testing.T) {
	server, _, _ := serverWithMessages(t)
	commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", "orders", 0, 3, "note"))

	got, err := server.handleRequest([]byte{
		0, 9, // api key: OffsetFetch
		0, 4, // api version 4
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, 7, 'b', 'i', 'l', 'l', 'i', 'n', 'g', // group
		0, 0, 0, 1, // 1 topic
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0, 0, 0, 2, // ...2 partitions
		0, 0, 0, 0, // ......number 0
		0, 0, 0, 1, // ......number 1
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, 0, 1, // 1 topic
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0, 0, 0, 2, // ...2 partitions
		0, 0, 0, 0, // ......number 0
		0, 0, 0, 0, 0, 0, 0, 3, // ......the group committed offset 3
		0, 4, 'n', 'o', 't', 'e', // ......with this note
		0, 0, // ......error code: none
		0, 0, 0, 1, // ......number 1
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // ......offset -1: nothing committed
		0, 0, // ......no note
		0, 0, // ......error code: none
		0, 0, // error code for the whole request: none
	}
	if !bytes.Equal(got, want) {
		t.Errorf("response bytes\n got: %v\nwant: %v", got, want)
	}
}

// ---- what comes back ----

func TestOffsetFetchReturnsWhatWasCommitted(t *testing.T) {
	server, _, _ := serverWithMessages(t)
	server.topics.create("payments", 3, false)
	commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", "payments", 2, 40, ""))
	commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", "orders", 0, 3, ""))
	commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", "payments", 0, 10, ""))
	commitOne(t, server, offsetCommitRequest(4, "shipping", -1, "", "orders", 0, 1, ""))
	commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", "payments", 0, 12, "")) // replaces 10

	for _, version := range []int16{3, 4} {
		got := fetchOffsets(t, server, offsetFetchRequest(version, "billing", "payments", 0, 1, 2))
		want := []fetchedOffset{
			{topic: "payments", partition: 0, offset: 12},
			{topic: "payments", partition: 1, offset: noCommittedOffset},
			{topic: "payments", partition: 2, offset: 40},
		}
		if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
			t.Errorf("version %d: got %+v, want %+v", version, got, want)
		}
	}

	// Another group has its own offsets, and a group nobody has heard of has none.
	if got := fetchOffsets(t, server, offsetFetchRequest(4, "shipping", "orders", 0)); len(got) != 1 || got[0].offset != 1 {
		t.Errorf("the other group got %+v, want offset 1", got)
	}
	if got := fetchOffsets(t, server, offsetFetchRequest(4, "nobody", "orders", 0)); len(got) != 1 || got[0].offset != noCommittedOffset {
		t.Errorf("an unknown group got %+v, want offset -1", got)
	}
}

// A request without a list of topics asks for everything the group has
// committed.
func TestOffsetFetchWithoutTopicsReturnsEverything(t *testing.T) {
	server, _, _ := serverWithMessages(t)
	server.topics.create("payments", 3, false)
	commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", "payments", 2, 40, ""))
	commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", "orders", 0, 3, ""))
	commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", "payments", 0, 10, ""))
	commitOne(t, server, offsetCommitRequest(4, "shipping", -1, "", "orders", 0, 1, ""))

	w := newRequest(apiKeyOffsetFetch, 4, 7)
	w.string("billing")
	w.arrayLength(-1) // no list of topics
	got := fetchOffsets(t, server, w.buf)

	want := []fetchedOffset{
		{topic: "orders", partition: 0, offset: 3},
		{topic: "payments", partition: 0, offset: 10},
		{topic: "payments", partition: 2, offset: 40},
	}
	if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Errorf("got %+v, want %+v", got, want)
	}

	// The response must also be shaped right: 2 topics, not 3.
	response, _ := server.handleRequest(w.buf)
	r := &reader{buf: response[8:]}
	if topics := r.arrayLength(); topics != 2 {
		t.Errorf("the response lists %d topics, want 2", topics)
	}
}
