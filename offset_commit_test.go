package main

import (
	"bytes"
	"strings"
	"testing"
)

// ---- helpers ----

// offsetCommitRequest builds an OffsetCommit request for one partition. A
// program that is not a member of the group sends generation -1 and no
// member ID.
func offsetCommitRequest(version int16, group string, generation int32, memberID, topic string, partition int32, offset int64, metadata string) []byte {
	w := newRequest(apiKeyOffsetCommit, version, 7)
	w.string(group)
	w.int32(generation)
	w.string(memberID)
	w.int64(-1)      // how long to keep the offset: the broker's choice
	w.arrayLength(1) // one topic
	w.string(topic)
	w.arrayLength(1) // one partition
	w.int32(partition)
	w.int64(offset)
	w.string(metadata)
	return w.buf
}

// commitOne hands a request for one partition to the handler and returns the
// error code for that partition.
func commitOne(t *testing.T, server *Server, request []byte) int16 {
	t.Helper()
	response, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return decodeOffsetCommit(t, response)
}

func decodeOffsetCommit(t *testing.T, response []byte) int16 {
	t.Helper()
	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time
	if topics := r.arrayLength(); topics != 1 {
		t.Fatalf("got %d topics, want 1", topics)
	}
	r.string() // topic name
	if partitions := r.arrayLength(); partitions != 1 {
		t.Fatalf("got %d partitions, want 1", partitions)
	}
	r.int32() // partition
	errorCode := r.int16()
	if r.err != nil || len(r.buf) != 0 {
		t.Fatalf("the response does not have the expected shape (error %v, %d bytes left)", r.err, len(r.buf))
	}
	return errorCode
}

// ---- the format, byte by byte ----

func TestOffsetCommitBytes(t *testing.T) {
	server, _, _ := serverWithMessages(t) // the topic "orders" has one partition

	got, err := server.handleRequest([]byte{
		0, 8, // api key: OffsetCommit
		0, 4, // api version 4
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, 7, 'b', 'i', 'l', 'l', 'i', 'n', 'g', // group
		0xff, 0xff, 0xff, 0xff, // generation -1: from a program that is not a member
		0, 0, // member ID: none
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // how long to keep the offset: -1, the broker's choice
		0, 0, 0, 1, // 1 topic
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0, 0, 0, 1, // ...1 partition
		0, 0, 0, 0, // ......number 0
		0, 0, 0, 0, 0, 0, 0, 3, // ......offset 3
		0, 4, 'n', 'o', 't', 'e', // ......the consumer's note
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, 0, 1, // 1 topic
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0, 0, 0, 1, // ...1 partition
		0, 0, 0, 0, // ......number 0
		0, 0, // ......error code: none
	}
	if !bytes.Equal(got, want) {
		t.Errorf("response bytes\n got: %v\nwant: %v", got, want)
	}

	if stored, found := server.offsets.get("billing", "orders", 0); !found || stored.offset != 3 || stored.metadata != "note" {
		t.Errorf("the broker stored %+v (found: %v), want offset 3 with the note", stored, found)
	}
}

// ---- what is accepted ----

func TestOffsetCommitRefusesWhatItCannotStore(t *testing.T) {
	server, _, _ := serverWithMessages(t)
	before := len(changesIn(t, server.storage.dir))

	cases := []struct {
		what    string
		request []byte
		want    int16
	}{
		{"a topic that does not exist", offsetCommitRequest(4, "billing", -1, "", "payments", 0, 3, ""), errorUnknownTopicOrPartition},
		{"a partition that does not exist", offsetCommitRequest(4, "billing", -1, "", "orders", 1, 3, ""), errorUnknownTopicOrPartition},
		{"a negative partition", offsetCommitRequest(4, "billing", -1, "", "orders", -1, 3, ""), errorUnknownTopicOrPartition},
		{"a note that is too long", offsetCommitRequest(4, "billing", -1, "", "orders", 0, 3, strings.Repeat("x", 5000)), errorOffsetMetadataTooLarge},
		{"no group name", offsetCommitRequest(4, "", -1, "", "orders", 0, 3, ""), errorInvalidGroupID},
		{"a member of a group that does not exist", offsetCommitRequest(4, "billing", 1, "member-1", "orders", 0, 3, ""), errorIllegalGeneration},
	}
	for _, c := range cases {
		if got := commitOne(t, server, c.request); got != c.want {
			t.Errorf("%s: got error code %d, want %d", c.what, got, c.want)
		}
	}
	if changes := changesIn(t, server.storage.dir); len(changes) != before {
		t.Errorf("the journal has %d changes because of commits that were refused", len(changes)-before)
	}
}

// One request can hold good and bad partitions. The good ones are stored, and
// each bad one gets its own error.
func TestOffsetCommitWithGoodAndBadPartitionsInOneRequest(t *testing.T) {
	server, _, _ := serverWithMessages(t)
	server.topics.create("payments", 2, false)

	w := newRequest(apiKeyOffsetCommit, 3, 7)
	w.string("billing")
	w.int32(-1)
	w.string("")
	w.int64(-1)
	w.arrayLength(2)
	w.string("payments")
	w.arrayLength(2)
	w.int32(1) // payments 1: fine
	w.int64(11)
	w.string("")
	w.int32(5) // payments 5: no such partition
	w.int64(15)
	w.string("")
	w.string("orders")
	w.arrayLength(1)
	w.int32(0) // orders 0: fine
	w.int64(2)
	w.string("")

	response, err := server.handleRequest(w.buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time
	var got []int16
	for i, topics := 0, r.arrayLength(); i < topics; i++ {
		r.string()
		for j, partitions := 0, r.arrayLength(); j < partitions; j++ {
			r.int32()
			got = append(got, r.int16())
		}
	}
	want := []int16{errorNone, errorUnknownTopicOrPartition, errorNone}
	if r.err != nil || len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("got error codes %v (error %v), want %v", got, r.err, want)
	}

	if stored, _ := server.offsets.get("billing", "payments", 1); stored.offset != 11 {
		t.Errorf("payments partition 1 has offset %d, want 11", stored.offset)
	}
	if stored, _ := server.offsets.get("billing", "orders", 0); stored.offset != 2 {
		t.Errorf("orders partition 0 has offset %d, want 2", stored.offset)
	}
	if _, found := server.offsets.get("billing", "payments", 5); found {
		t.Errorf("an offset was stored for a partition that does not exist")
	}
}

// If the disk fails, the consumer must be told that its offset was not stored.
func TestOffsetCommitReportsADiskFailure(t *testing.T) {
	server, _, _ := serverWithMessages(t)
	server.storage.journal.files.file.Close() // from now on every write fails

	if got := commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", "orders", 0, 3, "")); got != errorKafkaStorage {
		t.Errorf("got error code %d, want %d", got, errorKafkaStorage)
	}
}
