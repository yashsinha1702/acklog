package main

import (
	"bytes"
	"testing"
)

// listOffsetsRequest builds a ListOffsets request for one partition.
func listOffsetsRequest(version int16, topic string, partition int32, time int64) []byte {
	w := newRequest(apiKeyListOffsets, version, 7)
	w.int32(-1)              // replica ID: -1 means a consumer
	w.buf = append(w.buf, 0) // isolation level
	w.arrayLength(1)         // one topic
	w.string(topic)
	w.arrayLength(1) // one partition
	w.int32(partition)
	w.int64(time)
	return w.buf
}

// listOffset hands a request for one partition to the handler and returns the
// error code and offset in the response.
func listOffset(t *testing.T, server *Server, request []byte) (errorCode int16, offset int64) {
	t.Helper()
	response, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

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
	errorCode = r.int16()
	r.int64() // timestamp
	offset = r.int64()
	if r.err != nil || len(r.buf) != 0 {
		t.Fatalf("the response does not have the expected shape (error %v, %d bytes left)", r.err, len(r.buf))
	}
	return errorCode, offset
}

func TestListOffsetsBytes(t *testing.T) {
	server, _, _ := serverWithMessages(t) // "orders" holds offsets 0 to 3

	got, err := server.handleRequest([]byte{
		0, 2, // api key: ListOffsets
		0, 3, // api version 3
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0xff, 0xff, 0xff, 0xff, // replica ID: -1, a consumer
		0,          // isolation level
		0, 0, 0, 1, // 1 topic
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0, 0, 0, 1, // ...1 partition
		0, 0, 0, 0, // ......number 0
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // ......time -1: "the end of the partition"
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
		0, 0, // ......no error
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // ......the time of that message: not known
		0, 0, 0, 0, 0, 0, 0, 4, // ......offset 4: where the next message will go
	}
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

func TestListOffsets(t *testing.T) {
	cases := []struct {
		why        string
		topic      string
		partition  int32
		time       int64
		wantError  int16
		wantOffset int64
	}{
		{"the end of a partition with 4 messages", "orders", 0, latestOffset, errorNone, 4},
		{"the start of a partition", "orders", 0, earliestOffset, errorNone, 0},
		{"the end of an empty partition", "empty", 0, latestOffset, errorNone, 0},
		{"a topic that does not exist", "missing", 0, latestOffset, errorUnknownTopicOrPartition, -1},
		{"a partition that does not exist", "orders", 3, earliestOffset, errorUnknownTopicOrPartition, -1},
		{"the first message after a point in time", "orders", 0, 1700000000000, errorUnsupportedForMessageFormat, -1},
	}

	server, _, _ := serverWithMessages(t)
	server.topics.create("empty", 1, false)

	for _, c := range cases {
		for version := int16(2); version <= 3; version++ {
			errorCode, offset := listOffset(t, server, listOffsetsRequest(version, c.topic, c.partition, c.time))
			if errorCode != c.wantError || offset != c.wantOffset {
				t.Errorf("%s (version %d): got error %d and offset %d, want error %d and offset %d",
					c.why, version, errorCode, offset, c.wantError, c.wantOffset)
			}
		}
	}
}
