package main

import (
	"bytes"
	"testing"
)

// The format, byte by byte.
func TestFindCoordinatorBytes(t *testing.T) {
	server := newTestServer(t) // it says it is at 127.0.0.1:9092

	got, err := server.handleRequest([]byte{
		0, 10, // api key: FindCoordinator
		0, 2, // api version 2
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, 7, 'b', 'i', 'l', 'l', 'i', 'n', 'g', // the group's name
		0, // what the coordinator is wanted for: 0, a consumer group
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, // error code: none
		0xff, 0xff, // error message: none
		0, 0, 0, 1, // the coordinator is broker 1
		0, 9, '1', '2', '7', '.', '0', '.', '0', '.', '1', // ...at this host
		0, 0, 0x23, 0x84, // ...and port 9092
	}
	if !bytes.Equal(got, want) {
		t.Errorf("response bytes\n got: %v\nwant: %v", got, want)
	}
}

// Versions 1 and 2 have the same format.
func TestFindCoordinatorInEveryVersion(t *testing.T) {
	server := newTestServer(t)
	var answers [][]byte
	for _, version := range []int16{1, 2} {
		w := newRequest(apiKeyFindCoordinator, version, 7)
		w.string("billing")
		w.buf = append(w.buf, 0)
		response, err := server.handleRequest(w.buf)
		if err != nil {
			t.Fatalf("version %d: unexpected error: %v", version, err)
		}
		answers = append(answers, response)
	}
	if !bytes.Equal(answers[0], answers[1]) {
		t.Errorf("versions 1 and 2 gave different answers:\n%v\n%v", answers[0], answers[1])
	}
}

// A client can also ask for the coordinator of a transaction. The broker has
// no transactions, and says so in a way that makes the client stop asking.
func TestFindCoordinatorForATransactionIsRefused(t *testing.T) {
	server := newTestServer(t)

	w := newRequest(apiKeyFindCoordinator, 2, 7)
	w.string("my-transaction")
	w.buf = append(w.buf, 1) // wanted for: 1, a transaction
	response, err := server.handleRequest(w.buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time
	errorCode, message, node := r.int16(), r.string(), r.int32()
	if errorCode != errorInvalidRequest || message == "" || node != -1 {
		t.Errorf("got error code %d, message %q, broker %d; want error code %d with a message and no broker",
			errorCode, message, node, errorInvalidRequest)
	}
}
