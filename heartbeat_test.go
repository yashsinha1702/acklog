package main

import (
	"bytes"
	"testing"
)

// ---- helpers ----

// heartbeatRequest builds a Heartbeat request for the group "billing".
func heartbeatRequest(version int16, generation int32, memberID string) []byte {
	w := newRequest(apiKeyHeartbeat, version, 7)
	w.string("billing")
	w.int32(generation)
	w.string(memberID)
	return w.buf
}

// decodeErrorCode reads a response that holds nothing but an error code. The
// responses to Heartbeat and LeaveGroup are like that.
func decodeErrorCode(t *testing.T, response []byte) int16 {
	t.Helper()
	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time
	errorCode := r.int16()
	if r.err != nil || len(r.buf) != 0 {
		t.Fatalf("the response does not have the expected shape (error %v, %d bytes left)", r.err, len(r.buf))
	}
	return errorCode
}

// ---- the format, byte by byte ----

func TestHeartbeatBytes(t *testing.T) {
	server := memberOfOne(t)

	got, err := server.handleRequest([]byte{
		0, 12, // api key: Heartbeat
		0, 2, // api version 2
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, 7, 'b', 'i', 'l', 'l', 'i', 'n', 'g', // group
		0, 0, 0, 1, // generation 1
		0, 2, 'm', '1', // member ID
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, // error code: none
	}
	if !bytes.Equal(got, want) {
		t.Errorf("response bytes\n got: %v\nwant: %v", got, want)
	}
}

func TestHeartbeatInEveryVersion(t *testing.T) {
	server := memberOfOne(t)
	for _, version := range []int16{1, 2} {
		for memberID, want := range map[string]int16{"m1": errorNone, "m9": errorUnknownMemberID} {
			response, err := server.handleRequest(heartbeatRequest(version, 1, memberID))
			if err != nil {
				t.Fatalf("version %d: unexpected error: %v", version, err)
			}
			if code := decodeErrorCode(t, response); code != want {
				t.Errorf("version %d: a heartbeat from %s got error code %d, want %d", version, memberID, code, want)
			}
		}
	}
}
