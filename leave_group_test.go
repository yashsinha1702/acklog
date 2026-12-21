package main

import (
	"bytes"
	"testing"
)

// ---- helpers ----

// leaveGroupRequest builds a LeaveGroup request for the group "billing".
func leaveGroupRequest(version int16, memberID string) []byte {
	w := newRequest(apiKeyLeaveGroup, version, 7)
	w.string("billing")
	w.string(memberID)
	return w.buf
}

// ---- the format, byte by byte ----

func TestLeaveGroupBytes(t *testing.T) {
	server := memberOfOne(t)

	got, err := server.handleRequest([]byte{
		0, 13, // api key: LeaveGroup
		0, 2, // api version 2
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, 7, 'b', 'i', 'l', 'l', 'i', 'n', 'g', // group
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

	// The member is gone: its next heartbeat is from a stranger.
	response, _ := server.handleRequest(heartbeatRequest(2, 1, "m1"))
	if code := decodeErrorCode(t, response); code != errorUnknownMemberID {
		t.Errorf("a heartbeat after leaving got error code %d, want %d", code, errorUnknownMemberID)
	}
}

func TestLeaveGroupInEveryVersion(t *testing.T) {
	for _, version := range []int16{1, 2} {
		server := memberOfOne(t)
		for _, want := range []int16{errorNone, errorUnknownMemberID} { // leaving twice: the second time nobody is there
			response, err := server.handleRequest(leaveGroupRequest(version, "m1"))
			if err != nil {
				t.Fatalf("version %d: unexpected error: %v", version, err)
			}
			if code := decodeErrorCode(t, response); code != want {
				t.Errorf("version %d: leaving got error code %d, want %d", version, code, want)
			}
		}
	}
}
