package main

import (
	"bytes"
	"testing"
)

// ---- helpers ----

// syncGroupRequest builds a SyncGroup request for the group "billing". Only
// the leader sends assignments: each member's share of the partitions.
func syncGroupRequest(version int16, generation int32, memberID string, assignments ...memberAssignment) []byte {
	w := newRequest(apiKeySyncGroup, version, 7)
	w.string("billing")
	w.int32(generation)
	w.string(memberID)
	w.arrayLength(len(assignments))
	for _, a := range assignments {
		w.string(a.memberID)
		w.bytes(a.assignment)
	}
	return w.buf
}

// decodeSyncGroup reads a SyncGroup response: the member's share and an error
// code.
func decodeSyncGroup(t *testing.T, response []byte) ([]byte, int16) {
	t.Helper()
	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time
	errorCode := r.int16()
	assignment := r.bytes()
	if r.err != nil || len(r.buf) != 0 {
		t.Fatalf("the response does not have the expected shape (error %v, %d bytes left)", r.err, len(r.buf))
	}
	return assignment, errorCode
}

// memberOfOne makes a test server whose group "billing" has one member, "m1",
// that has joined generation 1 and not fetched its share yet.
func memberOfOne(t *testing.T) *Server {
	t.Helper()
	server := newTestServer(t)
	readableMemberIDs(server)
	for _, memberID := range []string{"", "m1"} {
		if _, err := server.handleRequest(joinGroupRequest(4, memberID)); err != nil {
			t.Fatalf("joining: %v", err)
		}
	}
	return server
}

// ---- the format, byte by byte ----

func TestSyncGroupBytes(t *testing.T) {
	server := memberOfOne(t)

	got, err := server.handleRequest([]byte{
		0, 14, // api key: SyncGroup
		0, 2, // api version 2
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, 7, 'b', 'i', 'l', 'l', 'i', 'n', 'g', // group
		0, 0, 0, 1, // generation 1
		0, 2, 'm', '1', // member ID
		0, 0, 0, 1, // 1 assignment, because this member is the leader
		0, 2, 'm', '1', // ...for this member
		0, 0, 0, 2, 9, 8, // ...its share: 2 bytes in the members' own format
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, // error code: none
		0, 0, 0, 2, 9, 8, // this member's share
	}
	if !bytes.Equal(got, want) {
		t.Errorf("response bytes\n got: %v\nwant: %v", got, want)
	}
}

// Versions 1 and 2 have the same format. A member the leader gave nothing to
// gets an empty share, and an error comes with an empty share too.
func TestSyncGroupInEveryVersion(t *testing.T) {
	for _, version := range []int16{1, 2} {
		server := memberOfOne(t)

		response, err := server.handleRequest(syncGroupRequest(version, 1, "m1"))
		if err != nil {
			t.Fatalf("version %d: unexpected error: %v", version, err)
		}
		if share, code := decodeSyncGroup(t, response); code != errorNone || len(share) != 0 {
			t.Errorf("version %d: got share %v, error code %d; want an empty share", version, share, code)
		}

		response, _ = server.handleRequest(syncGroupRequest(version, 5, "m1"))
		if share, code := decodeSyncGroup(t, response); code != errorIllegalGeneration || len(share) != 0 {
			t.Errorf("version %d: a wrong generation got share %v, error code %d; want error code %d", version, share, code, errorIllegalGeneration)
		}
	}
}
