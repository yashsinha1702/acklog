package main

import (
	"bytes"
	"net"
	"testing"
	"time"
)

// ---- helpers ----

// The requests in these tests are for the group "billing", from a consumer
// that is out after 10 seconds without a heartbeat and has 30 seconds to join
// again in a rebalance.

// joinGroupRequest builds a JoinGroup request. An empty member ID is how a
// consumer asks to become a member.
func joinGroupRequest(version int16, memberID string) []byte {
	return joinGroupRequestWithTimeouts(version, memberID, 10000, 30000)
}

func joinGroupRequestWithTimeouts(version int16, memberID string, sessionMs, rebalanceMs int32) []byte {
	w := newRequest(apiKeyJoinGroup, version, 7)
	w.string("billing")
	w.int32(sessionMs)
	w.int32(rebalanceMs)
	w.string(memberID)
	w.string("consumer")     // what the group is used for
	w.arrayLength(1)         // one protocol
	w.string("range")        // ...its name
	w.bytes([]byte{1, 2, 3}) // ...and this member's data for it
	return w.buf
}

// decodeJoinGroup reads a JoinGroup response.
func decodeJoinGroup(t *testing.T, response []byte) joinAnswer {
	t.Helper()
	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time
	answer := joinAnswer{errorCode: r.int16(), generation: r.int32(), protocol: r.string(), leader: r.string(), memberID: r.string()}
	for i, members := 0, r.arrayLength(); i < members; i++ {
		answer.members = append(answer.members, joinedMember{id: r.string(), metadata: r.bytes()})
	}
	if r.err != nil || len(r.buf) != 0 {
		t.Fatalf("the response does not have the expected shape (error %v, %d bytes left)", r.err, len(r.buf))
	}
	return answer
}

// readableMemberIDs makes the server hand out the member IDs "m1", "m2", ...
// in place of random ones.
func readableMemberIDs(server *Server) {
	next := 0
	server.groups.newMemberID = func(string) string {
		next++
		return "m" + string(rune('0'+next))
	}
}

// becomeMember takes a consumer through both steps of joining, over its own
// connection. It returns the answer to the second step. That answer is held
// back while other members still have to join again, so this only returns
// once they have.
func becomeMember(t *testing.T, conn net.Conn) joinAnswer {
	t.Helper()
	return decodeJoinGroup(t, sendJoin(t, conn, askForMemberID(t, conn)))
}

// askForMemberID does the first step of joining.
func askForMemberID(t *testing.T, conn net.Conn) string {
	t.Helper()
	send(t, conn, joinGroupRequest(4, ""))
	answer := decodeJoinGroup(t, receive(t, conn))
	if answer.errorCode != errorMemberIDRequired || answer.memberID == "" {
		t.Fatalf("asking for a member ID gave %+v", answer)
	}
	return answer.memberID
}

// sendJoin sends the second step and waits for the answer.
func sendJoin(t *testing.T, conn net.Conn, memberID string) []byte {
	t.Helper()
	send(t, conn, joinGroupRequest(4, memberID))
	return receive(t, conn)
}

// ---- the format, byte by byte ----

func TestJoinGroupBytes(t *testing.T) {
	server := newTestServer(t)
	readableMemberIDs(server)

	// Step one: a consumer without a member ID asks to join.
	request := []byte{
		0, 11, // api key: JoinGroup
		0, 4, // api version 4
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0, 7, 'b', 'i', 'l', 'l', 'i', 'n', 'g', // group
		0, 0, 0x27, 0x10, // session timeout: 10000 ms
		0, 0, 0x75, 0x30, // rebalance timeout: 30000 ms
		0, 0, // member ID: none yet
		0, 8, 'c', 'o', 'n', 's', 'u', 'm', 'e', 'r', // what the group is used for
		0, 0, 0, 1, // 1 protocol
		0, 5, 'r', 'a', 'n', 'g', 'e', // ...name
		0, 0, 0, 3, 1, 2, 3, // ...this member's data for it: 3 bytes
	}
	got, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms
		0, 79, // error code 79: "you need a member ID, here is one"
		0xff, 0xff, 0xff, 0xff, // generation: -1, none
		0, 0, // protocol: none
		0, 0, // leader: none
		0, 2, 'm', '1', // the member ID to join with
		0, 0, 0, 0, // 0 members
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("first response\n got: %v\nwant: %v", got, want)
	}

	// Step two: the same request with the member ID filled in.
	request = bytes.Replace(request, []byte{0x75, 0x30, 0, 0}, []byte{0x75, 0x30, 0, 2, 'm', '1'}, 1)
	got, err = server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want = []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, // error code: none
		0, 0, 0, 1, // generation 1
		0, 5, 'r', 'a', 'n', 'g', 'e', // the protocol the group uses
		0, 2, 'm', '1', // the leader
		0, 2, 'm', '1', // this member's own ID: it is the leader
		0, 0, 0, 1, // 1 member (only the leader gets this list)
		0, 2, 'm', '1', // ...its ID
		0, 0, 0, 3, 1, 2, 3, // ...its data for the protocol
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("second response\n got: %v\nwant: %v", got, want)
	}
}

// Versions 2 and 3 have the same format as version 4, but the consumer is a
// member after one step.
func TestJoinGroupBeforeVersion4(t *testing.T) {
	for _, version := range []int16{2, 3} {
		server := newTestServer(t)
		readableMemberIDs(server)

		response, err := server.handleRequest(joinGroupRequest(version, ""))
		if err != nil {
			t.Fatalf("version %d: unexpected error: %v", version, err)
		}
		answer := decodeJoinGroup(t, response)
		if answer.errorCode != errorNone || answer.memberID != "m1" || answer.generation != 1 || len(answer.members) != 1 {
			t.Errorf("version %d: joining gave %+v", version, answer)
		}
	}
}

// ---- over real TCP connections ----

// Two consumers, each on its own connection, go through everything a group
// does: join, rebalance when the second arrives, share out the partitions,
// commit, and rebalance again when one leaves.
func TestTwoConsumersInAGroupOverTCP(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	server.topics.create("orders", 2, false)
	first, second := connect(t, server.Addr()), connect(t, server.Addr())

	// The first consumer joins and, being alone, takes both partitions.
	joined := becomeMember(t, first)
	firstID := joined.memberID
	if joined.errorCode != errorNone || joined.generation != 1 || joined.leader != firstID || len(joined.members) != 1 {
		t.Fatalf("the first consumer's join gave %+v", joined)
	}
	send(t, first, syncGroupRequest(2, 1, firstID, memberAssignment{memberID: firstID, assignment: []byte("partitions 0 and 1")}))
	if share, code := decodeSyncGroup(t, receive(t, first)); code != errorNone || string(share) != "partitions 0 and 1" {
		t.Fatalf("the first consumer's share is %q, error code %d", share, code)
	}

	// The second consumer asks to join. Its answer is held back until the
	// first one has joined again.
	secondID := askForMemberID(t, second)
	send(t, second, joinGroupRequest(4, secondID))

	// The first consumer hears about the rebalance from a heartbeat.
	deadline := time.Now().Add(5 * time.Second)
	for {
		send(t, first, heartbeatRequest(2, 1, firstID))
		code := decodeErrorCode(t, receive(t, first))
		if code == errorRebalanceInProgress {
			break
		}
		if code != errorNone || time.Now().After(deadline) {
			t.Fatalf("the first consumer's heartbeat got error code %d, want it to turn into %d", code, errorRebalanceInProgress)
		}
		time.Sleep(5 * time.Millisecond) // the second consumer's request has not arrived yet
	}
	firstAnswer := decodeJoinGroup(t, sendJoin(t, first, firstID))
	secondAnswer := decodeJoinGroup(t, receive(t, second))
	if firstAnswer.generation != 2 || firstAnswer.leader != firstID || len(firstAnswer.members) != 2 {
		t.Fatalf("the first consumer's second join gave %+v", firstAnswer)
	}
	if secondAnswer.errorCode != errorNone || secondAnswer.generation != 2 || secondAnswer.leader != firstID || len(secondAnswer.members) != 0 {
		t.Fatalf("the second consumer's join gave %+v", secondAnswer)
	}

	// The second consumer asks for its share first and has to wait for the
	// leader, which then gives each of them one partition.
	send(t, second, syncGroupRequest(2, 2, secondID))
	send(t, first, syncGroupRequest(2, 2, firstID,
		memberAssignment{memberID: firstID, assignment: []byte("partition 0")},
		memberAssignment{memberID: secondID, assignment: []byte("partition 1")}))
	if share, code := decodeSyncGroup(t, receive(t, first)); code != errorNone || string(share) != "partition 0" {
		t.Errorf("the first consumer's share is %q, error code %d", share, code)
	}
	if share, code := decodeSyncGroup(t, receive(t, second)); code != errorNone || string(share) != "partition 1" {
		t.Errorf("the second consumer's share is %q, error code %d", share, code)
	}

	// One commits how far it has read, and the other can see it.
	send(t, first, offsetCommitRequest(4, "billing", 2, firstID, "orders", 0, 5, ""))
	if code := decodeOffsetCommit(t, receive(t, first)); code != errorNone {
		t.Errorf("the commit got error code %d", code)
	}
	send(t, second, offsetFetchRequest(4, "billing", "orders", 0, 1))
	offsets := decodeOffsetFetch(t, receive(t, second))
	if len(offsets) != 2 || offsets[0].offset != 5 || offsets[1].offset != noCommittedOffset {
		t.Errorf("the committed offsets are %+v, want 5 for partition 0 and none for partition 1", offsets)
	}

	// A commit that carries the old generation is refused: that consumer has
	// missed a rebalance, and the partition may not be its own any more.
	send(t, first, offsetCommitRequest(4, "billing", 1, firstID, "orders", 0, 9, ""))
	if code := decodeOffsetCommit(t, receive(t, first)); code != errorIllegalGeneration {
		t.Errorf("a commit with an old generation got error code %d, want %d", code, errorIllegalGeneration)
	}

	// The second consumer leaves, and the first one is told to rebalance.
	send(t, second, leaveGroupRequest(2, secondID))
	if code := decodeErrorCode(t, receive(t, second)); code != errorNone {
		t.Errorf("leaving got error code %d", code)
	}
	send(t, first, heartbeatRequest(2, 2, firstID))
	if code := decodeErrorCode(t, receive(t, first)); code != errorRebalanceInProgress {
		t.Errorf("after the other consumer left, the heartbeat got error code %d, want %d", code, errorRebalanceInProgress)
	}
}

// With a wait before a new group's first rebalance, two consumers that start
// one after the other are members from the first generation on. Here the wait
// is 300 ms, on the real clock.
func TestConsumersThatStartTogetherShareTheFirstGeneration(t *testing.T) {
	server, err := Listen("127.0.0.1:0", t.TempDir(), false, 300*time.Millisecond, alone())
	if err != nil {
		t.Fatalf("starting server: %v", err)
	}
	go server.Serve()
	t.Cleanup(func() { server.Close() })
	first, second := connect(t, server.Addr()), connect(t, server.Addr())

	start := time.Now()
	send(t, first, joinGroupRequest(4, askForMemberID(t, first)))
	send(t, second, joinGroupRequest(4, askForMemberID(t, second)))
	firstAnswer, secondAnswer := decodeJoinGroup(t, receive(t, first)), decodeJoinGroup(t, receive(t, second))

	if waited := time.Since(start); waited < 250*time.Millisecond {
		t.Errorf("the consumers were answered after %v, want the group to wait about 300 ms", waited)
	}
	if firstAnswer.generation != 1 || secondAnswer.generation != 1 || len(firstAnswer.members)+len(secondAnswer.members) != 2 {
		t.Errorf("the consumers were answered with %+v and %+v, want both in generation 1 and the leader told about 2 members", firstAnswer, secondAnswer)
	}
}

// The broker's clock removes a member that goes quiet. This test uses the real
// clock, with a session timeout of a fifth of a second.
func TestAQuietMemberIsRemovedOverTCP(t *testing.T) {
	conn := connect(t, startServer(t))

	send(t, conn, joinGroupRequestWithTimeouts(3, "", 200, 200))
	joined := decodeJoinGroup(t, receive(t, conn))
	send(t, conn, syncGroupRequest(2, 1, joined.memberID))
	receive(t, conn)
	send(t, conn, heartbeatRequest(2, 1, joined.memberID))
	if code := decodeErrorCode(t, receive(t, conn)); code != errorNone {
		t.Fatalf("the first heartbeat got error code %d", code)
	}

	time.Sleep(600 * time.Millisecond) // three times the session timeout, without a heartbeat

	send(t, conn, heartbeatRequest(2, 1, joined.memberID))
	if code := decodeErrorCode(t, receive(t, conn)); code != errorUnknownMemberID {
		t.Errorf("a heartbeat after the long silence got error code %d, want %d", code, errorUnknownMemberID)
	}
}

// After a restart the consumers go on as if nothing had happened: they are still
// members, they have their shares, and what they have committed is there.
func TestAfterARestartTheMembersGoOn(t *testing.T) {
	dataDir := t.TempDir()
	server := startServerIn(t, dataDir)
	server.topics.create("orders", 1, false)
	conn := connect(t, server.Addr())
	joined := becomeMember(t, conn)
	send(t, conn, syncGroupRequest(2, 1, joined.memberID, memberAssignment{joined.memberID, []byte("everything")}))
	receive(t, conn)
	send(t, conn, offsetCommitRequest(4, "billing", 1, joined.memberID, "orders", 0, 7, ""))
	if code := decodeOffsetCommit(t, receive(t, conn)); code != errorNone {
		t.Fatalf("the commit got error code %d", code)
	}
	server.Close()

	conn = connect(t, startServerIn(t, dataDir).Addr())
	send(t, conn, heartbeatRequest(2, 1, joined.memberID))
	if code := decodeErrorCode(t, receive(t, conn)); code != errorNone {
		t.Errorf("a heartbeat after the restart got error code %d", code)
	}
	send(t, conn, syncGroupRequest(2, 1, joined.memberID))
	if share, code := decodeSyncGroup(t, receive(t, conn)); code != errorNone || string(share) != "everything" {
		t.Errorf("after the restart the member's share is %q (error code %d)", share, code)
	}
	send(t, conn, offsetFetchRequest(4, "billing", "orders", 0))
	if offsets := decodeOffsetFetch(t, receive(t, conn)); len(offsets) != 1 || offsets[0].offset != 7 {
		t.Errorf("after the restart the committed offset is %+v, want 7", offsets)
	}
}

// A consumer is waiting for a rebalance to finish when the broker is told to
// stop. Close must not sit there until the rebalance times out.
func TestCloseDoesNotWaitForAConsumerThatIsJoining(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	first, second := connect(t, server.Addr()), connect(t, server.Addr())
	joined := becomeMember(t, first)
	send(t, first, syncGroupRequest(2, 1, joined.memberID))
	receive(t, first)

	send(t, second, joinGroupRequest(4, askForMemberID(t, second))) // held back for up to 30 seconds
	time.Sleep(100 * time.Millisecond)                              // give the request time to arrive

	start := time.Now()
	server.Close()

	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("Close took %v, want it to return at once", took)
	}
}
