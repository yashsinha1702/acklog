package main

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"
)

// ---- helpers ----

// startServer runs a server on a free port for the length of one test and
// returns its address. Its data goes into a folder that is deleted afterwards.
func startServer(t *testing.T) string {
	t.Helper()
	return startServerIn(t, t.TempDir()).Addr()
}

// startServerIn runs a server that keeps its data in the given folder. Tests
// use it to stop a server and start a new one on the same data.
func startServerIn(t *testing.T, dataDir string) *Server {
	t.Helper()
	server, err := Listen("127.0.0.1:0", dataDir, false, 0)
	if err != nil {
		t.Fatalf("starting server: %v", err)
	}
	go server.Serve()
	t.Cleanup(func() { server.Close() })
	return server
}

// newTestServer makes a server that is not listening on the network, for tests
// that hand requests straight to the request handler. Its topics are stored in
// a folder that is deleted when the test ends.
func newTestServer(t testing.TB) *Server {
	t.Helper()
	return openTestServer(t, t.TempDir())
}

// openTestServer makes such a server on a data folder that may have something
// in it already. A test that opens the folder of another server sees what a
// restart would.
func openTestServer(t testing.TB, dataDir string) *Server {
	t.Helper()
	topics, err := openTopicStore(dataDir, false)
	if err != nil {
		t.Fatalf("opening the topic store: %v", err)
	}
	t.Cleanup(topics.close)
	offsets, err := openOffsetStore(filepath.Join(dataDir, offsetsFileName), false)
	if err != nil {
		t.Fatalf("opening the committed offsets: %v", err)
	}
	t.Cleanup(offsets.close)
	shares, err := openShareStore(filepath.Join(dataDir, sharesFileName), topics, false)
	if err != nil {
		t.Fatalf("opening the share store: %v", err)
	}
	t.Cleanup(shares.close)
	ids, err := openProducerIDs(filepath.Join(dataDir, producerIDsFileName))
	if err != nil {
		t.Fatalf("opening the producer IDs: %v", err)
	}

	server := newServer(topics, offsets, shares, ids)
	server.host = "127.0.0.1"
	server.port = 9092
	return server
}

// handleRequest hands the server a request that did not come in on a
// connection, which is how most tests do it. Only share sessions care which
// connection a request is from.
func (s *Server) handleRequest(request []byte) ([]byte, error) {
	return s.handleRequestOn(noConnection, request)
}

// The connection that requests in tests are from when they are from none.
// The server numbers its real connections from 1.
const noConnection connectionID = 0

// newRequest starts the bytes of a request with the header that every request
// has. The test then adds the fields of the request itself.
func newRequest(apiKey, version int16, correlationID int32) *writer {
	w := &writer{}
	w.int16(apiKey)
	w.int16(version)
	w.int32(correlationID)
	w.string("test") // client ID
	return w
}

// newRequestFor does the same in whichever format the version of the request
// uses. In the flexible format the header ends with tagged fields, and the
// fields that the test adds are written the flexible way.
func newRequestFor(apiKey, version int16, correlationID int32) *writer {
	w := newRequest(apiKey, version, correlationID)
	if isFlexible(apiKey, version) {
		w.flexible = true
		w.noTaggedFields()
	}
	return w
}

// connect opens a TCP connection to the server, the way a client would.
func connect(t *testing.T, address string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatalf("connecting: %v", err)
	}
	// If the server never answers, the test should fail instead of hanging.
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	t.Cleanup(func() { conn.Close() })
	return conn
}

// send writes one request, with its 4-byte size in front.
func send(t *testing.T, conn net.Conn, request []byte) {
	t.Helper()
	if err := writeFrame(conn, request); err != nil {
		t.Fatalf("sending request: %v", err)
	}
}

// receive reads one response and returns it without the 4-byte size.
func receive(t *testing.T, conn net.Conn) []byte {
	t.Helper()
	response, err := readFrame(conn)
	if err != nil {
		t.Fatalf("reading response: %v", err)
	}
	return response
}

// expectClosed checks that the server has closed the connection.
func expectClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	_, err := conn.Read(make([]byte, 1))
	if err != io.EOF {
		t.Fatalf("expected the server to close the connection, got: %v", err)
	}
}

// ---- several requests on one connection ----

// A client may send several requests without waiting. The answers must come
// back in the same order.
func TestTwoRequestsAtOnce(t *testing.T) {
	conn := connect(t, startServer(t))

	first := []byte{0, 18, 0, 0, 0, 0, 0, 1, 0, 4, 't', 'e', 's', 't'}  // correlation ID 1
	second := []byte{0, 18, 0, 0, 0, 0, 0, 2, 0, 4, 't', 'e', 's', 't'} // correlation ID 2

	// Put both requests, each with its size in front, into a single write.
	var both []byte
	for _, request := range [][]byte{first, second} {
		both = binary.BigEndian.AppendUint32(both, uint32(len(request)))
		both = append(both, request...)
	}
	if _, err := conn.Write(both); err != nil {
		t.Fatalf("sending requests: %v", err)
	}

	for _, wantID := range []uint32{1, 2} {
		response := receive(t, conn)
		gotID := binary.BigEndian.Uint32(response[:4])
		if gotID != wantID {
			t.Errorf("got the answer to request %d, want %d", gotID, wantID)
		}
	}
}

// ---- requests we cannot serve ----

func TestOversizedRequestClosesConnection(t *testing.T) {
	conn := connect(t, startServer(t))

	// Only the size: "the next message is about 1 GB long".
	if _, err := conn.Write([]byte{0x40, 0, 0, 0}); err != nil {
		t.Fatalf("sending: %v", err)
	}
	expectClosed(t, conn)
}

func TestCutOffRequestClosesConnection(t *testing.T) {
	conn := connect(t, startServer(t))

	send(t, conn, []byte{0, 18, 0}) // ends in the middle of the header
	expectClosed(t, conn)
}

func TestUnknownApiKeyClosesConnection(t *testing.T) {
	conn := connect(t, startServer(t))

	send(t, conn, []byte{
		0x7f, 0x00, // an api key nobody uses
		0, 0, // api version 0
		0, 0, 0, 1, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
	})
	expectClosed(t, conn)
}

// A broker must survive anything a client sends: if the code handling one
// connection crashes, the whole broker goes down with it. This test hands the
// request handler random bytes. Any answer is fine (a response or an error);
// crashing is not.
//
// "go test" runs it only on the examples below. To try millions of random
// inputs:
//
//	go test -fuzz=FuzzHandleRequest -fuzztime=30s -fuzzminimizetime=2s
//
// (Without the last flag, Go can spend a minute at a time shrinking an input
// it found interesting, and the counter looks stuck at 0/sec.)
func FuzzHandleRequest(f *testing.F) {
	f.Add([]byte{0, 18, 0, 0, 0, 0, 0, 7, 0, 4, 't', 'e', 's', 't'})
	f.Add([]byte{0, 18, 0, 3, 0, 0, 0, 8, 0, 4, 't', 'e', 's', 't', 0, 5, 'm', 'y', 'g', 'o', 4, '0', '.', '1', 0})
	f.Add([]byte{0, 18, 0, 99, 0, 0, 0, 9, 0, 4, 't', 'e', 's', 't', 1, 2, 3, 4, 5})

	// A Metadata request for all topics, and one for a topic by name.
	f.Add([]byte{0, 3, 0, 6, 0, 0, 0, 1, 0, 4, 't', 'e', 's', 't', 0xff, 0xff, 0xff, 0xff, 1})
	f.Add([]byte{0, 3, 0, 4, 0, 0, 0, 2, 0, 4, 't', 'e', 's', 't', 0, 0, 0, 1, 0, 2, 'h', 'i', 0})

	// The same in the flexible format: for all topics, for a topic by name,
	// and for topics by ID.
	f.Add(metadataRequest(13, nil))
	f.Add(metadataRequest(9, []string{"hi"}))
	f.Add(metadataRequestFor(12, []wantedTopic{{id: topicID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}}, {name: "hi"}}))

	// A CreateTopics request for a topic "hi" with 1 partition.
	f.Add([]byte{0, 19, 0, 4, 0, 0, 0, 3, 0, 4, 't', 'e', 's', 't', 0, 0, 0, 1, 0, 2, 'h', 'i',
		0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x13, 0x88, 0})

	// A Produce request with one small batch for partition 0 of topic "hi".
	produce := newRequest(apiKeyProduce, 7, 4)
	produce.nullableString("") // transactional ID
	produce.int16(1)           // acks
	produce.int32(5000)        // timeout
	produce.arrayLength(1)     // one topic
	produce.string("hi")
	produce.arrayLength(1) // one partition
	produce.int32(0)
	produce.int32(int32(len(realBatch)))
	produce.buf = append(produce.buf, realBatch...)
	f.Add(produce.buf)

	// A Fetch request and a ListOffsets request for the same partition.
	f.Add(fetchRequest(6, "hi", 0, 0, 0, 1))
	f.Add(listOffsetsRequest(3, "hi", 0, latestOffset))

	// The requests of consumer groups.
	findCoordinator := newRequest(apiKeyFindCoordinator, 2, 5)
	findCoordinator.string("billing")
	findCoordinator.buf = append(findCoordinator.buf, 0)
	f.Add(findCoordinator.buf)
	f.Add(joinGroupRequest(4, ""))
	f.Add(joinGroupRequest(3, ""))
	f.Add(joinGroupRequest(4, "m1"))
	f.Add(syncGroupRequest(2, 1, "m1", memberAssignment{memberID: "m1", assignment: []byte{9, 8}}))
	f.Add(heartbeatRequest(2, 1, "m1"))
	f.Add(leaveGroupRequest(2, "m1"))
	f.Add(offsetCommitRequest(4, "billing", -1, "", "hi", 0, 3, "note"))
	f.Add(offsetFetchRequest(4, "billing", "hi", 0, 1))

	// The heartbeats of a share group: joining, staying, leaving.
	f.Add(shareHeartbeatRequest("workers", "ana", 0, true, "hi"))
	f.Add(shareHeartbeatRequest("workers", "ana", 1, false))
	f.Add(shareHeartbeatRequest("workers", "ana", -1, false))

	// A producer asks for its ID, and sends a batch that carries one.
	f.Add(initProducerIDRequest(1, false, ""))
	f.Add(initProducerIDRequest(0, true, "payments"))
	f.Add(produceRequest(7, -1, "hi", 0, numbered(makeBatch("a", "b"), 0, 0, 0)))

	server := newTestServer(f)
	server.maxFetchWait = 0 // a random request must not make the test sit and wait for messages

	// A topic with messages for a share group to take. Topic IDs are random,
	// and a request names its topic by ID. So this topic is given a fixed
	// one, and the same bytes mean the same request in every run.
	server.topics.create("shared", 2, false)
	shared, _ := server.topics.get("shared")
	delete(server.topics.byID, shared.id)
	shared.id = topicID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	server.topics.byID[shared.id] = shared
	for i := 0; i < 3; i++ {
		if _, err := appendBatch(shared.partitions[0], makeBatch("a", "b", "c")); err != nil {
			f.Fatalf("appending: %v", err)
		}
	}

	// A share consumer asks for messages. Its first request opens a session
	// and takes 5 messages. Later ones acknowledge them in different ways,
	// take a partition out of the session, and close the session.
	takeFive := shareFetchFor("workers", "ana", 0, of(shared, 0), of(shared, 1))
	takeFive.maxRecords = 5
	f.Add(takeFive.bytes())
	f.Add(shareFetchFor("workers", "ana", 1, of(shared, 0, one(0, 4, ackAccept))).bytes())
	f.Add(shareFetchFor("workers", "ana", 1, of(shared, 0, one(0, 0, ackRelease), one(1, 1, ackReject),
		acknowledgement{first: 2, last: 4, types: []int8{ackAccept, ackGap, ackRelease}})).bytes())
	forget := shareFetchFor("workers", "ana", 1, of(shared, 0, one(9, 9, ackAccept)))
	forget.forgotten = []testSharePartition{of(shared, 1)}
	f.Add(forget.bytes())
	f.Add(shareFetchFor("workers", "ana", closeSessionEpoch, of(shared, 0, one(0, 1, ackAccept))).bytes())

	// The same consumer only acknowledges, in the middle of its session and
	// to close it.
	f.Add(shareAcknowledgeBytes("workers", "ana", 1, of(shared, 0, one(0, 4, ackAccept)), of(shared, 1)))
	f.Add(shareAcknowledgeBytes("workers", "ana", 1, of(shared, 0, one(0, 0, ackRelease),
		acknowledgement{first: 1, last: 3, types: []int8{ackReject, ackGap, ackAccept}}, one(9, 9, ackAccept))))
	f.Add(shareAcknowledgeBytes("workers", "ana", closeSessionEpoch, of(shared, 0, one(0, 1, ackAccept))))
	f.Add(shareAcknowledgeBytes("workers", "ana", closeSessionEpoch))

	f.Fuzz(func(t *testing.T, request []byte) {
		// A request to join a group can be held back until the group's other
		// members have joined too. Here nobody else is going to, so every
		// request gets groups of its own, where there is nobody to wait for.
		server.groups = newGroupStore(server.closing, server.topics.get)

		// And every request finds the same share session: one that has just
		// been opened, with 5 messages handed out.
		clear(server.shares.sessions)
		clear(server.shares.partitions)
		server.handleRequest(takeFive.bytes())

		server.handleRequest(request)
	})
}

// ---- what the broker is told on the command line ----

// The flag -fsync holds for everything that the broker stores.
func TestFsyncHoldsForEveryFile(t *testing.T) {
	for _, syncWrites := range []bool{true, false} {
		server, err := Listen("127.0.0.1:0", t.TempDir(), syncWrites, 0)
		if err != nil {
			t.Fatalf("starting server: %v", err)
		}
		server.topics.create("orders", 1, false)
		orders, _ := server.topics.get("orders")
		for what, waits := range map[string]bool{
			"topics":                      server.topics.syncWrites,
			"messages":                    orders.partitions[0].syncWrites,
			"committed offsets":           server.offsets.journal.syncWrites,
			"what share groups have done": server.shares.journal.syncWrites,
		} {
			if waits != syncWrites {
				t.Errorf("with -fsync=%v, waiting for the disk is %v for the %s", syncWrites, waits, what)
			}
		}
		server.Close()
	}
}

// ---- the start of a response ----

func TestNewResponse(t *testing.T) {
	old := newResponse(requestHeader{correlationID: 7})
	old.string("hi")
	if want := []byte{0, 0, 0, 7, 0, 2, 'h', 'i'}; !bytes.Equal(old.buf, want) {
		t.Errorf("old format: got %v, want %v", old.buf, want)
	}

	flexible := newResponse(requestHeader{correlationID: 7, flexible: true})
	flexible.string("hi")
	want := []byte{
		0, 0, 0, 7, // correlation ID
		0,           // the header's tagged fields: none
		3, 'h', 'i', // and what follows is written the flexible way
	}
	if !bytes.Equal(flexible.buf, want) {
		t.Errorf("flexible format: got %v, want %v", flexible.buf, want)
	}
}
