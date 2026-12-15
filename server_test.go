package main

import (
	"io"
	"net"
	"testing"
	"time"
)

// ---- helpers ----

// startServer runs a server on a free port for the length of one test and
// returns its address.
func startServer(t *testing.T) string {
	t.Helper()
	server, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("starting server: %v", err)
	}
	go server.Serve()
	t.Cleanup(func() { server.Close() })
	return server.Addr()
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

// expectClosed checks that the server has closed the connection.
func expectClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	_, err := conn.Read(make([]byte, 1))
	if err != io.EOF {
		t.Fatalf("expected the server to close the connection, got: %v", err)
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
