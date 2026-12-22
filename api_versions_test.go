package main

import (
	"bytes"
	"testing"
)

// ---- the response format, byte by byte ----

func TestApiVersionsResponseBytes(t *testing.T) {
	// A made-up list, so this test does not change when the broker learns new
	// operations.
	apis := []supportedAPI{
		{apiKey: 18, minVersion: 0, maxVersion: 4},
		{apiKey: 3, minVersion: 1, maxVersion: 12},
	}

	t.Run("version 0", func(t *testing.T) {
		got := encodeApiVersionsResponse(7, 0, 0, apis)
		want := []byte{
			0, 0, 0, 7, // correlation ID
			0, 0, // error code: none
			0, 0, 0, 2, // the list has 2 entries
			0, 18, 0, 0, 0, 4, // api key 18, versions 0 to 4
			0, 3, 0, 1, 0, 12, // api key 3, versions 1 to 12
		}
		if !bytes.Equal(got, want) {
			t.Errorf("got  %v\nwant %v", got, want)
		}
	})

	t.Run("version 1 adds the throttle time", func(t *testing.T) {
		got := encodeApiVersionsResponse(7, 1, 0, apis)
		want := []byte{
			0, 0, 0, 7, // correlation ID
			0, 0, // error code: none
			0, 0, 0, 2, // the list has 2 entries
			0, 18, 0, 0, 0, 4,
			0, 3, 0, 1, 0, 12,
			0, 0, 0, 0, // throttle time: 0 ms
		}
		if !bytes.Equal(got, want) {
			t.Errorf("got  %v\nwant %v", got, want)
		}
	})

	t.Run("version 3 is flexible", func(t *testing.T) {
		got := encodeApiVersionsResponse(7, 3, 0, apis)
		want := []byte{
			0, 0, 0, 7, // correlation ID
			0, 0, // error code: none
			3,                    // the list has 2 entries (stored as 2 + 1)
			0, 18, 0, 0, 0, 4, 0, // api key 18, versions 0 to 4, no tagged fields
			0, 3, 0, 1, 0, 12, 0, // api key 3, versions 1 to 12, no tagged fields
			0, 0, 0, 0, // throttle time: 0 ms
			0, // no tagged fields
		}
		if !bytes.Equal(got, want) {
			t.Errorf("got  %v\nwant %v", got, want)
		}
	})
}

// ---- over a real TCP connection ----

func TestApiVersionsOldFormat(t *testing.T) {
	conn := connect(t, startServer(t))

	send(t, conn, []byte{
		0, 18, // api key: ApiVersions
		0, 0, // api version 0
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID: 4 bytes long, "test"
	})

	got := receive(t, conn)
	want := encodeApiVersionsResponse(7, 0, 0, supportedAPIs)
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

func TestApiVersionsFlexibleFormat(t *testing.T) {
	conn := connect(t, startServer(t))

	send(t, conn, []byte{
		0, 18, // api key: ApiVersions
		0, 3, // api version 3
		0, 0, 0, 8, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID (still the old string style)
		0,                     // header: no tagged fields
		5, 'm', 'y', 'g', 'o', // client software name: "mygo" (4 + 1, then text)
		4, '0', '.', '1', // client software version: "0.1"
		0, // request: no tagged fields
	})

	got := receive(t, conn)
	want := encodeApiVersionsResponse(8, 3, 0, supportedAPIs)
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// A request in the flexible format that stops in the middle is refused.
func TestApiVersionsFlexibleRequestThatIsCutOff(t *testing.T) {
	server := newTestServer(t)
	whole := []byte{
		0, 18, // api key: ApiVersions
		0, 3, // api version 3
		0, 0, 0, 8, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0,                     // header: no tagged fields
		5, 'm', 'y', 'g', 'o', // client software name: "mygo"
		4, '0', '.', '1', // client software version: "0.1"
		0, // request: no tagged fields
	}
	if _, err := server.handleRequest(whole); err != nil {
		t.Fatalf("the whole request was refused: %v", err)
	}

	headerLength := 14 // everything up to and including the client ID
	for cut := len(whole) - 1; cut >= headerLength; cut-- {
		if _, err := server.handleRequest(whole[:cut]); err == nil {
			t.Errorf("a request cut off after %d of %d bytes was answered", cut, len(whole))
		}
	}
}

// Newer clients put extras into the tagged fields, for example an ID of the
// client program at the end of the header. The broker has to step over them.
func TestApiVersionsWithTaggedFields(t *testing.T) {
	conn := connect(t, startServer(t))

	send(t, conn, []byte{
		0, 18, // api key: ApiVersions
		0, 4, // api version 4
		0, 0, 0, 8, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		1,     // header: one tagged field
		0, 16, // tag 0, 16 bytes of data
		1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
		5, 'm', 'y', 'g', 'o', // client software name: "mygo"
		4, '0', '.', '1', // client software version: "0.1"
		2,         // request: two tagged fields
		7, 1, 'x', // tag 7, 1 byte of data
		9, 0, // tag 9, no data
	})

	got := receive(t, conn)
	want := encodeApiVersionsResponse(8, 4, 0, supportedAPIs)
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// From which version on a request is flexible is Kafka's choice, one per
// operation.
func TestIsFlexible(t *testing.T) {
	cases := []struct {
		apiKey, version int16
		want            bool
	}{
		{apiKeyApiVersions, 2, false},
		{apiKeyApiVersions, 3, true},
		{apiKeyApiVersions, 4, true},
		{apiKeyApiVersions, 5, false}, // would be flexible, but we do not handle it
		{apiKeyProduce, 7, false},
		{apiKeyMetadata, 8, false},
		{apiKeyMetadata, 9, true},
		{apiKeyMetadata, 13, true},
		{apiKeyMetadata, 14, false}, // there is no such version yet
		{apiKeyFindCoordinator, 2, false},
		{apiKeyFindCoordinator, 3, false}, // would be flexible, but we do not handle it
		{999, 0, false},                   // no such operation
	}
	for _, c := range cases {
		if got := isFlexible(c.apiKey, c.version); got != c.want {
			t.Errorf("api key %d version %d: got flexible=%v, want %v", c.apiKey, c.version, got, c.want)
		}
	}
}

// A client that is newer than us asks with a version we do not know. We must
// answer in the version 0 format, with the error code and the range we do
// support, so it can try again.
func TestApiVersionsUnknownVersion(t *testing.T) {
	conn := connect(t, startServer(t))

	send(t, conn, []byte{
		0, 18, // api key: ApiVersions
		0, 99, // api version 99, which does not exist
		0, 0, 0, 9, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		1, 2, 3, 4, 5, // whatever version 99 has here; we must not try to read it
	})

	got := receive(t, conn)
	want := []byte{
		0, 0, 0, 9, // correlation ID
		0, 35, // error code 35: unsupported version
		0, 0, 0, 1, // the list has 1 entry
		0, 18, 0, 0, 0, 4, // ApiVersions, versions 0 to 4
	}
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}
