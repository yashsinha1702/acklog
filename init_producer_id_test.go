package main

import (
	"bytes"
	"net"
	"testing"
)

// ---- helpers ----

// initProducerIDRequest builds an InitProducerId request. With named set it
// carries a transactional ID, which is what a producer that wants transactions
// sends.
func initProducerIDRequest(version int16, named bool, transactionalID string) []byte {
	w := newRequest(apiKeyInitProducerId, version, 7)
	if named {
		w.string(transactionalID)
	} else {
		w.nullableString("") // no transactional ID
	}
	w.int32(60000) // how long a transaction may stay open, in milliseconds
	return w.buf
}

// initProducerIDResult is what an InitProducerId response says.
type initProducerIDResult struct {
	errorCode  int16
	producerID int64
	epoch      int16
}

// decodeInitProducerID reads an InitProducerId response. It fails the test if
// the bytes do not have exactly the shape the response should have.
func decodeInitProducerID(t *testing.T, response []byte) initProducerIDResult {
	t.Helper()
	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time
	result := initProducerIDResult{errorCode: r.int16(), producerID: r.int64(), epoch: r.int16()}
	if r.err != nil {
		t.Fatalf("the response is too short: %v", r.err)
	}
	if len(r.buf) != 0 {
		t.Fatalf("the response has %d bytes left over", len(r.buf))
	}
	return result
}

// askForProducerID hands an InitProducerId request to the handler.
func askForProducerID(t *testing.T, server *Server, request []byte) initProducerIDResult {
	t.Helper()
	response, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return decodeInitProducerID(t, response)
}

// ---- the format, byte by byte ----

func TestInitProducerIdBytes(t *testing.T) {
	server := newTestServer(t)

	request := []byte{
		0, 22, // api key: InitProducerId
		0, 1, // api version 1
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0xff, 0xff, // transactional ID: none
		0xff, 0xff, 0xff, 0xff, // transaction timeout: -1, as librdkafka sends it
	}
	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 0, // throttle time: 0 ms
		0, 0, // no error
		0, 0, 0, 0, 0, 0, 0, 0, // producer ID 0
		0, 0, // epoch 0
	}

	got, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// ---- handing out IDs ----

func TestInitProducerIdGivesEveryProducerItsOwnID(t *testing.T) {
	server := newTestServer(t)

	for want := int64(0); want < 5; want++ {
		version := int16(want % 2) // versions 0 and 1 look the same
		got := askForProducerID(t, server, initProducerIDRequest(version, false, ""))
		if got.errorCode != errorNone || got.producerID != want || got.epoch != 0 {
			t.Errorf("request %d: got error %d, producer ID %d, epoch %d; want no error, ID %d, epoch 0",
				want, got.errorCode, got.producerID, got.epoch, want)
		}
	}
}

func TestInitProducerIdRefusesTransactions(t *testing.T) {
	server := newTestServer(t)

	// An empty transactional ID is still a transactional ID. Kafka refuses
	// that one too.
	for _, transactionalID := range []string{"payments", ""} {
		got := askForProducerID(t, server, initProducerIDRequest(1, true, transactionalID))
		if got.errorCode != errorInvalidRequest || got.producerID != -1 || got.epoch != -1 {
			t.Errorf("transactional ID %q: got error %d, producer ID %d, epoch %d; want error %d and no ID",
				transactionalID, got.errorCode, got.producerID, got.epoch, errorInvalidRequest)
		}
	}

	// The refused requests did not use up IDs.
	if got := askForProducerID(t, server, initProducerIDRequest(1, false, "")); got.producerID != 0 {
		t.Errorf("the first producer that was given an ID got %d, want 0", got.producerID)
	}
}

func TestInitProducerIdRequestThatIsCutOff(t *testing.T) {
	server := newTestServer(t)
	whole := initProducerIDRequest(1, true, "payments")

	for cut := len(whole) - 1; cut >= len(whole)-14; cut-- {
		if _, err := server.handleRequest(whole[:cut]); err == nil {
			t.Errorf("a request cut off after %d of %d bytes was answered", cut, len(whole))
		}
	}
	if got := askForProducerID(t, server, initProducerIDRequest(1, false, "")); got.producerID != 0 {
		t.Errorf("after the cut-off requests the first producer got ID %d, want 0", got.producerID)
	}
}

func TestInitProducerIdWhenTheDiskFails(t *testing.T) {
	captureLog(t)
	server := newTestServer(t)
	server.storage.journal.files.file.Close() // from now on every write fails

	got := askForProducerID(t, server, initProducerIDRequest(1, false, ""))
	if got.errorCode != errorKafkaStorage || got.producerID != -1 || got.epoch != -1 {
		t.Errorf("got error %d, producer ID %d, epoch %d; want error %d and no ID",
			got.errorCode, got.producerID, got.epoch, errorKafkaStorage)
	}
}

// A producer asks for an ID, and just then the broker stops leading. The error
// that it gets makes all clients try again. The usual one, that somebody else is
// the coordinator, would not do: a producer without transactions has none, and
// the Java client would go and look for one by a name that it does not have.
func TestInitProducerIdWhenTheBrokerStopsLeading(t *testing.T) {
	c, leader := startedCluster(t, 3)
	server := c.server(leader%3 + 1) // it does not lead, and the request has come this far

	r := &reader{buf: initProducerIDRequest(1, false, "")}
	header := requestHeader{apiKey: r.int16(), apiVersion: r.int16(), correlationID: r.int32(), clientID: r.string()}
	response, err := server.handle(1, header, r)
	if err != nil {
		t.Fatal(err)
	}
	got := decodeInitProducerID(t, response)
	if got.errorCode != errorCoordinatorLoadInProgress || got.producerID != -1 || got.epoch != -1 {
		t.Errorf("got error %d, producer ID %d, epoch %d; want error %d and no ID",
			got.errorCode, got.producerID, got.epoch, errorCoordinatorLoadInProgress)
	}
}

// ---- over the network, and across a restart ----

// roundTrip sends a request and returns the response.
func roundTrip(t *testing.T, conn net.Conn, request []byte) []byte {
	t.Helper()
	send(t, conn, request)
	return receive(t, conn)
}

// A producer gets an ID and sends two batches. Then the broker restarts. The
// producer does not know which of its batches arrived, so it sends both
// again, and then a third.
func TestAProducerSendsItsBatchesAgainAfterARestart(t *testing.T) {
	dataDir := t.TempDir()
	server := startServerIn(t, dataDir)
	server.topics.create("orders", 1, false)
	conn := connect(t, server.Addr())

	producer := decodeInitProducerID(t, roundTrip(t, conn, initProducerIDRequest(1, false, "")))
	if producer.errorCode != errorNone || producer.producerID != 0 {
		t.Fatalf("got error %d and producer ID %d, want no error and ID 0", producer.errorCode, producer.producerID)
	}
	other := decodeInitProducerID(t, roundTrip(t, conn, initProducerIDRequest(1, false, "")))
	if other.producerID != 1 {
		t.Fatalf("the second producer got ID %d, want 1", other.producerID)
	}

	first := numbered(makeBatch("a", "b"), producer.producerID, producer.epoch, 0)
	second := numbered(makeBatch("c"), producer.producerID, producer.epoch, 2)
	third := numbered(makeBatch("d"), producer.producerID, producer.epoch, 3)

	// produce sends one batch and returns the offset it got.
	produce := func(conn net.Conn, batch []byte) int64 {
		t.Helper()
		results := decodeProduce(t, 7, roundTrip(t, conn, produceRequest(7, -1, "orders", 0, batch)))
		if len(results) != 1 || results[0].errorCode != errorNone {
			t.Fatalf("producing: got %+v, want one result without an error", results)
		}
		return results[0].baseOffset
	}
	if got := produce(conn, first); got != 0 {
		t.Fatalf("the first batch got offset %d, want 0", got)
	}
	if got := produce(conn, second); got != 2 {
		t.Fatalf("the second batch got offset %d, want 2", got)
	}

	server.Close()
	restarted := startServerIn(t, dataDir)
	conn = connect(t, restarted.Addr())

	if got := produce(conn, first); got != 0 {
		t.Errorf("after the restart the first batch, sent again, got offset %d; want 0 like before", got)
	}
	if got := produce(conn, second); got != 2 {
		t.Errorf("after the restart the second batch, sent again, got offset %d; want 2 like before", got)
	}
	if got := produce(conn, third); got != 3 {
		t.Errorf("after the restart the third batch got offset %d, want 3", got)
	}

	// A consumer gets the three batches once each: 4 messages.
	results := decodeFetch(t, 6, roundTrip(t, conn, fetchRequest(6, "orders", 0, 0, 0, 1)))
	if len(results) != 1 || results[0].errorCode != errorNone {
		t.Fatalf("fetching: got %+v, want one result without an error", results)
	}
	want := append(append(storedAt(first, 0), storedAt(second, 2)...), storedAt(third, 3)...)
	if !bytes.Equal(results[0].batches, want) {
		t.Errorf("a consumer was sent %d bytes, want the three batches once each (%d bytes)", len(results[0].batches), len(want))
	}
	if results[0].highWatermark != 4 {
		t.Errorf("the partition ends at offset %d, want 4", results[0].highWatermark)
	}

	// A producer that starts after the restart gets an ID that nobody had.
	late := decodeInitProducerID(t, roundTrip(t, conn, initProducerIDRequest(1, false, "")))
	if late.errorCode != errorNone || late.producerID != reservedAtOnce {
		t.Errorf("after the restart a new producer got error %d and ID %d, want no error and ID %d",
			late.errorCode, late.producerID, reservedAtOnce)
	}
}
