package main

import (
	"bytes"
	"testing"
	"time"
)

// ---- helpers ----

// fetchRequest builds a Fetch request for one partition. maxWaitMs and
// minBytes say how long the broker may hold the request while fewer than
// minBytes of messages are there to send.
func fetchRequest(version int16, topic string, partition int32, offset int64, maxWaitMs, minBytes int32) []byte {
	w := newRequest(apiKeyFetch, version, 7)
	w.int32(-1) // replica ID: -1 means a consumer
	w.int32(maxWaitMs)
	w.int32(minBytes)
	w.int32(1000000)         // the most bytes for the whole response
	w.buf = append(w.buf, 0) // isolation level
	w.arrayLength(1)         // one topic
	w.string(topic)
	w.arrayLength(1) // one partition
	w.int32(partition)
	w.int64(offset)
	if version >= 5 {
		w.int64(-1) // log start offset
	}
	w.int32(1000000) // the most bytes for this partition
	return w.buf
}

// fetchResult is what a Fetch response says about one partition.
type fetchResult struct {
	topic         string
	partition     int32
	errorCode     int16
	highWatermark int64
	batches       []byte
}

// decodeFetch reads a Fetch response. It fails the test if the bytes do not
// have exactly the shape that this version of the response should have.
func decodeFetch(t *testing.T, version int16, response []byte) []fetchResult {
	t.Helper()
	r := &reader{buf: response}
	r.int32() // correlation ID
	r.int32() // throttle time

	var results []fetchResult
	for i, topics := 0, r.arrayLength(); i < topics; i++ {
		topic := r.string()
		for j, partitions := 0, r.arrayLength(); j < partitions; j++ {
			result := fetchResult{topic: topic, partition: r.int32(), errorCode: r.int16(), highWatermark: r.int64()}
			r.int64() // last stable offset
			if version >= 5 {
				// Every partition starts at 0. If the broker has not looked at
				// it, because it is not there or because another broker leads,
				// there is nothing to say about that.
				want := int64(0)
				if result.errorCode == errorUnknownTopicOrPartition || result.errorCode == errorNotLeader {
					want = -1
				}
				if start := r.int64(); start != want {
					t.Errorf("partition %d of %s, with error %d: the log starts at %d, want %d", result.partition, topic, result.errorCode, start, want)
				}
			}
			if aborted := r.arrayLength(); aborted != -1 {
				t.Fatalf("got a list of %d aborted transactions, want no list", aborted)
			}
			result.batches = r.bytes()
			results = append(results, result)
		}
	}

	if r.err != nil {
		t.Fatalf("version %d response is too short: %v", version, r.err)
	}
	if len(r.buf) != 0 {
		t.Fatalf("version %d response has %d bytes left over", version, len(r.buf))
	}
	return results
}

// fetchOne hands a request for one partition to the handler and returns the
// result for that partition.
func fetchOne(t *testing.T, server *Server, version int16, request []byte) fetchResult {
	t.Helper()
	response, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	results := decodeFetch(t, version, response)
	if len(results) != 1 {
		t.Fatalf("got %d results, want 1", len(results))
	}
	return results[0]
}

// serverWithMessages makes a test server with a topic "orders" that has one
// partition, holding two batches: offsets 0-2 and offset 3. It returns the
// bytes of the two batches as they are stored.
func serverWithMessages(t *testing.T) (server *Server, first, second []byte) {
	t.Helper()
	server = newTestServer(t)
	server.topics.create("orders", 1, false)
	produceOne(t, server, 7, produceRequest(7, 1, "orders", 0, makeBatch("a", "b", "c")))
	produceOne(t, server, 7, produceRequest(7, 1, "orders", 0, makeBatch("d")))

	first = makeBatch("a", "b", "c")
	second = makeBatch("d")
	second[7] = 3 // base offset 3
	return server, first, second
}

// ---- the formats, byte by byte ----

func TestFetchBytes(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 1, false)
	produceOne(t, server, 7, produceRequest(7, 1, "orders", 0, bytes.Clone(realBatch)))

	got, err := server.handleRequest([]byte{
		0, 1, // api key: Fetch
		0, 6, // api version 6
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0xff, 0xff, 0xff, 0xff, // replica ID: -1, a consumer
		0, 0, 1, 0xf4, // wait at most 500 ms
		0, 0, 0, 1, // for at least 1 byte of messages
		0, 0x10, 0, 0, // the most bytes for the whole response
		0,          // isolation level
		0, 0, 0, 1, // 1 topic
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0, 0, 0, 1, // ...1 partition
		0, 0, 0, 0, // ......number 0
		0, 0, 0, 0, 0, 0, 0, 0, // ......read from offset 0
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // ......log start offset: not used by consumers
		0, 0x10, 0, 0, // ......the most bytes for this partition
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
		0, 0, 0, 0, 0, 0, 0, 2, // ......high watermark: the next message will get offset 2
		0, 0, 0, 0, 0, 0, 0, 2, // ......last stable offset: the same
		0, 0, 0, 0, 0, 0, 0, 0, // ......the oldest offset in the partition: 0
		0xff, 0xff, 0xff, 0xff, // ......aborted transactions: no list
		0, 0, 0, 85, // ......85 bytes of batches, which follow
	}
	want = append(want, realBatch...)
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// ---- what comes back ----

func TestFetchReturnsWhatWasProduced(t *testing.T) {
	server, first, second := serverWithMessages(t)

	fromStart := fetchOne(t, server, 6, fetchRequest(6, "orders", 0, 0, 0, 1))
	if fromStart.errorCode != errorNone || fromStart.highWatermark != 4 {
		t.Errorf("from offset 0: error %d, high watermark %d; want no error and 4", fromStart.errorCode, fromStart.highWatermark)
	}
	if want := append(bytes.Clone(first), second...); !bytes.Equal(fromStart.batches, want) {
		t.Errorf("from offset 0: got %d bytes, want both batches (%d bytes)", len(fromStart.batches), len(want))
	}

	fromThree := fetchOne(t, server, 6, fetchRequest(6, "orders", 0, 3, 0, 1))
	if !bytes.Equal(fromThree.batches, second) {
		t.Errorf("from offset 3: got %d bytes, want the second batch (%d bytes)", len(fromThree.batches), len(second))
	}

	atTheEnd := fetchOne(t, server, 6, fetchRequest(6, "orders", 0, 4, 0, 1))
	if atTheEnd.errorCode != errorNone || len(atTheEnd.batches) != 0 || atTheEnd.highWatermark != 4 {
		t.Errorf("from offset 4, the end: error %d and %d bytes; want no error and no bytes", atTheEnd.errorCode, len(atTheEnd.batches))
	}
}

func TestFetchRefusesWhatItCannotRead(t *testing.T) {
	cases := []struct {
		why       string
		topic     string
		partition int32
		offset    int64
		wantError int16
	}{
		{"a topic that does not exist", "missing", 0, 0, errorUnknownTopicOrPartition},
		{"a partition that does not exist", "orders", 1, 0, errorUnknownTopicOrPartition},
		{"an offset beyond the newest message", "orders", 0, 5, errorOffsetOutOfRange},
		{"a negative offset", "orders", 0, -1, errorOffsetOutOfRange},
	}

	server, _, _ := serverWithMessages(t)
	for _, c := range cases {
		// The request allows a wait of 5 seconds. An error must come back at
		// once, and the test would take far too long if it did not.
		result := fetchOne(t, server, 6, fetchRequest(6, c.topic, c.partition, c.offset, 5000, 1))
		if result.errorCode != c.wantError {
			t.Errorf("%s: got error %d, want %d", c.why, result.errorCode, c.wantError)
		}
		if len(result.batches) != 0 {
			t.Errorf("%s: got %d bytes of messages, want none", c.why, len(result.batches))
		}
	}
}

// Every version we support must return the batches, in its own format.
func TestFetchInEveryVersion(t *testing.T) {
	server, first, second := serverWithMessages(t)
	want := append(bytes.Clone(first), second...)

	for version := int16(4); version <= 6; version++ {
		result := fetchOne(t, server, version, fetchRequest(version, "orders", 0, 0, 0, 1))
		if result.errorCode != errorNone || !bytes.Equal(result.batches, want) {
			t.Errorf("version %d: error %d and %d bytes; want no error and both batches", version, result.errorCode, len(result.batches))
		}
	}
}

// A request names two partitions but leaves room for very little. The first
// partition's batch is sent although it is over the limit, so the consumer
// always gets something. The second partition has to wait for the next request.
func TestFetchSharesTheByteLimitBetweenPartitions(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 2, false)
	produceOne(t, server, 7, produceRequest(7, 1, "orders", 0, makeBatch("a")))
	produceOne(t, server, 7, produceRequest(7, 1, "orders", 1, makeBatch("b")))

	request := newRequest(apiKeyFetch, 6, 7)
	request.int32(-1)                    // replica ID
	request.int32(0)                     // do not wait
	request.int32(1)                     // min bytes
	request.int32(10)                    // the most bytes for the whole response: far less than one batch
	request.buf = append(request.buf, 0) // isolation level
	request.arrayLength(1)
	request.string("orders")
	request.arrayLength(2)
	for partition := int32(0); partition < 2; partition++ {
		request.int32(partition)
		request.int64(0)       // from offset 0
		request.int64(-1)      // log start offset
		request.int32(1000000) // the most bytes for this partition
	}

	response, err := server.handleRequest(request.buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	results := decodeFetch(t, 6, response)

	if len(results) != 2 {
		t.Fatalf("got %d results, want 2", len(results))
	}
	if !bytes.Equal(results[0].batches, makeBatch("a")) {
		t.Errorf("partition 0: got %d bytes, want its batch", len(results[0].batches))
	}
	if results[1].errorCode != errorNone || len(results[1].batches) != 0 || results[1].highWatermark != 1 {
		t.Errorf("partition 1: error %d, %d bytes, high watermark %d; want no error, no bytes and 1",
			results[1].errorCode, len(results[1].batches), results[1].highWatermark)
	}
}

// ---- waiting for messages ----

// A consumer has read everything and asks again. The broker holds the request.
// When a producer sends a message, the consumer gets it right away.
func TestFetchAtTheEndWaitsForNewMessages(t *testing.T) {
	server, _, _ := serverWithMessages(t)

	go func() {
		time.Sleep(100 * time.Millisecond)
		server.handleRequest(produceRequest(7, 1, "orders", 0, makeBatch("new")))
	}()

	start := time.Now()
	result := fetchOne(t, server, 6, fetchRequest(6, "orders", 0, 4, 10000, 1)) // wait up to 10 seconds
	waited := time.Since(start)

	newBatch := makeBatch("new")
	newBatch[7] = 4 // base offset 4
	if !bytes.Equal(result.batches, newBatch) {
		t.Errorf("got %d bytes, want the new batch", len(result.batches))
	}
	if waited < 50*time.Millisecond {
		t.Errorf("the answer came after %v, before the message was produced", waited)
	}
	if waited > 5*time.Second {
		t.Errorf("the answer came after %v: the consumer was not woken when the message arrived", waited)
	}
}

func TestFetchStopsWaitingWhenTheTimeIsUp(t *testing.T) {
	server, _, _ := serverWithMessages(t)

	start := time.Now()
	result := fetchOne(t, server, 6, fetchRequest(6, "orders", 0, 4, 200, 1)) // wait up to 200 ms
	waited := time.Since(start)

	if result.errorCode != errorNone || len(result.batches) != 0 {
		t.Errorf("got error %d and %d bytes, want an empty answer", result.errorCode, len(result.batches))
	}
	if waited < 150*time.Millisecond || waited > 5*time.Second {
		t.Errorf("the answer came after %v, want about 200 ms", waited)
	}
}

// A consumer that asks for "at least 0 bytes" wants an answer now, even an
// empty one.
func TestFetchDoesNotWaitWhenNothingIsRequired(t *testing.T) {
	server, _, _ := serverWithMessages(t)

	start := time.Now()
	fetchOne(t, server, 6, fetchRequest(6, "orders", 0, 4, 10000, 0))

	if waited := time.Since(start); waited > 5*time.Second {
		t.Errorf("the answer came after %v, want it at once", waited)
	}
}

// The broker has its own limit on how long it holds a request, whatever the
// consumer asks for.
func TestFetchWaitsNoLongerThanTheBrokerAllows(t *testing.T) {
	server, _, _ := serverWithMessages(t)
	server.maxFetchWait = 100 * time.Millisecond

	start := time.Now()
	fetchOne(t, server, 6, fetchRequest(6, "orders", 0, 4, 60000, 1)) // asks for up to a minute

	if waited := time.Since(start); waited > 5*time.Second {
		t.Errorf("the answer came after %v, want about 100 ms", waited)
	}
}

// ---- over a real TCP connection ----

func TestProduceThenFetchOverTCP(t *testing.T) {
	conn := connect(t, startServer(t))
	send(t, conn, createTopicsRequest(4, "orders", 1, 1, false))
	receive(t, conn)
	send(t, conn, produceRequest(7, 1, "orders", 0, makeBatch("a", "b")))
	receive(t, conn)

	send(t, conn, fetchRequest(6, "orders", 0, 0, 500, 1))
	results := decodeFetch(t, 6, receive(t, conn))

	if len(results) != 1 || results[0].errorCode != errorNone || !bytes.Equal(results[0].batches, makeBatch("a", "b")) {
		t.Errorf("got %+v, want the batch that was produced", results)
	}
}

// A consumer is waiting for messages when the broker is told to stop. Close
// must not sit there until the consumer's wait runs out.
func TestCloseDoesNotWaitForWaitingConsumers(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	server.topics.create("orders", 1, false)
	conn := connect(t, server.Addr())
	send(t, conn, fetchRequest(6, "orders", 0, 0, 30000, 1)) // waits up to 30 seconds
	time.Sleep(100 * time.Millisecond)                       // give the request time to arrive

	start := time.Now()
	server.Close()

	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("Close took %v, want it to return at once", took)
	}
}
