package main

import (
	"bytes"
	"os"
	"slices"
	"strings"
	"testing"
)

// ---- helpers ----

// produceRequest builds a Produce request that carries one batch for one
// partition.
func produceRequest(version, acks int16, topic string, partition int32, batch []byte) []byte {
	w := newRequest(apiKeyProduce, version, 7)
	w.nullableString("") // transactional ID: none
	w.int16(acks)
	w.int32(5000)    // timeout in milliseconds
	w.arrayLength(1) // one topic
	w.string(topic)
	w.arrayLength(1) // one partition
	w.int32(partition)
	w.int32(int32(len(batch))) // the batch: its length, then its bytes
	w.buf = append(w.buf, batch...)
	return w.buf
}

// produceResult is what a Produce response says about one batch.
type produceResult struct {
	topic      string
	partition  int32
	errorCode  int16
	baseOffset int64
}

// decodeProduce reads a Produce response. It fails the test if the bytes do
// not have exactly the shape that this version of the response should have.
func decodeProduce(t *testing.T, version int16, response []byte) []produceResult {
	t.Helper()
	r := &reader{buf: response}
	r.int32() // correlation ID

	var results []produceResult
	for i, topics := 0, r.arrayLength(); i < topics; i++ {
		topic := r.string()
		for j, partitions := 0, r.arrayLength(); j < partitions; j++ {
			result := produceResult{topic: topic, partition: r.int32(), errorCode: r.int16(), baseOffset: r.int64()}
			r.int64() // log append time
			if version >= 5 {
				r.int64() // log start offset
			}
			results = append(results, result)
		}
	}
	r.int32() // throttle time

	if r.err != nil {
		t.Fatalf("version %d response is too short: %v", version, r.err)
	}
	if len(r.buf) != 0 {
		t.Fatalf("version %d response has %d bytes left over", version, len(r.buf))
	}
	return results
}

// testBatch is a batch for a partition, for a request with several of them.
type testBatch struct {
	topic     string
	partition int32
	batch     []byte
}

// produceRequestWith builds a Produce request with any number of batches.
func produceRequestWith(batches ...testBatch) []byte {
	w := newRequest(apiKeyProduce, 7, 7)
	w.nullableString("") // transactional ID
	w.int16(1)           // acks
	w.int32(5000)        // timeout
	w.arrayLength(len(batches))
	for _, b := range batches {
		w.string(b.topic) // a topic may be named more than once
		w.arrayLength(1)
		w.int32(b.partition)
		w.int32(int32(len(b.batch)))
		w.buf = append(w.buf, b.batch...)
	}
	return w.buf
}

// produceOne hands a request with one batch to the handler and returns the
// result for that batch.
func produceOne(t *testing.T, server *Server, version int16, request []byte) produceResult {
	t.Helper()
	response, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	results := decodeProduce(t, version, response)
	if len(results) != 1 {
		t.Fatalf("got %d results, want 1", len(results))
	}
	return results[0]
}

// ---- the formats, byte by byte ----

func TestProduceBytes(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 1, false)

	request := []byte{
		0, 0, // api key: Produce
		0, 7, // api version 7
		0, 0, 0, 7, // correlation ID
		0, 4, 't', 'e', 's', 't', // client ID
		0xff, 0xff, // transactional ID: none
		0xff, 0xff, // acks: -1, wait for every copy
		0, 0, 0x13, 0x88, // timeout: 5000 ms
		0, 0, 0, 1, // 1 topic
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0, 0, 0, 1, // ...1 partition
		0, 0, 0, 0, // ......number 0
		0, 0, 0, 85, // ......a batch of 85 bytes, which follows
	}
	request = append(request, realBatch...)

	got, err := server.handleRequest(request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []byte{
		0, 0, 0, 7, // correlation ID
		0, 0, 0, 1, // 1 topic
		0, 6, 'o', 'r', 'd', 'e', 'r', 's', // ...name
		0, 0, 0, 1, // ...1 partition
		0, 0, 0, 0, // ......number 0
		0, 0, // ......no error
		0, 0, 0, 0, 0, 0, 0, 0, // ......its first message got offset 0
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // ......log append time: -1, not used
		0, 0, 0, 0, 0, 0, 0, 0, // ......the oldest offset in the partition: 0
		0, 0, 0, 0, // throttle time: 0 ms
	}
	if !bytes.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

// ---- storing ----

func TestProduceGivesOffsetsAndStoresTheBatches(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 2, false)

	first := produceOne(t, server, 7, produceRequest(7, -1, "orders", 1, makeBatch("a", "b", "c")))
	second := produceOne(t, server, 7, produceRequest(7, -1, "orders", 1, makeBatch("d")))

	if first.errorCode != errorNone || first.baseOffset != 0 {
		t.Errorf("first batch: error %d, offset %d; want no error and offset 0", first.errorCode, first.baseOffset)
	}
	if second.errorCode != errorNone || second.baseOffset != 3 {
		t.Errorf("second batch: error %d, offset %d; want no error and offset 3", second.errorCode, second.baseOffset)
	}

	// Partition 1's file now holds both batches. Partition 0 has no file yet.
	expected := makeBatch("a", "b", "c")
	secondBatch := makeBatch("d")
	secondBatch[7] = 3 // base offset 3
	expected = append(expected, secondBatch...)

	orders, _ := server.topics.get("orders")
	stored, _ := os.ReadFile(server.topics.partitionPath(orders, 1))
	if !bytes.Equal(stored, expected) {
		t.Errorf("partition 1's file does not hold the two batches")
	}
	if _, err := os.Stat(server.topics.partitionPath(orders, 0)); err == nil {
		t.Errorf("partition 0 has a file, and nothing was sent to it")
	}
}

func TestProduceRefusesWhatItCannotStore(t *testing.T) {
	damaged := makeBatch("a")
	damaged[len(damaged)-1] ^= 0xff

	oldFormat := makeBatch("a")
	oldFormat[16] = 1 // the magic byte of the format before record batches

	cases := []struct {
		why       string
		acks      int16
		topic     string
		partition int32
		batch     []byte
		wantError int16
	}{
		{"a topic that does not exist", 1, "missing", 0, makeBatch("a"), errorUnknownTopicOrPartition},
		{"a partition that does not exist", 1, "orders", 2, makeBatch("a"), errorUnknownTopicOrPartition},
		{"a negative partition", 1, "orders", -1, makeBatch("a"), errorUnknownTopicOrPartition},
		{"a damaged batch", 1, "orders", 0, damaged, errorCorruptMessage},
		{"an empty batch", 1, "orders", 0, nil, errorCorruptMessage},
		{"messages in an old format", 1, "orders", 0, oldFormat, errorUnsupportedForMessageFormat},
		{"an acks value that means nothing", 5, "orders", 0, makeBatch("a"), errorInvalidRequiredAcks},
	}

	server := newTestServer(t)
	server.topics.create("orders", 2, false)

	for _, c := range cases {
		result := produceOne(t, server, 7, produceRequest(7, c.acks, c.topic, c.partition, c.batch))
		if result.errorCode != c.wantError {
			t.Errorf("%s: got error %d, want %d", c.why, result.errorCode, c.wantError)
		}
		if result.baseOffset != -1 {
			t.Errorf("%s: got offset %d, want -1 because nothing was stored", c.why, result.baseOffset)
		}
	}

	orders, _ := server.topics.get("orders")
	for i, partition := range orders.partitions {
		if end := partition.end(); end != 0 {
			t.Errorf("partition %d holds %d messages, want none: a refused batch was stored", i, end)
		}
	}
}

// One request can carry batches for several topics and partitions. Each gets
// its own answer, in the order of the request, and one bad batch does not stop
// the others.
func TestProduceToSeveralPartitionsInOneRequest(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 2, false)
	server.topics.create("payments", 1, false)

	response, err := server.handleRequest(produceRequestWith(
		testBatch{"orders", 1, makeBatch("a", "b")},
		testBatch{"orders", 7, makeBatch("lost")}, // orders has no partition 7
		testBatch{"payments", 0, makeBatch("c")}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := decodeProduce(t, 7, response)

	want := []produceResult{
		{"orders", 1, errorNone, 0},
		{"orders", 7, errorUnknownTopicOrPartition, -1},
		{"payments", 0, errorNone, 0},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d results, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("result %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

// All batches of a request are handed to the journal before the broker waits
// for the first of them. So the next sync covers them all.
func TestAllBatchesOfARequestShareOneSync(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 3, false)
	orders, _ := server.topics.get("orders")
	server.storage.journal.files.syncWrites = true
	begins, finish := blockDisk(server.storage.journal)
	server.topics.addBatch(orders, 0, makeBatch("x"))
	<-begins // the disk is busy with something else when the request comes

	answer := make(chan []byte)
	go func() {
		response, err := server.handleRequest(produceRequestWith(
			testBatch{"orders", 0, makeBatch("a")}, testBatch{"orders", 1, makeBatch("b")}, testBatch{"orders", 2, makeBatch("c")}))
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		answer <- response
	}()
	waitForLine(t, server.storage.journal, 3)
	finish <- nil
	<-begins
	finish <- nil

	got := decodeProduce(t, 7, <-answer)
	want := []produceResult{{"orders", 0, errorNone, 1}, {"orders", 1, errorNone, 0}, {"orders", 2, errorNone, 0}}
	if !slices.Equal(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
	server.storage.journal.files.waitForDisk = (*os.File).Sync
}

// Every version we support must store the batch and answer in its own format.
func TestProduceInEveryVersion(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 1, false)

	wantOffset := int64(0)
	for version := int16(3); version <= 7; version++ {
		result := produceOne(t, server, version, produceRequest(version, 1, "orders", 0, makeBatch("a", "b")))
		if result.errorCode != errorNone || result.baseOffset != wantOffset {
			t.Errorf("version %d: error %d, offset %d; want no error and offset %d",
				version, result.errorCode, result.baseOffset, wantOffset)
		}
		wantOffset += 2
	}
}

// ---- producers that do not want an answer ----

func TestProduceWithoutAnAnswer(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 1, false)

	response, err := server.handleRequest(produceRequest(7, 0, "orders", 0, makeBatch("a")))

	if response != nil || err != nil {
		t.Errorf("got a response of %d bytes and error %v; want neither", len(response), err)
	}
	if orders, _ := server.topics.get("orders"); orders.partitions[0].end() != 1 {
		t.Errorf("the message was not stored")
	}
}

// With no answer there is nowhere to put an error, so a failure has to end the
// connection. handleRequest signals that by returning an error.
func TestProduceWithoutAnAnswerThatFails(t *testing.T) {
	server := newTestServer(t)

	response, err := server.handleRequest(produceRequest(7, 0, "missing", 0, makeBatch("a")))

	if response != nil || err == nil {
		t.Errorf("got a response of %d bytes and error %v; want no response and an error", len(response), err)
	}
}

// ---- when the disk fails ----

// A producer has to hear that its messages are not stored, whatever kind of
// answer it wants.
func TestProduceWhenTheDiskFails(t *testing.T) {
	captureLog(t)
	server := newTestServer(t)
	server.topics.create("orders", 1, false)
	produceTo(t, server, "orders", 0, 1)
	server.storage.journal.files.file.Close() // from now on every write fails

	for _, acks := range []int16{1, -1} {
		result := produceOne(t, server, 7, produceRequest(7, acks, "orders", 0, makeBatch("a")))
		if result.errorCode != errorKafkaStorage || result.baseOffset != -1 {
			t.Errorf("acks %d: error %d, offset %d; want error %d and no offset", acks, result.errorCode, result.baseOffset, errorKafkaStorage)
		}
	}
	if response, err := server.handleRequest(produceRequest(7, 0, "orders", 0, makeBatch("a"))); response != nil || err == nil {
		t.Errorf("without an answer: got a response of %d bytes and error %v; want no response and an error", len(response), err)
	}
	if orders, _ := server.topics.get("orders"); orders.partitions[0].end() != 1 {
		t.Errorf("the partition ends at offset %d, want 1: only the first message is stored", orders.partitions[0].end())
	}
}

// After that, every request is refused, and there can be thousands of them in a second. The
// log says once what has happened, and not for each of them. Maybe it is on the same disk.
func TestTheLogSaysOnceThatTheDiskHasFailed(t *testing.T) {
	lines := captureLog(t)
	server := newTestServer(t)
	server.topics.create("orders", 1, false)
	server.storage.journal.files.file.Close() // from now on every write fails
	lines.clear()

	for range 10 {
		produceOne(t, server, 7, produceRequest(7, 1, "orders", 0, makeBatch("a")))
		commitOne(t, server, offsetCommitRequest(4, "billing", -1, "", "orders", 0, 0, ""))
		askForProducerID(t, server, initProducerIDRequest(1, false, ""))
		server.topics.create("mails", 1, false)
	}
	got := lines.String()
	if strings.Count(got, "\n") != 1 || !strings.Contains(got, errBroken.Error()) || !strings.Contains(got, "file already closed") {
		t.Errorf("the log should have one line that says what has happened, and it has this:\n%s", got)
	}
}

// ---- over a real TCP connection ----

// After a request that wanted no answer, the next thing on the connection must
// be the answer to the request after it.
func TestNoAnswerMeansNoBytesOnTheConnection(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	server.topics.create("orders", 1, false)
	conn := connect(t, server.Addr())

	send(t, conn, produceRequest(7, 0, "orders", 0, makeBatch("a")))
	send(t, conn, metadataRequest(6, []string{"orders"}))

	decoded := decodeMetadata(t, 6, receive(t, conn)) // fails if this is not a Metadata response
	if len(decoded.topics) != 1 || decoded.topics[0].name != "orders" {
		t.Errorf("got %+v, want the metadata of orders", decoded.topics)
	}
	if orders, _ := server.topics.get("orders"); orders.partitions[0].end() != 1 {
		t.Errorf("the message was not stored")
	}
}

// The whole path: create a topic and produce to it over TCP, stop the broker,
// start a new one on the same folder, and produce again. The topic must still
// be there and the offsets must carry on from where they were.
func TestMessagesSurviveARestart(t *testing.T) {
	dataDir := t.TempDir()

	first := startServerIn(t, dataDir)
	conn := connect(t, first.Addr())
	send(t, conn, createTopicsRequest(4, "orders", 1, 1, false))
	receive(t, conn)
	send(t, conn, produceRequest(7, -1, "orders", 0, makeBatch("a", "b", "c")))
	before := decodeProduce(t, 7, receive(t, conn))
	if len(before) != 1 || before[0].errorCode != errorNone || before[0].baseOffset != 0 {
		t.Fatalf("before the restart: got %+v, want offset 0 and no error", before)
	}
	first.Close()

	second := startServerIn(t, dataDir)
	conn = connect(t, second.Addr())
	send(t, conn, produceRequest(7, -1, "orders", 0, makeBatch("d")))
	after := decodeProduce(t, 7, receive(t, conn))

	if len(after) != 1 || after[0].errorCode != errorNone || after[0].baseOffset != 3 {
		t.Errorf("after the restart: got %+v, want offset 3 and no error", after)
	}
}

// ---- batches that are sent twice ----

func TestProduceAnswersARepeatWithTheFirstOffset(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 2, false)
	send := func(partition int32, batch []byte) produceResult {
		t.Helper()
		return produceOne(t, server, 7, produceRequest(7, -1, "orders", partition, batch))
	}

	// Producer 7 sends two batches to partition 0.
	if got := send(0, numbered(makeBatch("a", "b"), 7, 0, 0)); got.errorCode != errorNone || got.baseOffset != 0 {
		t.Fatalf("the first batch: got error %d and offset %d, want no error and offset 0", got.errorCode, got.baseOffset)
	}
	if got := send(0, numbered(makeBatch("c"), 7, 0, 2)); got.errorCode != errorNone || got.baseOffset != 2 {
		t.Fatalf("the second batch: got error %d and offset %d, want no error and offset 2", got.errorCode, got.baseOffset)
	}

	// It sends both again. The answers are the same, and nothing is stored.
	if got := send(0, numbered(makeBatch("a", "b"), 7, 0, 0)); got.errorCode != errorNone || got.baseOffset != 0 {
		t.Errorf("the first batch again: got error %d and offset %d, want no error and offset 0", got.errorCode, got.baseOffset)
	}
	if got := send(0, numbered(makeBatch("c"), 7, 0, 2)); got.errorCode != errorNone || got.baseOffset != 2 {
		t.Errorf("the second batch again: got error %d and offset %d, want no error and offset 2", got.errorCode, got.baseOffset)
	}

	// A producer counts for each partition on its own, so its first batch
	// for partition 1 starts at 0 again and is not a repeat.
	if got := send(1, numbered(makeBatch("a", "b"), 7, 0, 0)); got.errorCode != errorNone || got.baseOffset != 0 {
		t.Errorf("the first batch for partition 1: got error %d and offset %d, want no error and offset 0", got.errorCode, got.baseOffset)
	}

	orders, _ := server.topics.get("orders")
	if end := orders.partitions[0].end(); end != 3 {
		t.Errorf("partition 0 holds %d messages, want 3", end)
	}
	if end := orders.partitions[1].end(); end != 2 {
		t.Errorf("partition 1 holds %d messages, want 2", end)
	}
}

func TestProduceRefusesNumberedBatchesOutOfOrder(t *testing.T) {
	server := newTestServer(t)
	server.topics.create("orders", 1, false)
	send := func(batch []byte) produceResult {
		t.Helper()
		return produceOne(t, server, 7, produceRequest(7, -1, "orders", 0, batch))
	}

	send(numbered(makeBatch("a"), 7, 0, 0))
	send(numbered(makeBatch("b"), 7, 1, 0)) // the producer moves to epoch 1

	if got := send(numbered(makeBatch("c"), 7, 1, 2)); got.errorCode != errorOutOfOrderSequenceNumber || got.baseOffset != -1 {
		t.Errorf("a batch that skips a sequence number: got error %d and offset %d, want error %d and offset -1",
			got.errorCode, got.baseOffset, errorOutOfOrderSequenceNumber)
	}
	if got := send(numbered(makeBatch("c"), 7, 0, 1)); got.errorCode != errorInvalidProducerEpoch || got.baseOffset != -1 {
		t.Errorf("a batch from an old epoch: got error %d and offset %d, want error %d and offset -1",
			got.errorCode, got.baseOffset, errorInvalidProducerEpoch)
	}

	orders, _ := server.topics.get("orders")
	if end := orders.partitions[0].end(); end != 2 {
		t.Errorf("the partition holds %d messages, want 2: the refused batches must not be stored", end)
	}
	if got := send(numbered(makeBatch("c"), 7, 1, 1)); got.errorCode != errorNone || got.baseOffset != 2 {
		t.Errorf("the batch that was next in line: got error %d and offset %d, want no error and offset 2", got.errorCode, got.baseOffset)
	}
}
