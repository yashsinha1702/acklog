package main

// Benchmarks: how fast is the broker? Run them with
//
//	go test -run NONE -bench . -benchtime 2s
//
// ("-run NONE" skips the ordinary tests: none of them is called NONE.)
//
// Each benchmark starts a real broker, talks to it over TCP the way a client
// does, and keeps its data in a folder next to the code, so that the disk
// being measured is the disk the code is on.

import (
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The benchmarks send batches of 10 messages of 100 bytes each.
const (
	benchMessagesPerBatch = 10
	benchMessageSize      = 100
)

func benchBatch() []byte {
	values := make([]string, benchMessagesPerBatch)
	for i := range values {
		values[i] = strings.Repeat("x", benchMessageSize)
	}
	return makeBatch(values...)
}

// benchServer starts a broker with one topic, "bench", that has one partition.
func benchServer(b *testing.B, syncWrites bool) *Server {
	b.Helper()
	dataDir, err := os.MkdirTemp(".", "bench-data-")
	if err != nil {
		b.Fatalf("making a data folder: %v", err)
	}
	b.Cleanup(func() { os.RemoveAll(dataDir) })

	server, err := Listen("127.0.0.1:0", dataDir, syncWrites, 0)
	if err != nil {
		b.Fatalf("starting server: %v", err)
	}
	go server.Serve()
	b.Cleanup(func() { server.Close() })

	if code, message := server.topics.create("bench", 1, false); code != errorNone {
		b.Fatalf("creating the topic: %s", message)
	}
	return server
}

// BenchmarkProduce measures sending messages. Every producer has its own
// connection and sends one request after another, waiting for each answer.
//
// With fsync on, the broker answers only when the messages are on the disk.
func BenchmarkProduce(b *testing.B) {
	for _, syncWrites := range []bool{false, true} {
		for _, producers := range []int{1, 8, 64} {
			name := fmt.Sprintf("fsync=%v/producers=%d", syncWrites, producers)
			b.Run(name, func(b *testing.B) { benchmarkProduce(b, syncWrites, producers, 0) })
		}
	}
}

// BenchmarkProduceOnASlowDisk is BenchmarkProduce with fsync on and a disk
// that takes 2 ms to confirm a write. Many laptop disks need a millisecond or
// more. The disk is pretended: the sync is replaced by a 2 ms wait. It shows
// what sharing syncs between producers is worth where syncs are slow.
func BenchmarkProduceOnASlowDisk(b *testing.B) {
	for _, producers := range []int{1, 8, 64} {
		name := fmt.Sprintf("producers=%d", producers)
		b.Run(name, func(b *testing.B) { benchmarkProduce(b, true, producers, 2*time.Millisecond) })
	}
}

func benchmarkProduce(b *testing.B, syncWrites bool, producers int, pretendSyncTakes time.Duration) {
	server := benchServer(b, syncWrites)
	partition := mustGetPartition(b, server)
	batch := benchBatch()

	// Count the disk syncs. For the slow disk, wait instead of syncing.
	var syncs atomic.Int64
	diskSync := partition.waitForDisk
	partition.waitForDisk = func() error {
		syncs.Add(1)
		if pretendSyncTakes > 0 {
			time.Sleep(pretendSyncTakes)
			return nil
		}
		return diskSync()
	}

	request := produceRequest(7, -1, "bench", 0, batch)

	connections := make([]net.Conn, producers)
	for i := range connections {
		conn, err := net.Dial("tcp", server.Addr())
		if err != nil {
			b.Fatalf("connecting: %v", err)
		}
		defer conn.Close()
		connections[i] = conn
	}

	// The producers share out b.N requests between them.
	remaining := int64(b.N)
	var failed atomic.Bool
	var done sync.WaitGroup

	b.SetBytes(int64(len(batch)))
	b.ResetTimer()
	for _, conn := range connections {
		done.Add(1)
		go func() {
			defer done.Done()
			for atomic.AddInt64(&remaining, -1) >= 0 {
				if err := writeFrame(conn, request); err != nil {
					failed.Store(true)
					return
				}
				if _, err := readFrame(conn); err != nil {
					failed.Store(true)
					return
				}
			}
		}()
	}
	done.Wait()
	b.StopTimer()

	if failed.Load() {
		b.Fatalf("a request failed")
	}
	if stored := partition.end(); stored != int64(b.N)*benchMessagesPerBatch {
		b.Fatalf("the broker stored %d messages, want %d", stored, int64(b.N)*benchMessagesPerBatch)
	}
	b.ReportMetric(float64(b.N)*benchMessagesPerBatch/b.Elapsed().Seconds(), "messages/s")
	if count := syncs.Load(); count > 0 {
		b.ReportMetric(float64(b.N)/float64(count), "requests/sync")
	}
}

// BenchmarkShareGroup measures a share group that is used as a queue of jobs.
// Every consumer has one message at a time. When it is done with it, it says
// so in the same request that asks for the next one.
//
// With fsync on, the broker answers only when the disk has what the consumer
// said.
func BenchmarkShareGroup(b *testing.B) {
	for _, syncWrites := range []bool{false, true} {
		for _, consumers := range []int{1, 8, 64} {
			name := fmt.Sprintf("fsync=%v/consumers=%d", syncWrites, consumers)
			b.Run(name, func(b *testing.B) { benchmarkShareGroup(b, syncWrites, consumers, 0) })
		}
	}
}

// BenchmarkShareGroupOnASlowDisk is BenchmarkShareGroup with fsync on and a
// pretended disk that takes 2 ms, see BenchmarkProduceOnASlowDisk.
func BenchmarkShareGroupOnASlowDisk(b *testing.B) {
	for _, consumers := range []int{1, 8, 64} {
		name := fmt.Sprintf("consumers=%d", consumers)
		b.Run(name, func(b *testing.B) { benchmarkShareGroup(b, true, consumers, 2*time.Millisecond) })
	}
}

func benchmarkShareGroup(b *testing.B, syncWrites bool, consumers int, pretendSyncTakes time.Duration) {
	server := benchServer(b, syncWrites)
	topic, _ := server.topics.get("bench")

	// One message in every batch, like a program sends them that has one job
	// at a time to hand out. Sending is not what is measured here, so it does
	// not wait for the disk.
	partition := topic.partitions[0]
	partition.syncWrites = false
	batch := makeBatch(strings.Repeat("x", benchMessageSize))
	info := infoOf(batch)
	for i := 0; i < b.N+consumers; i++ {
		if _, err := partition.append(append([]byte(nil), batch...), info); err != nil {
			b.Fatalf("filling the partition: %v", err)
		}
	}

	// All of that has to be on the disk before the clock starts. Otherwise the
	// first syncs of the share state file have to wait for it.
	if err := partition.waitForDisk(); err != nil {
		b.Fatalf("filling the partition: %v", err)
	}

	// Count the disk syncs. For the slow disk, wait instead of syncing.
	var syncs atomic.Int64
	server.shares.state.waitForDisk = func(file *os.File) error {
		syncs.Add(1)
		if pretendSyncTakes > 0 {
			time.Sleep(pretendSyncTakes)
			return nil
		}
		return file.Sync()
	}

	// ask sends one request and returns the offset of the message that the
	// consumer was handed.
	ask := func(conn net.Conn, member string, epoch int32, acks ...acknowledgement) (int64, error) {
		request := shareFetchFor("workers", member, epoch, of(topic, 0, acks...))
		request.maxRecords = 1
		if err := writeFrame(conn, request.bytes()); err != nil {
			return 0, err
		}
		response, err := readFrame(conn)
		if err != nil {
			return 0, err
		}
		p := decodeShareFetch(b, response).partition(topic, 0)
		if p == nil || len(p.ranges) != 1 || p.ackErrorCode != errorNone {
			return 0, fmt.Errorf("%s was answered %+v, want one message", member, p)
		}
		return p.ranges[0].first, nil
	}

	// Every consumer has its first message before the clock starts.
	connections := make([]net.Conn, consumers)
	has := make([]int64, consumers) // the offset of the message each one has
	for i := range connections {
		conn, err := net.Dial("tcp", server.Addr())
		if err != nil {
			b.Fatalf("connecting: %v", err)
		}
		defer conn.Close()
		connections[i] = conn
		if has[i], err = ask(conn, fmt.Sprint("consumer ", i), 0); err != nil {
			b.Fatal(err)
		}
	}

	// The consumers share out b.N messages between them.
	remaining := int64(b.N)
	var done sync.WaitGroup
	b.ResetTimer()
	for i, conn := range connections {
		done.Add(1)
		go func() {
			defer done.Done()
			member := fmt.Sprint("consumer ", i)
			for epoch := int32(1); atomic.AddInt64(&remaining, -1) >= 0; epoch++ {
				var err error
				if has[i], err = ask(conn, member, epoch, one(has[i], has[i], ackAccept)); err != nil {
					b.Error(err)
					return
				}
			}
		}()
	}
	done.Wait()
	b.StopTimer()

	// Every message is done, except for the last one of each consumer.
	server.shares.mu.Lock()
	p := server.shares.partitionFor("workers", topicPartition{topic, 0})
	finished := p.start
	for _, m := range p.messages {
		if m.state == messageDone {
			finished++
		}
	}
	server.shares.mu.Unlock()
	if finished != int64(b.N) {
		b.Fatalf("%d messages are done, want %d", finished, b.N)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "messages/s")
	if count := syncs.Load(); count > 0 {
		b.ReportMetric(float64(b.N)/float64(count), "requests/sync")
	}
}

func mustGetPartition(b *testing.B, server *Server) *partitionLog {
	b.Helper()
	t, found := server.topics.get("bench")
	if !found {
		b.Fatalf("the topic is gone")
	}
	return t.partitions[0]
}

// BenchmarkFetch measures reading messages. Each request asks for up to 1 MB
// of messages from the start of a partition that already holds 20,000
// batches, about 23 MB.
func BenchmarkFetch(b *testing.B) {
	server := benchServer(b, false)
	batch := benchBatch()
	partition := mustGetPartition(b, server)
	info := infoOf(batch)
	for i := 0; i < 20000; i++ {
		if _, err := partition.append(append([]byte(nil), batch...), info); err != nil {
			b.Fatalf("filling the partition: %v", err)
		}
	}

	conn, err := net.Dial("tcp", server.Addr())
	if err != nil {
		b.Fatalf("connecting: %v", err)
	}
	defer conn.Close()

	// fetchRequest asks for at most 1,000,000 bytes.
	request := fetchRequest(6, "bench", 0, 0, 0, 1)
	batchesPerResponse := 1000000 / len(batch)

	b.SetBytes(int64(batchesPerResponse * len(batch)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := writeFrame(conn, request); err != nil {
			b.Fatalf("sending: %v", err)
		}
		response, err := readFrame(conn)
		if err != nil {
			b.Fatalf("receiving: %v", err)
		}
		if len(response) < batchesPerResponse*len(batch) {
			b.Fatalf("got a response of %d bytes, want about 1 MB of messages", len(response))
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)*float64(batchesPerResponse)*benchMessagesPerBatch/b.Elapsed().Seconds(), "messages/s")
}
