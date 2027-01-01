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
	"bytes"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Every message in the benchmarks is 100 bytes long.
const benchMessageSize = 100

func benchBatch(messages int) []byte {
	values := make([]string, messages)
	for i := range values {
		values[i] = strings.Repeat("x", benchMessageSize)
	}
	return makeBatch(values...)
}

func benchDir(b *testing.B) string {
	b.Helper()
	dataDir, err := os.MkdirTemp(".", "bench-data-")
	if err != nil {
		b.Fatalf("making a data folder: %v", err)
	}
	b.Cleanup(func() { os.RemoveAll(dataDir) })
	return dataDir
}

// benchServer starts a broker with one topic, "bench".
func benchServer(b *testing.B, syncWrites bool, partitions int) *Server {
	b.Helper()
	server, err := Listen("127.0.0.1:0", benchDir(b), syncWrites, 0, alone())
	if err != nil {
		b.Fatalf("starting server: %v", err)
	}
	go server.Serve()
	b.Cleanup(func() { server.Close() })

	if code, message := server.topics.create("bench", partitions, false); code != errorNone {
		b.Fatalf("creating the topic: %s", message)
	}
	return server
}

// benchCluster starts three brokers with the topic, and returns the one that
// leads. A message from one to another is on its way for as long as distance says.
func benchCluster(b *testing.B, partitions int, distance time.Duration) *Server {
	b.Helper()
	log.SetOutput(io.Discard)
	b.Cleanup(func() { log.SetOutput(os.Stderr) })
	c := newTestCluster(b, 3)
	c.syncWrites = true
	for i := range c.dirs {
		c.dirs[i] = benchDir(b)
	}
	b.Cleanup(func() { // this comes before the folders are deleted
		for id := range c.all() {
			c.stop(id)
		}
	})
	c.tickTime = tickTime // the clock that a real cluster has
	c.distance = distance
	c.startAll()
	leader := c.server(c.waitForLeader())
	if code, message := leader.topics.create("bench", partitions, false); code != errorNone {
		b.Fatalf("creating the topic: %s", message)
	}
	return leader
}

// sending is what the benchmarks of sending messages differ in.
type sending struct {
	syncWrites bool
	producers  int
	partitions int           // the producers are spread over them
	messages   int           // in every batch; a request holds one batch
	syncTakes  time.Duration // how long a pretended disk takes; 0 means the real disk
	copies     bool          // whether there are three brokers that keep the messages
	distance   time.Duration // and how long a message is on its way from one to another
}

// BenchmarkProduce measures sending messages. Every producer has its own
// connection and sends one request after another, waiting for each answer.
//
// With fsync on, the broker answers only when the messages are on the disk.
func BenchmarkProduce(b *testing.B) {
	for _, syncWrites := range []bool{false, true} {
		for _, producers := range []int{1, 8, 64} {
			b.Run(fmt.Sprintf("fsync=%v/producers=%d", syncWrites, producers), func(b *testing.B) {
				benchmarkProduce(b, sending{syncWrites: syncWrites, producers: producers, partitions: 1, messages: 10})
			})
		}
	}
}

// BenchmarkProduceToManyPartitions is BenchmarkProduce with fsync on, and with
// 64 producers that send to different partitions.
func BenchmarkProduceToManyPartitions(b *testing.B) {
	for _, partitions := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("partitions=%d", partitions), func(b *testing.B) {
			benchmarkProduce(b, sending{syncWrites: true, producers: 64, partitions: partitions, messages: 10})
		})
	}
}

// BenchmarkProduceBigBatches sends 1,000 messages with every request, from 8
// producers to 8 partitions. What counts here is how many bytes the disk can
// take, and the broker writes every message twice: into the journal, and into
// the file of its partition.
func BenchmarkProduceBigBatches(b *testing.B) {
	benchmarkProduce(b, sending{syncWrites: true, producers: 8, partitions: 8, messages: 1000})
}

// BenchmarkProduceOnASlowDisk is BenchmarkProduce with fsync on and a disk
// that takes 2 ms to confirm a write. Many laptop disks need a millisecond or
// more. The disk is pretended: the sync is replaced by a 2 ms wait. It shows
// what sharing syncs between producers is worth where syncs are slow.
func BenchmarkProduceOnASlowDisk(b *testing.B) {
	for _, producers := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("producers=%d", producers), func(b *testing.B) {
			benchmarkProduce(b, sending{syncWrites: true, producers: producers, partitions: 1, messages: 10, syncTakes: 2 * time.Millisecond})
		})
	}
}

// BenchmarkProduceToThreeBrokers sends to the leader of three brokers. It
// answers when two of the three have the messages on their disks.
//
// All three run on this computer, and share its processor with the producers.
// They share its disk too, unless it is the pretended one, which every broker
// has for itself.
func BenchmarkProduceToThreeBrokers(b *testing.B) {
	for _, syncTakes := range []time.Duration{0, 2 * time.Millisecond} {
		for _, producers := range []int{1, 8, 64} {
			b.Run(fmt.Sprintf("slowDisk=%t/producers=%d", syncTakes > 0, producers), func(b *testing.B) {
				benchmarkProduce(b, sending{syncWrites: true, producers: producers, partitions: 1, messages: 10, syncTakes: syncTakes, copies: true})
			})
		}
	}
}

// BenchmarkProduceToDistantBrokers is the same with a pretended disk that takes 2
// ms, and with brokers that are some way from each other: a message takes 1 ms, as
// between two towns, or 10 ms, as between two countries. The producers are where
// the leader is.
func BenchmarkProduceToDistantBrokers(b *testing.B) {
	for _, distance := range []time.Duration{time.Millisecond, 10 * time.Millisecond} {
		for _, producers := range []int{1, 8, 64} {
			b.Run(fmt.Sprintf("distance=%v/producers=%d", distance, producers), func(b *testing.B) {
				benchmarkProduce(b, sending{syncWrites: true, producers: producers, partitions: 1, messages: 10, syncTakes: 2 * time.Millisecond, copies: true, distance: distance})
			})
		}
	}
}

// BenchmarkProduceNowAndThen measures how long clients wait when they send something
// now and then, and not again as soon as they have their answer. There are 100 of
// them, and together they send 1,000 requests a second to the leader of three
// brokers. Every broker has a pretended disk that takes 2 ms.
func BenchmarkProduceNowAndThen(b *testing.B) {
	const clients, perSecond = 100, 1000
	syncFile = func(*os.File) error {
		time.Sleep(2 * time.Millisecond)
		return nil
	}
	defer func() { syncFile = (*os.File).Sync }()
	server := benchCluster(b, 1, 0)
	request := produceRequest(7, -1, "bench", 0, benchBatch(10))

	var mu sync.Mutex
	var waits []time.Duration
	var done sync.WaitGroup
	b.ResetTimer()
	for range clients {
		conn, err := net.Dial("tcp", server.Addr())
		if err != nil {
			b.Fatalf("connecting: %v", err)
		}
		defer conn.Close()
		done.Add(1)
		go func() {
			defer done.Done()
			for range b.N/clients + 1 {
				time.Sleep(time.Duration(rand.ExpFloat64() * float64(clients*time.Second/perSecond)))
				start := time.Now()
				writeFrame(conn, request)
				if _, err := readFrame(conn); err != nil {
					b.Errorf("a request failed: %v", err)
					return
				}
				mu.Lock()
				waits = append(waits, time.Since(start))
				mu.Unlock()
			}
		}()
	}
	done.Wait()
	b.StopTimer()

	slices.Sort(waits)
	b.ReportMetric(float64(waits[len(waits)/2].Microseconds())/1000, "ms-for-half")
	b.ReportMetric(float64(waits[len(waits)*99/100].Microseconds())/1000, "ms-for-99%")
}

// BenchmarkHeartbeats measures how fast three brokers answer consumers that say "I am
// still here". Before the leader does that, it makes sure that it still leads. Every
// consumer has its own connection and sends one heartbeat after another. (They all use
// the name of the same member. That makes no difference to the broker.)
func BenchmarkHeartbeats(b *testing.B) {
	for _, syncTakes := range []time.Duration{0, 2 * time.Millisecond} {
		for _, consumers := range []int{1, 8, 64} {
			b.Run(fmt.Sprintf("slowDisk=%t/consumers=%d", syncTakes > 0, consumers), func(b *testing.B) {
				benchmarkHeartbeats(b, consumers, syncTakes)
			})
		}
	}
}

func benchmarkHeartbeats(b *testing.B, consumers int, syncTakes time.Duration) {
	if syncTakes > 0 {
		syncFile = func(*os.File) error {
			time.Sleep(syncTakes)
			return nil
		}
		defer func() { syncFile = (*os.File).Sync }()
	}
	server := benchCluster(b, 1, 0)
	member, err := server.groups.join(joinRequest{group: "billing", sessionTimeout: time.Minute, protocolType: "consumer", protocols: []memberProtocol{{name: "range"}}})
	if err != nil || member.errorCode != errorNone {
		b.Fatalf("joining the group: error code %d (%v)", member.errorCode, err)
	}
	if _, errorCode, err := server.groups.sync("billing", member.memberID, member.generation, nil); err != nil || errorCode != errorNone {
		b.Fatalf("sharing out the partitions: error code %d (%v)", errorCode, err)
	}
	request := heartbeatRequest(2, member.generation, member.memberID)

	// The consumers share out b.N heartbeats between them.
	remaining := int64(b.N)
	var failed atomic.Bool
	var done sync.WaitGroup
	b.ResetTimer()
	for range consumers {
		conn, err := net.Dial("tcp", server.Addr())
		if err != nil {
			b.Fatalf("connecting: %v", err)
		}
		defer conn.Close()
		done.Add(1)
		go func() {
			defer done.Done()
			for atomic.AddInt64(&remaining, -1) >= 0 {
				writeFrame(conn, request)
				if response, err := readFrame(conn); err != nil || !bytes.HasSuffix(response, []byte{0, 0}) { // the error code
					failed.Store(true)
					return
				}
			}
		}()
	}
	done.Wait()
	b.StopTimer()
	if failed.Load() {
		b.Fatalf("a heartbeat was not answered, or the member is not in the group any more")
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "heartbeats/s")
}

func benchmarkProduce(b *testing.B, s sending) {
	if s.syncTakes > 0 {
		syncFile = func(*os.File) error {
			time.Sleep(s.syncTakes)
			return nil
		}
		defer func() { syncFile = (*os.File).Sync }()
	}
	var server *Server
	if s.copies {
		server = benchCluster(b, s.partitions, s.distance)
	} else {
		server = benchServer(b, s.syncWrites, s.partitions)
	}
	batch := benchBatch(s.messages)

	syncs := countSyncs(server, s.syncTakes)

	connections := make([]net.Conn, s.producers)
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
	for i, conn := range connections {
		request := produceRequest(7, -1, "bench", int32(i%s.partitions), batch)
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
	sent, stored := int64(b.N*s.messages), int64(0)
	topic, _ := server.topics.get("bench")
	for _, partition := range topic.partitions {
		stored += partition.end()
	}
	if stored != sent {
		b.Fatalf("the broker stored %d messages, want %d", stored, sent)
	}
	b.ReportMetric(float64(sent)/b.Elapsed().Seconds(), "messages/s")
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
	server := benchServer(b, syncWrites, 1)
	topic, _ := server.topics.get("bench")

	// One message in every batch, like a program sends them that has one job
	// at a time to hand out.
	fillBench(b, server, benchBatch(1), b.N+consumers)

	syncs := countSyncs(server, pretendSyncTakes)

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

// countSyncs counts how often the broker waits for the disk. For the slow disk
// it puts a wait in the place of the sync.
func countSyncs(server *Server, pretendSyncTakes time.Duration) *atomic.Int64 {
	var syncs atomic.Int64
	server.storage.journal.files.waitForDisk = func(file *os.File) error {
		syncs.Add(1)
		if pretendSyncTakes > 0 {
			time.Sleep(pretendSyncTakes)
			return nil
		}
		return file.Sync()
	}
	return &syncs
}

// fillBench puts the same batch into the partition many times, and waits until
// the disk has all of them. That is not what the benchmark measures, so it is
// done before the clock starts.
//
// It goes in portions of 100. If everything went into the journal at once, the
// journal would keep a big buffer from that. A Go program with more memory in
// use cleans up its memory less often, and the benchmark would look better than
// it should.
func fillBench(b *testing.B, server *Server, batch []byte, times int) {
	b.Helper()
	topic, _ := server.topics.get("bench")
	for i := range times {
		change := server.topics.addBatch(topic, 0, batch)
		if i%100 != 99 && i != times-1 {
			continue
		}
		if _, err := change.wait(); err != nil {
			b.Fatalf("filling the partition: %v", err)
		}
	}
	if err := server.topics.makeAllSafe(); err != nil {
		b.Fatalf("filling the partition: %v", err)
	}
}

// BenchmarkFetch measures reading messages. Each request asks for up to 1 MB
// of messages from the start of a partition that already holds 20,000
// batches, about 23 MB.
func BenchmarkFetch(b *testing.B) {
	server := benchServer(b, false, 1)
	const messages = 10
	batch := benchBatch(messages)
	fillBench(b, server, batch, 20000)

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
	b.ReportMetric(float64(b.N*batchesPerResponse*messages)/b.Elapsed().Seconds(), "messages/s")
}
