package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// In this file every broker is a program of its own, so it can be killed the
// hard way: in the middle of whatever it is doing.

var killTime = flag.Duration("kill-time", 6*time.Second, "how long TestBrokersThatAreKilled goes on")

// ---- a broker in a process of its own ----

// brokerSettings is what a broker is told that a test starts.
type brokerSettings struct {
	ID          int
	Addresses   []string
	Dir         string
	JournalSize int64
	OnDisk      string // the file in which it notes how much its disk has of every file
}

// The test starts its own program once more, and with this variable in the
// environment the program is a broker, and not a test.
const brokerVariable = "ACKLOG_TEST_BROKER"

func TestMain(m *testing.M) {
	if settings := os.Getenv(brokerVariable); settings != "" {
		beABroker(settings)
	}
	os.Exit(m.Run())
}

func beABroker(settings string) {
	var s brokerSettings
	if err := json.Unmarshal([]byte(settings), &s); err != nil {
		log.Fatal(err)
	}
	go func() {
		// The test holds the other end of this. If the test is gone, nobody
		// needs this broker any more.
		io.Copy(io.Discard, os.Stdin)
		os.Exit(1)
	}()

	// The disk is a pretended one. It takes a moment for every sync, and then it
	// notes how much of the file it has. The rest is what a power cut can take
	// away. A file that is written in one go gets its name after that, see
	// replaceFile.
	notes, err := os.OpenFile(s.OnDisk, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatal(err)
	}
	syncFile = func(file *os.File) error {
		stat, err := file.Stat()
		if err != nil {
			return err
		}
		time.Sleep(rand.N(3 * time.Millisecond))
		_, err = fmt.Fprintln(notes, strings.TrimSuffix(filepath.Base(file.Name()), "~new"), stat.Size())
		return err
	}

	all, err := newCluster(s.ID, s.Addresses, 2*testTick)
	if err != nil {
		log.Fatal(err)
	}
	server, err := Listen(s.Addresses[s.ID-1], s.Dir, true, 0, all)
	if err != nil {
		log.Fatal(err)
	}
	server.storage.journal.setSize(s.JournalSize)
	log.Fatal(server.Serve())
}

// ---- the game ----

// Three brokers, and clients that send messages all the time. Meanwhile the
// brokers are killed and started again, one of them or several. They are frozen
// for a while, so that an old leader wakes up when there is a new one. And the
// power is cut, for one of them or for all at the same moment.
//
// A client sends a message until it hears that it is stored. When the broker that
// it talks to is gone, or does not lead any more, it asks any of the brokers for
// the new leader. In the end every such message has to be there, once, at the
// place that the client was told, and all brokers have to have the same.
//
// And nobody may ever read a message that is gone later, or see two different
// ones in the same place, whichever broker they ask.
func TestBrokersThatAreKilled(t *testing.T) {
	g := newKillGame(t, 3)
	for i := range g.addresses {
		g.start(i)
	}
	g.createTopic()

	stop := make(chan struct{})
	var clients sync.WaitGroup
	for i := range 4 {
		g.sent = append(g.sent, nil)
		clients.Add(1)
		go func() {
			defer clients.Done()
			g.send(i, stop)
		}()
	}
	clients.Add(1)
	go func() {
		defer clients.Done()
		g.read(stop)
	}()

	for end := time.Now().Add(*killTime); time.Now().Before(end) && !t.Failed(); {
		time.Sleep(rand.N(400 * time.Millisecond))
		g.doHarm()
	}
	close(stop)
	clients.Wait()
	if !t.Failed() {
		g.compare()
	}
	t.Logf("in all: %v", g.totals)
	for _, what := range []string{"killed", "frozen", "power cut", "power cut for all"} {
		if *killTime >= time.Minute && g.totals[what] < 10 {
			t.Errorf("%q came up %d times, too few for this test to mean much", what, g.totals[what])
		}
	}
	if t.Failed() {
		for i := range g.addresses {
			lines, _ := os.ReadFile(g.logFile(i))
			t.Logf("broker %d:\n%s", i+1, lines[max(0, len(lines)-3000):])
		}
	}
}

type killGame struct {
	t         *testing.T
	dir       string
	addresses []string
	brokers   []*exec.Cmd // nil while it is not running
	stdins    []io.Closer // see beABroker
	totals    map[string]int
	leader    atomic.Int32 // the broker that leads, as far as the clients know, counted from 0

	sent [][]storedBatch // for every client, what it was told

	mu   sync.Mutex
	seen map[place][]byte // the batches that somebody has read; a place is a partition and an offset here
}

// storedBatch is a batch that a client has sent, and the offset that it got.
type storedBatch struct {
	batch  []byte
	offset int64
}

const killPartitions = 2

func newKillGame(t *testing.T, brokers int) *killGame {
	g := &killGame{t: t, dir: t.TempDir(), totals: make(map[string]int), seen: make(map[place][]byte)}
	for len(g.addresses) < brokers {
		if address := freeAddress(t); !slices.Contains(g.addresses, address) {
			g.addresses = append(g.addresses, address)
		}
	}
	g.brokers = make([]*exec.Cmd, brokers)
	g.stdins = make([]io.Closer, brokers)
	t.Cleanup(func() {
		for i := range g.brokers {
			g.kill(i)
		}
	})
	return g
}

func (g *killGame) dataDir(i int) string { return filepath.Join(g.dir, fmt.Sprint("data", i+1)) }
func (g *killGame) logFile(i int) string { return filepath.Join(g.dir, fmt.Sprint("log", i+1)) }
func (g *killGame) onDisk(i int) string  { return filepath.Join(g.dir, fmt.Sprint("disk", i+1)) }

func (g *killGame) start(i int) {
	if g.brokers[i] != nil {
		return
	}
	settings, err := json.Marshal(brokerSettings{ID: i + 1, Addresses: g.addresses, Dir: g.dataDir(i), JournalSize: 200_000, OnDisk: g.onDisk(i)})
	if err != nil {
		g.t.Fatal(err)
	}
	lines, err := os.OpenFile(g.logFile(i), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		g.t.Fatal(err)
	}
	defer lines.Close()
	broker := exec.Command(os.Args[0])
	broker.Env = append(os.Environ(), brokerVariable+"="+string(settings))
	broker.Stdout, broker.Stderr = lines, lines
	stdin, err := broker.StdinPipe()
	if err == nil {
		err = broker.Start()
	}
	if err != nil {
		g.t.Fatalf("starting broker %d: %v", i+1, err)
	}
	g.brokers[i], g.stdins[i] = broker, stdin
}

func (g *killGame) kill(i int) {
	if g.brokers[i] == nil {
		return
	}
	g.brokers[i].Process.Kill()
	g.brokers[i].Wait()
	g.stdins[i].Close()
	g.brokers[i] = nil
}

// doHarm lets one bad thing happen, and what puts it right again.
func (g *killGame) doHarm() {
	pause := func() { time.Sleep(rand.N(600 * time.Millisecond)) }
	victim := rand.IntN(len(g.brokers))
	if rand.IntN(2) == 0 {
		victim = int(g.leader.Load())
	}
	other := (victim + 1 + rand.IntN(len(g.brokers)-1)) % len(g.brokers)

	switch dice := rand.IntN(10); {
	case dice < 3:
		g.totals["killed"]++
		g.kill(victim)
		pause()
		g.start(victim)

	case dice < 4:
		g.totals["killed, and then another one"]++
		g.kill(victim)
		pause()
		g.kill(other)
		pause()
		g.start(victim)
		pause()
		g.start(other)

	case dice < 7:
		g.totals["frozen"]++
		g.brokers[victim].Process.Signal(syscall.SIGSTOP)
		time.Sleep(rand.N(1200 * time.Millisecond))
		g.brokers[victim].Process.Signal(syscall.SIGCONT)

	case dice < 9:
		g.totals["power cut"]++
		g.kill(victim)
		g.damage(victim)
		pause()
		g.start(victim)

	default:
		g.totals["power cut for all"]++
		for i := range g.brokers {
			g.brokers[i].Process.Kill() // first all of them, and only then wait
		}
		for i := range g.brokers {
			g.kill(i)
			g.damage(i)
		}
		for i := range g.brokers {
			g.start(i)
		}
	}
}

// damage does to the files of a broker what a power cut can do: whatever the
// disk has not confirmed is gone, or it is garbage, or it is there after all.
func (g *killGame) damage(i int) {
	notes, _ := os.ReadFile(g.onDisk(i))
	safe := make(map[string]int64)
	for note := range strings.Lines(string(notes)) {
		var name string
		var size int64
		fmt.Sscan(note, &name, &size)
		safe[name] = size
	}
	paths, _ := filepath.Glob(filepath.Join(g.dataDir(i), "~*"))
	for _, path := range paths {
		if name := filepath.Base(path); !strings.HasSuffix(name, "~new") {
			g.damageFile(path, safe[name])
		}
	}

	// The files with the messages are only safe as far as the checkpoint says.
	sizes := sizesInCheckpoint(g.t, g.dataDir(i))
	paths, _ = filepath.Glob(filepath.Join(g.dataDir(i), "*", "*.log"))
	for _, path := range paths {
		g.damageFile(path, sizes[path])
	}
}

func (g *killGame) damageFile(path string, safe int64) {
	contents, err := os.ReadFile(path)
	if err != nil {
		g.t.Fatal(err)
	}
	if safe = safe + rand.Int64N(max(1, int64(len(contents))-safe+1)); safe >= int64(len(contents)) {
		return
	}
	g.totals["file that lost its end"]++
	switch behind := contents[safe:]; rand.IntN(3) {
	case 0:
		contents = contents[:safe]
	case 1:
		clear(behind)
	case 2:
		for i := range behind {
			behind[i] = byte(rand.Int())
		}
	}
	if err := os.WriteFile(path, contents, 0o644); err != nil {
		g.t.Fatal(err)
	}
}

// ---- the clients ----

// ask sends one request to a broker, and returns what comes back.
func (g *killGame) ask(i int, request []byte) (*reader, error) {
	conn, err := net.DialTimeout("tcp", g.addresses[i], time.Second)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	if err := writeFrame(conn, request); err != nil {
		return nil, err
	}
	response, err := readFrame(conn)
	return &reader{buf: response}, err
}

// askTheLeader asks the broker that leads, until it has done what was asked. When
// it does not lead any more, or cannot be reached, askTheLeader looks for the
// next one. What was asked must be fine to ask twice. answer reads the error
// code from a response.
func (g *killGame) askTheLeader(request []byte, answer func(*reader) int16) error {
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		i := int(g.leader.Load())
		r, err := g.ask(i, request)
		if err == nil {
			switch code := answer(r); {
			case r.err != nil:
				return r.err
			case code == errorNone:
				return nil
			case code != errorNotLeader && code != errorNotController && code != errorKafkaStorage:
				return fmt.Errorf("broker %d answered with error %d", i+1, code)
			}
		}
		g.findLeader()
	}
	return errors.New("for 30 seconds there was no broker that could do it")
}

// findLeader asks any broker who leads.
func (g *killGame) findLeader() {
	r, err := g.ask(rand.IntN(len(g.addresses)), metadataRequest(6, []string{}))
	if err != nil {
		return
	}
	r.int32() // correlation ID
	r.int32() // throttle time
	for range r.arrayLength() {
		r.int32()  // the ID of the broker
		r.string() // its host
		r.int32()  // its port
		r.string() // and its rack
	}
	r.string() // cluster ID
	if leader := r.int32(); r.err == nil && leader != nobody {
		g.leader.Store(leader - 1)
	}
}

func (g *killGame) createTopic() {
	request := createTopicsRequest(4, "orders", killPartitions, 1, false)
	err := g.askTheLeader(request, func(r *reader) int16 {
		r.int32() // correlation ID
		r.int32() // throttle time
		r.arrayLength()
		r.string()
		if code := r.int16(); code != errorTopicAlreadyExists {
			return code
		}
		return errorNone
	})
	if err != nil {
		g.t.Fatalf("creating the topic: %v", err)
	}
}

// send sends one message after another, each until it is stored. They are
// numbered, so that each is stored once, however often it is sent.
func (g *killGame) send(client int, stop chan struct{}) {
	partition := int32(client % killPartitions)
	for i := int32(0); ; i++ {
		select {
		case <-stop:
			return
		default:
		}
		batch := numbered(makeBatch(fmt.Sprintf("message %d of client %d", i, client)), int64(client), 0, i)
		var offset int64
		err := g.askTheLeader(produceRequest(7, -1, "orders", partition, batch), func(r *reader) int16 {
			r.int32() // correlation ID
			r.arrayLength()
			r.string()
			r.arrayLength()
			r.int32()
			code := r.int16()
			offset = r.int64()
			return code
		})
		if err != nil {
			g.t.Errorf("sending message %d of client %d: %v", i, client, err)
			return
		}
		g.sent[client] = append(g.sent[client], storedBatch{batch, offset})
	}
}

// read reads at any place, all the time. Mostly it asks the broker that leads,
// but not always: there may be one that thinks it leads, and does not.
func (g *killGame) read(stop chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(rand.N(10 * time.Millisecond)):
		}
		partition := int32(rand.IntN(killPartitions))
		i := int(g.leader.Load())
		if rand.IntN(3) == 0 {
			i = rand.IntN(len(g.addresses))
		}
		_, end, err := g.fetch(i, partition, 0)
		if err != nil || end == 0 {
			continue
		}
		from := max(0, end-1-rand.Int64N(20))
		if batches, _, err := g.fetch(i, partition, from); err == nil {
			g.note(i, partition, batches)
		}
	}
}

// fetch reads messages from one broker. It returns the batches from an offset
// on, and where the partition ends.
func (g *killGame) fetch(i int, partition int32, offset int64) (batches []storedBatch, end int64, err error) {
	r, err := g.ask(i, fetchRequest(6, "orders", partition, offset, 0, 0))
	if err != nil {
		return nil, 0, err
	}
	r.int32() // correlation ID
	r.int32() // throttle time
	r.arrayLength()
	r.string()
	r.arrayLength()
	r.int32()
	code := r.int16()
	end = r.int64()
	r.int64() // last stable offset
	r.int64() // log start offset
	r.arrayLength()
	contents := r.bytes()
	if r.err != nil || code != errorNone {
		return nil, 0, fmt.Errorf("error %d (%v)", code, r.err)
	}
	for len(contents) > 0 {
		size := batchLengthCountsFrom + int(int32(binary.BigEndian.Uint32(contents[8:])))
		info, err := checkBatch(contents[:size])
		if err != nil {
			return nil, 0, err
		}
		batches = append(batches, storedBatch{contents[:size], info.baseOffset})
		contents = contents[size:]
	}
	return batches, end, nil
}

// note remembers what somebody has read, and checks that it is the same as
// what others have read in these places.
func (g *killGame) note(i int, partition int32, batches []storedBatch) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, b := range batches {
		at := place{int64(partition), b.offset}
		if before, known := g.seen[at]; known && !bytes.Equal(before, b.batch) {
			g.t.Errorf("broker %d has something else at offset %d of partition %d than was read there before", i+1, b.offset, partition)
		}
		g.seen[at] = b.batch
	}
}

// ---- the end of the game ----

// compare checks that all brokers have the same in the end, and that it is
// what the clients were told.
func (g *killGame) compare() {
	t := g.t
	g.totals["message read while things went wrong"] = len(g.seen)
	for i := range g.brokers {
		g.start(i)
	}
	stored := 0
	for partition := range int32(killPartitions) {
		// Every client has waited until its last message was stored. So this is
		// how many there have to be.
		want := 0
		for client, told := range g.sent {
			if int32(client%killPartitions) == partition {
				want += len(told)
			}
		}
		stored += want

		var all []storedBatch
		var contents []byte
		for deadline := time.Now().Add(20 * time.Second); len(all) < want; time.Sleep(10 * time.Millisecond) {
			batches, _, err := g.fetch(int(g.leader.Load()), partition, int64(len(all))) // every batch has one message
			if err != nil {
				g.findLeader()
			}
			for _, b := range batches {
				all = append(all, b)
				contents = append(contents, b.batch...)
			}
			if time.Now().After(deadline) {
				t.Fatalf("there are %d messages in partition %d, want %d (error %v)", len(all), partition, want, err)
			}
		}
		g.note(int(g.leader.Load()), partition, all)

		// The files of all brokers have to be the same, byte for byte. It can take
		// a moment until the last one has caught up.
		for i := range g.brokers {
			eventually(t, fmt.Sprintf("broker %d has the same in partition %d as the leader", i+1, partition), func() bool {
				paths, _ := filepath.Glob(filepath.Join(g.dataDir(i), "*", partitionFile(int(partition))))
				if len(paths) != 1 {
					return false
				}
				copied, err := os.ReadFile(paths[0])
				return err == nil && bytes.Equal(copied, contents)
			})
		}

		// Whatever anybody has read has to be there in the end.
		for at := range g.seen {
			if at.number == int64(partition) && at.term >= int64(len(all)) {
				t.Errorf("a message was read at offset %d of partition %d, and it is gone", at.term, partition)
			}
		}

		// The messages of each client are all there, once and in order.
		next := make(map[int64]int)
		for _, b := range all {
			client := infoOf(b.batch).producerID
			told := g.sent[client]
			if next[client] < len(told) {
				if want := told[next[client]]; b.offset != want.offset || !bytes.Equal(b.batch[batchLengthCountsFrom:], want.batch[batchLengthCountsFrom:]) {
					t.Errorf("message %d of client %d is not at offset %d of partition %d, where it was stored", next[client], client, want.offset, partition)
				}
			}
			next[client]++
		}
		for client, told := range g.sent {
			if int32(client%killPartitions) == partition && next[int64(client)] != len(told) {
				t.Errorf("client %d has stored %d messages, and there are %d", client, len(told), next[int64(client)])
			}
		}
	}
	g.totals["message stored"] = stored
	for i := range g.brokers {
		lines, _ := os.ReadFile(g.logFile(i))
		g.totals["change of the leader"] = max(g.totals["change of the leader"], strings.Count(string(lines), " leads (term"))
		if strings.Contains(string(lines), "panic") || strings.Contains(string(lines), "cannot store anything") {
			t.Errorf("broker %d has given up", i+1)
		}
		if strings.Contains(journalFileNames(t, g.dataDir(i)), " ") {
			g.totals["broker with more than one journal file"]++
		}
	}
}
