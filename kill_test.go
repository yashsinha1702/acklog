package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"maps"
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
	LockTime    time.Duration
	Page        string // the address on which it shows how it is doing
}

// weather is what a broker has to live with for a while. Whenever it changes, the
// test sends it to the broker's standard input.
type weather struct {
	DiskHangs bool          // whoever wants something from the disk has to wait until this is over
	SlowSyncs time.Duration // every sync takes that much longer
	NoWayTo   []int         // what the broker sends to these others gets lost
	NoWayFrom []int         // and it hears nothing from these
	Late      bool          // what would get lost arrives after all, when this is over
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
	var now atomic.Pointer[weather]
	now.Store(&weather{})
	go func() {
		for changes := json.NewDecoder(os.Stdin); ; {
			var next weather
			if err := changes.Decode(&next); err != nil {
				os.Exit(1) // the test is gone, so nobody needs this broker any more
			}
			now.Store(&next)
		}
	}()

	// The disk is a pretended one. It takes a moment for every sync, and then it
	// notes how much of the file it has. The rest is what a power cut can take
	// away. Some files get their names after that, see unfinished.
	waitForDisk := func() {
		for now.Load().DiskHangs {
			time.Sleep(time.Millisecond)
		}
	}
	notes, err := os.OpenFile(s.OnDisk, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatal(err)
	}
	syncFile = func(file *os.File) error {
		began := time.Now()
		stat, err := file.Stat()
		if err != nil {
			return err
		}
		time.Sleep(now.Load().SlowSyncs + rand.N(3*time.Millisecond))
		waitForDisk()
		_, err = fmt.Fprintln(notes, strings.TrimSuffix(file.Name(), "~new"), stat.Size(), began.UnixNano())
		return err
	}
	writeAt = func(file *os.File, p []byte, at int64) (int, error) {
		waitForDisk()
		return file.WriteAt(p, at)
	}

	all, err := newCluster(s.ID, s.Addresses, killTick)
	if err != nil {
		log.Fatal(err)
	}
	for _, l := range all.links {
		dial, to := l.dial, int(l.hello.to)
		l.dial = func(ctx context.Context, address string) (net.Conn, error) {
			if w := now.Load(); slices.Contains(w.NoWayTo, to) || slices.Contains(w.NoWayFrom, to) {
				return nil, errors.New("there is no way to get there")
			}
			conn, err := dial(ctx, address)
			if err != nil {
				return nil, err
			}
			return newRoughConn(conn, to, &now), nil
		}
	}
	server, err := Listen(s.Addresses[s.ID-1], s.Dir, true, 0, all)
	if err != nil {
		log.Fatalf("%s: %v", brokerHasStopped, err)
	}
	server.storage.journal.setSize(s.JournalSize)
	server.shares.lockTime = s.LockTime
	log.Print(brokerHasStarted)
	if err := server.ShowMetrics(s.Page); err != nil {
		log.Fatalf("%s: %v", brokerHasStopped, err)
	}
	log.Fatalf("%s: %v", brokerHasStopped, server.Serve())
}

// The game goes by these lines in the logs.
const (
	brokerHasStarted = "the broker has started"
	brokerHasStopped = "the broker has stopped by itself"
	copyHasBegun     = "gets a copy from broker"
	copyIsComplete   = "the copy was complete"
	diskWasEmpty     = "has an empty folder"
	brokerVotes      = "votes from now on"
)

// lastWords are what a broker says when it gives up.
var lastWords = []string{brokerHasStopped, "cannot store anything", "panic: ", "fatal error: "}

// roughConn is a connection to another broker, on which the weather is felt. And
// even when that is fine, not much comes back at once. So a copy takes a while, and
// a lot can happen in the middle of it.
//
// A real connection does not lose anything in between. If the network is broken for
// a moment, the operating system sends the same again and again, and it arrives
// late. That can even be after the connection was given up here. But a broker does
// not rely on that, so messages can also get lost.
type roughConn struct {
	net.Conn
	to       int
	now      *atomic.Pointer[weather]
	underWay chan []byte
	closed   chan struct{}
	close    sync.Once
}

func newRoughConn(real net.Conn, to int, now *atomic.Pointer[weather]) *roughConn {
	conn := &roughConn{Conn: real, to: to, now: now, underWay: make(chan []byte, 1000), closed: make(chan struct{})}
	go conn.deliver()
	return conn
}

func (conn *roughConn) Write(frame []byte) (int, error) {
	if isClosed(conn.closed) {
		return 0, net.ErrClosed
	}
	if w := conn.now.Load(); slices.Contains(w.NoWayTo, conn.to) && !w.Late {
		return len(frame), nil
	}
	select {
	case conn.underWay <- bytes.Clone(frame):
		return len(frame), nil
	default:
		return 0, errors.New("there is too much under way")
	}
}

// deliver brings what is under way to the other side. That goes on after Close.
func (conn *roughConn) deliver() {
	defer conn.Conn.Close()
	for {
		var frame []byte
		select {
		case frame = <-conn.underWay:
		case <-conn.closed:
			select {
			case frame = <-conn.underWay:
			default:
				return
			}
		}
		for slices.Contains(conn.now.Load().NoWayTo, conn.to) {
			time.Sleep(time.Millisecond)
		}
		if _, err := conn.Conn.Write(frame); err != nil {
			return
		}
	}
}

func (conn *roughConn) Read(p []byte) (int, error) {
	time.Sleep(rand.N(time.Millisecond))
	for slices.Contains(conn.now.Load().NoWayFrom, conn.to) && !isClosed(conn.closed) {
		time.Sleep(time.Millisecond)
	}
	if isClosed(conn.closed) {
		return 0, net.ErrClosed
	}
	return conn.Conn.Read(p[:min(len(p), 4*1024)])
}

// Close ends the connection on this side.
func (conn *roughConn) Close() error {
	conn.close.Do(func() {
		close(conn.closed)
		conn.Conn.SetReadDeadline(time.Unix(1, 0)) // so nobody waits in Read any more
	})
	return nil
}

// Deadlines are only for reading. Writing never takes long here.
func (conn *roughConn) SetWriteDeadline(time.Time) error { return nil }
func (conn *roughConn) SetDeadline(t time.Time) error    { return conn.Conn.SetReadDeadline(t) }

// ---- the game ----

// Three brokers, and clients that work with them all the time (kill_clients_test.go).
// Meanwhile the brokers are killed and started again, one of them or several. They are
// frozen for a while, so that an old leader wakes up when there is a new one. The
// power is cut, for one of them or for all at the same moment. And now and then a
// broker loses its disk.
//
// Whatever else happens, the weather changes all the time: a disk hangs or is slow,
// or some of the brokers cannot reach each other, in one direction or in both.
//
// The files of the journal are very short. So a broker that is away for a moment
// is already too far behind, and gets a copy, unless something bad happens again
// in the middle of that.
//
// A client sends a message until it hears that it is stored. When the broker that
// it talks to is gone, or does not lead any more, it asks any of the brokers for
// the new leader. In the end every such message has to be there, once, at the
// place that the client was told, and all brokers have to have the same.
//
// That is one of the promises that clients can rely on, and there are more of them.
// The list is in report_test.go. In the end the test writes a report that says how often
// each of them was checked, and what was wrong at that moment.
//
// Somebody also has to look after the brokers. That one only sees the pages with their
// numbers, and whatever is wrong has to show up there (kill_pages_test.go).
//
// Some promises can only be checked in peace. So now and then nothing is wrong for a
// moment. And right after that, only one thing is. That comes after 20 seconds at the
// latest. So if a client gets nothing done for 30 seconds, it is not only bad luck.
func TestBrokersThatAreKilled(t *testing.T) {
	r := newReport(t)
	defer r.write()
	for end := time.Now().Add(*killTime); time.Now().Before(end) && !t.Failed(); {
		playKillGame(t, r, min(gameTime, time.Until(end)))
	}
}

// gameTime is how long one game goes on at most. Then the next one begins, with new
// brokers.
//
// The longer a game goes on, the more messages there are. A broker that has lost its
// disk has to get all of them, and as long as it does not have them, the other two have
// to be up both, or nobody can store anything. After half an hour a copy took 8 seconds,
// and in this weather there are no 8 seconds without a new accident.
const gameTime = 5 * time.Minute

func playKillGame(t *testing.T, r *report, howLong time.Duration) {
	g := newKillGame(t, r, 3)
	defer g.end()
	for i := range g.addresses {
		g.start(i)
	}
	g.jobs = g.newJobList("workers", "orders", killPartitions)
	g.oldJobs = g.newJobList("early-birds", "old-orders", 1)
	g.createTopic(teamTopic, teamPartitions)

	stop, stopWeather := make(chan struct{}), make(chan struct{})
	g.startClients(stop)
	g.lookAtPages(stop)
	var weather sync.WaitGroup
	weather.Add(1)
	go func() {
		defer weather.Done()
		g.changeWeather(stopWeather)
	}()
	everybodyStops := sync.OnceFunc(func() {
		close(stopWeather)
		weather.Wait()
		close(stop)
		tooLong := time.AfterFunc(time.Minute, func() { r.wentWrong("the clients are still busy a minute after the end of the game") })
		g.working.Wait()
		tooLong.Stop()
	})
	defer everybodyStops() // if the test gives up before it has got to the end

	nextRest := func() time.Time { return time.Now().Add(5*time.Second + rand.N(15*time.Second)) }
	rest := nextRest()
	for end := time.Now().Add(howLong); time.Now().Before(end) && !t.Failed(); {
		g.wait()
		g.doHarm()
		if time.Now().After(rest) {
			g.rest()
			g.withoutOne()
			rest = nextRest()
		}
	}
	if !t.Failed() {
		g.rest()
		g.withoutOne()
	}
	everybodyStops()
	if !t.Failed() {
		g.compare()
	}
}

// end is the end of a game, also of one that has gone wrong.
func (g *killGame) end() {
	for i := range g.brokers {
		g.kill(i)
	}
	if g.t.Failed() {
		for i := range g.addresses {
			lines, _ := os.ReadFile(g.logFile(i))
			g.t.Logf("broker %d:\n%s", i+1, lines[max(0, len(lines)-3000):])
		}
	}
}

type killGame struct {
	t         *testing.T
	report    *report
	dir       string
	addresses []string
	brokers   []*exec.Cmd  // nil while it is not running
	leader    atomic.Int32 // the broker that leads, as far as the clients know, counted from 0
	changes   int          // how often another broker began to lead

	// What the clients know, see kill_clients_test.go.
	clients   []*client
	working   sync.WaitGroup
	sent      [][]sentMessage // for every producer, what it was told
	committed atomic.Int64    // how far the group has got, as far as its consumer was told
	jobs      *jobList        // what the consumers of the share group know, see kill_shares_test.go
	oldJobs   *jobList        // the same for the group that has nothing to do any more
	team      team            // what the members of the consumer group know, see kill_groups_test.go

	// What is wrong with the brokers, and what their pages say, see kill_pages_test.go.
	faults faults
	harm   *accident // what is done to the brokers now, or was done last
	pages  pages

	weatherIsBad sync.Mutex  // locked while it is
	isCalm       atomic.Bool // the members of the consumer group behave well now

	mu      sync.Mutex
	seen    map[place][]byte      // the batches that somebody has read; a place is a partition and an offset here
	ends    [killPartitions]int64 // where each partition ends, as far as the producers were told
	leaders map[float64]float64   // who leads in which term, going by the pages
	started []time.Time           // when a broker was started for the last time
	logFrom []int64               // and where its log begins from then on
	weather []weather             // for every broker
	stdins  []io.WriteCloser      // the way to tell it; nil while it is not running
}

const killPartitions = 2

func newKillGame(t *testing.T, r *report, brokers int) *killGame {
	g := &killGame{t: t, report: r, dir: t.TempDir(), seen: make(map[place][]byte), leaders: make(map[float64]float64)}
	var addresses []string
	for len(addresses) < 2*brokers {
		if address := freeAddress(t); !slices.Contains(addresses, address) {
			addresses = append(addresses, address)
		}
	}
	g.addresses, g.pages.addresses = addresses[:brokers], addresses[brokers:]
	g.brokers = make([]*exec.Cmd, brokers)
	g.started = make([]time.Time, brokers)
	g.logFrom = make([]int64, brokers)
	g.stdins = make([]io.WriteCloser, brokers)
	g.weather = make([]weather, brokers)
	return g
}

func (g *killGame) dataDir(i int) string { return filepath.Join(g.dir, fmt.Sprint("data", i+1)) }
func (g *killGame) logFile(i int) string { return filepath.Join(g.dir, fmt.Sprint("log", i+1)) }
func (g *killGame) onDisk(i int) string  { return filepath.Join(g.dir, fmt.Sprint("disk", i+1)) }

func (g *killGame) start(i int) {
	if g.brokers[i] != nil {
		return
	}
	journalSize := []int64{3_000, 20_000, 200_000}[rand.IntN(3)]
	settings, err := json.Marshal(brokerSettings{ID: i + 1, Addresses: g.addresses, Dir: g.dataDir(i), JournalSize: journalSize, OnDisk: g.onDisk(i), LockTime: killLockTime, Page: g.pages.addresses[i]})
	if err != nil {
		g.t.Fatal(err)
	}
	g.noteCheckpoint(i)
	lines, err := os.OpenFile(g.logFile(i), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		g.t.Fatal(err)
	}
	defer lines.Close()
	g.mu.Lock()
	g.started[i] = time.Now()
	g.logFrom[i], _ = lines.Seek(0, io.SeekEnd)
	g.mu.Unlock()
	broker := exec.Command(os.Args[0])
	broker.Env = append(os.Environ(), brokerVariable+"="+string(settings))
	broker.Stdout, broker.Stderr = lines, lines
	stdin, err := broker.StdinPipe()
	g.faults.ends(&g.faults.out[i])
	if err == nil {
		err = broker.Start()
	}
	if err != nil {
		g.t.Fatalf("starting broker %d: %v", i+1, err)
	}
	g.brokers[i] = broker

	g.mu.Lock()
	defer g.mu.Unlock()
	g.stdins[i] = stdin
	g.tellWeather(i)
}

func (g *killGame) kill(i int) {
	if g.brokers[i] == nil {
		return
	}
	g.faults.begins(&g.faults.out[i], g.harm)
	g.brokers[i].Process.Kill()
	g.brokers[i].Wait()
	g.brokers[i] = nil
	g.staysUp(i)

	g.mu.Lock()
	defer g.mu.Unlock()
	g.stdins[i].Close()
	g.stdins[i] = nil
}

// freeze lets a broker stand still, and thaw lets it go on.
func (g *killGame) freeze(i int) {
	g.faults.begins(&g.faults.out[i], g.harm)
	g.brokers[i].Process.Signal(syscall.SIGSTOP)
}

func (g *killGame) thaw(i int) {
	g.faults.ends(&g.faults.out[i])
	g.brokers[i].Process.Signal(syscall.SIGCONT)
}

// staysUp checks that a broker has not given up since it was started. If it has, its log
// says why.
func (g *killGame) staysUp(i int) bool {
	g.mu.Lock()
	since, from := g.started[i], g.logFrom[i]
	g.mu.Unlock()
	lines, _ := os.ReadFile(g.logFile(i))
	problem := ""
	for line := range strings.Lines(string(lines[from:])) {
		if slices.ContainsFunc(lastWords, func(words string) bool { return strings.Contains(line, words) }) {
			problem = fmt.Sprintf("broker %d has given up: %s", i+1, strings.TrimSpace(line))
			break
		}
	}
	g.report.check("stays up", since, time.Now(), problem)
	return problem == ""
}

// ---- the weather ----

// setWeather changes the weather for all brokers. what is the name of the new one.
func (g *killGame) setWeather(what string, all []weather) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.faults.weather(&accident{what}, all)
	g.weather = all
	for i := range all {
		g.tellWeather(i)
	}
}

// tellWeather tells a broker what it has to live with now, if it is running. The
// caller holds the mutex.
func (g *killGame) tellWeather(i int) {
	if g.stdins[i] != nil {
		json.NewEncoder(g.stdins[i]).Encode(g.weather[i]) // if it was just killed, this fails, and that is fine
	}
}

// changeWeather makes the weather bad and good again, until it is told to stop.
func (g *killGame) changeWeather(stop chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(rand.N(600 * time.Millisecond)):
		}
		g.weatherIsBad.Lock()
		what, all, _ := g.anyWeather()
		over := g.report.trouble(what)
		g.setWeather(what, all)
		time.Sleep(aWhile(900 * time.Millisecond))
		g.setWeather(nothing, g.fineWeather())
		over()
		g.weatherIsBad.Unlock()
	}
}

func (g *killGame) fineWeather() []weather { return make([]weather, len(g.brokers)) }

// noWay lets everything get lost that one broker sends to another one.
func noWay(all []weather, from, to int) {
	all[from].NoWayTo = append(all[from].NoWayTo, to+1)
	all[to].NoWayFrom = append(all[to].NoWayFrom, from+1)
}

// cutOff returns the weather in which a broker cannot reach the others, and they cannot
// reach it.
func (g *killGame) cutOff(victim int) []weather {
	all := g.fineWeather()
	for i := range all {
		if i != victim {
			noWay(all, i, victim)
			noWay(all, victim, i)
		}
	}
	return all
}

// anyWeather returns some kind of bad weather, what that is for every broker, and one of
// those that it is bad for.
func (g *killGame) anyWeather() (what string, all []weather, victim int) {
	defer func(late bool) {
		for i := range all {
			all[i].Late = late
		}
	}(rand.IntN(2) == 0)
	all = g.fineWeather()
	victim = rand.IntN(len(all))
	if rand.IntN(3) > 0 {
		victim = g.theLeader()
	}
	other := g.anybodyBut(victim)

	switch dice := rand.IntN(16); {
	case dice < 3:
		if i := g.getsCopy(); i != -1 {
			victim = i // a copy has a way of its own to the disk
		}
		all[victim].DiskHangs = true
		return g.who(victim) + " has a disk that hangs", all, victim
	case dice < 4:
		for i := range all {
			all[i].DiskHangs = true
		}
		return "the disks of all brokers hang", all, victim
	case dice < 8:
		for i := range all {
			all[i].SlowSyncs = rand.N(150 * time.Millisecond)
		}
		return "all disks are slow", all, victim
	case dice < 10:
		return g.who(victim) + " is cut off", g.cutOff(victim), victim
	case dice < 12:
		noWay(all, victim, other)
		noWay(all, other, victim)
		return "two brokers cannot reach each other", all, victim
	case dice < 14:
		if rand.IntN(2) == 0 {
			victim, other = other, victim
		}
		noWay(all, victim, other)
		return "one broker does not hear another one", all, victim
	default:
		for from := range all {
			for to := range all {
				if from != to && rand.IntN(5) < 2 {
					noWay(all, from, to)
				}
			}
		}
		return "many connections are broken", all, victim
	}
}

// who says which broker that is, as far as the clients know.
func (g *killGame) who(i int) string {
	if i == g.theLeader() {
		return "the leader"
	}
	return "another broker"
}

// wait waits until it is time for the next bad thing. Half of the times that is
// soon after a broker has begun to get a copy.
func (g *killGame) wait() {
	disturb := rand.IntN(2) == 0
	for end := time.Now().Add(rand.N(400 * time.Millisecond)); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if disturb && g.getsCopy() != -1 {
			time.Sleep(rand.N(50 * time.Millisecond))
			return
		}
	}
}

// getsCopy returns a broker that is getting a copy right now, counted from 0, or
// -1 if there is none.
func (g *killGame) getsCopy() int {
	for i := range g.addresses {
		g.mu.Lock()
		isRunning := g.stdins[i] != nil
		g.mu.Unlock()
		if !isRunning {
			continue
		}
		// This is done very often, and the last few lines are enough for it.
		file, err := os.Open(g.logFile(i))
		if err != nil {
			g.t.Fatal(err)
		}
		file.Seek(-4000, io.SeekEnd) // if there is less, it stays at the beginning
		lines, _ := io.ReadAll(file)
		file.Close()
		if begun := lastLine(lines, copyHasBegun); begun > lastLine(lines, copyIsComplete) && begun > lastLine(lines, brokerHasStarted) {
			return i
		}
	}
	return -1
}

// hasNewcomer says whether one of the brokers has lost its disk, and does not have
// everything again.
func (g *killGame) hasNewcomer() bool {
	return slices.ContainsFunc([]int{0, 1, 2}, g.isNewcomer)
}

// isNewcomer says that about one broker. The log has a line about it at every start, until
// the broker votes again. If it was killed in the very moment when that was on its disk,
// it could not say so any more. But then there is no such line at the next start.
func (g *killGame) isNewcomer(i int) bool {
	lines, _ := os.ReadFile(g.logFile(i))
	empty := lastLine(lines, diskWasEmpty)
	return empty > lastLine(lines, brokerVotes) && bytes.Count(lines[empty:], []byte(brokerHasStarted)) < 2
}

// lastLine returns where something was logged for the last time, or -1.
func lastLine(lines []byte, what string) int {
	return bytes.LastIndex(lines, []byte(what))
}

// trouble notes what is done to the brokers now, until the function is called that it returns.
func (g *killGame) trouble(what string) (over func()) {
	g.harm = &accident{what}
	return g.report.trouble(what)
}

// doHarm lets one bad thing happen, and what puts it right again.
func (g *killGame) doHarm() {
	pause := func() { time.Sleep(aWhile(600 * time.Millisecond)) }
	victim := rand.IntN(len(g.brokers))
	if rand.IntN(2) == 0 {
		victim = g.theLeader()
	}
	if i := g.getsCopy(); i != -1 && rand.IntN(2) == 0 {
		victim = i
	}
	other := g.anybodyBut(victim)

	switch dice := rand.IntN(15); {
	case dice < 3:
		defer g.trouble(g.who(victim) + " is killed")()
		g.kill(victim)
		pause()
		g.start(victim)

	case dice < 4:
		defer g.trouble("two brokers are killed, one after the other")()
		g.kill(victim)
		pause()
		g.kill(other)
		pause()
		g.start(victim)
		pause()
		g.start(other)

	case dice < 7:
		defer g.trouble(g.who(victim) + " is frozen")()
		g.freeze(victim)
		time.Sleep(rand.N(2 * time.Second))
		g.thaw(victim)

	case dice < 9:
		defer g.trouble(g.who(victim) + " loses its power")()
		g.kill(victim)
		g.damage(victim)
		pause()
		g.start(victim)

	case dice < 11:
		// One after the other. If most of the brokers had lost their disks, there
		// would be no way to go on (see raft.go).
		if g.hasNewcomer() {
			return
		}
		defer g.trouble(g.who(victim) + " loses its disk")()
		g.kill(victim)
		g.loseDisk(victim)
		pause()
		if rand.IntN(3) == 0 {
			g.hangInACopy(victim)
		} else {
			g.start(victim)
		}

	case dice < 12:
		// The third broker has stood still for a moment, so it does not have everything. If the
		// one with the new disk votes now, although it does not have everything either, then the
		// third one can lead. But nobody may lead until the old leader is back.
		if g.hasNewcomer() {
			return
		}
		defer g.trouble("a broker loses its disk, and the leader is killed")()
		leader := g.theLeader()
		other = g.anybodyBut(leader)
		third := 3 - leader - other // they are 0, 1 and 2
		g.freeze(third)
		time.Sleep(rand.N(50 * time.Millisecond))
		g.kill(other)
		g.loseDisk(other)
		g.start(other)
		time.Sleep(rand.N(200 * time.Millisecond)) // maybe the leader sends it something by then
		g.kill(leader)
		g.thaw(third)
		time.Sleep(aWhile(time.Second)) // an election takes less than half of that here
		g.start(leader)

	default:
		// If a broker said that it has something before its disk had it, this is when that
		// would come out, most of all when the disks are slow.
		defer g.trouble("all brokers lose their power")()
		for i := range g.brokers {
			g.faults.begins(&g.faults.out[i], g.harm)
			g.brokers[i].Process.Kill() // first all of them, and only then wait
		}
		for i := range g.brokers {
			g.kill(i)
			g.damage(i)
		}
		if rand.IntN(4) == 0 {
			pause()
		}
		for i := range g.brokers {
			g.start(i)
		}
	}
}

// loseDisk takes away everything that a broker has. The broker must not run.
//
// The broker says so in its log as soon as it is started again. But if its new disk
// hangs just then, that takes a while, and nobody may take away a second disk until
// it has everything again. So this makes a note there, too, see hasNewcomer.
func (g *killGame) loseDisk(i int) {
	for _, path := range []string{g.dataDir(i), g.onDisk(i)} {
		if err := os.RemoveAll(path); err != nil {
			g.t.Fatal(err)
		}
	}
	lines, err := os.OpenFile(g.logFile(i), os.O_APPEND|os.O_WRONLY, 0o644)
	if err == nil {
		_, err = fmt.Fprintln(lines, "from now on this broker", diskWasEmpty)
		lines.Close()
	}
	if err != nil {
		g.t.Fatal(err)
	}
	g.faults.ends(&g.faults.newDisk[i]) // the last time, if nobody has noted that yet
	g.faults.begins(&g.faults.newDisk[i], g.harm)
}

// hangInACopy starts a broker that has lost its disk, and lets the new one hang while the
// broker gets a copy. The copy has a way of its own to the disk. So the broker still answers
// the others, and it is not easy to see what is wrong. That hardly ever comes up by itself.
func (g *killGame) hangInACopy(i int) {
	g.weatherIsBad.Lock()
	defer g.weatherIsBad.Unlock()
	g.start(i)
	for deadline := time.Now().Add(time.Second); g.getsCopy() != i; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			return
		}
	}
	what, all := "another broker has a disk that hangs", g.fineWeather()
	defer g.report.trouble(what)()
	all[i].DiskHangs = true
	g.setWeather(what, all)
	time.Sleep(pageLimit + rand.N(time.Second)) // for so long that it has to be on the pages
	g.setWeather(nothing, g.fineWeather())
}

// damage does to the files of a broker what a power cut can do: whatever the
// disk has not confirmed is gone, or it is garbage, or it is there after all.
func (g *killGame) damage(i int) {
	notes, _ := os.ReadFile(g.onDisk(i))
	safe := confirmed(string(notes))
	for _, pattern := range []string{"~*", "*/*.log"} {
		paths, _ := filepath.Glob(filepath.Join(g.dataDir(i), pattern))
		for _, path := range paths {
			// If the next version of a file is on its way, the note is about that one. And
			// this one has got its name when the disk had all of it.
			if !strings.HasSuffix(path, "~new") && !exists(unfinished(path)) {
				g.damageFile(path, safe[path])
			}
		}
	}
}

// confirmed reads the notes of a broker, and returns how many bytes of each file its disk
// has confirmed.
//
// A broker can wait for the same file twice at the same time: once for a checkpoint, and
// once for a copy. The wait that has begun first may be over last. So every note says when
// its wait has begun, and what counts is the one that has begun last.
func confirmed(notes string) map[string]int64 {
	sizes, latest := make(map[string]int64), make(map[string]int64)
	for note := range strings.Lines(notes) {
		var path string
		var size, began int64
		fmt.Sscan(note, &path, &size, &began)
		if began > latest[path] {
			sizes[path], latest[path] = size, began
		}
	}
	return sizes
}

func TestTheLastWaitForTheDiskCounts(t *testing.T) {
	got := confirmed("a 10 1\nb 30 3\nb 20 2\na 5 4\n")
	if want := map[string]int64{"a": 5, "b": 30}; !maps.Equal(got, want) {
		t.Errorf("the disk has confirmed %v, want %v", got, want)
	}
}

// noteCheckpoint is called when a broker is about to start. It only goes by those
// messages that are in the checkpoint, and cuts off the rest of the files. So from
// now on the disk has to confirm whatever comes after that once more.
func (g *killGame) noteCheckpoint(i int) {
	paths, _ := filepath.Glob(filepath.Join(g.dataDir(i), "*", "*.log"))
	sizes, err := sizesInCheckpoint(g.dataDir(i))
	if err != nil {
		g.report.check("stays up", time.Now(), time.Now(), fmt.Sprintf("broker %d cannot read its own checkpoint any more: %v", i+1, err))
		g.t.FailNow()
	}
	var notes []byte
	for _, path := range paths {
		notes = fmt.Appendln(notes, path, sizes[path], time.Now().UnixNano())
	}
	file, err := os.OpenFile(g.onDisk(i), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err == nil {
		_, err = file.Write(notes)
		file.Close()
	}
	if err != nil {
		g.t.Fatal(err)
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
	g.report.count("a file lost its end in a power cut, because the disk had not confirmed it", 1)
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
