package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// These tests let the program work with real brokers, and with accidents whose effect can be
// calculated. Then it has to say what the calculation says.

// ---- the brokers ----

var folder string // for the program of the broker

func TestMain(m *testing.M) {
	var err error
	if folder, err = os.MkdirTemp("", "acklog-load-"); err != nil {
		panic(err)
	}
	code := m.Run()
	os.RemoveAll(folder)
	os.Exit(code)
}

// buildBroker builds the broker from the folder above, once for all tests.
var buildBroker = sync.OnceValues(func() (program string, err error) {
	program = filepath.Join(folder, "acklog")
	if said, err := exec.Command("go", "build", "-o", program, "..").CombinedOutput(); err != nil {
		return "", fmt.Errorf("%v: %s", err, said)
	}
	return program, nil
})

// broker is one that runs, as a program of its own.
type broker struct {
	address string
	id      int // of its process
}

// startBroker starts a broker, and stops it when the test is over.
func startBroker(t *testing.T, address, data string, flags ...string) *broker {
	t.Helper()
	program, err := buildBroker()
	if err != nil {
		t.Fatalf("building the broker: %v", err)
	}
	// A shell stands guard. It starts the broker, says which process that is, and waits until
	// its own input ends. That is when the test is over, and also when it has crashed. So no
	// broker is left behind.
	guard := exec.Command("sh", "-c", `"$@" & echo $!; read nothing; kill -9 $!`, "sh", program, "-addr", address, "-data", data)
	guard.Args = append(guard.Args, flags...)
	over, problem1 := guard.StdinPipe()
	id, problem2 := guard.StdoutPipe()
	said, problem3 := guard.StderrPipe()
	if err := errors.Join(problem1, problem2, problem3, guard.Start()); err != nil {
		t.Fatalf("starting a broker: %v", err)
	}
	t.Cleanup(func() {
		over.Close()
		guard.Wait()
	})
	b := &broker{address: address}
	if _, err := fmt.Fscan(id, &b.id); err != nil {
		t.Fatalf("a broker did not start: %v", err)
	}
	lines := bufio.NewReader(said)
	for line := ""; !strings.Contains(line, "listening on"); {
		if line, err = lines.ReadString('\n'); err != nil {
			t.Fatalf("a broker did not start: %s", line)
		}
	}
	go io.Copy(io.Discard, lines)
	return b
}

func (b *broker) kill() { syscall.Kill(b.id, syscall.SIGKILL) }

// freeze stops a broker, without telling anybody.
func (b *broker) freeze() { syscall.Kill(b.id, syscall.SIGSTOP) }

// freeAddress returns an address where nobody listens. The system hands out ports from 32768 on
// by itself, so these stay free while a broker is down.
func freeAddress(t *testing.T) string {
	t.Helper()
	for range 100 {
		address := fmt.Sprintf("127.0.0.1:%d", 30000+rand.IntN(2700))
		if listener, err := net.Listen("tcp", address); err == nil {
			listener.Close()
			return address
		}
	}
	t.Fatal("there is no free port")
	return ""
}

// startThree starts three brokers that keep the same data. It returns their addresses, and the
// broker behind each of them.
func startThree(t *testing.T) (addresses []string, brokers map[string]*broker) {
	t.Helper()
	addresses = []string{freeAddress(t), freeAddress(t), freeAddress(t)}
	brokers = make(map[string]*broker)
	for i, address := range addresses {
		brokers[address] = startBroker(t, address, t.TempDir(), "-brokers", strings.Join(addresses, ","), "-id", fmt.Sprint(i+1))
	}
	return addresses, brokers
}

const someTopic = "some-topic"

// whoLeads returns the address of the broker that leads. It creates a topic to find that out.
func whoLeads(t *testing.T, addresses []string) string {
	t.Helper()
	var leader string
	err := tryFor(20*time.Second, func() (err error) {
		for _, address := range addresses {
			if err = createTopic(address, someTopic, 1); err == nil {
				about, err := askAbout(address, someTopic)
				leader = about.leaders[0]
				return err
			}
		}
		return err
	})
	if err != nil || leader == "" {
		t.Fatalf("nobody leads: %v", err)
	}
	return leader
}

// gate stands between the clients and a broker. One can close it for a while. Then nothing gets
// through, and nobody is told, as if the broker stood still.
type gate struct {
	address string
	delay   time.Duration // every answer takes that much longer
	closed  sync.RWMutex  // locked while the gate is closed
}

// newGate starts a broker, and puts a gate in front of it.
func newGate(t *testing.T, delay time.Duration) *gate {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("building a gate: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	g := &gate{address: listener.Addr().String(), delay: delay}
	b := startBroker(t, freeAddress(t), t.TempDir(), "-advertise", g.address)
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			broker, err := net.Dial("tcp", b.address)
			if err != nil {
				client.Close()
				continue
			}
			go g.carry(client, broker, 0)
			go g.carry(broker, client, g.delay)
		}
	}()
	return g
}

func (g *gate) carry(from, to net.Conn, delay time.Duration) {
	defer from.Close()
	defer to.Close()
	for some := make([]byte, 1<<20); ; {
		n, err := from.Read(some)
		if err != nil {
			return
		}
		time.Sleep(delay)
		g.closed.RLock()
		g.closed.RUnlock()
		if _, err := to.Write(some[:n]); err != nil {
			return
		}
	}
}

// closeFor closes the gate for a while, and returns for how long that really was.
func (g *gate) closeFor(length time.Duration) time.Duration {
	g.closed.Lock()
	defer g.closed.Unlock()
	began := time.Now()
	time.Sleep(length)
	return time.Since(began)
}

// ---- how the program is used here ----

func usual(brokers ...string) settings {
	return settings{brokers: brokers, rate: 1000, lasts: 3 * time.Second, size: 100, clients: 10, partitions: 1, timeout: 30 * time.Second, every: time.Second}
}

// mustRun runs the program, and shows what it says if the test fails.
func mustRun(t *testing.T, s settings) *load {
	t.Helper()
	var out bytes.Buffer
	l, err := run(s, &out, make(chan os.Signal))
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("this is what the program said:\n%s", out.Bytes())
		}
	})
	if err != nil {
		t.Fatalf("the program could not begin: %v", err)
	}
	return l
}

// between checks a time that has been calculated.
func between(t *testing.T, what string, got, least, most time.Duration) {
	t.Helper()
	if got < least || got > most {
		t.Errorf("%s: %v, want %v to %v", what, got, least, most)
	}
}

// ---- the tests ----

// Every broker says the same about who leads, and a client connects to that one.
func TestFindingTheLeader(t *testing.T) {
	addresses, _ := startThree(t)
	leader := whoLeads(t, addresses)
	for _, address := range addresses {
		if about, err := askAbout(address, someTopic); err != nil || about.leaders[0] != leader {
			t.Errorf("%s says that %q leads (%v), and it is %s", address, about.leaders[0], err, leader)
		}
	}
	c := &client{brokers: addresses, topic: someTopic}
	defer c.hangUp()
	if err := c.findLeader(); err != nil {
		t.Fatal(err)
	}
	if to := c.conn.RemoteAddr().String(); to != leader || c.topicID == [16]byte{} {
		t.Errorf("the client is connected to %s, want %s; and the ID of the topic is %x", to, leader, c.topicID)
	}
}

// A broker stands still for a second. In this time 1,000 messages are due, and the first of
// them have to wait for the whole second, the last ones for no time at all. All others are
// not concerned. So 500 of all 3,000 wait for longer than half a second. That is one in six.
func TestABrokerThatStandsStill(t *testing.T) {
	for _, workers := range []int{0, 5} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			g := newGate(t, 0)
			wasClosed := make(chan time.Duration, 1)
			go func() {
				time.Sleep(headStart + time.Second)
				wasClosed <- g.closeFor(time.Second)
			}()
			s := usual(g.address)
			s.workers = workers
			l := mustRun(t, s)
			still := <-wasClosed
			if !l.allIsWell() {
				t.Errorf("not all is well: %d not stored, %d lost, %d again", l.notStored, l.lost, l.again)
			}

			const bit = 60 * time.Millisecond
			for what, w := range map[string]*waits{"stored": &l.stored.all, "received": &l.received.all} {
				between(t, what+": half", w.within(0.5), 0, bit)
				between(t, what+": five of six", w.within(5.0/6), still/2-bit, still/2+bit)
				between(t, what+": 99%", w.within(0.99), still*97/100-bit, still*97/100+bit)
				between(t, what+": longest", w.longest, still-bit/10, still+2*bit)
			}
			// Each of the 10 clients had one request under way when the broker stopped. If
			// one starts the clock only when a message is sent, these are all that one sees.
			between(t, "the requests alone: 99%", l.requests.within(0.99), 0, bit)
			between(t, "the requests alone: longest", l.requests.longest, still-bit/10, still+2*bit)
		})
	}
}

// Every answer takes 20 ms longer than it should. A client that sends now and then notices just
// that. But if there is only one client, a message mostly has to wait until the request before
// it is through, and that is 0 to 20 ms more.
func TestAnswersThatTakeLong(t *testing.T) {
	const slow = 20 * time.Millisecond
	g := newGate(t, slow)
	s := usual(g.address)
	s.lasts = 2 * time.Second

	s.clients = 100
	many := mustRun(t, s)
	between(t, "100 clients: half", many.stored.all.within(0.5), slow, slow*3/2)
	between(t, "100 clients: 90%", many.stored.all.within(0.9), slow, slow*7/4)

	s.clients = 1
	one := mustRun(t, s)
	between(t, "1 client: half", one.stored.all.within(0.5), slow*3/2, slow*9/4)
	between(t, "1 client: 90%", one.stored.all.within(0.9), slow*19/10, slow*11/4)
	between(t, "1 client: the requests alone, half", one.requests.within(0.5), slow, slow*3/2)
}

// These clients have a lot of time, so they are all asleep when a message is due. If the program
// wakes one up too late, that must not be in the numbers. So it makes no difference here whether
// the clock begins to run when a message is due, or when it is sent.
func TestWakingUpTooLate(t *testing.T) {
	b := startBroker(t, freeAddress(t), t.TempDir())
	s := usual(b.address)
	s.clients = 100
	l := mustRun(t, s)
	late, difference := l.late.within(0.5), l.stored.all.within(0.5)-l.requests.within(0.5)
	if difference > late/2+50*time.Microsecond {
		t.Errorf("the program woke up %v too late, and that seems to be in the numbers: they are %v higher than for the requests alone", late, difference)
	}
}

// While an answer takes 20 ms, a thousand messages gather, and go with one batch. A worker
// takes 500 at a time. But the brokers send it the whole batch, so it has to know which ones
// are its own.
func TestWorkersThatShareABatch(t *testing.T) {
	g := newGate(t, 20*time.Millisecond)
	s := usual(g.address)
	s.rate, s.lasts, s.clients, s.workers = 50_000, time.Second, 1, 5
	l := mustRun(t, s)
	if !l.allIsWell() || l.again > 0 {
		t.Errorf("nothing went wrong, and there are %d not stored, %d lost, %d again", l.notStored, l.lost, l.again)
	}
}

// If a message comes a second time, that is counted. But it has waited only until it came for
// the first time.
func TestAMessageThatComesTwice(t *testing.T) {
	l := &load{settings: usual(), seen: make([]sighting, 1), start: time.Now().Add(-time.Second)}
	l.messages.Store(1)
	l.isStored(&batch{messages: []message{{number: 0}}}, 0)
	l.arrived([]message{{number: 0}})
	time.Sleep(200 * time.Millisecond)
	l.arrived([]message{{number: 0}})
	l.countTheRest()
	if l.again != 1 || l.received.all.number != 1 || l.received.all.longest > 1150*time.Millisecond {
		t.Errorf("%d came again, and %d waits were counted, the longest was %v; want 1, 1 and a second",
			l.again, l.received.all.number, l.received.all.longest)
	}
}

// The leader of three brokers is gone. Until another one leads, nothing is stored. But no
// message gets lost, and none is stored twice.
func TestALeaderThatIsGone(t *testing.T) {
	for name, test := range map[string]struct {
		happens     func(leader *broker)
		workers     int
		least, most time.Duration // the longest wait
	}{
		// The others believe that it is dead when they have not heard from it for 0.6 seconds.
		"killed":               {(*broker).kill, 0, 500 * time.Millisecond, 20 * time.Second},
		"killed, with workers": {(*broker).kill, 5, 500 * time.Millisecond, 20 * time.Second},
		// Nobody hangs up here, so the clients have to lose patience. After that it goes
		// quickly. They must not wait again because they ask the same broker who leads.
		"stands still": {(*broker).freeze, 0, time.Second, 4 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			addresses, brokers := startThree(t)
			leader := whoLeads(t, addresses)

			s := usual(addresses...)
			s.lasts, s.partitions, s.workers, s.timeout = 5*time.Second, 2, test.workers, time.Second
			go func() {
				time.Sleep(headStart + time.Second)
				test.happens(brokers[leader])
			}()
			l := mustRun(t, s)
			if !l.allIsWell() {
				t.Errorf("not all is well: %d not stored, %d lost, %d again", l.notStored, l.lost, l.again)
			}
			between(t, "stored: longest", l.stored.all.longest, test.least, test.most)
			between(t, "received: longest", l.received.all.longest, test.least, test.most)
		})
	}
}

// The only broker dies, and stays dead. What is not stored by then has been waiting all the
// time, and that has to be in the numbers.
func TestABrokerThatStaysDead(t *testing.T) {
	stragglers = time.Second
	defer func() { stragglers = 30 * time.Second }()
	b := startBroker(t, freeAddress(t), t.TempDir())
	go func() {
		time.Sleep(headStart + time.Second)
		b.kill()
	}()
	s := usual(b.address)
	s.lasts = 2 * time.Second
	l := mustRun(t, s)
	if l.allIsWell() || l.notStored < 900 || l.notStored > 1100 || l.lost > 20 {
		t.Errorf("%d messages were not stored, and %d got lost; want about 1,000 and at most a few", l.notStored, l.lost)
	}
	// Half of all messages are missing. The first of them were due 2 seconds before the end,
	// and the last ones 1 second before it.
	between(t, "stored: 99%", l.stored.all.within(0.99), 1800*time.Millisecond, 2500*time.Millisecond)
	between(t, "stored: three of four", l.stored.all.within(0.75), 1300*time.Millisecond, 1900*time.Millisecond)
	between(t, "received: 99%", l.received.all.within(0.99), 1800*time.Millisecond, 2500*time.Millisecond)
}

// Somebody has seen enough, and stops the program. Then it says how it was until now.
func TestStoppingEarly(t *testing.T) {
	b := startBroker(t, freeAddress(t), t.TempDir())
	s := usual(b.address)
	s.lasts = time.Hour
	stop := make(chan os.Signal, 1)
	go func() {
		time.Sleep(headStart + time.Second)
		stop <- os.Interrupt
	}()
	var out bytes.Buffer
	began := time.Now()
	l, err := run(s, &out, stop)
	if err != nil {
		t.Fatal(err)
	}
	between(t, "the whole run", time.Since(began), time.Second, 5*time.Second)
	if count := l.messages.Load(); !l.allIsWell() || count < 900 || count > 1500 || l.stored.all.number != count {
		t.Errorf("there were %d messages, and %d are stored; want about 1,000 and all of them\n%s", count, l.stored.all.number, out.Bytes())
	}
}

func TestNobodyIsThere(t *testing.T) {
	gettingReady = 100 * time.Millisecond
	defer func() { gettingReady = 5 * time.Second }()
	if _, err := run(usual(freeAddress(t)), io.Discard, nil); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Errorf("there is no broker, and the program says %v", err)
	}

	// And somebody is there, but it is no broker.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for conn, err := listener.Accept(); err == nil; conn, err = listener.Accept() {
			io.WriteString(conn, "HTTP/1.1 400 Bad Request\r\n\r\n")
			defer conn.Close()
		}
	}()
	if _, err := run(usual(listener.Addr().String()), io.Discard, nil); err == nil || !strings.Contains(err.Error(), "Kafka") {
		t.Errorf("there is a web server, and the program says %v", err)
	}
}

// What is in the end said about messages that are missing, or came again.
func TestCountingTheRest(t *testing.T) {
	for name, test := range map[string]struct {
		seen    []sighting
		workers int
		well    bool
		says    string
	}{
		"all is well":           {[]sighting{{true, 1}, {true, 1}}, 0, true, "Every message was stored, and a consumer got it once."},
		"one is not stored":     {[]sighting{{true, 1}, {false, 0}}, 0, false, "Could not be stored: 1 message."},
		"one is lost":           {[]sighting{{true, 0}, {true, 1}}, 0, false, "LOST, although a broker had said that it is stored: 1 message."},
		"one came twice":        {[]sighting{{true, 2}, {true, 1}}, 0, false, "Came more than once: 1 message."},
		"a worker got it again": {[]sighting{{true, 2}, {true, 1}}, 3, true, "Came more than once: 1 message."},
	} {
		l := &load{settings: usual(), seen: test.seen, start: time.Now().Add(-time.Minute)}
		l.workers = test.workers
		l.messages.Store(int64(len(test.seen)))
		l.countTheRest()
		var out bytes.Buffer
		l.printResult(&out)
		if l.allIsWell() != test.well || !strings.Contains(out.String(), test.says) {
			t.Errorf("%s: allIsWell is %t, want %t, and it says\n%s\nwant %q", name, l.allIsWell(), test.well, out.String(), test.says)
		}
	}
}

// The plan has to be right after a long time, too.
func TestThePlan(t *testing.T) {
	for _, test := range []struct {
		rate   float64
		number int64
		want   time.Duration
	}{
		{1000, 0, 0},
		{1000, 1, time.Millisecond},
		{1000, 3_600_000, time.Hour},
		{0.5, 3, 6 * time.Second},
		{300_000, 300_000 * 3600, time.Hour},
	} {
		l := &load{settings: settings{rate: test.rate}}
		if got := l.due(test.number); (got - test.want).Abs() > time.Microsecond {
			t.Errorf("at %v messages a second, message %d is due after %v, want %v", test.rate, test.number, got, test.want)
		}
	}
}

func TestInWords(t *testing.T) {
	for wait, want := range map[time.Duration]string{
		714 * time.Microsecond:   "0.71 ms",
		12345 * time.Microsecond: "12.3 ms",
		571 * time.Millisecond:   "571 ms",
		1239 * time.Millisecond:  "1.24 s",
		150 * time.Second:        "150 s",
	} {
		var w waits
		w.add(wait)
		if got := w.inWords(1); got != want {
			t.Errorf("%v is %q, want %q", wait, got, want)
		}
	}
	if got := (&waits{}).inWords(0.5); got != "-" {
		t.Errorf("if there was nothing, that is %q, want -", got)
	}
	for number, want := range map[int64]string{0: "0", 999: "999", 1000: "1,000", 1234567: "1,234,567"} {
		if got := withCommas(number); got != want {
			t.Errorf("%d is %q, want %q", number, got, want)
		}
	}
}
