package main

import (
	"bufio"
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

// These tests let the program work with real brokers.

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
