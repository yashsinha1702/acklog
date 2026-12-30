package main

import (
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ---- helpers ----

// These are the only lines that a page may have. The names and the values in them are
// as Prometheus wants them.
var (
	helpLine  = regexp.MustCompile(`^# HELP ([a-z_]+) \S.*\.$`)
	typeLine  = regexp.MustCompile(`^# TYPE ([a-z_]+) (gauge|counter|histogram)$`)
	valueLine = regexp.MustCompile(`^(([a-z_]+)(?:\{[a-z]+="(?:[^"\\\n]|\\["\\n])*"(?:,[a-z]+="(?:[^"\\\n]|\\["\\n])*")*\})?) (-?[0-9.]+)$`)
	limitPart = regexp.MustCompile(`,?le="([^"]*)"\}$`)
)

// readMetrics takes a page apart. It returns the value for every line, by what comes in
// front of it, like acklog_group_lag{group="billing",topic="orders",partition="0"}. On the
// way it checks that Prometheus would understand all of it.
func readMetrics(t testing.TB, text string) map[string]float64 {
	t.Helper()
	values := make(map[string]float64)
	seen := make(map[string]bool)
	name, kind := "", "" // what the page is about at the moment
	var lowerCount float64
	for i, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		if found := helpLine.FindStringSubmatch(line); found != nil {
			if name, kind = found[1], ""; seen[name] {
				t.Errorf("line %d: %s is on the page twice", i+1, name)
			}
			seen[name] = true
			continue
		}
		if found := typeLine.FindStringSubmatch(line); found != nil {
			if kind = found[2]; found[1] != name || (kind == "counter") != strings.HasSuffix(name, "_total") {
				t.Errorf("line %d does not fit to the line before it, or to the name: %s", i+1, line)
			}
			continue
		}
		found := valueLine.FindStringSubmatch(line)
		if found == nil {
			t.Errorf("line %d: this makes no sense: %s", i+1, line)
			continue
		}
		what, itsName := found[1], found[2]
		value, err := strconv.ParseFloat(found[3], 64)
		if err != nil || (kind == "counter" && value < 0) {
			t.Errorf("line %d has a strange value: %s", i+1, line)
		}
		if _, twice := values[what]; twice {
			t.Errorf("line %d: %s has two values", i+1, what)
		}
		values[what] = value

		if kind != "histogram" {
			if itsName != name || kind == "" {
				t.Errorf("line %d belongs somewhere else: %s", i+1, line)
			}
			continue
		}
		switch ending := strings.TrimPrefix(itsName, name); ending {
		case "_bucket":
			limit := limitPart.FindStringSubmatch(what)
			if limit == nil || value < lowerCount {
				t.Errorf("line %d: the counts of a histogram go up: %s", i+1, line)
			}
			lowerCount = value
		case "_sum":
		case "_count":
			if value != lowerCount {
				t.Errorf("line %d: the last bucket has counted %v: %s", i+1, lowerCount, line)
			}
			lowerCount = 0
		default:
			t.Errorf("line %d belongs somewhere else: %s", i+1, line)
		}
	}
	return values
}

// metricsOf returns what a broker shows about itself.
func metricsOf(t testing.TB, server *Server) map[string]float64 {
	t.Helper()
	return readMetrics(t, string(server.metrics()))
}

// expectMetrics checks some lines of a page. A line that should not be there at all has the
// value missing.
func expectMetrics(t testing.TB, when string, got, want map[string]float64) {
	t.Helper()
	for _, what := range slices.Sorted(maps.Keys(want)) {
		value, found := got[what]
		if found != (want[what] != missing) || found && value != want[what] {
			t.Errorf("%s, %s is %v (on the page: %t), want %v", when, what, value, found, want[what])
		}
	}
}

const missing = -12345

// ---- the page ----

func TestShowMetrics(t *testing.T) {
	lines := captureLog(t)
	server := startServerIn(t, t.TempDir())
	address := freeAddress(t)
	if err := server.ShowMetrics(address); err != nil {
		t.Fatal(err)
	}
	if want := "at http://" + address + "/metrics\n"; !strings.HasSuffix(lines.String(), want) {
		t.Errorf("the broker logged %q, want that it ends with %q", lines, want)
	}

	response, err := http.Get("http://" + address + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	text, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" {
		t.Errorf("the answer is %v with %v (%v)", response.Status, response.Header, err)
	}
	expectMetrics(t, "over the network", readMetrics(t, string(text)), map[string]float64{"acklog_leads": 1})

	for _, c := range []struct {
		method, path string
		status       int
	}{
		{"GET", "/", http.StatusNotFound},
		{"GET", "/metrics/more", http.StatusNotFound},
		{"POST", "/metrics", http.StatusMethodNotAllowed},
	} {
		request, _ := http.NewRequest(c.method, "http://"+address+c.path, nil)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != c.status {
			t.Errorf("%s %s: the answer is %s, want %d", c.method, c.path, response.Status, c.status)
		}
	}

	if err := startServerIn(t, t.TempDir()).ShowMetrics(address); err == nil {
		t.Error("two brokers show their numbers at the same address")
	}
	server.Close()
	if _, err := http.Get("http://" + address + "/metrics"); err == nil {
		t.Error("the page is still there after the broker was closed")
	}
	if err := server.ShowMetrics(address); err == nil {
		t.Error("a broker that is closed shows a page")
	}
	if err := startServerIn(t, t.TempDir()).ShowMetrics(address); err != nil {
		t.Errorf("the address is still in use after the broker was closed: %v", err)
	}
}

// Prometheus does not take a page with a line that it does not understand. A client can choose
// the name of a group, so it must not matter what is in there.
func TestStrangeNamesOnThePage(t *testing.T) {
	server := newTestServer(t)
	mustCreate(t, server.topics, "orders", 1)
	produceTo(t, server, "orders", 0, 3)
	for name, want := range map[string]string{
		`with "quotes"`:        `with \"quotes\"`,
		"two\nlines":           `two\nlines`,
		`C:\new`:               `C:\\new`,
		"Grüße an 東京":          "Grüße an 東京",
		"broken \xff\xfe text": "broken ? text",
		`"} 1`:                 `\"} 1`,
	} {
		if code := commitOne(t, server, offsetCommitRequest(4, name, -1, "", "orders", 0, 1, "")); code != errorNone {
			t.Fatalf("committing an offset for the group %q: error %d", name, code)
		}
		expectMetrics(t, "with a strange name", metricsOf(t, server), map[string]float64{
			`acklog_group_lag{group="` + want + `",topic="orders",partition="0"}`: 2,
		})
	}
}

// ---- how long things take ----

func TestTiming(t *testing.T) {
	var times timing
	for _, took := range []time.Duration{
		0, 100 * time.Microsecond, // up to a tenth of a millisecond
		100*time.Microsecond + 1, // up to a quarter
		time.Second,              // up to a second
		5*time.Second + 1, time.Hour,
	} {
		times.note(took)
	}
	p := &page{}
	p.about("wait", "histogram", "How long it takes.")
	p.addTiming(&times, "for", "the disk")
	got := readMetrics(t, string(p.text))
	expectMetrics(t, "after six times", got, map[string]float64{
		`wait_bucket{for="the disk",le="0.0001"}`:  2,
		`wait_bucket{for="the disk",le="0.00025"}`: 3,
		`wait_bucket{for="the disk",le="0.5"}`:     3,
		`wait_bucket{for="the disk",le="1"}`:       4,
		`wait_bucket{for="the disk",le="5"}`:       4,
		`wait_bucket{for="the disk",le="+Inf"}`:    6,
		`wait_count{for="the disk"}`:               6,
		`wait_sum{for="the disk"}`:                 3606.000200002,
	})
	if len(got) != len(timeLimits)+3 {
		t.Errorf("there are %d lines, want one for every limit and three more", len(got))
	}
	if !slices.IsSorted(timeLimits[:]) {
		t.Error("the limits are not in order")
	}
}

func TestEveryRequestHasAName(t *testing.T) {
	for _, api := range supportedAPIs {
		if requestNames[api.apiKey] == "" {
			t.Errorf("the request with the api key %d has no name", api.apiKey)
		}
	}
	if len(requestNames) != len(supportedAPIs) {
		t.Errorf("there are %d names for %d kinds of requests", len(requestNames), len(supportedAPIs))
	}
}

// ---- one broker ----

func TestMetricsOfABroker(t *testing.T) {
	started := time.Now()
	server, err := Listen("127.0.0.1:0", t.TempDir(), true, 0, alone())
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve()
	t.Cleanup(func() { server.Close() })
	eventually(t, "the first change is carried out", func() bool { // every leader begins with one that is empty
		return metricsOf(t, server)["acklog_changes_total"] == 1
	})
	first := metricsOf(t, server)
	expectMetrics(t, "in the beginning", first, map[string]float64{
		"acklog_leads":       1,
		"acklog_leader":      1,
		"acklog_votes":       1,
		"acklog_broken":      0,
		"acklog_connections": 0,
		`acklog_request_seconds_count{request="Produce"}`: missing,
		`acklog_follower_up{broker="2"}`:                  missing,
		"acklog_requests_without_leader_total":            0,
	})
	if since := first["process_start_time_seconds"] - float64(started.UnixMilli())/1000; since < 0 || since > 5 {
		t.Errorf("the broker says that it was started %v seconds after the beginning of this test", since)
	}
	if first["go_goroutines"] < 2 || first["go_memstats_alloc_bytes"] < 10000 {
		t.Errorf("there are %v goroutines and %v bytes of memory", first["go_goroutines"], first["go_memstats_alloc_bytes"])
	}

	conn := connect(t, server.Addr())
	ask := func(request []byte) []byte {
		send(t, conn, request)
		return receive(t, conn)
	}
	ask(createTopicsRequest(4, "orders", 2, 1, false))
	batch := makeBatch("a", "b", "c")
	ask(produceRequest(7, 1, "orders", 0, batch))
	ask(produceRequest(7, 1, "orders", 0, batch))
	send(t, conn, produceRequest(7, 0, "orders", 1, makeBatch("d"))) // this one gets no answer
	ask(produceRequest(7, 1, "orders", 1, makeBatch("e")))
	ask(offsetCommitRequest(4, "billing", -1, "", "orders", 0, 2, ""))
	ask(offsetCommitRequest(4, "mails", -1, "", "orders", 1, 100, "")) // further than there are messages
	settle(t, server.storage)
	got := metricsOf(t, server)
	expectMetrics(t, "after some work", got, map[string]float64{
		"acklog_connections": 1,
		`acklog_request_seconds_count{request="CreateTopics"}`:           1,
		`acklog_request_seconds_count{request="Produce"}`:                4,
		`acklog_request_seconds_count{request="OffsetCommit"}`:           2,
		`acklog_request_seconds_count{request="Fetch"}`:                  missing,
		`acklog_topic_messages_total{topic="orders",partition="0"}`:      6,
		`acklog_topic_messages_total{topic="orders",partition="1"}`:      2,
		`acklog_topic_bytes{topic="orders",partition="0"}`:               float64(2 * len(batch)),
		`acklog_group_lag{group="billing",topic="orders",partition="0"}`: 4,
		`acklog_group_lag{group="billing",topic="orders",partition="1"}`: missing,
		`acklog_group_lag{group="mails",topic="orders",partition="1"}`:   0,
		`acklog_group_members{group="billing"}`:                          missing, // it has only noted how far it is
		`acklog_changes_total`:                                           9,       // the one with the topic that settle asks for is one, too
		`acklog_journal_bytes`:                                           float64(server.storage.journal.files.size),
	})
	if syncs := got["acklog_disk_sync_seconds_count"]; syncs < 6 || syncs > 9 {
		t.Errorf("the disk was asked %v times for 9 changes", syncs)
	}
}

// Whoever waits for messages that do not come waits for as long as it wanted to.
func TestARequestThatWaitsIsTimedToo(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	mustCreate(t, server.topics, "orders", 1)
	conn := connect(t, server.Addr())
	send(t, conn, fetchRequest(6, "orders", 0, 0, 150, 1))
	receive(t, conn)
	expectMetrics(t, "after a wait of 150 milliseconds", metricsOf(t, server), map[string]float64{
		`acklog_request_seconds_bucket{request="Fetch",le="0.1"}`: 0,
		`acklog_request_seconds_bucket{request="Fetch",le="5"}`:   1,
	})
}

func TestMembersOnThePage(t *testing.T) {
	server := startServerIn(t, t.TempDir())
	conn := connect(t, server.Addr())
	becomeMember(t, conn)
	expectMetrics(t, "with a consumer group", metricsOf(t, server), map[string]float64{
		`acklog_group_members{group="billing"}`:    1,
		`acklog_group_generation{group="billing"}`: 1,
	})
}

// ---- several brokers ----

func TestMetricsOfSeveralBrokers(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	store(t, c.storage(leader).topics, "orders", 0, "a", "b")
	becomeMember(t, connect(t, c.addresses[leader-1]))
	commitOne(t, c.server(leader), offsetCommitRequest(4, "mails", -1, "", "orders", 0, 1, ""))
	c.waitForCopies(leader)

	var others []int32
	for id := range c.all() {
		if id != leader {
			others = append(others, id)
		}
	}
	about := func(name string, id int32) string { return fmt.Sprintf(`acklog_follower_%s{broker="%d"}`, name, id) }
	onlyOnTheLeadersPage := []string{
		`acklog_group_members{group="billing"}`,
		`acklog_group_lag{group="mails",topic="orders",partition="0"}`,
		about("up", others[0]), about("in_sync", others[1]), about("behind_changes", others[1]),
	}

	eventually(t, "the leader knows that the others have everything", func() bool {
		page := metricsOf(t, c.server(leader))
		return page[about("behind_changes", others[0])] == 0 && page[about("behind_changes", others[1])] == 0
	})
	term, _ := c.storage(leader).journal.leads()
	leaders := metricsOf(t, c.server(leader))
	expectMetrics(t, "while all is well, on the page of the leader", leaders, map[string]float64{
		"acklog_leads":              1,
		"acklog_leader":             float64(leader),
		"acklog_term":               float64(term),
		about("up", others[0]):      1,
		about("in_sync", others[1]): 1,
		about("up", leader):         missing,
	})
	for _, id := range others {
		page := metricsOf(t, c.server(id))
		expectMetrics(t, "while all is well, on the page of a follower", page, map[string]float64{
			"acklog_leads":  0,
			"acklog_leader": float64(leader),
			"acklog_term":   float64(term),
			`acklog_topic_messages_total{topic="orders",partition="0"}`: 2,
		})
		for _, what := range onlyOnTheLeadersPage {
			expectMetrics(t, "on the page of a follower", page, map[string]float64{what: missing})
			if _, found := leaders[what]; !found {
				t.Errorf("%s is not even on the page of the leader", what)
			}
		}
	}

	// One is gone, and the leader goes on.
	gone := others[0]
	c.stop(gone)
	for _, value := range []string{"c", "d", "e"} {
		store(t, c.storage(leader).topics, "orders", 0, value)
	}
	eventually(t, "the leader notices that a broker is gone", func() bool {
		return metricsOf(t, c.server(leader))[about("up", gone)] == 0
	})
	expectMetrics(t, "without one of them", metricsOf(t, c.server(leader)), map[string]float64{
		about("in_sync", gone):                 0,
		about("behind_changes", gone):          3,
		about("up", others[1]):                 1,
		about("behind_changes", others[1]):     0,
		"acklog_requests_without_leader_total": 0,
	})
	c.start(gone)
	eventually(t, "it has caught up", func() bool {
		page := metricsOf(t, c.server(leader))
		return page[about("in_sync", gone)] == 1 && page[about("behind_changes", gone)] == 0
	})

	// Now nobody can lead.
	c.stop(leader)
	c.stop(others[1])
	eventually(t, "the last one knows that nobody leads", func() bool {
		return metricsOf(t, c.server(gone))["acklog_leader"] == -1
	})
	conn := connect(t, c.addresses[gone-1])
	send(t, conn, metadataRequest(6, nil))
	expectClosed(t, conn)
	expectMetrics(t, "when nobody can lead", metricsOf(t, c.server(gone)), map[string]float64{
		"acklog_leads":                                     0,
		"acklog_requests_without_leader_total":             1,
		`acklog_request_seconds_count{request="Metadata"}`: missing,
	})

	// The next leader does not know how far a broker is that has been gone the whole time.
	c.start(others[1])
	next := c.waitForLeader()
	expectMetrics(t, "on the page of the next leader", metricsOf(t, c.server(next)), map[string]float64{
		"acklog_leads":                  1,
		about("up", leader):             0,
		about("in_sync", leader):        0,
		about("behind_changes", leader): missing,
	})
}

func TestMetricsOfABrokerWithANewDisk(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3)
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	c.waitForCopies(leader)
	other := leader%3 + 1
	third := other%3 + 1

	// The third one is gone, and the leader as well. So the one that has lost its disk does not get anything.
	c.stop(other)
	c.stop(third)
	c.stop(leader)
	c.dirs[other-1] = t.TempDir()
	c.start(other)
	c.start(leader)
	eventually(t, "the broker with the new disk is a newcomer", func() bool { return metricsOf(t, c.server(other))["acklog_votes"] == 0 })
	expectMetrics(t, "on the page of the other one", metricsOf(t, c.server(leader)), map[string]float64{"acklog_votes": 1})
	c.start(third)
	eventually(t, "it has everything again, and votes", func() bool { return metricsOf(t, c.server(other))["acklog_votes"] == 1 })
}

// ---- when the disk is in trouble ----

// The page is there, whatever part of the disk hangs, on every broker. And it shows which one has
// the trouble.
func TestThePageWhileADiskHangs(t *testing.T) {
	for _, files := range []string{"~journal", ".log", ""} {
		captureLog(t)
		c, disks := newClusterWithBadDisks(t, 3)
		c.startAll()
		old := c.waitForLeader()
		mustCreate(t, c.storage(old).topics, "orders", 1)
		store(t, c.storage(old).topics, "orders", 0, "a")
		becomeMember(t, connect(t, c.addresses[old-1]))
		c.waitForCopies(old)

		pageOf := func(id int32) map[string]float64 {
			t.Helper()
			page := make(chan []byte, 1)
			go func() { page <- c.server(id).metrics() }()
			select {
			case text := <-page:
				return readMetrics(t, string(text))
			case <-time.After(5 * time.Second):
				t.Fatalf("%q hangs: broker %d does not show its page", files, id)
				return nil
			}
		}
		disks.letHang(c.dirs[old-1], files)
		send(t, connect(t, c.addresses[old-1]), produceRequest(7, 1, "orders", 0, makeBatch("b")))
		eventually(t, "somebody waits for the disk", func() bool { return disks.waiting.Load() > 0 })
		pageOf(old) // right away, while it still thinks that it leads
		next := c.waitForLeader(old)
		eventually(t, "the old leader knows that it does not lead any more", func() bool { return pageOf(old)["acklog_leads"] == 0 })
		stuck := pageOf(old)
		expectMetrics(t, "on the page of the old leader", stuck, map[string]float64{
			"acklog_broken":                         0,
			`acklog_group_members{group="billing"}`: missing,
		})
		waited := stuck["acklog_disk_waiting_seconds"]
		if waited < electionTicks*testTick.Seconds()/2 {
			t.Errorf("%q hangs: the broker says that it has waited for %v seconds", files, waited)
		}
		for id := range c.all() {
			eventually(t, "only one broker waits, and it waits even longer", func() bool {
				isWaiting := pageOf(id)["acklog_disk_waiting_seconds"] > waited
				return isWaiting == (id == old)
			})
		}

		disks.mend()
		eventually(t, "the disk works again", func() bool { return pageOf(old)["acklog_disk_waiting_seconds"] < 0.01 })
		c.expectCopies(next)
		for id := range c.all() {
			c.stop(id)
		}
	}
}

// If the disk says that it has failed, a single broker goes on, but it stores nothing. That has to
// be on the page.
func TestThePageAfterADiskHasFailed(t *testing.T) {
	captureLog(t)
	server := newTestServer(t)
	mustCreate(t, server.topics, "orders", 1)
	eventually(t, "the journal has nothing to do", func() bool { return metricsOf(t, server)["acklog_disk_waiting_seconds"] == 0 })
	expectMetrics(t, "while the disk is fine", metricsOf(t, server), map[string]float64{"acklog_broken": 0})
	writeAt = func(*os.File, []byte, int64) (int, error) { return 0, io.ErrShortWrite }
	defer func() { writeAt = (*os.File).WriteAt }()
	if got := produceOne(t, server, 7, produceRequest(7, 1, "orders", 0, makeBatch("a"))); got.errorCode != errorKafkaStorage {
		t.Errorf("storing a message on a disk that has failed: error %d", got.errorCode)
	}
	expectMetrics(t, "after it has failed", metricsOf(t, server), map[string]float64{"acklog_broken": 1, "acklog_leads": 1})
}
