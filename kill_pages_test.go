package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Every broker shows on a page how it is doing (metrics.go). In the game of kill_test.go,
// somebody reads the three pages all the time. They have to come, whatever is wrong with the
// brokers, and the numbers on them have to be true.

const (
	pageEvery = 50 * time.Millisecond // how often somebody looks at a page
	pageLimit = time.Second           // how long it may take until it comes
)

// ---- what is wrong ----

// fault is something that the test has done to a broker.
type fault struct {
	since time.Time // when it has begun
	over  time.Time // when it has ended; zero as long as it goes on
}

func (f fault) goesOn() bool { return !f.since.IsZero() && f.over.IsZero() }

// faults is what is wrong with every broker, or what was wrong last.
type faults struct {
	mu  sync.Mutex
	out [3]fault // it was killed, or it is frozen
}

// begins notes that something is wrong from now on.
func (all *faults) begins(f *fault) {
	all.mu.Lock()
	defer all.mu.Unlock()
	if !f.goesOn() {
		*f = fault{since: time.Now()}
	}
}

// ends notes that something is not wrong any more. It is called a moment before that. So
// whatever still goes on in the list, really does.
func (all *faults) ends(f *fault) {
	all.mu.Lock()
	defer all.mu.Unlock()
	if f.goesOn() {
		f.over = time.Now()
	}
}

func latest(times ...time.Time) time.Time {
	return slices.MaxFunc(times, time.Time.Compare)
}

// ---- the pages ----

// reading is what was on the page of a broker.
type reading struct {
	asked, got time.Time
	page       map[string]float64 // nil if nothing came
}

// pages is what somebody needs who looks at them.
type pages struct {
	addresses []string
}

// readPage reads the page of a broker once.
func (g *killGame) readPage(client *http.Client, i int) *reading {
	r := &reading{asked: time.Now()}
	var text []byte
	response, err := client.Get("http://" + g.pages.addresses[i] + "/metrics")
	if err == nil {
		text, err = io.ReadAll(response.Body)
		response.Body.Close()
	}
	r.got = time.Now()
	if err != nil {
		return r
	}
	r.page = make(map[string]float64)
	for line := range strings.Lines(string(text)) {
		if at := strings.LastIndexByte(line, ' '); line[0] != '#' {
			r.page[line[:at]], _ = strconv.ParseFloat(strings.TrimSpace(line[at:]), 64)
		}
	}
	return r
}

// readPages reads the page of a broker again and again.
func (g *killGame) readPages(i int, stop chan struct{}) {
	client := &http.Client{Timeout: pageLimit / 4}
	var before *reading             // the one before this
	var lastPage, lastLog time.Time // when a page has come for the last time, and when we have looked into the log instead
	for !isClosed(stop) {
		time.Sleep(pageEvery)
		r := g.readPage(client, i)
		if r.page == nil {
			before = nil
			g.faults.mu.Lock()
			out := g.faults.out[i]
			g.faults.mu.Unlock()
			if out.goesOn() || r.got.Sub(latest(out.over, lastPage, lastLog)) < pageLimit {
				continue
			}
			// When a broker has only just been started, it can take a while until its page is
			// there. But if it has given up, the page never comes.
			if lastLog = r.got; g.staysUp(i) && lastPage.After(out.over) {
				g.report.check("the page", lastPage, r.got, fmt.Sprintf("the page of broker %d has not come for %.1f seconds, and its program runs", i+1, r.got.Sub(lastPage).Seconds()))
			}
			continue
		}
		lastPage = r.asked
		g.report.check("the page", r.asked, r.got, "")

		if before != nil && before.page[startedAt] == r.page[startedAt] {
			g.report.check("true numbers", before.asked, r.got, g.canBeTrue(i, before.page, r.page))
		}
		before = r
	}
}

const startedAt = "process_start_time_seconds"

func aboutBroker(number string, j int) string {
	return fmt.Sprintf(`acklog_%s{broker="%d"}`, number, j+1)
}

// leaderOn returns the broker that leads, going by the pages, or nobody. If two of them say
// that they do, one has not heard yet that it is over. That is the one with the older term.
func leaderOn(pages [3]*reading) int {
	leader, term := int(nobody), 0.0
	for i, r := range pages {
		if now := r.page["acklog_term"]; now > term {
			leader, term = int(nobody), now
			if r.page["acklog_leads"] == 1 {
				leader = i
			}
		} else if now == term && r.page["acklog_leads"] == 1 {
			leader = i
		}
	}
	return leader
}

// lookAtPages lets somebody look at all pages, until stop is closed.
func (g *killGame) lookAtPages(stop chan struct{}) {
	for i := range g.addresses {
		g.working.Add(1)
		go func() {
			defer g.working.Done()
			g.readPages(i, stop)
		}()
	}
}

// ---- true numbers ----

// canBeTrue looks at a page, and at the one that came before it from the same broker, which was
// not started again in between. If they cannot both be true, it says why.
func (g *killGame) canBeTrue(i int, before, now map[string]float64) (problem string) {
	// What only counts does not become less. But for the share groups, every leader begins anew.
	for name, value := range now {
		if value < before[name] && onlyGoesUp.MatchString(name) &&
			!(strings.HasPrefix(name, "acklog_share_") && now["acklog_term"] != before["acklog_term"]) {
			problem = fmt.Sprintf("broker %d said that %s is %v, and then %v", i+1, name, before[name], value)
		}
	}

	// In every term there is one leader at most, and everybody names the same one.
	if leader, term := now["acklog_leader"], now["acklog_term"]; leader != -1 {
		g.mu.Lock()
		if known, found := g.leaders[term]; found && known != leader {
			problem = fmt.Sprintf("broker %d says that broker %v leads in term %v, and somebody has said that it is broker %v", i+1, leader, term, known)
		}
		g.leaders[term] = leader
		g.mu.Unlock()
	}

	// Only the leader looks after the groups. And every message that it has handed out has a
	// result, or somebody has it right now.
	for partition := range killPartitions {
		about := fmt.Sprintf(`{group="%s",topic="%s",partition="%d"`, g.jobs.group, g.jobs.topic, partition)
		deliveries, found := now["acklog_share_deliveries_total"+about+"}"]
		if found && now["acklog_leads"] == 0 {
			problem = fmt.Sprintf("broker %d does not lead, and says something about a share group", i+1)
		}
		sum := now["acklog_share_in_flight"+about+"}"]
		for _, result := range resultNames {
			sum += now["acklog_share_results_total"+about+`,result="`+result+`"}`]
		}
		if deliveries != sum {
			problem = fmt.Sprintf("broker %d has handed out %v messages, it says, and %v of them have a result or are still out", i+1, deliveries, sum)
		}
	}
	return problem
}

// numbersInTheEnd is called at the end of the game, when nobody does anything any more. Soon the
// pages have to say what the clients know, and what is in the files. ends is how many messages
// there are.
func (g *killGame) numbersInTheEnd(ends [killPartitions]int64) {
	client := &http.Client{Timeout: pageLimit}
	began := time.Now()
	problem := g.compareNumbers(client, ends)
	for problem != "" && time.Since(began) < 10*time.Second {
		time.Sleep(pageEvery)
		problem = g.compareNumbers(client, ends)
	}
	g.report.check("true numbers", began, time.Now(), problem)
}

// compareNumbers reads all pages once. It returns a number that is not right, if there is one.
func (g *killGame) compareNumbers(client *http.Client, ends [killPartitions]int64) (problem string) {
	var pages [3]*reading
	for i := range pages {
		pages[i] = g.readPage(client, i)
	}
	leader := leaderOn(pages)
	if leader < 0 {
		return "in the end the pages say that nobody leads"
	}
	for i, r := range pages {
		want := map[string]float64{
			"acklog_changes_total": pages[leader].page["acklog_changes_total"],
			"acklog_journal_bytes": float64(g.journalLength(i)),
		}
		for partition, end := range ends {
			at := fmt.Sprintf(`topic="orders",partition="%d"}`, partition)
			want["acklog_topic_messages_total{"+at] = float64(end)
			want["acklog_topic_bytes{"+at] = float64(len(g.contentsOf(i, partition)))
			if i == leader {
				want[`acklog_share_lag{group="workers",`+at] = 0 // they have finished everything, see takeJobsFrom
				want[`acklog_share_in_flight{group="workers",`+at] = 0
			}
		}
		if i == leader {
			want[`acklog_group_lag{group="`+killGroup+`",topic="orders",partition="0"}`] = float64(max(0, ends[0]-g.committed.Load()))
			want[`acklog_share_lag{group="early-birds",topic="old-orders",partition="0"}`] = 0
			for j := range pages {
				if j != leader {
					want[aboutBroker("follower_behind_changes", j)] = 0
				}
			}
		}
		for name, value := range want {
			if got, found := r.page[name]; !found || got != value {
				problem = fmt.Sprintf("in the end %s is %v on the page of broker %d (it is there: %t), and it has to be %v", name, got, i+1, found, value)
			}
		}
	}
	return problem
}

// journalLength returns how long the file of the journal is that a broker writes to now.
func (g *killGame) journalLength(i int) int64 {
	paths, _ := filepath.Glob(filepath.Join(g.dataDir(i), journalFilePrefix+"*"))
	if len(paths) == 0 {
		return -1
	}
	info, err := os.Stat(slices.Max(paths)) // their names are numbers, and they go up
	if err != nil {
		return -1
	}
	return info.Size()
}
