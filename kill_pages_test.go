package main

import (
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Every broker shows on a page how it is doing (metrics.go). In the game of kill_test.go,
// somebody looks at the three pages all the time, and sees nothing else of the brokers. A
// page that does not come, a disk that does not answer, or a broker that is down: whatever
// looks wrong there is called a sign in this file.
//
// The test itself knows what is wrong, because it has done that. So it can compare. If
// something is wrong for longer than a second, there has to be a sign of it. If only one
// thing is wrong, there may be no other signs. And if nothing is wrong, there may be none.
//
// Later an alarm can go by the same signs, and wake somebody up. This is how we know that it
// rings when it has to, and only then.

const (
	pageEvery = 50 * time.Millisecond // how often somebody looks at a page
	pageLimit = time.Second           // how long it may take until something shows, or until a page comes
)

// ---- what is wrong ----

// accident is one time that the test does something to the brokers, or that the weather is bad.
type accident struct {
	name string // one of the harms, or of badWeather
}

// fault is what an accident has done to one broker, or to the way from one broker to another.
type fault struct {
	from  *accident
	since time.Time // when it has begun
	over  time.Time // when it has ended; zero as long as it goes on
}

func (f fault) goesOn() bool { return !f.since.IsZero() && f.over.IsZero() }

// faults is what is wrong with every broker, or what was wrong last.
type faults struct {
	mu      sync.Mutex
	out     [3]fault    // it was killed, or it is frozen
	newDisk [3]fault    // it has lost its disk, and does not have everything again
	hangs   [3]fault    // its disk hangs
	slow    [3]fault    // its disk is slow
	noWay   [3][3]fault // what the first broker sends to the second one gets lost
}

// begins notes that something is wrong from now on.
func (all *faults) begins(f *fault, from *accident) {
	all.mu.Lock()
	defer all.mu.Unlock()
	if !f.goesOn() {
		*f = fault{from: from, since: time.Now()}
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

// weather notes what the weather is like now.
func (all *faults) weather(from *accident, now []weather) {
	note := func(f *fault, isWrong bool) {
		if isWrong {
			all.begins(f, from)
		} else {
			all.ends(f)
		}
	}
	for i, w := range now {
		note(&all.hangs[i], w.DiskHangs)
		note(&all.slow[i], w.SlowSyncs >= slowDisk)
		for j := range now {
			note(&all.noWay[i][j], slices.Contains(w.NoWayTo, j+1))
		}
	}
}

// wellSince returns since when a broker itself is well, whatever may be wrong around it. If
// it is not, isWell is false.
func (all *faults) wellSince(i int) (since time.Time, isWell bool) {
	for _, f := range []fault{all.out[i], all.hangs[i], all.slow[i]} {
		if f.goesOn() {
			return since, false
		}
		since = latest(since, f.over)
	}
	return since, true
}

// nobodyCanLead says whether two of the brokers cannot do anything: their programs do not run, or
// they are stuck because their disks hang. Then the third one cannot lead either. why says since
// when all of them had to know that.
func (all *faults) nobodyCanLead(stuck [3]fault) (why cause, isSo bool) {
	cannot := 0
	for i := range all.out {
		since, isWell := all.wellSince(i)
		switch {
		case all.out[i].goesOn():
			cannot++
			why.accident, since = all.out[i].from, all.out[i].since
		case stuck[i].goesOn():
			cannot++
			why.accident, since = stuck[i].from, latest(stuck[i].since, all.out[i].over)
		case !isWell:
			return cause{}, false // its disk is slow, so it needs a while for everything, or it hangs, and nobody has noticed yet
		}
		why.since = latest(why.since, since)
	}
	return why, cannot >= 2
}

func latest(times ...time.Time) time.Time {
	return slices.MaxFunc(times, time.Time.Compare)
}

// aWhile is how long something bad goes on. Mostly that is short. But now and then it is long
// enough that it has to be on the pages.
func aWhile(usual time.Duration) time.Duration {
	if rand.IntN(5) == 0 {
		return pageLimit + rand.N(time.Second)
	}
	return rand.N(usual)
}

// ---- the pages ----

// reading is what was on the page of a broker.
type reading struct {
	asked, got time.Time
	page       map[string]float64 // nil if nothing came
	leadsSince time.Time          // if it says that it leads: since when, without a break
	knowsSince time.Time          // if it says who leads: since when, without a break
	waitsSince time.Time          // if it waits for its disk: since when
	syncTime   float64            // how long its disk took to confirm something lately, in seconds; 0 if there was nothing
}

// pages is what somebody has seen who looks at them.
type pages struct {
	addresses []string
	now       [3]atomic.Pointer[reading] // the last reading of every page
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
	var before []*reading           // those of the last half second, since the broker was started
	var lastPage, lastLog time.Time // when a page has come for the last time, and when we have looked into the log instead
	for !isClosed(stop) {
		time.Sleep(pageEvery)
		r := g.readPage(client, i)
		if r.page == nil {
			g.pages.now[i].Store(r)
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

		for len(before) > 0 && (r.asked.Sub(before[0].asked) > 600*time.Millisecond || before[0].page[startedAt] != r.page[startedAt]) {
			before = before[1:]
		}
		if r.page["acklog_leads"] == 1 {
			r.leadsSince = r.got
		}
		if r.page["acklog_leader"] != -1 {
			r.knowsSince = r.got
		}
		if seconds := r.page["acklog_disk_waiting_seconds"]; seconds > 0 {
			r.waitsSince = r.got.Add(-time.Duration(seconds * float64(time.Second)))
		}
		if len(before) > 0 {
			first, last := before[0].page, before[len(before)-1]
			if r.page["acklog_leads"] == 1 && last.page["acklog_leads"] == 1 && last.page["acklog_term"] == r.page["acklog_term"] {
				r.leadsSince = last.leadsSince
			}
			if r.page["acklog_leader"] != -1 && last.page["acklog_leader"] != -1 {
				r.knowsSince = last.knowsSince
			}
			if syncs := r.page["acklog_disk_sync_seconds_count"] - first["acklog_disk_sync_seconds_count"]; syncs > 0 {
				r.syncTime = (r.page["acklog_disk_sync_seconds_sum"] - first["acklog_disk_sync_seconds_sum"]) / syncs
			}
			g.report.check("true numbers", last.asked, r.got, g.canBeTrue(i, last.page, r.page))
		}
		before = append(before, r)
		g.pages.now[i].Store(r)
	}
}

const startedAt = "process_start_time_seconds"

// look returns the last reading of every page.
func (g *killGame) look() (pages [3]*reading) {
	for i := range pages {
		if pages[i] = g.pages.now[i].Load(); pages[i] == nil {
			pages[i] = &reading{} // nobody has looked yet
		}
	}
	return pages
}

// ---- the signs ----

// sign is something that looks wrong on the pages.
type sign struct {
	kind   string // one of the signKinds
	broker int    // which broker it is about, counted from 0
	other  int    // for doesNotReach: the one that it does not reach
}

const (
	noPage        = "a broker shows no page"
	nobodyLeads   = "nobody leads"
	knowsNoLeader = "a broker does not know who leads"
	isDown        = "a broker is down, says the leader"
	doesNotReach  = "a broker does not reach another one"
	diskHangs     = "a disk hangs"
	diskIsSlow    = "a disk is slow"
	isBehind      = "a broker is up, but does not keep up, says the leader"
	diskIsNew     = "a broker has a new disk"
	twoLead       = "two brokers lead" // nobody does that on purpose, but it may not stay like that
)

// signKinds are the signs of what this test does to the brokers, and how somebody can tell. They
// are in the report.
var signKinds = []struct{ name, numbers string }{
	{noPage, "nothing, it does not come"},
	{nobodyLeads, "`acklog_leads` is 1 nowhere"},
	{knowsNoLeader, "`acklog_leader` is -1, or it is not the one that leads"},
	{isDown, "`acklog_follower_up` is 0"},
	{isBehind, "`acklog_follower_in_sync` is 0, and `acklog_follower_up` is 1"},
	{doesNotReach, "`acklog_reaches` is 0"},
	{diskHangs, "`acklog_disk_waiting_seconds` is longer than ten ticks"},
	{diskIsSlow, "`acklog_disk_sync_seconds` says that one wait takes 27 ms or longer, on average"},
	{diskIsNew, "`acklog_votes` is 0"},
}

const (
	killTick   = 2 * testTick             // how long a tick is for the brokers in this game
	hangingFor = electionTicks * killTick // whoever waits for its disk for so long has one that hangs
	slowDisk   = 30 * time.Millisecond    // and with so long for every sync it is slow
)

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

// signs returns everything that looks wrong on the pages.
func signs(pages [3]*reading) (list []sign) {
	say := func(isWrong bool, kind string, broker, other int) {
		if isWrong {
			list = append(list, sign{kind, broker, other})
		}
	}
	leader, leaders := leaderOn(pages), 0
	for i, r := range pages {
		if r.page == nil {
			say(true, noPage, i, 0)
			continue
		}
		if r.page["acklog_leads"] == 1 {
			leaders++
		}
		goesBy := int(r.page["acklog_leader"]) - 1 // -2 if it does not know
		say(goesBy < 0 || leader >= 0 && goesBy != leader, knowsNoLeader, i, 0)
		say(r.page["acklog_disk_waiting_seconds"] > hangingFor.Seconds(), diskHangs, i, 0)
		say(r.syncTime > slowDisk.Seconds()*0.9, diskIsSlow, i, 0)
		say(r.page["acklog_votes"] == 0, diskIsNew, i, 0)
		for j := range pages {
			if reaches, found := r.page[aboutBroker("reaches", j)]; found {
				say(reaches == 0, doesNotReach, i, j)
			}
		}
	}
	say(leaders > 1, twoLead, 0, 0)
	if leader < 0 {
		say(true, nobodyLeads, 0, 0)
		return list
	}
	for j := range pages {
		if up, found := pages[leader].page[aboutBroker("follower_up", j)]; found {
			say(up == 0, isDown, j, 0)
			say(up == 1 && pages[leader].page[aboutBroker("follower_in_sync", j)] == 0, isBehind, j, 0)
		}
	}
	return list
}

// ---- which signs there have to be ----

// cause is why a sign has to be there.
type cause struct {
	accident *accident
	since    time.Time // since when it could be seen
}

// causes goes through everything that is wrong, and returns the signs that there have to be.
// It only looks at the pages to see who leads, and which of them are there at all.
//
// A broker that was frozen, or has a slow disk, does not know everything at once. So what
// it has to say about others counts from the moment when it is well itself. And when a broker
// goes on after it was frozen, some of what it had to say before may still arrive. So what the
// others have to say about it counts from that moment, too.
func (g *killGame) causes(pages [3]*reading) map[sign]cause {
	all := &g.faults
	all.mu.Lock()
	defer all.mu.Unlock()
	leader := leaderOn(pages)

	// When the disk of a broker hangs, the others notice as soon as the broker has something to
	// store. Then it is stuck, and seems to be down. But if it is getting a copy at that moment,
	// only the copy is stuck. The broker still answers, and seems to fall behind.
	var stuck, copyStuck [3]fault
	for i, r := range pages {
		f := all.hangs[i]
		if !f.goesOn() || r.waitsSince.IsZero() {
			continue
		}
		f.since = latest(f.since, r.waitsSince)
		if leader >= 0 && pages[leader].page[aboutBroker("follower_up", i)] == 1 && pages[leader].page[aboutBroker("follower_in_sync", i)] == 0 {
			copyStuck[i] = f
		} else {
			stuck[i] = f
		}
	}

	list := make(map[sign]cause)
	// has notes a sign if one of these faults goes on. It takes the one that has begun first.
	has := func(s sign, from time.Time, faults ...fault) {
		for _, f := range faults {
			c := cause{f.from, latest(f.since, from)}
			if known, found := list[s]; f.goesOn() && (!found || c.since.Before(known.since)) {
				list[s] = c
			}
		}
	}

	for i, r := range pages {
		has(sign{noPage, i, 0}, time.Time{}, all.out[i])
		if r.page == nil || all.out[i].goesOn() {
			continue // it cannot say anything, or what it has said is old
		}
		runsSince := all.out[i].over
		if r.page["acklog_leader"] != -1 {
			has(sign{diskHangs, i, 0}, latest(runsSince, r.knowsSince), all.hangs[i]) // without a leader there is nothing to store
		}
		if r.syncTime > 0 {
			has(sign{diskIsSlow, i, 0}, runsSince, all.slow[i])
		}
		if r.asked.After(all.newDisk[i].since) {
			has(sign{diskIsNew, i, 0}, runsSince, all.newDisk[i])
		}
		for j := range pages {
			if j != i {
				has(sign{doesNotReach, i, j}, latest(runsSince, all.out[j].over), all.out[j], all.noWay[i][j], all.noWay[j][i])
			}
		}
		if wellSince, isWell := all.wellSince(i); isWell && leader >= 0 && leader != i {
			from := latest(wellSince, pages[leader].leadsSince)
			has(sign{knowsNoLeader, i, 0}, from, all.noWay[leader][i])
			// If only the other way is blocked, the leader's messages arrive for a while. But
			// it hears nothing back, so it gives up the connection. And a new one takes both ways.
			back := all.noWay[i][leader]
			has(sign{knowsNoLeader, i, 0}, latest(from, back.since.Add(quietTicks*killTick)), back)
		}
	}
	if why, isSo := all.nobodyCanLead(stuck); isSo {
		list[sign{nobodyLeads, 0, 0}] = why
	}
	if leader >= 0 {
		if wellSince, isWell := all.wellSince(leader); isWell {
			for j := range pages {
				if j != leader {
					has(sign{isDown, j, 0}, latest(wellSince, all.out[j].over), all.out[j], stuck[j], all.noWay[leader][j], all.noWay[j][leader])
					has(sign{isBehind, j, 0}, wellSince, copyStuck[j])
				}
			}
		}
	}
	return list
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
	g.working.Add(1)
	go func() {
		defer g.working.Done()
		g.watchPages(stop)
	}()
}

// watchPages compares the pages with what is wrong, all the time.
func (g *killGame) watchPages(stop chan struct{}) {
	type oneCase struct {
		sign     sign
		accident *accident
	}
	after := make(map[oneCase]time.Duration) // how long it took until somebody could see the sign for the first time
	noted := make(map[oneCase]bool)          // what is in the report: that the sign was there, or that it was not
	for !isClosed(stop) {
		time.Sleep(pageEvery)
		pages := g.look()
		g.noteNewDisks()
		there, now := signs(pages), time.Now()
		for s, why := range g.causes(pages) {
			c, isThere, soFar := oneCase{s, why.accident}, slices.Contains(there, s), now.Sub(why.since)
			if _, found := after[c]; isThere && !found {
				after[c] = soFar
			}
			if soFar < pageLimit && s.kind != diskIsNew {
				continue // it may take a moment
			}
			if said, found := noted[c]; found && said == isThere {
				continue
			}
			noted[c] = isThere
			problem := ""
			if isThere {
				g.report.showed(why.accident, s.kind, after[c])
			} else {
				problem = fmt.Sprintf("%s for %.1f seconds now, and there is no sign of it: %v. The pages say:%s",
					why.accident.name, soFar.Seconds(), s, inShortPages(pages))
			}
			g.report.check("it shows", why.since, now, problem)
		}
	}
}

// noteNewDisks looks whether the brokers that have lost their disks have everything again. The
// log of a broker says so.
func (g *killGame) noteNewDisks() {
	for i := range g.addresses {
		g.faults.mu.Lock()
		if newDisk := &g.faults.newDisk[i]; newDisk.goesOn() && !g.isNewcomer(i) {
			newDisk.over = time.Now()
		}
		g.faults.mu.Unlock()
	}
}

// pagesAreRight waits until there is a sign for everything that is wrong now, and no other one.
// If nothing is wrong, that means that all looks well. began is when it has begun, and limit is
// how long that may take.
func (g *killGame) pagesAreRight(promise, while string, began time.Time, limit time.Duration) {
	for {
		pages := g.look()
		there, causes := signs(pages), g.causes(pages)
		isRight := len(there) == len(causes)
		for _, s := range there {
			_, hasCause := causes[s]
			isRight = isRight && hasCause
		}
		if isRight {
			g.report.checkAlone(promise, while, "")
			return
		}
		if time.Since(began) > limit {
			g.report.checkAlone(promise, while, fmt.Sprintf("this was wrong for %.1f seconds: %s. There have to be these signs of it: %v. And there are these: %v. The pages say:%s",
				time.Since(began).Seconds(), while, slices.Collect(maps.Keys(causes)), there, inShortPages(pages)))
			return
		}
		time.Sleep(pageEvery)
	}
}

func (s sign) String() string {
	switch s.kind {
	case nobodyLeads, twoLead:
		return s.kind
	case doesNotReach:
		return fmt.Sprintf("%s (%d and %d)", s.kind, s.broker+1, s.other+1)
	}
	return fmt.Sprintf("%s (%d)", s.kind, s.broker+1)
}

// inShortPages returns the numbers that the signs go by.
func inShortPages(pages [3]*reading) string {
	var text strings.Builder
	for i, r := range pages {
		fmt.Fprintf(&text, " broker %d, %.2f seconds ago:", i+1, time.Since(r.got).Seconds())
		if r.page == nil {
			text.WriteString(" nothing.")
			continue
		}
		for _, name := range []string{"leads", "leader", "term", "votes", "changes_total", "disk_waiting_seconds"} {
			fmt.Fprintf(&text, " %s %v,", name, r.page["acklog_"+name])
		}
		for j := range pages {
			for _, name := range []string{"reaches", "follower_up", "follower_in_sync", "follower_behind_changes"} {
				if value, found := r.page[aboutBroker(name, j)]; found {
					fmt.Fprintf(&text, " %s %d: %v,", name, j+1, value)
				}
			}
		}
		fmt.Fprintf(&text, " a sync takes %.3f.", r.syncTime)
	}
	return text.String()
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
