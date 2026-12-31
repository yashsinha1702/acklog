package main

import (
	"flag"
	"fmt"
	"maps"
	"math/bits"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestBrokersThatAreKilled lets brokers break down while clients work with them.
// In this file it keeps a record of what it has checked, and of what was wrong with
// the brokers at that moment. From that it can write a report. The report says what
// was tested, and also what was not, because that is easy to forget.

var reportFile = flag.String("report", "", "the file that TestBrokersThatAreKilled writes its report to")

// promise is something that one can rely on, whatever happens to the brokers. Most of them are
// for clients, and the last four are for somebody who has to look after the brokers.
type promise struct {
	name  string // for the tables
	text  string
	while []string // what can be wrong when it is checked; if there is no list, it can be anything
}

var promises = []promise{
	{name: "stored", text: "A message that a client was told is stored is there in the end, in the place that the client was told, and behind the older messages of the same producer."},
	{name: "once", while: slices.Concat(harms, badWeather), text: "A producer that numbers its messages can send one again when it gets no answer. It is stored once, and the broker does not lose count."},
	{name: "same for all", text: "What a client has read in some place is still there in the end. Nobody has seen anything else there, whichever broker they asked."},
	{name: "topics", text: "A topic that a client was told is created stays, and keeps its ID."},
	{name: "producer IDs", text: "No two producers get the same ID."},
	{name: "up to date", text: "Whoever asks how far a consumer group has got, or where a partition ends, gets an answer that knows about everything that was stored before."},
	{name: "one at a time", text: "In a share group, a message is locked for one consumer at a time, until that one is done with it, gives it back, takes too long or is gone, or until another broker begins to lead. Every time that it is handed out has a number of its own: the first time, the second time, and so on."},
	{name: "done is done", text: "When a consumer of a share group was told that its message is done, nobody in that group gets the message again."},
	{name: "nobody forgotten", text: "A share group hands out every message until a consumer is done with it, or it was out five times. It is never handed out a sixth time."},
	{name: "too late", text: "When a consumer has lost the lock of a message, it has no say in what becomes of it."},
	{name: "one owner", text: "In a consumer group, a partition belongs to one member at a time. A member has it until it gives it back, or hears that something has changed, or cannot reach the group for as long as its session timeout. After that it cannot note any more how far the group has got. And whenever the partitions are shared out, that has a higher number than before."},
	{name: "stays up", while: slices.Concat(harms, badWeather), text: "A broker does not stop by itself. After a crash or a power cut it starts again, with what its disk has."},
	{name: "goes on", while: []string{nothing}, text: "When nothing is wrong any more, every client can go on within 5 seconds."},
	{name: "without one", while: outOfOrder, text: "Two of three brokers are enough. When one of them is killed, stands still, is cut off, or its disk hangs, every client can go on within 5 seconds, while that one is still out of order. The same goes for two brokers that cannot reach each other."},
	{name: "hangs up", while: outOfOrder[4:], text: "A broker that cannot reach another one, or whose disk hangs, does not keep anybody waiting. Whoever asks it for something gets an answer within 5 seconds, or it hangs up, so that they look for another broker."},
	{name: "same copies", while: []string{nothing}, text: "When nothing is wrong any more, every broker has all messages within 10 seconds, and they are the same everywhere. That goes for one that was away or has lost its disk, too. And it votes again then."},
	{name: "the page", text: "A broker shows a page with numbers that say how it is doing. As long as its program runs, the page comes within a second, whatever is wrong with the broker."},
	{name: "it shows", while: slices.Concat(harms, badWeather), text: "What is wrong with a broker for longer than a second can be seen on the pages. If only one thing is wrong, nothing else looks wrong there."},
	{name: "all is well", while: []string{nothing}, text: "When nothing is wrong any more, nothing looks wrong on the pages after 10 seconds."},
	{name: "true numbers", text: "The numbers on the pages fit together, and in the end they are what the clients know."},
}

// Some promises are about what happens when one broker is out of order, or the way between two
// of them, and nothing else is wrong. In the last six of these cases its program runs, so it
// can still say something to its clients.
var outOfOrder = []string{
	"the leader is killed",
	"another broker is killed",
	"the leader is frozen",
	"another broker is frozen",
	"the leader has a disk that hangs",
	"another broker has a disk that hangs",
	"the leader is cut off",
	"another broker is cut off",
	"two brokers cannot reach each other",
	"one broker does not hear another one",
}

// nothing is the name of the row for when nothing was wrong.
const nothing = "nothing"

// These things are done to the brokers in the game.
var harms = []string{
	"the leader is killed",
	"another broker is killed",
	"two brokers are killed, one after the other",
	"the leader is frozen",
	"another broker is frozen",
	"the leader loses its power",
	"another broker loses its power",
	"all brokers lose their power",
	"the leader loses its disk",
	"another broker loses its disk",
	"a broker loses its disk, and the leader is killed",
}

// And this is the weather that they have to live with meanwhile.
var badWeather = []string{
	"the leader has a disk that hangs",
	"another broker has a disk that hangs",
	"the disks of all brokers hang",
	"all disks are slow",
	"the leader is cut off",
	"another broker is cut off",
	"two brokers cannot reach each other",
	"one broker does not hear another one",
	"many connections are broken",
}

// These things should come up in the game by themselves.
var situations = []string{
	"another broker began to lead",
	"a client got no answer",
	"a client was told that this broker does not lead",
	"a message was sent more than once",
	"a file lost its end in a power cut, because the disk had not confirmed it",
	"a broker noticed that its disk hangs",
	"a broker got a copy of everything",
	"a broker did not get its copy to the end, and had to try again",
	"a message was handed out for the fifth time",
	"a message was given up on after five times",
	"a consumer was too late, and nobody listened to it any more",
	"a consumer was gone, with messages in its hands",
	"a share group was done with everything, and asked again",
	"the partitions of a consumer group were shared out, and a member has got its own ones",
	"another broker began to lead, and a member of a consumer group kept its partitions",
	"a member left its group, or was gone without a word",
	"a member was too late, and had lost its partitions",
}

// notHere is what this game cannot test.
var notHere = []string{
	"**Three computers.** All brokers ran on one. They had the same clock, and the network between them was as good as the test let it be.",
	"**A real power cut.** The test takes away what the pretended disk had not confirmed. A real disk may have surprises of its own.",
	"**A disk that lies.** Here a disk hangs, is slow, or is gone. It never forgets what it has confirmed, and it never changes anything by itself.",
	"**Real clients.** These are clients of the test, and each of them waits for one answer before it sends the next message. `compat/failover_*` breaks brokers while three real clients work with them, but only a few dozen times.",
	"**Big messages, and a lot of them.** The messages have about 25 bytes, and in the end all of them fit into the memory many times.",
	"**Two versions at the same time**, as when brokers get a new version one by one.",
	"**Other numbers of brokers** than three.",
	"**Accidents that need many steps in the right order.** Some mistakes in a broker only do harm if one thing after another goes wrong, each at just the wrong moment. This test only sees what chance brings. The rules by which the brokers agree have tests of their own, and those go through every order (`raft_every_test.go`).",
	"**Somebody who means harm.** There are no passwords.",
}

// ---- keeping the record ----

// The record goes by slots of a hundredth of a second.
const slotTime = 10 * time.Millisecond

// near is how many slots later something can go wrong and still count for a check:
// a tenth of a second. If a message was stored an hour before the leader is killed,
// that says nothing. If it was stored a moment before, it does.
const near = 10

// span is a stretch of time, in slots.
type span struct {
	what     string // which promise was checked, or what was wrong
	from, to int
}

// pair is a cell in one of the tables.
type pair struct{ row, column string }

type report struct {
	t     *testing.T
	began time.Time

	mu       sync.Mutex
	checks   []span                     // when which promise was checked
	alone    map[pair]int               // how often a promise was checked while only this was wrong
	troubles []span                     // when something was wrong
	signs    map[*accident][]string     // what looked wrong on the pages because of an accident
	soon     map[string][]time.Duration // for every such sign, how long it took until somebody could see it
	counts   map[string]int             // how often anything has come up
	problems []string                   // what went wrong
	longest  map[string]time.Duration   // for some promises, the longest time that a client had to wait
}

func newReport(t *testing.T) *report {
	return &report{t: t, began: time.Now(), alone: make(map[pair]int), signs: make(map[*accident][]string), soon: make(map[string][]time.Duration),
		counts: make(map[string]int), longest: make(map[string]time.Duration)}
}

func (r *report) slot(at time.Time) int { return int(at.Sub(r.began) / slotTime) }

// check notes that a promise was checked. What it was checked on has happened between
// from and to. If the promise was broken, problem says how.
func (r *report) check(name string, from, to time.Time, problem string) {
	r.t.Helper()
	r.mu.Lock()
	r.checks = append(r.checks, span{name, r.slot(from), r.slot(to)})
	r.mu.Unlock()
	if problem != "" {
		r.wentWrong("**%s:** %s", name, problem)
	}
}

// checkAlone notes that a promise was checked while only one thing was wrong, or nothing.
func (r *report) checkAlone(name, while, problem string) {
	r.t.Helper()
	r.mu.Lock()
	r.alone[pair{while, name}]++
	r.mu.Unlock()
	if problem != "" {
		r.wentWrong("**%s:** %s", name, problem)
	}
}

// wentWrong notes that something is not as it should be. The test has failed then.
func (r *report) wentWrong(format string, a ...any) {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	problem := fmt.Sprintf(format, a...)
	r.problems = append(r.problems, fmt.Sprintf("%s (after %.1f seconds)", problem, time.Since(r.began).Seconds()))
	r.t.Error(strings.ReplaceAll(problem, "**", ""))
}

// trouble notes that something is wrong, until the function is called that it returns.
func (r *report) trouble(what string) (over func()) {
	if !slices.Contains(harms, what) && !slices.Contains(badWeather, what) {
		panic("this is not in the lists: " + what)
	}
	from := time.Now()
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.troubles = append(r.troubles, span{what, r.slot(from), r.slot(time.Now())})
		r.counts[what]++
	}
}

// count notes that something has come up a number of times.
func (r *report) count(what string, times int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counts[what] += times
}

// waited notes how long a client had to wait.
func (r *report) waited(promise string, took time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.longest[promise] = max(r.longest[promise], took)
}

// showed notes that there was a sign of an accident on the pages, and after how long.
func (r *report) showed(what *accident, sign string, after time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Contains(r.signs[what], sign) {
		r.signs[what] = append(r.signs[what], sign)
	}
	r.soon[sign] = append(r.soon[sign], after)
}

// write is called in the end. It writes the report. In five minutes everything should come
// up that is in the lists, so write looks at that, too. In a shorter test some of it may
// be missing.
func (r *report) write() {
	if *killTime >= 5*time.Minute && !r.t.Failed() {
		for _, what := range slices.Concat(harms, badWeather, situations) {
			if r.counts[what] == 0 {
				r.wentWrong("this never came up, so the test does not mean much: %s", what)
			}
		}
	}
	text := r.text(*killTime)
	r.t.Logf("the report:\n%s", text)
	if *reportFile != "" {
		if err := os.WriteFile(*reportFile, []byte(text), 0o644); err != nil {
			r.t.Error(err)
		}
	}
}

// ---- making sense of it ----

// wrongAt says for every slot what was wrong then. There is one bit for everything in
// harms and badWeather.
func (r *report) wrongAt() []uint32 {
	all := slices.Concat(harms, badWeather)
	wrong := make([]uint32, r.slot(time.Now())+1)
	for _, t := range r.troubles {
		for i := t.from; i <= t.to; i++ {
			wrong[i] |= 1 << slices.Index(all, t.what)
		}
	}
	return wrong
}

// during returns everything that was wrong in a stretch of time, or a moment later.
func during(wrong []uint32, s span) (bits uint32) {
	for i := s.from; i <= s.to+near && i < len(wrong); i++ {
		bits |= wrong[i]
	}
	return bits
}

// checksWhile counts how often every promise was checked while something was wrong.
func (r *report) checksWhile() map[pair]int {
	all, wrong := slices.Concat(harms, badWeather), r.wrongAt()
	cells := maps.Clone(r.alone)
	for _, c := range r.checks {
		now := during(wrong, c)
		if now == 0 {
			cells[pair{nothing, c.what}]++
		}
		for ; now != 0; now &= now - 1 {
			cells[pair{all[bits.TrailingZeros32(now)], c.what}]++
		}
	}
	return cells
}

// harmsWhile counts how often something was done to the brokers in bad weather.
func (r *report) harmsWhile() map[pair]int {
	wrong := r.wrongAt()
	cells := make(map[pair]int)
	for _, t := range r.troubles {
		if !slices.Contains(harms, t.what) {
			continue
		}
		for weather := during(wrong, t) >> len(harms); weather != 0; weather &= weather - 1 {
			cells[pair{t.what, badWeather[bits.TrailingZeros32(weather)]}]++
		}
	}
	return cells
}

// ---- writing it down ----

// grouped writes a number the way it is easy to read: 1,234,567.
func grouped(n int) string {
	digits := fmt.Sprint(n)
	for i := len(digits) - 3; i > 0; i -= 3 {
		digits = digits[:i] + "," + digits[i:]
	}
	return digits
}

// howOften writes a number into a table so that a zero cannot be overlooked.
func howOften(n int) string {
	if n == 0 {
		return "**never**"
	}
	return grouped(n)
}

func tableRow(cells ...string) string { return "| " + strings.Join(cells, " | ") + " |\n" }

func tableHead(cells ...string) string {
	return tableRow(cells...) + "|" + strings.Repeat("---|", len(cells)) + "\n"
}

// table writes a table with one row for everything that was wrong. For a cell with
// nothing in it, inWords says what is missing, or nothing if it has to be empty.
func (r *report) table(rows, columns []string, cells map[pair]int, inWords func(row, column string) string) (text string, missing []string) {
	text = tableHead(append([]string{"What was wrong", "How often"}, columns...)...)
	for _, row := range rows {
		line := []string{row, howOften(r.counts[row])}
		if row == nothing {
			line[1] = ""
		}
		for _, column := range columns {
			n := cells[pair{row, column}]
			cell := howOften(n)
			if n == 0 {
				if words := inWords(row, column); words != "" {
					missing = append(missing, words)
				} else {
					cell = "-"
				}
			}
			line = append(line, cell)
		}
		text += tableRow(line...)
	}
	return text, missing
}

// whatThePagesSaid writes a table of the accidents, and what looked wrong on the pages because
// of them.
func (r *report) whatThePagesSaid() (text string, missing []string) {
	head := []string{"What went on for longer than a second", "How often"}
	for _, k := range signKinds {
		head = append(head, k.name)
	}
	text = tableHead(head...)
	for _, name := range slices.Concat(harms, badWeather) {
		times, with := 0, make(map[string]int)
		for what, signs := range r.signs {
			if what.name != name {
				continue
			}
			times++
			for _, sign := range signs {
				with[sign]++
			}
		}
		line := []string{name, howOften(times)}
		for _, k := range signKinds {
			line = append(line, unless(with[k.name] == 0, grouped(with[k.name])))
		}
		text += tableRow(line...)
		if times == 0 {
			missing = append(missing, fmt.Sprintf("This never went on for longer than a second: %s.", name))
		}
	}
	return text, missing
}

// text returns the whole report.
func (r *report) text(howLong time.Duration) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var text strings.Builder
	say := func(format string, a ...any) { fmt.Fprintf(&text, format, a...) }

	version, err := exec.Command("git", "describe", "--always", "--dirty").Output()
	if err != nil {
		version = []byte("unknown")
	}
	games := ""
	if howLong > gameTime {
		games = fmt.Sprintf(", and every %s it began anew with empty brokers", shortTime(gameTime))
	}
	say(`# What was tested, and what was not

A test has written this. It lets three brokers run while clients work with them, breaks
something all the time, and checks what the broker promises. This is how to write it again:

%s
go test -run TestBrokersThatAreKilled -v -timeout 0 . -kill-time %v -report REPORT.md
%s

This one is from %s, version %s. The test went on for %s%s.
Everything ran on one computer with %d processor cores (%s, %s).

`, "```", shortTime(howLong), "```", time.Now().Format("2 Jan 2006"), strings.TrimSpace(string(version)), shortTime(howLong), games, runtime.NumCPU(), runtime.GOOS, runtime.Version())

	// The promises.
	checked := make(map[string]int)
	for _, c := range r.checks {
		checked[c.what]++
	}
	for cell, times := range r.alone {
		checked[cell.column] += times
	}
	say("## The promises\n\n")
	if !r.t.Failed() {
		say("None of the promises was broken.\n\n")
	} else {
		say("**The test has failed.** This went wrong first:\n\n")
		if len(r.problems) == 0 {
			say("- something that has to do with the test, see what it says itself\n")
		}
		for _, problem := range r.problems[:min(20, len(r.problems))] {
			say("- %s\n", problem)
		}
		say("\n")
	}
	say("%s", tableHead("", "What the broker promises", "How often it was checked"))
	var names []string
	while := make(map[string][]string) // for every promise, what can be wrong when it is checked
	for _, p := range promises {
		names = append(names, p.name)
		while[p.name] = p.while
		say("%s", tableRow("**"+p.name+"**", p.text, howOften(checked[p.name])))
	}
	say(`
The brokers in this test count the time five times as fast as usual, so elections are faster, too.
This is how long a client had to wait at most:

- **goes on:** %.1f seconds
- **without one:** %.1f seconds
- **hangs up:** %.1f seconds

`, r.longest["goes on"].Seconds(), r.longest["without one"].Seconds(), r.longest["hangs up"].Seconds())

	// What was going on meanwhile.
	say(`## What was wrong meanwhile

This is how often every promise was checked while something was wrong. It counts if that was
between the client's question and its answer, or a tenth of a second later. If several things
were wrong at once, a check counts for all of them. Some promises can only be checked when
nothing is wrong, or only one thing. For the rest of the time they have a "-".

`)
	cells, missing := r.table(slices.Concat(harms, badWeather, []string{nothing}), names, r.checksWhile(), func(row, column string) string {
		if list := while[column]; list != nil && !slices.Contains(list, row) {
			return ""
		}
		return fmt.Sprintf("**%s** was never checked while this was wrong: %s.", column, row)
	})
	say("%s\n", cells)

	// What the pages said.
	say(`## What the pages said

Every broker shows on a page how it is doing. Somebody looked at the three pages about 20
times a second, and saw nothing else of the brokers. This is how often an accident went on for
longer than a second, and in how many of these cases something looked wrong because of it. A
broker shows no page as long as its program does not run, for example.

`)
	cells, more := r.whatThePagesSaid()
	say("%s\n", cells)
	missing = append(missing, more...)
	say("This is how somebody could tell, and after how long:\n\n%s", tableHead("What looked wrong", "What the pages said", "Half of the times after", "At most after"))
	for _, k := range signKinds {
		if soon := slices.Sorted(slices.Values(r.soon[k.name])); len(soon) > 0 {
			say("%s", tableRow(k.name, k.numbers, fmt.Sprintf("%.1f seconds", soon[len(soon)/2].Seconds()), fmt.Sprintf("%.1f seconds", soon[len(soon)-1].Seconds())))
		}
	}
	say(`
Remember that the brokers count the time five times as fast here. Nothing may look wrong without
a reason, either. When only one thing was wrong, **it shows** has checked that. And when nothing
was, **all is well** has.

`)

	// What came together.
	say(`## What came together

Two bad things at once are worse than one after the other. This is how often something was
done to a broker (on the left) in what weather (at the top).

`)
	cells, more = r.table(harms, badWeather, r.harmsWhile(), func(row, column string) string {
		return fmt.Sprintf("These two never came together: %s, and %s.", row, column)
	})
	say("%s\n", cells)
	missing = append(missing, more...)

	// What came up.
	say("## What came up\n\n%s", tableHead("What has to happen now and then, or the test does not mean much", "How often"))
	for _, what := range situations {
		say("%s", tableRow(what, howOften(r.counts[what])))
		if r.counts[what] == 0 {
			missing = append(missing, "This never came up: "+what+".")
		}
	}

	// What was not tested.
	say("\n## What was not tested\n\n")
	if len(missing) == 0 {
		say("Everything in the tables above came up at least once.\n")
	} else {
		say("This is part of the test, but it did not come up this time:\n\n")
		for _, line := range missing {
			say("- %s\n", line)
		}
	}
	say("\nAnd this is what the test cannot say anything about:\n\n")
	for _, line := range notHere {
		say("- %s\n", line)
	}
	return text.String()
}

// shortTime writes 30m0s as 30m, and 1h0m0s as 1h.
func shortTime(d time.Duration) string {
	text := d.String()
	if strings.HasSuffix(text, "m0s") {
		text = strings.TrimSuffix(text, "0s")
	}
	if strings.HasSuffix(text, "h0m") {
		text = strings.TrimSuffix(text, "0m")
	}
	return text
}

// ---- does the report count right? ----

func TestWhatTheReportCounts(t *testing.T) {
	r := newReport(t)
	r.began = time.Now().Add(-10 * time.Second)
	at := func(slot int) time.Time { return r.began.Add(time.Duration(slot)*slotTime + slotTime/2) }

	// The leader is killed at 100, and it is back at 150. Meanwhile all disks are slow for
	// a moment. Two of these messages have to do with that, and two have not.
	r.troubles = []span{{"the leader is killed", 100, 150}, {"all disks are slow", 140, 145}}
	r.check("stored", at(80), at(100-near-1), "")
	r.check("stored", at(80), at(100-near), "")
	r.check("stored", at(150), at(200), "")
	r.check("stored", at(151), at(200), "")
	r.checkAlone("without one", "the leader is killed", "")

	// It is killed two times, for longer than a second. The first time, two brokers cannot
	// reach it. That is only one accident.
	first, second := &accident{"the leader is killed"}, &accident{"the leader is killed"}
	r.showed(first, noPage, 100*time.Millisecond)
	r.showed(first, doesNotReach, 200*time.Millisecond)
	r.showed(first, doesNotReach, 400*time.Millisecond)
	r.showed(second, noPage, 300*time.Millisecond)
	r.showed(second, noPage, 200*time.Millisecond)

	checks, harms := r.checksWhile(), r.harmsWhile()
	for _, want := range []struct {
		cells       map[pair]int
		row, column string
		times       int
	}{
		{checks, "the leader is killed", "stored", 2},
		{checks, "all disks are slow", "stored", 0},
		{checks, nothing, "stored", 2},
		{checks, "the leader is killed", "without one", 1},
		{harms, "the leader is killed", "all disks are slow", 1},
		{harms, "the leader is killed", "the leader is cut off", 0},
	} {
		if got := want.cells[pair{want.row, want.column}]; got != want.times {
			t.Errorf("%s, %s: %d, want %d", want.row, want.column, got, want.times)
		}
	}

	// What is missing has to be in the text, and what the pages said.
	text := r.text(time.Minute)
	for line, want := range map[string]bool{
		"**stored** was never checked while this was wrong: the leader is killed.":           false,
		"**stored** was never checked while this was wrong: all disks are slow.":             true,
		"**without one** was never checked while this was wrong: the leader is killed.":      false,
		"**without one** was never checked while this was wrong: the leader is cut off.":     true,
		"**without one** was never checked while this was wrong: all disks are slow.":        false, // it cannot be
		"These two never came together: the leader is killed, and all disks are slow.":       false,
		"These two never came together: the leader is killed, and the leader is cut off.":    true,
		"None of the promises was broken.":                                                   true,
		"| the leader is killed | 2 | 2 |  |  |  |  | 1 |  |  |  |":                          true,
		"| the leader is cut off | **never** |  |  |  |  |  |  |  |  |  |":                   true,
		"This never went on for longer than a second: the leader is killed.":                 false,
		"This never went on for longer than a second: the leader is cut off.":                true,
		"| a broker shows no page | nothing, it does not come | 0.2 seconds | 0.3 seconds |": true,
	} {
		if strings.Contains(text, line) != want {
			t.Errorf("%q is in the report: %v, want %v", line, !want, want)
		}
	}
	if got := grouped(1234567) + " " + grouped(123); got != "1,234,567 123" {
		t.Errorf("numbers look like this: %s", got)
	}
	if got := shortTime(time.Hour) + " " + shortTime(30*time.Minute) + " " + shortTime(6*time.Second); got != "1h 30m 6s" {
		t.Errorf("times look like this: %s", got)
	}
}
