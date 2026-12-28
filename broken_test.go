package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestBrokersThatAreKilled finds nothing wrong with the broker. That can be a good sign,
// and it can also be a bad test. To find out, TestBrokenBrokers puts a mistake into the
// broker, and lets that test run on it. It does so for every mistake in the list in
// broken_list_test.go, one after another. Does the test notice? And does its report name
// a promise that is really broken?
//
// This takes some hours, so it only happens if somebody asks for it:
//
//	go test -run TestBrokenBrokers -v -timeout 0 . -broken 5m -broken-report BROKEN.md
//
// With "-parallel 4" there are four broken brokers at a time.

var (
	brokenTime   = flag.Duration("broken", 0, "how long TestBrokenBrokers looks for a mistake each time; with 0 it does nothing")
	brokenReport = flag.String("broken-report", "", "the file that TestBrokenBrokers writes its report to")
)

// tries is how often the test runs on each broker. What happens there is up to chance, so
// one time says little.
const tries = 3

// noMistake is the broker as it is. If the test found something wrong with that one, it
// would mean nothing that it finds something wrong with the others.
var noMistake = mistake{what: "nothing", harm: "This is the broker as it is."}

// finding is what came out for one of the brokers.
type finding struct {
	mistake
	noticed   []problem // what the test said first, every time that it noticed something
	smallTest string    // the first of all the other tests that notices something, or ""
}

// problem is one line of the report about a storm.
type problem struct {
	promise string // the one that is broken, or "" if it does not say
	text    string
	after   string // how many seconds it took
}

func TestBrokenBrokers(t *testing.T) {
	if *brokenTime == 0 {
		t.Skip("this takes some hours, see broken_test.go")
	}
	code := readCode(t) // now, and not again later: somebody may go on working on it
	var fine finding
	broken := make([]finding, len(mistakes))
	t.Run("all", func(t *testing.T) { // it is over when all of them are
		t.Run(noMistake.what, func(t *testing.T) {
			t.Parallel()
			fine = noMistake.tryOut(t, code)
		})
		for i, m := range mistakes {
			t.Run(m.what, func(t *testing.T) {
				t.Parallel()
				broken[i] = m.tryOut(t, code)
			})
		}
	})
	broken = slices.DeleteFunc(broken, func(f finding) bool { return f.what == "" }) // those that -run has left out
	text := aboutBrokenBrokers(fine, broken)
	t.Logf("the report:\n%s", text)
	if *brokenReport != "" {
		if err := os.WriteFile(*brokenReport, []byte(text), 0o644); err != nil {
			t.Error(err)
		}
	}
}

// readCode reads all of the code: the broker, and the tests. It returns what is in every file.
func readCode(t *testing.T) map[string]string {
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	code := make(map[string]string)
	for _, path := range append(paths, "go.mod") {
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		code[path] = string(contents)
	}
	return code
}

// tryOut builds a broker with this mistake in it, and lets all tests run on that.
func (m mistake) tryOut(t *testing.T, code map[string]string) finding {
	f, dir := finding{mistake: m}, m.build(t, code)
	for range tries {
		if p, noticed := storm(t, dir); noticed {
			f.noticed = append(f.noticed, p)
			if p.promise != "" && !slices.Contains(m.breaks, p.promise) {
				t.Errorf("the report blames another promise: %+v", p)
			}
		}
	}
	f.smallTest = smallTests(t, dir)
	switch noticed := len(f.noticed) > 0 || f.smallTest != ""; {
	case m.lines == nil && noticed:
		t.Errorf("this broker is fine, and a test says that it is not: %+v %s", f.noticed, f.smallTest)
	case m.lines != nil && !noticed:
		t.Errorf("nobody has noticed that")
	}
	return f
}

// build writes the code into a new folder, with the mistake in it, and builds a test program
// from that. It returns the folder.
func (m mistake) build(t *testing.T, code map[string]string) (dir string) {
	dir = t.TempDir()
	for path, contents := range code {
		for _, l := range m.lines {
			if l.file == path {
				contents = strings.Replace(contents, l.right, l.wrong, 1)
			}
		}
		if err := os.WriteFile(filepath.Join(dir, path), []byte(contents), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	build := exec.Command("go", "test", "-c", "-o", "tests", ".")
	build.Dir = dir
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("this cannot be built: %v\n%s", err, output)
	}
	return dir
}

// storm lets TestBrokersThatAreKilled run on a broker, and returns what its report says
// first, if it notices anything.
func storm(t *testing.T, dir string) (p problem, noticed bool) {
	report := filepath.Join(dir, "report.md")
	os.Remove(report)
	output, err := runTests(dir, *brokenTime+2*time.Minute, "-test.run=^TestBrokersThatAreKilled$",
		"-kill-time="+brokenTime.String(), "-report="+report)
	if err == nil {
		return problem{}, false
	}
	text, _ := os.ReadFile(report)
	if found := firstProblem.FindSubmatch(text); found != nil {
		return problem{string(found[1]), string(found[2]), string(found[3])}, true
	}
	t.Logf("there is no report about this:\n%s", output[max(0, len(output)-3000):])
	return problem{text: "nothing, because the test did not get to the end", after: "?"}, true
}

// firstProblem finds the first problem in a report. Mostly it begins with a promise.
var firstProblem = regexp.MustCompile(`This went wrong first:\n\n- (?:\*\*(.+?):\*\* )?(.*) \(after ([0-9.]+) seconds\)`)

// smallTests lets all other tests run on a broker, until one of them notices something.
// It returns the name of that one.
func smallTests(t *testing.T, dir string) string {
	output, err := runTests(dir, 5*time.Minute, "-test.skip=^(TestBrokersThatAreKilled|TestBrokenBrokers.*)$", "-test.failfast", "-test.v")
	if err == nil {
		return ""
	}
	// After the one that notices something, no other test begins.
	begun := begunTest.FindAllSubmatch(output, -1)
	if len(begun) == 0 {
		t.Fatalf("the small tests did not even begin: %v\n%s", err, output)
	}
	return string(begun[len(begun)-1][1])
}

var begunTest = regexp.MustCompile(`(?m)^=== RUN +(\w+)`)

func runTests(dir string, limit time.Duration, flags ...string) (output []byte, err error) {
	tests := exec.Command(filepath.Join(dir, "tests"), append(flags, "-test.timeout="+limit.String())...)
	tests.Dir = dir
	return tests.CombinedOutput()
}

// ---- the report ----

func aboutBrokenBrokers(fine finding, broken []finding) string {
	howOften, runs, right, small, all := make(map[string]int), 0, 0, 0, 0
	for _, f := range broken {
		howOften[f.howOften()]++
		runs += len(f.noticed)
		for _, p := range f.noticed {
			if slices.Contains(f.breaks, p.promise) {
				right++
			}
		}
		if f.smallTest != "" {
			small++
		}
		if len(f.breaks) == len(anything) {
			all++
		}
	}
	version, err := exec.Command("git", "describe", "--always", "--dirty").Output()
	if err != nil {
		version = []byte("unknown")
	}

	var text strings.Builder
	say := func(format string, a ...any) { fmt.Fprintf(&text, format, a...) }
	say(`# Brokers with a mistake in them

[REPORT.md](REPORT.md) says that nothing was wrong with the broker. That can be a good sign,
and it can also be a bad test. So here is the same test on brokers that have something wrong
with them. Each one has another mistake, and most of the mistakes are a single line. The test
ran on every broker %d times, for up to %s each time. This page was written by a test, too, and
this is how to write it again:

%s
go test -run TestBrokenBrokers -v -timeout 0 . -broken %s -broken-report BROKEN.md
%s

This one is from %s, version %s. Everything ran on one computer with %d processor cores.

- **Does the test notice?** There are %d mistakes. The test noticed %d of them every time, %d now
  and then, and %d never. (Some things it only looks at in the end. Then it takes the whole %s.)
- **Does the report say what is wrong?** For every mistake the list says beforehand which
  promises it can break. For %d of them that is almost every promise, because the brokers do
  not agree any more about what is stored. For the others it is one or a few. The test noticed
  something %d times. In %d of them the first thing in its report was one of these promises.
- **Do the small tests notice, too?** That is all the other tests, the ones that look at one
  part of the broker at a time. They noticed %d of the mistakes.
- **And if nothing is wrong?** On the broker as it is, the test noticed something in %d of %d
  times.

`, tries, shortTime(*brokenTime), "```", shortTime(*brokenTime), "```", time.Now().Format("2 Jan 2006"), strings.TrimSpace(string(version)), runtime.NumCPU(),
		len(broken), howOften["every time"], howOften["now and then"], howOften["never"], shortTime(*brokenTime), all, runs, right, small, len(fine.noticed), tries)

	say("%s", tableHead("", "What is wrong with the broker", "Noticed", "After", "The promise in the report", "A small test that notices it"))
	for i, f := range broken {
		var after, named []string
		for _, p := range f.noticed {
			after = append(after, p.after)
			if name := p.inTable(f.breaks); !slices.Contains(named, name) {
				named = append(named, name)
			}
		}
		link := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(f.what, ",", ""), " ", "-")) // this is how GitHub makes them
		say("%s", tableRow(fmt.Sprint(i+1), fmt.Sprintf("[%s](#%d-%s)", f.what, i+1, link), fmt.Sprintf("%d of %d times", len(f.noticed), tries),
			unless(len(after) == 0, strings.Join(after, ", ")+" s"), strings.Join(named, ", "), f.smallTest))
	}

	say("\n## One by one\n")
	for i, f := range broken {
		say("\n### %d. %s%s\n\n%s %s\n\n```diff\n", i+1, strings.ToUpper(f.what[:1]), f.what[1:], f.harm, f.canBreak())
		for _, l := range f.lines {
			say("%s:\n%s%s", l.file, marked("-", l.right), marked("+", l.wrong))
		}
		say("```\n\n")
		for _, p := range f.noticed {
			say("- after %s seconds the report says: %s\n", p.after, p)
		}
	}
	return text.String()
}

func (f finding) howOften() string {
	switch len(f.noticed) {
	case 0:
		return "never"
	case tries:
		return "every time"
	}
	return "now and then"
}

// canBreak says in words which promises a mistake can break.
func (m mistake) canBreak() string {
	if len(m.breaks) == len(anything) {
		return "It can break almost every promise."
	}
	return "It can break: **" + strings.Join(m.breaks, "**, **") + "**."
}

func (p problem) String() string {
	if p.promise == "" {
		return p.text
	}
	return fmt.Sprintf("**%s:** %s", p.promise, p.text)
}

// inTable returns the promise for the table, and says so if it is not one that the
// mistake breaks.
func (p problem) inTable(breaks []string) string {
	switch {
	case p.promise == "":
		return "(it names none)"
	case !slices.Contains(breaks, p.promise):
		return "(" + p.promise + ")"
	}
	return "**" + p.promise + "**"
}

// marked puts a mark in front of every line, as in the output of diff.
func marked(mark, code string) (text string) {
	for line := range strings.Lines(code) {
		text += mark + " " + strings.TrimSuffix(line, "\n") + "\n"
	}
	return text
}

// ---- is the list all right? ----

// When the code changes, the list may have to change, too. This looks at it every time that
// the tests run.
func TestBrokenBrokersFitTheCode(t *testing.T) {
	code, known, broken := readCode(t), make(map[string]bool), make(map[string]bool)
	for _, p := range promises {
		known[p.name] = true
	}
	for _, m := range mistakes {
		for _, l := range m.lines {
			if n := strings.Count(code[l.file], l.right); n != 1 || l.right == l.wrong {
				t.Errorf("%s: this is %d times in %s, want once: %s", m.what, n, l.file, l.right)
			}
		}
		if len(m.breaks) == 0 {
			t.Errorf("%s: which promise does that break?", m.what)
		}
		for _, name := range m.breaks {
			if !known[name] {
				t.Errorf("%s: there is no promise with the name %q", m.what, name)
			}
			broken[name] = true
		}
	}
	for name := range known {
		if !broken[name] {
			t.Errorf("there is no mistake that breaks the promise %q", name)
		}
	}
}
