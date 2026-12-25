package main

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- helpers ----

// diary is a tiny broker for these tests, without any others. A change is a
// word, and all that the diary does is to remember the words in order.
type diary struct {
	*journal
	t     *testing.T
	words []string // what was carried out; look at it only when nothing is going on

	checkpoints []int64      // the number that each checkpoint was made after
	storing     func() error // what happens while a checkpoint is being stored
	begun       atomic.Int64 // how many checkpoints the diary has begun to store
}

// diaryTick is how long a tick is for a diary. A test that cannot have a tick in
// the wrong moment makes it an hour, see stopTheClock.
var diaryTick = tickTime

func stopTheClock(t *testing.T) {
	diaryTick = time.Hour
	t.Cleanup(func() { diaryTick = tickTime })
}

// diaryCheckpoint is the name of the file for a diary's checkpoints.
const diaryCheckpoint = "all words so far"

// tryDiary opens the diary in a folder, like a broker that starts.
func tryDiary(t *testing.T, dir string, syncWrites bool) (*diary, error) {
	t.Helper()
	j := newJournal(newJournalFiles(dir, syncWrites), newVoteFile(dir, 1, 1))
	j.tickTime = diaryTick
	d := &diary{journal: j, t: t, storing: func() error { return nil }}
	d.carryOut = d.remember
	d.takeCheckpoint = func(number, term int64) func() error {
		d.checkpoints = append(d.checkpoints, number)
		contents := bytesOf([]entry{{number: number, term: term, change: []byte(strings.Join(d.words, "\n"))}})
		return func() error {
			d.begun.Add(1)
			if err := d.storing(); err != nil {
				return err
			}
			return replaceFile(filepath.Join(dir, diaryCheckpoint), contents, true)
		}
	}

	checkpoint, err := readOnlyEntry(filepath.Join(dir, diaryCheckpoint))
	if err == nil {
		d.words = strings.Split(string(checkpoint.change), "\n")
	}
	if err = d.open(nil, entry{number: checkpoint.number, term: checkpoint.term}); err == nil {
		err = d.files.tidyUp(checkpoint.number)
	}
	if err == nil {
		err = d.start()
	}
	if err != nil {
		d.files.close()
		return nil, err
	}
	t.Cleanup(d.close)
	return d, nil
}

func openDiary(t *testing.T, dir string, syncWrites bool) *diary {
	t.Helper()
	d, err := tryDiary(t, dir, syncWrites)
	if err != nil {
		t.Fatalf("opening the diary: %v", err)
	}
	return d
}

// restarted closes the diary and opens it again.
func (d *diary) restarted() *diary {
	d.t.Helper()
	d.close()
	return openDiary(d.t, d.files.dir, d.files.syncWrites)
}

var (
	errNotInHere  = errors.New("that word does not belong in a diary")
	errOutOfPaper = errors.New("there is no paper left")
)

// remember carries out a change. Two words are special: one is refused, and
// one cannot be written down.
func (d *diary) remember(change []byte) (outcome, error) {
	word := string(change)
	if word == "too much" {
		return outcome{}, errOutOfPaper
	}
	d.words = append(d.words, word)
	if word == "rude" {
		return outcome{refused: errNotInHere}, nil
	}
	return outcome{number: int64(len(d.words))}, nil
}

// put adds a word and waits until it is remembered.
func (d *diary) put(word string) {
	d.t.Helper()
	if _, err := d.add([]byte(word)).wait(); err != nil {
		d.t.Fatalf("adding %q: %v", word, err)
	}
}

// waitForCheckpoint waits until so many checkpoints have been stored, or have
// failed.
func (d *diary) waitForCheckpoint(count int64) {
	d.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); d.begun.Load() < count; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			d.t.Fatalf("%d checkpoints were begun, expected %d", d.begun.Load(), count)
		}
	}
	d.journal.checkpoints.Wait()
}

// expect checks which words the diary has.
func (d *diary) expect(when string, want ...string) {
	d.t.Helper()
	if !slices.Equal(d.words, want) {
		d.t.Errorf("%s the diary has %q, want %q", when, d.words, want)
	}
}

// logLines is what the broker has logged. A test can look at it while the broker
// goes on.
type logLines struct {
	mu    sync.Mutex
	lines bytes.Buffer
}

func (l *logLines) Write(line []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lines.Write(line)
}

// clear forgets everything that was logged so far.
func (l *logLines) clear() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines.Reset()
}

func (l *logLines) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lines.String()
}

// captureLog collects what the broker logs, until the test ends.
func captureLog(t *testing.T) *logLines {
	lines := &logLines{}
	log.SetOutput(lines)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return lines
}

// copyFolder copies a folder as it is now, for a test that wants to see what a
// broker would find there that is started at this moment.
func copyFolder(t testing.TB, dir string) string {
	t.Helper()
	copied := t.TempDir()
	if err := os.CopyFS(copied, os.DirFS(dir)); err != nil {
		t.Fatalf("copying the data folder: %v", err)
	}
	return copied
}

// ---- adding changes ----

func TestChangesAreCarriedOutInOrder(t *testing.T) {
	d := openDiary(t, t.TempDir(), false)
	var words []string
	var last *pendingChange
	for i := range 500 {
		words = append(words, fmt.Sprint("word ", i))
		last = d.add([]byte(words[i]))
	}
	if number, err := last.wait(); number != 500 || err != nil {
		t.Errorf("the last word is number %d (error %v), want 500", number, err)
	}
	d.expect("after adding 500 words", words...)

	d = d.restarted()
	d.expect("after a restart", words...)
	d.put("one more")
	d = d.restarted()
	d.expect("after another restart", append(words, "one more")...)
}

// Everyone gets the outcome of their own change, and after a restart
// everything is in the same order.
func TestManyGoroutinesAddChanges(t *testing.T) {
	d := openDiary(t, t.TempDir(), true)
	var mu sync.Mutex
	numbers := make(map[string]int64)
	var all sync.WaitGroup
	for i := range 8 {
		all.Add(1)
		go func() {
			defer all.Done()
			for k := range 100 {
				word := fmt.Sprint(i, "/", k)
				number, err := d.add([]byte(word)).wait()
				if err != nil {
					t.Errorf("adding: %v", err)
				}
				mu.Lock()
				numbers[word] = number
				mu.Unlock()
			}
		}()
	}
	all.Wait()

	if len(d.words) != 800 {
		t.Errorf("the diary has %d words, want 800", len(d.words))
	}
	for i, word := range d.words {
		if numbers[word] != int64(i+1) {
			t.Errorf("%q is word number %d, and whoever added it was told %d", word, i+1, numbers[word])
		}
	}
	before := slices.Clone(d.words)
	d = d.restarted()
	d.expect("after a restart", before...)
}

// A change can turn out to be impossible when its turn comes. That is an
// answer, and not a failure of the journal.
func TestAChangeThatIsRefused(t *testing.T) {
	d := openDiary(t, t.TempDir(), false)
	d.put("a")
	if _, err := d.add([]byte("rude")).wait(); err != errNotInHere {
		t.Errorf("got error %v, want %q", err, errNotInHere)
	}
	d.put("b")
	if err := d.ready(); err != nil {
		t.Errorf("the journal is called broken: %v", err)
	}
	// It is in the journal, so it is refused again in every restart.
	d = d.restarted()
	d.expect("after a restart", "a", "rude", "b")
}

func TestCloseFinishesWhatIsInLine(t *testing.T) {
	d := openDiary(t, t.TempDir(), false)
	var words []string
	for i := range 200 {
		words = append(words, fmt.Sprint(i))
		if i%2 == 0 {
			d.add([]byte(words[i]))
		} else {
			d.addLazily([]byte(words[i]))
		}
	}
	d.close()
	d.expect("after closing", words...)

	if _, err := d.add([]byte("too late")).wait(); err != errJournalClosed {
		t.Errorf("adding a word to a closed journal: error %v, want %q", err, errJournalClosed)
	}
	d = d.restarted()
	d.expect("after a restart", words...)
}

// ---- when the broker starts ----

// A single broker leads as soon as it is started, and begins with an empty
// change every time. Then it drops everything from its memory.
func TestASingleBrokerLeadsRightAway(t *testing.T) {
	d := openDiary(t, t.TempDir(), true)
	for start := int64(1); start <= 3; start++ {
		if err := d.ready(); err != nil {
			t.Errorf("right after start %d the journal says %q", start, err)
		}
		if d.raft.role != leading || d.raft.term != start {
			t.Errorf("after start %d the broker has role %d in term %d, want role %d in term %d", start, d.raft.role, d.raft.term, leading, start)
		}
		if _, err := os.Stat(d.vote.path); err != nil {
			t.Errorf("after start %d: %v", start, err)
		}
		d.put(fmt.Sprint("word ", start))
		d = d.restarted()
	}
	d.close()
	if got, want := showAll(entriesIn(t, d.files.dir)), "-1 word 11 -2 word 22 -3 word 33 -4"; got != want {
		t.Errorf("the journal has %q, want %q", got, want)
	}
	if kept := len(d.raft.entries); kept != 1 {
		t.Errorf("%d changes are still in memory, want only the last one", kept)
	}
}

// journalBefore prepares a folder with a journal in it from an earlier start.
func journalBefore(t *testing.T, contents []byte) (dir, path string) {
	t.Helper()
	dir = t.TempDir()
	if err := newVoteFile(dir, 1, 1).store(1, 1, false); err != nil {
		t.Fatal(err)
	}
	return dir, writeJournalFile(t, dir, 1, contents)
}

// A broker can be stopped at any moment, also in the middle of a write. However
// much of the last change is in the file, the journal has to be readable, and
// it must be possible to go on with it.
func TestAPieceOfAChangeIsCutOffAtTheStart(t *testing.T) {
	whole := bytesOf(wordsFrom(1, 1, "a", "b"))
	last := bytesOf(wordsFrom(3, 1, "hello"))
	for length := range last {
		lines := captureLog(t)
		dir, _ := journalBefore(t, append(bytes.Clone(whole), last[:length]...))
		d := openDiary(t, dir, true)
		d.expect(fmt.Sprintf("with %d bytes of the last change", length), "a", "b")
		if said := strings.Contains(lines.String(), fmt.Sprintf("removing the last %d bytes", length)); said != (length > 0) {
			t.Errorf("with %d bytes of the last change the broker logged %q", length, lines)
		}
		d.put("c")
		d = d.restarted()
		d.expect("after adding a word and a restart", "a", "b", "c")
	}
}

// A change with a wrong checksum cannot be trusted, and neither can anything
// after it, because the length may be wrong too.
func TestADamagedChangeIsCutOffWithEverythingAfterIt(t *testing.T) {
	a, b := bytesOf(wordsFrom(1, 1, "a")), bytesOf(wordsFrom(2, 1, "b"))
	for damaged := range b {
		captureLog(t)
		contents := slices.Concat(a, b, bytesOf(wordsFrom(3, 1, "c")))
		contents[len(a)+damaged] ^= 1
		dir, _ := journalBefore(t, contents)
		d := openDiary(t, dir, true)
		d.expect(fmt.Sprintf("with byte %d of the second change damaged", damaged), "a")
		d.put("d")
		d = d.restarted()
		d.expect("after adding a word and a restart", "a", "d")
	}
}

// A change is whole, and the broker cannot carry it out. Leaving it out would
// be wrong, because somebody was told that it is stored.
func TestTheBrokerDoesNotStartIfAChangeCannotBeCarriedOut(t *testing.T) {
	dir, path := journalBefore(t, bytesOf(wordsFrom(1, 1, "a", "too much", "c")))
	before := everyFile(t, dir)
	_, err := tryDiary(t, dir, false)
	if !errors.Is(err, errOutOfPaper) || !strings.Contains(err.Error(), "change 2") || !strings.Contains(err.Error(), path) {
		t.Errorf("got error %v, want one that names the file and the change, and says why", err)
	}
	for path, contents := range everyFile(t, dir) {
		if contents != before[path] {
			t.Errorf("the file %s was changed", path)
		}
	}
}

// The vote says that this broker has taken part in elections. So it had a
// journal, and that must not be gone.
func TestTheBrokerDoesNotStartWithoutItsJournal(t *testing.T) {
	dir, path := journalBefore(t, nil)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := tryDiary(t, dir, true); err == nil || !strings.Contains(err.Error(), path) {
		t.Errorf("got error %v, want one that names %s", err, path)
	}
	if got := journalFileNames(t, dir); got != "" {
		t.Errorf("the journal has the files %s now, want none", got)
	}
}

// The first start may have ended right after the vote was written, and before
// there was a journal. That is no reason to worry.
func TestAFirstStartThatWasCutShort(t *testing.T) {
	dir := t.TempDir()
	if err := newVoteFile(dir, 1, 1).store(0, nobody, false); err != nil {
		t.Fatal(err)
	}
	d := openDiary(t, dir, true)
	d.put("a")
}

// ---- waiting for the disk ----

// Forty goroutines each add something at the same moment, on a disk that needs
// 20 ms per sync. Taking turns would take 800 ms.
func TestChangesShareDiskSyncs(t *testing.T) {
	d := openDiary(t, t.TempDir(), true)
	var syncs atomic.Int64
	d.files.waitForDisk = func(*os.File) error {
		time.Sleep(20 * time.Millisecond)
		syncs.Add(1)
		return nil
	}

	var all sync.WaitGroup
	for i := range 40 {
		all.Add(1)
		go func() {
			defer all.Done()
			if _, err := d.add([]byte(fmt.Sprint(i))).wait(); err != nil {
				t.Errorf("adding: %v", err)
			}
		}()
	}
	all.Wait()
	if count := syncs.Load(); count == 0 || count > 10 {
		t.Errorf("40 changes needed %d disk syncs, want them to share a few", count)
	}
}

// The promise behind fsync: when somebody is told that a change is made, a sync
// that began after the change was written has finished. This checks it for many
// goroutines at once, while the journal goes on in new files all the time.
func TestWhatIsAnsweredWasCoveredByASync(t *testing.T) {
	d := openDiary(t, t.TempDir(), true)
	d.setSize(1000)

	// What the disk has for sure. A sync confirms what was in the file when
	// it began.
	var confirmed sync.Map
	d.files.waitForDisk = func(file *os.File) error {
		contents, err := os.ReadFile(file.Name())
		if err != nil {
			return err
		}
		time.Sleep(50 * time.Microsecond)
		rest := bytes.NewReader(contents)
		for {
			e, found, err := readEntry(rest, int64(rest.Len()))
			if err != nil || !found {
				return err
			}
			confirmed.Store(string(e.change), true)
		}
	}

	var all sync.WaitGroup
	for i := range 8 {
		all.Add(1)
		go func() {
			defer all.Done()
			for k := range 200 {
				word := fmt.Sprint(i, "/", k)
				if _, err := d.add([]byte(word)).wait(); err != nil {
					t.Errorf("adding: %v", err)
					return
				}
				if _, ok := confirmed.Load(word); !ok {
					t.Errorf("%q was called stored, and the disk had not confirmed it", word)
					return
				}
			}
		}()
	}
	all.Wait()
	d.close()
	if len(d.checkpoints) < 5 {
		t.Errorf("there were %d checkpoints, too few for this test to mean much", len(d.checkpoints))
	}
}

// A round has about 16 MB at most. More than that has to wait for the next one,
// and stays in order.
func TestBigChangesAreSpreadOverSeveralRounds(t *testing.T) {
	d := openDiary(t, t.TempDir(), true)
	begins, finish := blockDisk(d.journal)
	d.add([]byte("a"))
	<-begins

	var last *pendingChange
	for _, letter := range []string{"b", "c", "d", "e", "f"} {
		last = d.add(bytes.Repeat([]byte(letter), 9*1024*1024))
	}
	finish <- nil
	rounds := 0
	for done := false; !done; {
		select {
		case <-begins:
			rounds++
			finish <- nil
		case <-last.finished:
			done = true
		}
	}
	if rounds != 3 { // two, two and one
		t.Errorf("5 changes of 9 MB took %d rounds, want 3", rounds)
	}
	order := ""
	for _, word := range d.words {
		order += word[:1]
	}
	if order != "abcdef" {
		t.Errorf("the changes were carried out in the order %s, want abcdef", order)
	}
	d.files.waitForDisk = (*os.File).Sync
}

// blockDisk makes every sync of the journal wait for the test. It says on the
// first channel that a sync has begun, and ends when something comes in on the
// second: the error that the sync is to return.
func blockDisk(j *journal) (begins chan bool, finish chan error) {
	begins, finish = make(chan bool), make(chan error)
	j.files.waitForDisk = func(*os.File) error {
		begins <- true
		return <-finish
	}
	return begins, finish
}

// waitForLine waits until so many changes are in line at the same time.
func waitForLine(t *testing.T, j *journal, count int) {
	t.Helper()
	inLine := 0
	for deadline := time.Now().Add(5 * time.Second); inLine < count; time.Sleep(time.Millisecond) {
		j.mu.Lock()
		inLine = len(j.inLine)
		j.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatalf("there are %d changes in line, expected %d", inLine, count)
		}
	}
}

// notYet checks that nothing has come of a change so far.
func notYet(t *testing.T, what string, p *pendingChange) {
	t.Helper()
	select {
	case <-p.finished:
		t.Errorf("%s was answered before the disk had it", what)
	case <-time.After(20 * time.Millisecond):
	}
}

// A sync that is already running when a change is added may have missed it. So
// the change has to wait for the next one. Until then it is not carried out.
func TestARunningSyncDoesNotCount(t *testing.T) {
	d := openDiary(t, t.TempDir(), true)
	begins, finish := blockDisk(d.journal)

	a := d.add([]byte("a"))
	<-begins
	b, c := d.add([]byte("b")), d.add([]byte("c"))
	notYet(t, "a", a)
	d.expect("while the disk is busy with the first word,")

	finish <- nil // the first sync is done: a is safe, b and c are not
	if _, err := a.wait(); err != nil {
		t.Errorf("a: %v", err)
	}
	<-begins // the second sync is for both of them
	notYet(t, "b", b)
	notYet(t, "c", c)
	d.expect("while the disk is busy with the others,", "a")

	finish <- nil
	for name, p := range map[string]*pendingChange{"b": b, "c": c} {
		if _, err := p.wait(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	d.expect("in the end", "a", "b", "c")
	d.files.waitForDisk = (*os.File).Sync
}

func TestWithoutFsyncNobodyWaitsForTheDisk(t *testing.T) {
	d := openDiary(t, t.TempDir(), false)
	d.setSize(100)
	d.files.waitForDisk = func(*os.File) error {
		t.Error("waited for the disk")
		return nil
	}
	for i := range 100 {
		d.put(fmt.Sprint(i))
	}
}

// A change that nobody waits for is written like any other, but it does not
// keep the disk busy. The next one that somebody waits for covers both.
func TestALazyChangeIsNoReasonToWaitForTheDisk(t *testing.T) {
	stopTheClock(t)
	d := openDiary(t, t.TempDir(), true)
	var syncs atomic.Int64
	d.files.waitForDisk = func(*os.File) error {
		syncs.Add(1)
		return nil
	}
	path := d.files.pathOf(1)
	size := fileSize(t, path)

	d.addLazily([]byte("a"))
	d.addLazily([]byte("b"))
	want := size + int64(len(bytesOf(wordsFrom(2, 1, "a", "b"))))
	eventually(t, "both changes are in the file", func() bool { return fileSize(t, path) == want })
	if count := syncs.Load(); count != 0 {
		t.Errorf("two changes that nobody waits for led to %d syncs", count)
	}

	d.put("c")
	if count := syncs.Load(); count != 1 {
		t.Errorf("there were %d syncs after a change that somebody waits for, want 1", count)
	}
	d.expect("in the end", "a", "b", "c")
	d = d.restarted()
	d.expect("after a restart", "a", "b", "c")
	if got, want := showAll(entriesIn(t, d.files.dir)), "-1 a1 b1 c1 -2"; got != want {
		t.Errorf("the journal has %q, want %q", got, want)
	}
}

// If nobody waits for anything, the next tick takes care of those changes.
func TestALazyChangeIsSafeAfterATick(t *testing.T) {
	d := openDiary(t, t.TempDir(), true)
	var syncs atomic.Int64
	d.files.waitForDisk = func(*os.File) error {
		syncs.Add(1)
		return nil
	}
	for range 100 {
		d.addLazily([]byte("a"))
	}
	eventually(t, "the disk has the changes", func() bool { return syncs.Load() > 0 })
	d.put("b")
	d.expect("in the end", append(slices.Repeat([]string{"a"}, 100), "b")...)
}

// It does not matter in which order they come: as soon as somebody waits for one
// of the changes in a round, the disk has to have them.
func TestALazyChangeDoesNotKeepOthersFromWaiting(t *testing.T) {
	for _, lazyFirst := range []bool{true, false} {
		d := openDiary(t, t.TempDir(), true)
		begins, finish := blockDisk(d.journal)
		d.add([]byte("a"))
		<-begins

		// These two are the next round.
		if lazyFirst {
			d.addLazily([]byte("lazy"))
		}
		b := d.add([]byte("b"))
		if !lazyFirst {
			d.addLazily([]byte("lazy"))
		}
		finish <- nil
		select {
		case <-begins:
			notYet(t, "b", b)
			finish <- nil
		case <-b.finished:
			t.Errorf("lazy change first: %v. The other one was answered without a sync", lazyFirst)
		}
		b.wait()
		d.files.waitForDisk = (*os.File).Sync
	}
}

// ---- when the disk fails ----

// After a failure the journal takes nothing more, whatever comes later. Nobody
// is told that something is stored when it is not, and one line in the log is
// enough.
func TestTheJournalTakesNothingMoreAfterAFailure(t *testing.T) {
	broken := errors.New("the disk is on fire")
	failures := map[string]func(d *diary){
		"a write fails": func(d *diary) { d.files.file.Close() },
		"a sync fails":  func(d *diary) { d.files.waitForDisk = func(*os.File) error { return broken } },
	}
	for what, breakIt := range failures {
		lines := captureLog(t)
		d := openDiary(t, t.TempDir(), true)
		d.put("a")
		if err := d.ready(); err != nil {
			t.Errorf("%s: a journal that works is called broken: %v", what, err)
		}

		breakIt(d)
		_, first := d.add([]byte("b")).wait()
		if first == nil {
			t.Errorf("%s: the change was called stored", what)
		}
		// Even if the disk works again: nobody knows what is in the file now.
		d.files.waitForDisk = func(*os.File) error { return nil }
		d.addLazily([]byte("c"))
		for range 2 {
			if _, err := d.add([]byte("d")).wait(); err != first {
				t.Errorf("%s: a later change got the error %v, want the same as the first: %v", what, err, first)
			}
		}
		if err := d.ready(); err != first {
			t.Errorf("%s: check returned %v, want %v", what, err, first)
		}
		d.expect(what+":", "a")
		if logged := strings.Count(lines.String(), "\n"); logged != 1 || !strings.Contains(lines.String(), "cannot store anything") {
			t.Errorf("%s: %d lines were logged, want 1: %s", what, logged, lines)
		}

		// After a failed sync, what was written may be there or not. Here it
		// is: only the sync was a pretended one.
		d = d.restarted()
		if what == "a sync fails" {
			d.expect(what+", and after a restart", "a", "b")
		} else {
			d.expect(what+", and after a restart", "a")
		}
		d.put("e")
	}
}

// Everyone whose change was in the same round hears about it, and so does
// everyone who got in line in the meantime. Nothing of theirs is written.
func TestAFailureIsToldToEveryoneWhoIsWaiting(t *testing.T) {
	captureLog(t)
	d := openDiary(t, t.TempDir(), true)
	begins, finish := blockDisk(d.journal)

	first := d.add([]byte("a"))
	<-begins
	second, third := d.add([]byte("b")), d.add([]byte("c"))
	finish <- nil
	if _, err := first.wait(); err != nil {
		t.Errorf("the word that the disk has: %v", err)
	}
	<-begins
	inLine := d.add([]byte("d"))
	size := fileSize(t, d.files.pathOf(1))
	broken := errors.New("the disk is on fire")
	finish <- broken
	for name, p := range map[string]*pendingChange{"b": second, "c": third, "d": inLine} {
		if _, err := p.wait(); !errors.Is(err, broken) {
			t.Errorf("%s: got error %v, want %q", name, err, broken)
		}
	}
	d.expect("after the failure", "a")
	if now := fileSize(t, d.files.pathOf(1)); now != size {
		t.Errorf("the file grew from %d to %d bytes after the failure", size, now)
	}
}

// A change is safely stored, and then it cannot be carried out. Those before
// it are not affected, and those after it have to wait for the next start.
func TestAChangeThatCannotBeCarriedOut(t *testing.T) {
	captureLog(t)
	d := openDiary(t, t.TempDir(), true)
	begins, finish := blockDisk(d.journal)
	d.add([]byte("a"))
	<-begins
	b, bad, c := d.add([]byte("b")), d.add([]byte("too much")), d.add([]byte("c")) // one round
	finish <- nil
	<-begins
	finish <- nil

	if number, err := b.wait(); number != 2 || err != nil {
		t.Errorf("the change before: number %d and error %v, want 2 and no error", number, err)
	}
	if _, err := bad.wait(); !errors.Is(err, errOutOfPaper) {
		t.Errorf("the change itself: error %v, want %q", err, errOutOfPaper)
	}
	if _, err := c.wait(); !errors.Is(err, errOutOfPaper) {
		t.Errorf("the change after it: error %v, want %q", err, errOutOfPaper)
	}
	if err := d.ready(); !errors.Is(err, errOutOfPaper) {
		t.Errorf("check returned %v, want %q", err, errOutOfPaper)
	}
	d.expect("after the failure", "a", "b")
}

// A checkpoint says "everything up to here has been carried out". So there must
// not be one when a change has just failed. It would make the journal forget
// that change.
func TestNoCheckpointAfterAFailure(t *testing.T) {
	captureLog(t)
	d := openDiary(t, t.TempDir(), false)
	d.put("a")
	d.setSize(d.files.size + 1)
	if _, err := d.add([]byte("too much")).wait(); err == nil {
		t.Errorf("a change that could not be carried out was called stored")
	}
	d.close()
	if len(d.checkpoints) != 0 {
		t.Errorf("there was a checkpoint after change %d, which failed", d.checkpoints[0])
	}
	if got := changesIn(t, d.files.dir); len(got) != 2 {
		t.Errorf("there are %d changes in the journal, want both", len(got))
	}
}

// A write can fail while a checkpoint is being stored, and then that fails as
// well. The first failure is the one that counts, and one line in the log is
// enough.
func TestTwoFailuresAtTheSameTime(t *testing.T) {
	lines := captureLog(t)
	d := openDiary(t, t.TempDir(), false)
	begins, finish := make(chan bool), make(chan error)
	d.storing = func() error {
		begins <- true
		return <-finish
	}
	d.put("a")
	d.setSize(d.files.size + 1)
	d.put("b")
	<-begins
	_, first := d.add([]byte("too much")).wait()
	finish <- errors.New("the disk is on fire")
	d.journal.checkpoints.Wait()
	if err := d.ready(); err != first || !errors.Is(err, errOutOfPaper) {
		t.Errorf("check returned %v, want the first failure: %v", err, first)
	}
	if logged := strings.Count(lines.String(), "\n"); logged != 1 {
		t.Errorf("%d lines were logged, want 1: %s", logged, lines)
	}
}

// ---- checkpoints ----

// The journal does not grow for ever, and nothing gets lost when its old files
// are deleted.
func TestCheckpointsKeepTheJournalShort(t *testing.T) {
	d := openDiary(t, t.TempDir(), true)
	d.setSize(200)
	var words []string
	for i := range 500 {
		words = append(words, fmt.Sprint("word ", i))
		d.put(words[i])
	}
	d.close()
	d.expect("after adding 500 words", words...)

	// Every file has about 200 bytes, which is 7 words.
	if count := len(d.checkpoints); count < 10 || count > 72 {
		t.Errorf("there were %d checkpoints, want 10 to 72", count)
	}
	last := d.checkpoints[len(d.checkpoints)-1]
	if got, want := journalFileNames(t, d.files.dir), fmt.Sprint(last+1); got != want {
		t.Errorf("the journal has the files %s, want only %s, the one after the last checkpoint", got, want)
	}

	d = openDiary(t, d.files.dir, true)
	d.expect("after a restart", words...)
	d.put("one more")
	d = d.restarted()
	d.expect("after another restart", append(words, "one more")...)
}

// Storing a checkpoint can take a while. Everything else goes on.
func TestChangesGoOnWhileACheckpointIsBeingStored(t *testing.T) {
	d := openDiary(t, t.TempDir(), true)
	mayFinish := make(chan bool)
	d.storing = func() error {
		<-mayFinish
		return nil
	}
	d.put("a") // this is change 2, because change 1 is the empty one
	d.setSize(d.files.size + 30)
	d.put("this makes the file long enough")
	d.put("b")
	d.put("this one is long enough as well, but the checkpoint is still being stored")
	d.put("c")

	// Until the checkpoint is there, the old file is needed.
	if got := journalFileNames(t, d.files.dir); got != "1 4" {
		t.Errorf("the journal has the files %s, want 1 and 4", got)
	}
	if !slices.Equal(d.checkpoints, []int64{3}) {
		t.Errorf("there were checkpoints after the changes %v, want only one after change 3", d.checkpoints)
	}
	d = openDiary(t, copyFolder(t, d.files.dir), true)
	d.expect("if the broker is killed now, the next one has", "a", "this makes the file long enough", "b",
		"this one is long enough as well, but the checkpoint is still being stored", "c")
	close(mayFinish) // this one and all that come after it
}

// The next checkpoint comes when the last one is stored.
func TestTheNextCheckpointWaitsForTheLastOne(t *testing.T) {
	d := openDiary(t, t.TempDir(), false)
	begins, mayFinish := make(chan bool), make(chan bool)
	d.storing = func() error {
		begins <- true
		<-mayFinish
		return nil
	}
	d.put("a")
	d.setSize(1)
	<-begins
	d.put("b")
	d.put("c")
	d.setSize(1000)
	mayFinish <- true
	d.waitForCheckpoint(1)
	if got := journalFileNames(t, d.files.dir); got != "3" {
		t.Errorf("after the first checkpoint the journal has the files %s, want 3", got)
	}

	d.put("d")
	d.setSize(1)
	<-begins
	mayFinish <- true
	d.setSize(1000)
	d.close()
	if got := journalFileNames(t, d.files.dir); got != "6" || !slices.Equal(d.checkpoints, []int64{2, 5}) {
		t.Errorf("the journal has the files %s after checkpoints at %v, want 6 after checkpoints at 2 and 5", got, d.checkpoints)
	}
	d = d.restarted()
	d.expect("after a restart", "a", "b", "c", "d")
}

// The broker is killed in the middle of a checkpoint. There are two moments
// that matter: before the checkpoint has taken the place of the last one, and
// after that, when the old file is not deleted yet.
func TestACrashDuringACheckpoint(t *testing.T) {
	d := openDiary(t, t.TempDir(), true)
	before := make(chan string, 1)
	d.storing = func() error {
		before <- copyFolder(t, d.files.dir)
		return nil
	}
	d.put("a")
	d.put("b")
	d.setSize(d.files.size + 1)
	d.put("c")
	d.close()

	dir := <-before
	oldFile, err := os.ReadFile(newJournalFiles(dir, true).pathOf(1))
	if err != nil {
		t.Fatal(err)
	}
	if got := journalFileNames(t, dir); got != "1 5" {
		t.Errorf("killed before the checkpoint was there: the journal has the files %s, want 1 and 5", got)
	}
	early := openDiary(t, dir, true)
	early.expect("killed before the checkpoint was there,", "a", "b", "c")
	early.put("d") // this goes into the last file
	early = early.restarted()
	early.expect("after adding a word and a restart", "a", "b", "c", "d")

	late := copyFolder(t, d.files.dir)
	writeJournalFile(t, late, 1, oldFile)
	next := openDiary(t, late, true)
	next.expect("killed before the old file was deleted,", "a", "b", "c")
	if got := journalFileNames(t, late); got != "5" {
		t.Errorf("killed before the old file was deleted: the journal has the files %s, want only 5", got)
	}
}

// If a checkpoint cannot be stored, the files that it speaks for may be
// damaged. The old file of the journal stays, and with it the next broker gets
// everything back.
func TestACheckpointThatCannotBeStored(t *testing.T) {
	lines := captureLog(t)
	d := openDiary(t, t.TempDir(), false)
	broken := errors.New("the disk is on fire")
	d.storing = func() error { return broken }
	d.put("a")
	d.setSize(1)
	d.waitForCheckpoint(1)

	if _, err := d.add([]byte("b")).wait(); !errors.Is(err, broken) {
		t.Errorf("adding a word: error %v, want %q", err, broken)
	}
	if !strings.Contains(lines.String(), "making a checkpoint: the disk is on fire") {
		t.Errorf("the broker logged %q", lines)
	}
	d = d.restarted()
	d.expect("after a restart", "a")
	d.put("b")
}

// Something is there already where the next file of the journal should go. The
// broker does not know what it is, so it does not write over it.
func TestANewFileThatCannotBeStarted(t *testing.T) {
	captureLog(t)
	d := openDiary(t, t.TempDir(), false)
	inTheWay := writeJournalFile(t, d.files.dir, 4, []byte("what is this?"))
	d.put("a")
	d.setSize(d.files.size + 1)
	d.put("b") // this one is stored, and then the next file cannot be made
	if _, err := d.add([]byte("c")).wait(); err == nil {
		t.Errorf("a word was called stored, and there is no file for it")
	}
	if d.begun.Load() != 0 {
		t.Errorf("a checkpoint was stored, and the journal could not go on after it")
	}
	if left, err := os.ReadFile(inTheWay); err != nil || string(left) != "what is this?" {
		t.Errorf("the file in the way holds %q now (error %v)", left, err)
	}
	if err := os.Remove(inTheWay); err != nil {
		t.Fatal(err)
	}
	d = d.restarted()
	d.expect("after a restart", "a", "b")
}

// An old file that cannot be deleted does no harm, not even at the next start.
func TestAnOldFileThatCannotBeDeleted(t *testing.T) {
	lines := captureLog(t)
	d := openDiary(t, t.TempDir(), false)
	d.storing = func() error {
		// Put a folder with something in it in the place of the old file.
		if err := os.Remove(d.files.pathOf(1)); err != nil {
			return err
		}
		return os.MkdirAll(filepath.Join(d.files.pathOf(1), "x"), 0o755)
	}
	d.put("a")
	d.setSize(d.files.size + 30)
	d.put("this makes the file long enough")
	d.put("b")
	d.waitForCheckpoint(1)
	if err := d.ready(); err != nil {
		t.Errorf("the journal is called broken: %v", err)
	}

	d = d.restarted()
	d.expect("after a restart", "a", "this makes the file long enough", "b")
	d.put("c")
	d.close()
	if got := journalFileNames(t, d.files.dir); got != "1 4" {
		t.Errorf("the journal has the files %s, want 1 and 4", got)
	}
	if got := strings.Count(lines.String(), "deleting an old file"); got != 2 {
		t.Errorf("the broker logged %q, want two lines about the old file", lines)
	}
}
