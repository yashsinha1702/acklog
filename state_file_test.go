package main

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- helpers ----

// notebook is a state file's owner for tests. It remembers one number for every
// name, and writes every change into its state file.
type notebook struct {
	mu      sync.Mutex
	numbers map[string]int64
	state   *stateFile
}

func openNotebook(t *testing.T, path string, syncWrites bool) *notebook {
	t.Helper()
	n := &notebook{numbers: make(map[string]int64)}
	j, err := openStateFile(path, syncWrites, n.load, n.everything)
	if err != nil {
		t.Fatalf("opening the state file: %v", err)
	}
	n.state = j
	t.Cleanup(j.close)
	return n
}

func (n *notebook) load(fields *reader) {
	name, number := fields.string(), fields.int64()
	if fields.err == nil {
		n.numbers[name] = number
	}
}

func (n *notebook) everything() []byte {
	var entries []byte
	for name, number := range n.numbers {
		entries = append(entries, note(name, number)...)
	}
	return entries
}

// set changes a number, and writes that down.
func (n *notebook) set(name string, number int64) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.numbers[name] = number
	return n.state.add(note(name, number))
}

func (n *notebook) mustSet(t *testing.T, name string, number int64) {
	t.Helper()
	if err := n.set(name, number); err != nil {
		t.Fatalf("setting %s to %d: %v", name, number, err)
	}
}

// note builds the state file entry for one number.
func note(name string, number int64) []byte {
	var fields writer
	fields.string(name)
	fields.int64(number)
	return encodeEntry(fields.buf)
}

// captureLog collects what the broker logs, until the test ends.
func captureLog(t *testing.T) *bytes.Buffer {
	var lines bytes.Buffer
	log.SetOutput(&lines)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &lines
}

func stateFilePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "~state file")
}

// expectNumbers opens the state file at path, like a broker that has just been
// started, and checks what is in it.
func expectNumbers(t *testing.T, path string, want map[string]int64) {
	t.Helper()
	n := openNotebook(t, path, false)
	defer n.state.close()
	if !reflect.DeepEqual(n.numbers, want) {
		t.Errorf("the state file holds %v, want %v", n.numbers, want)
	}
}

// ---- entries ----

// The layout of an entry, byte by byte. The files of an older broker have to
// stay readable, so this may not change.
func TestStateFileEntryBytes(t *testing.T) {
	fields := []byte{0, 2, 'h', 'i', 0, 0, 0, 0, 0, 0, 1, 2}
	checksum := crc32.Checksum(fields, crc32c)
	want := append([]byte{
		0, 0, 0, 16, // how many bytes follow
		byte(checksum >> 24), byte(checksum >> 16), byte(checksum >> 8), byte(checksum),
	}, fields...)

	got := encodeEntry(fields)
	if !bytes.Equal(got, want) {
		t.Fatalf("entry bytes\n got: %v\nwant: %v", got, want)
	}

	// More bytes after it belong to the next entry.
	back, used := decodeEntry(append(got, 0, 0, 0))
	if used != len(want) || !bytes.Equal(back.buf, fields) {
		t.Errorf("reading it back used %d bytes and gave %v, want %d bytes and %v", used, back.buf, len(want), fields)
	}
}

func TestWhatIsNotAWholeStateFileEntryIsNotRead(t *testing.T) {
	entry := note("a", 7)
	for length := 0; length < len(entry); length++ {
		if _, used := decodeEntry(entry[:length]); used != 0 {
			t.Errorf("the first %d of %d bytes were taken for an entry", length, len(entry))
		}
	}
	for i := range entry {
		damaged := bytes.Clone(entry)
		damaged[i] ^= 0x40
		if _, used := decodeEntry(damaged); used != 0 {
			t.Errorf("an entry with a changed byte at position %d was taken for a good one", i)
		}
	}
	// Lengths that make no sense.
	for _, length := range []byte{0, 3} {
		if _, used := decodeEntry([]byte{0, 0, 0, length, 0, 0, 0, 0}); used != 0 {
			t.Errorf("an entry of %d bytes was read", length)
		}
	}
	if _, used := decodeEntry([]byte{255, 255, 255, 255, 0, 0, 0, 0}); used != 0 {
		t.Errorf("an entry of -1 bytes was read")
	}
}

// ---- opening ----

func TestTheLastEntryAboutAThingCounts(t *testing.T) {
	path := stateFilePath(t)
	n := openNotebook(t, path, false)
	n.mustSet(t, "a", 1)
	n.mustSet(t, "b", 2)
	n.mustSet(t, "a", 3)
	n.state.close()
	expectNumbers(t, path, map[string]int64{"a": 3, "b": 2})
}

// A broker can be stopped at any moment, also in the middle of a write. The
// state file must be readable however much of the last entry is there, and it
// must be possible to go on with it.
func TestAPieceOfAnEntryIsCutOffAtTheStart(t *testing.T) {
	whole := append(note("a", 1), note("b", 2)...)
	last := note("a", 3)

	for length := 0; length < len(last); length++ {
		path := stateFilePath(t)
		if err := os.WriteFile(path, append(bytes.Clone(whole), last[:length]...), 0o644); err != nil {
			t.Fatal(err)
		}
		n := openNotebook(t, path, false)
		if want := map[string]int64{"a": 1, "b": 2}; !reflect.DeepEqual(n.numbers, want) {
			t.Fatalf("with %d bytes of the last entry the state file holds %v, want %v", length, n.numbers, want)
		}
		if size := fileSize(t, path); size != int64(len(whole)) {
			t.Fatalf("with %d bytes of the last entry the file is %d bytes after opening, want %d", length, size, len(whole))
		}
		n.mustSet(t, "c", 4)
		n.state.close()
		expectNumbers(t, path, map[string]int64{"a": 1, "b": 2, "c": 4})
	}
}

// An entry can be whole, with the right checksum, and still not be what the
// owner expects. It is treated like a damaged one.
func TestAnEntryWithTooFewFieldsIsCutOff(t *testing.T) {
	path := stateFilePath(t)
	contents := append(note("a", 1), encodeEntry([]byte{0, 1, 'b', 0, 0})...)
	contents = append(contents, note("c", 3)...)
	if err := os.WriteFile(path, contents, 0o644); err != nil {
		t.Fatal(err)
	}
	expectNumbers(t, path, map[string]int64{"a": 1})
	if size := fileSize(t, path); size != int64(len(note("a", 1))) {
		t.Errorf("the file is %d bytes after opening, want only the first entry", size)
	}
}

// A later version of the broker may add fields at the end of an entry. This
// one leaves them alone.
func TestAnEntryWithMoreFieldsIsRead(t *testing.T) {
	path := stateFilePath(t)
	var fields writer
	fields.string("a")
	fields.int64(1)
	fields.string("something new")
	if err := os.WriteFile(path, append(encodeEntry(fields.buf), note("b", 2)...), 0o644); err != nil {
		t.Fatal(err)
	}
	expectNumbers(t, path, map[string]int64{"a": 1, "b": 2})
}

// ---- starting again ----

func TestAStateFileIsStartedAgainWhenItIsOpened(t *testing.T) {
	path := stateFilePath(t)
	n := openNotebook(t, path, false)
	for i := int64(1); i <= 100; i++ {
		n.mustSet(t, "a", i)
	}
	n.mustSet(t, "b", 5)
	n.state.close()

	expectNumbers(t, path, map[string]int64{"a": 100, "b": 5})
	if size, want := fileSize(t, path), int64(2*len(note("a", 1))); size != want {
		t.Errorf("after opening the file is %d bytes, want %d: two entries", size, want)
	}
	expectNumbers(t, path, map[string]int64{"a": 100, "b": 5}) // and the new file is a good one
}

// The state file does not wait for a restart to drop old entries. Whatever the
// moment, the file has the newest state in it.
func TestAStateFileIsStartedAgainWhenItHasGrownLong(t *testing.T) {
	path := stateFilePath(t)
	n := openNotebook(t, path, false)
	oneEntry := int64(len(note("a", 1)))
	n.state.tidyAbove = 10 * oneEntry

	want := make(map[string]int64)
	longest := int64(0)
	for i := int64(1); i <= 200; i++ {
		name := string(rune('a' + i%4))
		n.mustSet(t, name, i)
		want[name] = i
		longest = max(longest, fileSize(t, path))

		// Look at the file as it is now, the way a new broker would if this
		// one were stopped here.
		copied := stateFilePath(t)
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(copied, contents, 0o644); err != nil {
			t.Fatal(err)
		}
		expectNumbers(t, copied, want)
	}

	// There are four things to remember. The file may get four times as long
	// as that, and one entry more: only the next add looks at its size.
	if longest != 17*oneEntry {
		t.Errorf("the file grew to %d entries, want 17", longest/oneEntry)
	}
}

// Some owners change what they have in memory only after the entry is safely
// stored. When the state file is started again by the very same add, the owner
// has not made its change yet. The new entry must be in the file all the same.
func TestStartingAgainKeepsTheEntryThatIsBeingAdded(t *testing.T) {
	path := stateFilePath(t)
	n := openNotebook(t, path, false)
	n.state.tidyAbove = 1
	for i := int64(1); i <= 50; i++ {
		// Like offsetStore.commit: first the state file, then the memory.
		if err := n.state.add(note("a", i)); err != nil {
			t.Fatal(err)
		}
		n.numbers["a"] = i
	}
	n.state.close()
	expectNumbers(t, path, map[string]int64{"a": 50})
}

// The more there is to remember, the longer the file may get before it is
// started again. Otherwise a broker with a lot to remember would do little
// else.
func TestABigStateFileIsNotStartedAgainAllTheTime(t *testing.T) {
	path := stateFilePath(t)
	n := openNotebook(t, path, false)
	n.state.tidyAbove = 1

	startedAgain := 0
	lastSize := int64(0)
	for i := int64(0); i < 5000; i++ {
		n.mustSet(t, fmt.Sprint("thing ", i%1000), i)
		if n.state.size < lastSize {
			startedAgain++
		}
		lastSize = n.state.size
	}
	if startedAgain == 0 || startedAgain > 10 {
		t.Errorf("5000 changes to 1000 things started the state file again %d times, want a few", startedAgain)
	}
	n.state.close()
	reopened := openNotebook(t, path, false)
	if len(reopened.numbers) != 1000 || reopened.numbers["thing 999"] != 4999 || reopened.numbers["thing 0"] != 4000 {
		t.Errorf("after all that the state file holds %d things, thing 999 is %d and thing 0 is %d; want 1000, 4999 and 4000",
			len(reopened.numbers), reopened.numbers["thing 999"], reopened.numbers["thing 0"])
	}

	// Opening it has made the file as short as it can be. When it is opened
	// once more there is nothing to do, and one entry more is no reason to
	// start it again.
	reopened.state.close()
	reopened = openNotebook(t, path, false)
	reopened.state.tidyAbove = 1
	file := reopened.state.file
	reopened.mustSet(t, "thing 0", 1)
	if reopened.state.file != file {
		t.Error("the first entry after opening started the state file again")
	}
}

// If a new file cannot be made, the state file goes on in the old one. It does
// not try again with every single entry.
func TestAStateFileThatCannotBeStartedAgainGoesOn(t *testing.T) {
	lines := captureLog(t)
	path := stateFilePath(t)
	n := openNotebook(t, path, false)
	n.mustSet(t, "a", 0)
	n.state.tidyAbove = 1

	// A folder with files in it stands where the new file would go.
	inTheWay := path + unfinishedSuffix
	if err := os.MkdirAll(filepath.Join(inTheWay, "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	asked := 0
	everything := n.state.everything
	n.state.everything = func() []byte {
		asked++
		return everything()
	}

	for i := int64(1); i <= 1000; i++ {
		n.mustSet(t, "a", i)
	}
	if asked == 0 || asked > 12 {
		t.Errorf("1000 entries led to %d tries to start again, want a few", asked)
	}
	if logged := strings.Count(lines.String(), path+": could not drop old entries"); logged != asked {
		t.Errorf("%d tries failed, and %d lines were logged about it: %s", asked, logged, lines)
	}

	// Once the way is clear, it works again.
	if err := os.RemoveAll(inTheWay); err != nil {
		t.Fatal(err)
	}
	for i := int64(1001); i <= 3000; i++ {
		n.mustSet(t, "a", i)
	}
	if size := fileSize(t, path); size > int64(100*len(note("a", 1))) {
		t.Errorf("the file is %d bytes, and it could have been started again", size)
	}
	n.state.close()
	expectNumbers(t, path, map[string]int64{"a": 3000})
}

// The disk can be full when a new file is written. Half a file may not take
// the place of the old one.
func TestAStateFileThatCannotBeStartedAgainBecauseTheDiskIsFull(t *testing.T) {
	captureLog(t)
	const fullDisk = "/dev/full" // Linux has a file that no byte can be written to
	if _, err := os.Stat(fullDisk); err != nil {
		t.Skip("needs", fullDisk)
	}
	path := stateFilePath(t)
	n := openNotebook(t, path, false)
	n.mustSet(t, "a", 1)
	n.mustSet(t, "b", 2)
	n.state.tidyAbove = 1
	if err := os.Symlink(fullDisk, path+unfinishedSuffix); err != nil {
		t.Fatal(err)
	}

	asked := 0
	everything := n.state.everything
	n.state.everything = func() []byte {
		asked++
		return everything()
	}
	n.mustSet(t, "a", 3)
	if asked != 1 {
		t.Fatalf("there were %d tries to start the state file again, want 1", asked)
	}
	if err := n.state.check(); err != nil {
		t.Errorf("the state file is called broken: %v", err)
	}
	n.state.close()
	expectNumbers(t, path, map[string]int64{"a": 3, "b": 2})
}

// What was left behind by a broker that stopped while it was starting the
// state file again is thrown away. The old file still has everything.
func TestAnUnfinishedNewStateFileIsThrownAway(t *testing.T) {
	path := stateFilePath(t)
	if err := os.WriteFile(path, note("a", 1), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+unfinishedSuffix, note("a", 99)[:5], 0o644); err != nil {
		t.Fatal(err)
	}
	expectNumbers(t, path, map[string]int64{"a": 1})
	if _, err := os.Stat(path + unfinishedSuffix); !os.IsNotExist(err) {
		t.Errorf("the unfinished file is still there")
	}
}

// ---- waiting for the disk ----

// Forty goroutines each store something at the same moment, on a disk that
// needs 20 ms per sync. Taking turns would take 800 ms.
func TestStateFileEntriesShareDiskSyncs(t *testing.T) {
	n := openNotebook(t, stateFilePath(t), true)
	var syncs atomic.Int64
	n.state.waitForDisk = func(*os.File) error {
		time.Sleep(20 * time.Millisecond)
		syncs.Add(1)
		return nil
	}

	var all sync.WaitGroup
	for i := range 40 {
		all.Add(1)
		go func() {
			defer all.Done()
			if err := n.set(fmt.Sprint(i), int64(i)); err != nil {
				t.Errorf("adding: %v", err)
			}
			if err := n.state.makeSafe(); err != nil {
				t.Errorf("making safe: %v", err)
			}
		}()
	}
	all.Wait()
	if count := syncs.Load(); count == 0 || count > 10 {
		t.Errorf("40 changes needed %d disk syncs, want them to share a few", count)
	}
}

// The promise behind makeSafe: when it returns, a sync that began after the
// entry was written has finished. This checks it for many goroutines at once,
// while the state file keeps being started again as well.
func TestWhatIsSafeWasCoveredByASync(t *testing.T) {
	n := openNotebook(t, stateFilePath(t), true)
	n.state.tidyAbove = 2000

	// What the disk has for sure. A sync confirms what was in the file when
	// it began. The numbers in this test only grow.
	var mu sync.Mutex
	confirmed := make(map[string]int64)
	confirm := func(contents []byte) {
		mu.Lock()
		defer mu.Unlock()
		for name, number := range numbersIn(contents) {
			confirmed[name] = max(confirmed[name], number)
		}
	}
	n.state.waitForDisk = func(*os.File) error {
		contents, err := os.ReadFile(n.state.path)
		if err != nil {
			return err
		}
		time.Sleep(50 * time.Microsecond)
		confirm(contents)
		return nil
	}
	everything := n.state.everything
	startedAgain := 0
	n.state.everything = func() []byte {
		startedAgain++
		entries := everything()
		confirm(entries) // the new file is synced before it takes its place
		return entries
	}

	var all sync.WaitGroup
	for i := range 8 {
		all.Add(1)
		go func() {
			defer all.Done()
			name := fmt.Sprint("goroutine ", i)
			for number := int64(1); number <= 200; number++ {
				err := n.set(name, number)
				if err == nil {
					err = n.state.makeSafe()
				}
				if err != nil {
					t.Errorf("storing: %v", err)
					return
				}
				mu.Lock()
				has := confirmed[name]
				mu.Unlock()
				if has < number {
					t.Errorf("%s was told that %d is safe, and the disk has %d", name, number, has)
					return
				}
			}
		}()
	}
	all.Wait()
	if startedAgain < 5 {
		t.Errorf("the state file was started again %d times, too few for this test to mean much", startedAgain)
	}
}

// numbersIn reads the entries of a state file's contents.
func numbersIn(contents []byte) map[string]int64 {
	n := &notebook{numbers: make(map[string]int64)}
	for {
		fields, used := decodeEntry(contents)
		if used == 0 {
			return n.numbers
		}
		n.load(fields)
		contents = contents[used:]
	}
}

// A sync that is already running when an entry is added may have missed it.
func TestARunningSyncDoesNotCountForAStateFile(t *testing.T) {
	n := openNotebook(t, stateFilePath(t), true)
	begins, mayFinish := make(chan bool), make(chan bool)
	n.state.waitForDisk = func(*os.File) error {
		begins <- true
		<-mayFinish
		return nil
	}

	n.mustSet(t, "a", 1)
	first := make(chan error, 1)
	go func() { first <- n.state.makeSafe() }()
	<-begins

	n.mustSet(t, "b", 2)
	second := make(chan error, 1)
	go func() { second <- n.state.makeSafe() }()

	mayFinish <- true // the first sync is done: a is safe, b is not
	if err := <-first; err != nil {
		t.Errorf("the first: %v", err)
	}
	<-begins // so there is a second one
	select {
	case <-second:
		t.Error("b was called safe before a sync that covers it had finished")
	case <-time.After(50 * time.Millisecond):
	}
	mayFinish <- true
	if err := <-second; err != nil {
		t.Errorf("the second: %v", err)
	}

	// With nothing new, there is nothing to wait for.
	if err := n.state.makeSafe(); err != nil {
		t.Errorf("nothing new: %v", err)
	}
}

// The state file can be started again while somebody waits for the disk with the
// old file. The new file has the entry too, and is on the disk, so the one who
// waits is told that all is well.
func TestAStateFileIsStartedAgainWhileSomeoneWaitsForTheDisk(t *testing.T) {
	path := stateFilePath(t)
	n := openNotebook(t, path, true)
	oldFile := n.state.file
	begins, mayFinish := make(chan bool), make(chan bool)
	n.state.waitForDisk = func(file *os.File) error {
		if file != oldFile {
			return file.Sync()
		}
		begins <- true
		<-mayFinish
		return file.Sync() // fails if the file has been closed under our feet
	}

	n.mustSet(t, "a", 1)
	safe := make(chan error, 1)
	go func() { safe <- n.state.makeSafe() }()
	<-begins

	// The next entry starts the state file again, and has to wait for the sync.
	n.state.mu.Lock()
	n.state.tidyAbove = 1
	n.state.mu.Unlock()
	added := make(chan error, 1)
	go func() { added <- n.set("b", 2) }()
	select {
	case <-added:
		t.Error("the state file was started again while a sync of the old file was running")
	case <-time.After(50 * time.Millisecond):
	}

	mayFinish <- true
	if err := <-safe; err != nil {
		t.Errorf("the one who waited for the disk: %v", err)
	}
	if err := <-added; err != nil {
		t.Errorf("the one who started the state file again: %v", err)
	}
	if n.state.file == oldFile {
		t.Error("the state file was not started again")
	}
	if err := n.state.makeSafe(); err != nil {
		t.Errorf("after starting again: %v", err)
	}
	n.state.close()
	expectNumbers(t, path, map[string]int64{"a": 1, "b": 2})
}

// A new file is synced before it takes the place of the old one. So whoever
// wrote something into the old file has nothing to wait for any more.
func TestStartingAgainMakesEverythingSafe(t *testing.T) {
	n := openNotebook(t, stateFilePath(t), true)
	n.mustSet(t, "a", 1)
	n.mustSet(t, "a", 2)
	if err := n.state.startAgain(n.everything()); err != nil {
		t.Fatal(err)
	}
	n.state.waitForDisk = func(*os.File) error {
		t.Error("waited for the disk")
		return nil
	}
	if err := n.state.makeSafe(); err != nil {
		t.Errorf("makeSafe: %v", err)
	}
}

func TestWithoutFsyncNobodyWaitsForAStateFile(t *testing.T) {
	n := openNotebook(t, stateFilePath(t), false)
	n.state.waitForDisk = func(*os.File) error {
		t.Error("waited for the disk")
		return nil
	}
	n.mustSet(t, "a", 1)
	if err := n.state.makeSafe(); err != nil {
		t.Errorf("makeSafe: %v", err)
	}
}

// ---- when the disk fails ----

func TestAStateFileTakesNothingMoreAfterAFailedSync(t *testing.T) {
	n := openNotebook(t, stateFilePath(t), true)
	n.mustSet(t, "a", 1)
	if err := n.state.makeSafe(); err != nil {
		t.Fatal(err)
	}
	if err := n.state.check(); err != nil {
		t.Errorf("a state file that works is called broken: %v", err)
	}

	broken := errors.New("the disk is on fire")
	n.state.waitForDisk = func(*os.File) error { return broken }
	n.mustSet(t, "a", 2)
	for range 2 {
		if err := n.state.makeSafe(); !errors.Is(err, broken) || !strings.Contains(err.Error(), n.state.path) {
			t.Errorf("a failed sync gave %v, want an error that names the file and says %q", err, broken)
		}
	}

	// Even if the disk works again: nobody knows what is in the file now.
	n.state.waitForDisk = func(*os.File) error { return nil }
	if err := n.set("a", 3); !errors.Is(err, broken) {
		t.Errorf("adding after a failure gave %v", err)
	}
	if err := n.state.makeSafe(); !errors.Is(err, broken) {
		t.Errorf("makeSafe after a failure gave %v", err)
	}
	if err := n.state.check(); !errors.Is(err, broken) {
		t.Errorf("check after a failure gave %v", err)
	}
}

// An entry that was safe before the failure stays safe, and everyone who is
// still waiting is told.
func TestAFailedSyncFailsEveryoneWhoIsWaiting(t *testing.T) {
	n := openNotebook(t, stateFilePath(t), true)
	broken := errors.New("the disk is on fire")
	n.state.waitForDisk = func(*os.File) error {
		time.Sleep(20 * time.Millisecond)
		return broken
	}

	const waiting = 10
	failed := make(chan error)
	for i := range waiting {
		go func() {
			err := n.set(fmt.Sprint(i), 1)
			if err == nil {
				err = n.state.makeSafe()
			}
			failed <- err
		}()
	}
	for range waiting {
		if err := <-failed; !errors.Is(err, broken) {
			t.Errorf("got %v, want %q", err, broken)
		}
	}
}

// A write can fail while someone waits for a sync that fails as well. The
// first failure is the one that counts, and one line in the log is enough.
func TestTwoStateFileFailuresAtTheSameTime(t *testing.T) {
	lines := captureLog(t)
	n := openNotebook(t, stateFilePath(t), true)
	begins, mayFinish := make(chan bool), make(chan bool)
	n.state.waitForDisk = func(*os.File) error {
		begins <- true
		<-mayFinish
		return errors.New("the disk is on fire")
	}
	n.mustSet(t, "a", 1)
	waits := make(chan error, 1)
	go func() { waits <- n.state.makeSafe() }()
	<-begins

	n.state.file.Close()
	first := n.set("a", 2)
	if first == nil {
		t.Fatal("a write that failed was called good")
	}
	mayFinish <- true
	if err := <-waits; err == nil || err.Error() != first.Error() {
		t.Errorf("the one who waited was told %v, want the first failure: %v", err, first)
	}
	if logged := strings.Count(lines.String(), "writing failed"); logged != 1 {
		t.Errorf("%d lines were logged, want 1: %s", logged, lines)
	}
}

func TestAStateFileTakesNothingMoreAfterAFailedWrite(t *testing.T) {
	n := openNotebook(t, stateFilePath(t), false)
	n.mustSet(t, "a", 1)
	n.state.file.Close() // from now on every write fails
	for range 2 {
		if err := n.set("a", 2); err == nil {
			t.Error("a write that failed was called good")
		}
	}
	if err := n.state.makeSafe(); err == nil {
		t.Error("makeSafe after a failed write was called good")
	}
	if err := n.state.check(); err == nil {
		t.Error("the state file is not called broken after a failed write")
	}
}

// A broker that cannot read its state file may not start with an empty one. It
// would forget everything.
func TestAStateFileThatCannotBeOpened(t *testing.T) {
	n := &notebook{numbers: make(map[string]int64)}
	if _, err := openStateFile(filepath.Join(t.TempDir(), "nowhere", "~state file"), true, n.load, n.everything); err == nil {
		t.Error("a state file was opened in a folder that does not exist")
	}

	// Something that can be opened, and then cannot be synced.
	if _, err := os.Stat(os.DevNull); err != nil || runtime.GOOS != "linux" {
		t.Skip("the rest needs Linux")
	}
	path := stateFilePath(t)
	if err := os.Symlink(os.DevNull, path); err != nil {
		t.Fatal(err)
	}
	if _, err := openStateFile(path, false, n.load, n.everything); err == nil {
		t.Error("a state file was opened on a disk that does not confirm anything")
	}
}
