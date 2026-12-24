package main

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// ---- helpers ----

// wordsFrom returns changes that come one after another, all from one term. In
// these tests a change is just a word.
func wordsFrom(first, term int64, words ...string) []entry {
	var entries []entry
	for i, word := range words {
		entries = append(entries, entry{number: first + int64(i), term: term, change: []byte(word)})
	}
	return entries
}

// bytesOf returns changes the way they are in a file of the journal.
func bytesOf(entries []entry) []byte {
	var contents []byte
	for _, e := range entries {
		contents = appendEntry(contents, e)
	}
	return contents
}

// writeJournalFile puts a file of the journal into a folder.
func writeJournalFile(t testing.TB, dir string, first int64, contents []byte) (path string) {
	t.Helper()
	path = newJournalFiles(dir, false).pathOf(first)
	if err := os.WriteFile(path, contents, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// journalFileNames returns the names of the files that the journal in a folder
// has, without the zeroes and in order.
func journalFileNames(t testing.TB, dir string) string {
	t.Helper()
	files, err := newJournalFiles(dir, false).list()
	if err != nil {
		t.Fatal(err)
	}
	return strings.Trim(fmt.Sprint(files), "[]")
}

// lastJournalFile returns the path of the file that the journal in a folder
// ends with.
func lastJournalFile(t testing.TB, dir string) string {
	t.Helper()
	f := newJournalFiles(dir, false)
	files, err := f.list()
	if err != nil || len(files) == 0 {
		t.Fatalf("the folder %s has no journal (error %v)", dir, err)
	}
	return f.pathOf(files[len(files)-1])
}

// entriesIn returns everything that is in the files of the journal in a folder.
func entriesIn(t testing.TB, dir string) []entry {
	t.Helper()
	f := newJournalFiles(dir, false)
	files, err := f.list()
	if err != nil {
		t.Fatal(err)
	}
	var entries []entry
	for _, first := range files {
		entries = append(entries, entriesInFile(t, f.pathOf(first))...)
	}
	return entries
}

func entriesInFile(t testing.TB, path string) (entries []entry) {
	t.Helper()
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for rest := bytes.NewReader(contents); rest.Len() > 0; {
		e, found, err := readEntry(rest, int64(rest.Len()))
		if err != nil || !found {
			t.Fatalf("%s has something in it that is not a change", path)
		}
		entries = append(entries, e)
	}
	return entries
}

// lastChange returns the number of the last change that was written to the
// journal in a folder.
func lastChange(t testing.TB, dir string) int64 {
	t.Helper()
	if entries := entriesIn(t, dir); len(entries) > 0 {
		return entries[len(entries)-1].number
	}
	// There was a checkpoint, and nothing after it.
	number, err := strconv.ParseInt(journalFileNames(t, dir), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return number - 1
}

// changesIn returns the changes that are in the journal of a data folder,
// without the empty ones that new leaders begin with.
func changesIn(t testing.TB, dir string) (changes [][]byte) {
	t.Helper()
	for _, e := range entriesIn(t, dir) {
		if len(e.change) > 0 {
			changes = append(changes, e.change)
		}
	}
	return changes
}

// add writes changes to the journal, and waits until the disk has them.
func (f *journalFiles) add(entries []entry) error {
	if err := f.write(entries); err != nil {
		return err
	}
	return f.makeSafe()
}

// openFiles opens a journal, and closes it when the test ends.
func openFiles(t testing.TB, dir string, checkpoint entry, keepOld int) (*journalFiles, []entry, error) {
	t.Helper()
	f := newJournalFiles(dir, true)
	f.keepOld = keepOld
	t.Cleanup(f.close)
	entries, err := f.open(checkpoint)
	return f, entries, err
}

// ---- entries ----

// The layout of an entry, byte by byte. A later version of the broker has to
// read what this one writes, so this may not change.
func TestJournalEntryBytes(t *testing.T) {
	want := []byte{
		0, 0, 0, 22, // how many bytes follow
		0, 0, 0, 0, // the checksum, see below
		0, 0, 0, 0, 0, 0, 1, 2, // number 258
		0, 0, 0, 0, 0, 0, 0, 7, // term 7
		'h', 'i',
	}
	checksum := crc32.Checksum(want[8:], crc32c)
	copy(want[4:], []byte{byte(checksum >> 24), byte(checksum >> 16), byte(checksum >> 8), byte(checksum)})
	got := bytesOf(wordsFrom(258, 7, "hi"))
	if !bytes.Equal(got, want) {
		t.Fatalf("entry bytes\n got: %v\nwant: %v", got, want)
	}

	// More bytes after it belong to the next entry.
	more := append(got, 0, 0, 0)
	e, found, err := readEntry(bytes.NewReader(more), int64(len(more)))
	if err != nil || !found || e.number != 258 || e.term != 7 || string(e.change) != "hi" {
		t.Errorf("read back: %+v and error %v", e, err)
	}

	// The change that a new leader begins with is empty.
	empty := bytesOf([]entry{{number: 1, term: 1}})
	e, found, err = readEntry(bytes.NewReader(empty), int64(len(empty)))
	if err != nil || !found || e.number != 1 || e.term != 1 || e.change != nil {
		t.Errorf("read back: %+v and error %v", e, err)
	}
}

func TestWhatIsNotAWholeEntryIsNotRead(t *testing.T) {
	isRead := func(contents []byte) bool {
		_, found, err := readEntry(bytes.NewReader(contents), int64(len(contents)))
		if err != nil {
			t.Fatalf("reading %v: %v", contents, err)
		}
		return found
	}

	whole := bytesOf(wordsFrom(5, 1, "hello"))
	for length := range whole {
		if isRead(whole[:length]) {
			t.Errorf("the first %d of %d bytes were taken for an entry", length, len(whole))
		}
	}
	for i := range whole {
		damaged := bytes.Clone(whole)
		damaged[i] ^= 0x40
		if isRead(damaged) {
			t.Errorf("an entry with a changed byte at position %d was read", i)
		}
	}
	// Lengths that make no sense. A piece of a file that is all zeroes is what
	// a power cut can leave behind.
	for _, length := range [][]byte{{0, 0, 0, 0}, {0, 0, 0, 3}, {0, 0, 0, 19}, {0xff, 0xff, 0xff, 0xff}} {
		if isRead(append(length, make([]byte, 40)...)) {
			t.Errorf("an entry with the length %v was read", length)
		}
		empty := bytesOf([]entry{{number: 5, term: 1}})
		copy(empty, length)
		if isRead(empty) {
			t.Errorf("an entry with the right checksum and the length %v was read", length)
		}
	}
}

func TestWhichFileAChangeIsIn(t *testing.T) {
	dir := t.TempDir()
	for _, first := range []int64{1, 5, 9} {
		writeJournalFile(t, dir, first, nil)
	}
	f := newJournalFiles(dir, false)
	for number, first := range map[int64]int64{1: 1, 4: 1, 5: 5, 8: 5, 9: 9, 100: 9} {
		if got, want := f.pathWith(number), f.pathOf(first); got != want {
			t.Errorf("change %d is in %s, want %s", number, got, want)
		}
	}
}

// ---- how a journal is read ----

// A leader has replaced some of the changes at the end. The new ones come after
// the old ones in the file, and take their places.
func TestChangesThatAreReplaced(t *testing.T) {
	for _, c := range []struct {
		files map[int64][]entry
		want  string
	}{
		{map[int64][]entry{1: wordsFrom(1, 1, "a", "b", "c", "d")}, "a1 b1 c1 d1"},
		{map[int64][]entry{1: slices.Concat(wordsFrom(1, 1, "a", "b", "c", "d"), wordsFrom(3, 2, "x"))}, "a1 b1 x2"},
		{map[int64][]entry{1: slices.Concat(wordsFrom(1, 1, "a", "b", "c", "d"), wordsFrom(3, 2, "x", "y", "z"))}, "a1 b1 x2 y2 z2"},
		{map[int64][]entry{1: slices.Concat(wordsFrom(1, 1, "a", "b"), wordsFrom(1, 2, "x"), wordsFrom(1, 3, "y"))}, "y3"},
		// The next file begins with what was not in the checkpoint. It counts,
		// and not what the file before it has in that place.
		{map[int64][]entry{1: wordsFrom(1, 1, "a", "b", "c", "d"), 3: wordsFrom(3, 1, "c", "d", "e")}, "a1 b1 c1 d1 e1"},
		{map[int64][]entry{1: wordsFrom(1, 1, "a", "b", "c", "d"), 3: wordsFrom(3, 2, "x")}, "a1 b1 x2"},
		{map[int64][]entry{1: wordsFrom(1, 1, "a", "b", "c", "d"), 3: nil}, "a1 b1"},
		{map[int64][]entry{1: wordsFrom(1, 1, "a", "b", "c", "d"), 5: wordsFrom(5, 1, "e")}, "a1 b1 c1 d1 e1"},
		// A change from before the file cannot be replaced in it.
		{map[int64][]entry{1: wordsFrom(1, 1, "a", "b"), 3: slices.Concat(wordsFrom(3, 1, "c"), wordsFrom(2, 9, "x"))}, "a1 b1 c1"},
	} {
		dir := t.TempDir()
		for first, entries := range c.files {
			writeJournalFile(t, dir, first, bytesOf(entries))
		}
		f, entries, err := openFiles(t, dir, entry{}, 0)
		if err != nil {
			t.Fatalf("want %q, got error %v", c.want, err)
		}
		if got := showAll(entries[1:]); got != c.want || entries[0].number != 0 {
			t.Errorf("the journal is %q after change %d, want %q after change 0", got, entries[0].number, c.want)
		}

		// And it goes on from there, in the last file.
		last := entries[len(entries)-1].number
		if err := f.add(wordsFrom(last+1, 9, "new")); err != nil {
			t.Fatal(err)
		}
		_, entries, err = openFiles(t, dir, entry{}, 0)
		if got := strings.TrimSpace(c.want + " new9"); err != nil || showAll(entries[1:]) != got {
			t.Errorf("after adding a change the journal is %q (error %v), want %q", showAll(entries[1:]), err, got)
		}
	}
}

// A whole entry with a right checksum can still be something that was never
// meant to be there: what is left of an older entry, behind a new one. It is
// cut off like a damaged one.
func TestEntriesThatDoNotFitAreCutOff(t *testing.T) {
	captureLog(t)
	good := slices.Concat(wordsFrom(3, 2, "a"), wordsFrom(4, 3, "b"))
	for what, stranger := range map[string][]entry{
		"a change is missing in between":                                                wordsFrom(6, 3, "x"),
		"it is from an older term than the last one":                                    wordsFrom(5, 2, "x"),
		"it takes the place of a change, and is from an older term than the one before": wordsFrom(4, 1, "x"),
		"it belongs into the file before this one":                                      wordsFrom(2, 9, "x"),
	} {
		dir := t.TempDir()
		path := writeJournalFile(t, dir, 3, bytesOf(slices.Concat(good, stranger, wordsFrom(5, 3, "y"))))
		f, entries, err := openFiles(t, dir, entry{number: 2, term: 1}, 0)
		if err != nil || showAll(entries[1:]) != "a2 b3" {
			t.Errorf("%s: the journal is %q (error %v), want %q", what, showAll(entries), err, "a2 b3")
			continue
		}
		if err := f.tidyUp(2); err != nil {
			t.Fatal(err)
		}
		if size := fileSize(t, path); size != int64(len(bytesOf(good))) {
			t.Errorf("%s: the file has %d bytes after tidying up, want %d", what, size, len(bytesOf(good)))
		}
	}
}

// The checkpoint says that the journal goes on in a file, and that file is not
// there. Starting without it would quietly forget everything in it.
func TestAFileOfTheJournalIsMissing(t *testing.T) {
	for what, files := range map[string][]int64{"no file at all": nil, "only a later file": {7}, "only an earlier file": {1}} {
		dir := t.TempDir()
		for _, first := range files {
			writeJournalFile(t, dir, first, bytesOf(wordsFrom(first, 1, "x")))
		}
		f, _, err := openFiles(t, dir, entry{number: 2, term: 1}, 1)
		if missing := f.pathOf(3); err == nil || !strings.Contains(err.Error(), missing) {
			t.Errorf("%s: got error %v, want one that names %s", what, err, missing)
		}
	}
}

// The first of three files has lost its end, so the second one does not go on
// where the first one ends.
func TestAGapInTheJournal(t *testing.T) {
	lines := captureLog(t)
	prepare := func() string {
		dir := t.TempDir()
		contents := bytesOf(wordsFrom(1, 1, "a", "b", "c"))
		writeJournalFile(t, dir, 1, contents[:len(contents)-3])
		writeJournalFile(t, dir, 4, bytesOf(wordsFrom(4, 1, "d")))
		writeJournalFile(t, dir, 5, bytesOf(wordsFrom(5, 1, "e")))
		return dir
	}

	// With -fsync=false a power cut can do that. What came before the gap is
	// kept, and the rest is of no use.
	f := newJournalFiles(prepare(), false)
	defer f.close()
	entries, err := f.open(entry{})
	if err != nil || showAll(entries[1:]) != "a1 b1" {
		t.Errorf("without fsync the journal is %q (error %v), want %q", showAll(entries), err, "a1 b1")
	}
	if got := journalFileNames(t, f.dir); got != "1" {
		t.Errorf("without fsync the journal has the files %s, want only 1", got)
	}
	if got := strings.Count(lines.String(), "is of no use and is deleted"); got != 2 {
		t.Errorf("without fsync the broker logged %q", lines)
	}

	// With fsync the disk had confirmed the first file before the second was
	// made. So it has lost something that it had confirmed. Whoever looks into
	// that needs the files as they are.
	dir := prepare()
	before := everyFile(t, dir)
	_, _, err = openFiles(t, dir, entry{}, 0)
	if err == nil || !strings.Contains(err.Error(), "ends with change 2") || !strings.Contains(err.Error(), "starts with change 4") {
		t.Errorf("with fsync: got error %v, want one that says where the gap is", err)
	}
	for path, contents := range everyFile(t, dir) {
		if contents != before[path] {
			t.Errorf("with fsync the file %s was changed", path)
		}
	}
	if got := journalFileNames(t, dir); got != "1 4 5" {
		t.Errorf("with fsync the journal has the files %s, want all three as before", got)
	}
}

// The last changes may be in a file without the disk having them, because the
// broker was killed before it could wait for that. From now on others rely on
// them. So the broker waits for the disk first.
func TestWhatIsReadAtTheStartIsMadeSafe(t *testing.T) {
	dir := t.TempDir()
	writeJournalFile(t, dir, 1, bytesOf(wordsFrom(1, 1, "a", "b")))
	writeJournalFile(t, dir, 3, bytesOf(wordsFrom(3, 1, "c")))
	for _, syncWrites := range []bool{true, false} {
		f := newJournalFiles(dir, syncWrites)
		var synced []string
		f.waitForDisk = func(file *os.File) error {
			synced = append(synced, strings.TrimLeft(filepath.Base(file.Name()), journalFilePrefix+"0"))
			return nil
		}
		if _, err := f.open(entry{}); err != nil {
			t.Fatal(err)
		}
		f.close()
		if want := []string{"1", "3"}; !slices.Equal(synced, want) {
			t.Errorf("the files %q were synced, want %q", synced, want)
		}
	}

	broken := errors.New("the disk is on fire")
	f := newJournalFiles(dir, true)
	defer f.close()
	f.waitForDisk = func(*os.File) error { return broken }
	if _, err := f.open(entry{}); !errors.Is(err, broken) {
		t.Errorf("the disk does not confirm the journal: got error %v, want %q", err, broken)
	}
}

// ---- the file from before the checkpoint ----

// If there are other brokers, a broker still knows some changes that are in its
// checkpoint already. They are in the file before the checkpoint.
func TestTheOldFileIsForOtherBrokers(t *testing.T) {
	old := wordsFrom(3, 1, "c", "d", "e", "f")
	for _, c := range []struct {
		what    string
		old     []byte
		keepOld int
		want    string // what is still known, beginning with a change that is only there for its number and its term
		first   int64
	}{
		{"with other brokers", bytesOf(old), 1, "-1 d1 x2 y2", 3},
		{"without other brokers", bytesOf(old), 0, "-1 x2 y2", 4},
		// The rest is about an old file that will not do. The broker can work
		// without it.
		{"the old file ends too early", bytesOf(old[:1]), 1, "-1 x2 y2", 4},
		{"the old file is empty", nil, 1, "-1 x2 y2", 4},
		{"the old file is damaged", bytes.Repeat([]byte{7}, 100), 1, "-1 x2 y2", 4},
		{"the old file has something else in this place", bytesOf(wordsFrom(3, 9, "c", "d")), 1, "-1 x2 y2", 4},
	} {
		dir := t.TempDir()
		writeJournalFile(t, dir, 1, bytesOf(wordsFrom(1, 1, "a", "b"))) // this one is even older
		writeJournalFile(t, dir, 3, c.old)
		writeJournalFile(t, dir, 5, bytesOf(wordsFrom(5, 2, "x", "y")))
		f, entries, err := openFiles(t, dir, entry{number: 4, term: 1}, c.keepOld)
		if err != nil || showAll(entries) != c.want || entries[0].number != c.first {
			t.Errorf("%s: the journal is %q from change %d on (error %v), want %q from change %d on", c.what, showAll(entries), entries[0].number, err, c.want, c.first)
		}
		if err := f.tidyUp(4); err != nil {
			t.Fatal(err)
		}
		if got, want := journalFileNames(t, dir), []string{"5", "3 5"}[c.keepOld]; got != want {
			t.Errorf("%s: after tidying up the journal has the files %s, want %s", c.what, got, want)
		}
	}
}

func TestDeletingOldFiles(t *testing.T) {
	for _, c := range []struct {
		files      []int64
		checkpoint int64
		keepOld    int
		want       string
		wantOldest int64
	}{
		{[]int64{1, 5}, 4, 0, "5", 5},
		{[]int64{1, 5}, 4, 1, "1 5", 1},
		{[]int64{1, 5, 9}, 8, 0, "9", 9},
		{[]int64{1, 5, 9}, 8, 1, "5 9", 5},
		{[]int64{1, 5, 9}, 4, 0, "5 9", 5}, // the next checkpoint is not there yet
		{[]int64{1, 5, 9}, 4, 1, "1 5 9", 1},
		{[]int64{5}, 4, 1, "5", 5},
	} {
		dir := t.TempDir()
		for _, first := range c.files {
			writeJournalFile(t, dir, first, nil)
		}
		f := newJournalFiles(dir, true)
		f.keepOld = c.keepOld
		oldest := f.deleteOld(c.checkpoint)
		if got := journalFileNames(t, dir); got != c.want || oldest != c.wantOldest {
			t.Errorf("of the files %v there are %s left after a checkpoint at %d, and the oldest change is %d; want %s and %d",
				c.files, got, c.checkpoint, oldest, c.want, c.wantOldest)
		}
	}
}

// ---- writing ----

// Changes that nobody waits for are written at once. When the disk is to have
// them, the rules ask for the same changes once more, and then they must not
// be in the file twice.
func TestWritingTheSameChangesAgain(t *testing.T) {
	dir := t.TempDir()
	writeJournalFile(t, dir, 1, nil)
	f, _, err := openFiles(t, dir, entry{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		entries []entry
		want    string // everything that is in the file
	}{
		{wordsFrom(1, 1, "a", "b"), "a1 b1"},
		{wordsFrom(1, 1, "a", "b"), "a1 b1"},
		{wordsFrom(2, 1, "b", "c", "d"), "a1 b1 c1 d1"},
		{nil, "a1 b1 c1 d1"},
		{wordsFrom(5, 1, "e"), "a1 b1 c1 d1 e1"},
		// These are not the same: they come from a later term.
		{wordsFrom(4, 2, "x", "y"), "a1 b1 c1 d1 e1 x2 y2"},
		{wordsFrom(3, 3, "z"), "a1 b1 c1 d1 e1 x2 y2 z3"},
		{wordsFrom(3, 3, "z", "a"), "a1 b1 c1 d1 e1 x2 y2 z3 a3"},
	} {
		if err := f.write(c.entries); err != nil {
			t.Fatal(err)
		}
		if got := showAll(entriesIn(t, dir)); got != c.want {
			t.Errorf("after writing %q the file has %q, want %q", showAll(c.entries), got, c.want)
		}
	}

	// It is the same in the next file, and after a restart.
	if err := f.goOn(2, wordsFrom(3, 3, "z", "a")); err != nil {
		t.Fatal(err)
	}
	f.write(wordsFrom(3, 3, "z", "a", "b"))
	f, _, err = openFiles(t, dir, entry{number: 2, term: 1}, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.write(wordsFrom(5, 3, "b", "c"))
	if got, want := showAll(entriesIn(t, dir)), "a1 b1 c1 d1 e1 x2 y2 z3 a3 z3 a3 b3 c3"; got != want {
		t.Errorf("in the end the files have %q, want %q", got, want)
	}
}

// ---- the next file ----

// The new file gets its name when it is whole. What a broker leaves behind that
// is killed before that is not a file of the journal.
func TestTheNextFile(t *testing.T) {
	dir := t.TempDir()
	writeJournalFile(t, dir, 1, nil)
	f, _, err := openFiles(t, dir, entry{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.add(wordsFrom(1, 1, "a", "b", "c", "d"))
	if err := os.WriteFile(f.pathOf(3)+"~new", []byte("half a jour"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := journalFileNames(t, dir); got != "1" {
		t.Errorf("the journal has the files %s, want only 1", got)
	}

	// Changes 1 and 2 are going to be in the checkpoint, and 3 and 4 are not.
	if err := f.goOn(2, wordsFrom(3, 1, "c", "d")); err != nil {
		t.Fatal(err)
	}
	f.add(wordsFrom(4, 2, "x"))
	for checkpoint, want := range map[int64]string{0: "a1 b1 c1 x2", 2: "c1 x2"} {
		_, entries, err := openFiles(t, dir, entry{number: checkpoint, term: 1}, 0)
		if err != nil || showAll(entries[1:]) != want {
			t.Errorf("with a checkpoint after change %d the journal is %q (error %v), want %q", checkpoint, showAll(entries[1:]), err, want)
		}
	}

	// The next file cannot be written, because a folder has the name that it
	// would have until it is whole.
	if err := os.Mkdir(f.pathOf(4)+"~new", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := f.goOn(3, wordsFrom(4, 2, "x")); err == nil || journalFileNames(t, dir) != "1 3" {
		t.Errorf("got error %v, and the journal has the files %s, want an error and no new file", err, journalFileNames(t, dir))
	}

	// Something is there already where the next file should go. The broker does
	// not know what it is, so it does not write over it.
	inTheWay := writeJournalFile(t, dir, 5, []byte("what is this?"))
	if err := f.goOn(4, nil); err == nil || !strings.Contains(err.Error(), inTheWay) {
		t.Errorf("got error %v, want one that names %s", err, inTheWay)
	}
	if left, _ := os.ReadFile(inTheWay); string(left) != "what is this?" {
		t.Errorf("the file in the way holds %q now", left)
	}
}

// ---- after a copy ----

// The broker gets a copy of everything up to change 70. The journal goes on after
// that, and everything in the old files is out of date, also what did not count
// yet. If the broker is killed on the way, it is the checkpoint that says which
// files are the right ones.
func TestTheJournalGoesOnAfterACopy(t *testing.T) {
	dir := t.TempDir()
	writeJournalFile(t, dir, 1, bytesOf(wordsFrom(1, 1, "a", "b")))
	writeJournalFile(t, dir, 3, bytesOf(wordsFrom(3, 1, "c", "d")))
	before := entry{number: 2, term: 1}
	f, _, err := openFiles(t, dir, before, 1)
	if err != nil {
		t.Fatal(err)
	}

	// The checkpoint cannot be stored. So nothing has changed.
	full := errors.New("the disk is full")
	copied := entry{number: 70, term: 4, change: []byte("everything up to here")}
	if err := f.startFrom(copied, func() error { return full }); err != full {
		t.Errorf("the checkpoint cannot be stored, and the error is %v", err)
	}
	if err := f.add(wordsFrom(5, 2, "e")); err != nil {
		t.Fatal(err)
	}
	if got, want := journalFileNames(t, dir)+": "+showAll(entriesIn(t, dir)), "1 3: a1 b1 c1 d1 e2"; got != want {
		t.Errorf("the checkpoint was not stored, and there is %q, want %q", got, want)
	}

	// This time it works. When the checkpoint is stored, everything that is
	// needed is there, for a broker that is killed before that or after it.
	var killed string
	oldFile := f.file
	if err := f.startFrom(copied, func() error { killed = copyFolder(t, dir); return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := oldFile.Stat(); err == nil {
		t.Errorf("the old file is still open")
	}
	if f.first != 71 || f.last.number != 70 || f.last.term != 4 {
		t.Errorf("the file begins with change %d, after change %d of term %d; want change 71, after change 70 of term 4", f.first, f.last.number, f.last.term)
	}
	for _, c := range []struct {
		checkpoint entry
		want       string // what comes after the checkpoint
		wantFiles  string // when everything is tidied up
	}{
		{before, "c1 d1 e2", "1 3"},
		{entry{number: 70, term: 4}, "", "3 71"}, // one old file is kept, and goes after the next checkpoint
	} {
		again := copyFolder(t, killed)
		for range 2 { // the second start finds what the first one has tidied up
			g, entries, err := openFiles(t, again, c.checkpoint, 1)
			if err != nil {
				t.Fatalf("killed in the middle, with the checkpoint after change %d: %v", c.checkpoint.number, err)
			}
			last := entries[len(entries)-1]
			if got := showAll(g.after(entries, c.checkpoint.number)); got != c.want || last.number < c.checkpoint.number {
				t.Errorf("killed in the middle, with the checkpoint after change %d: the journal goes on with %q, want %q", c.checkpoint.number, got, c.want)
			}
			if err := g.tidyUp(c.checkpoint.number); err != nil {
				t.Fatal(err)
			}
			if got := journalFileNames(t, again); got != c.wantFiles {
				t.Errorf("killed in the middle, with the checkpoint after change %d: the journal has the files %s, want %s", c.checkpoint.number, got, c.wantFiles)
			}
			if err := g.add([]entry{{number: last.number + 1, term: 9}}); err != nil {
				t.Fatal(err)
			}
			c.want = strings.TrimSpace(c.want + " -9")
		}
	}

	// It goes on in the new file, and the old ones are gone.
	if err := f.add(wordsFrom(71, 4, "x", "y")); err != nil {
		t.Fatal(err)
	}
	if got, want := journalFileNames(t, dir)+": "+showAll(entriesIn(t, dir)), "71: x4 y4"; got != want {
		t.Errorf("after the copy there is %q, want %q", got, want)
	}
	if err := f.goOn(71, wordsFrom(72, 4, "y")); err != nil {
		t.Errorf("the next file: %v", err)
	}
	if left, _ := filepath.Glob(filepath.Join(dir, "*~new")); len(left) > 0 {
		t.Errorf("something was left behind: %v", left)
	}

	// A file that was never finished does not take the place of one that was.
	if err := os.WriteFile(unfinished(f.pathOf(72)), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, entries, err := openFiles(t, dir, entry{number: 71, term: 4}, 1); err != nil || showAll(entries[1:]) != "y4" {
		t.Errorf("the journal goes on with %q (error %v), want %q", showAll(entries[1:]), err, "y4")
	}
}

// after returns the changes that come after the one with this number.
func (f *journalFiles) after(entries []entry, number int64) []entry {
	return entries[number-entries[0].number+1:]
}

// ---- a game ----

// This plays with the files of a journal like a broker does, and compares them
// all the time with a simple list. Changes are added, and replaced as long as
// they do not count; the journal goes on in new files; and the broker is killed,
// also in the middle of a write.
func TestJournalFilesInAGame(t *testing.T) {
	captureLog(t)
	totals := make(map[string]int)
	for seed := range int64(60) {
		g := &filesGame{t: t, dice: rand.New(rand.NewSource(seed)), totals: totals}
		g.play()
		if t.Failed() {
			t.Fatalf("this was game %d", seed)
		}
	}
	for _, what := range []string{"added", "replaced", "next file", "next file with changes that do not count yet", "checkpoint stored", "restart", "killed while writing", "old changes were still there", "written again"} {
		if totals[what] < 60 {
			t.Errorf("%q came up %d times, too few for this test to mean much", what, totals[what])
		}
	}
	t.Logf("in all games together: %v", totals)
}

type filesGame struct {
	t      *testing.T
	dice   *rand.Rand
	totals map[string]int

	dir     string
	keepOld int
	files   *journalFiles

	journal    []entry // what should be in the files, from change 1 on
	term       int64
	counts     int64 // up to here nothing can be replaced any more
	checkpoint int64 // the last change that is in the stored checkpoint
	next       int64 // the one of the checkpoint that is being stored
}

func (g *filesGame) play() {
	g.dir, g.keepOld, g.term = g.t.TempDir(), g.dice.Intn(2), 1
	writeJournalFile(g.t, g.dir, 1, nil)
	g.open(g.dir)
	for range 100 {
		switch dice := g.dice.Intn(10); {
		case dice < 4:
			g.totals["added"]++
			g.add(int64(len(g.journal)) + 1)
		case dice < 6:
			if g.counts < int64(len(g.journal)) {
				g.totals["replaced"]++
				g.term++
				g.add(g.counts + 1 + g.dice.Int63n(int64(len(g.journal))-g.counts))
			}
		case dice < 7:
			g.counts += g.dice.Int63n(int64(len(g.journal)) - g.counts + 1)
		case dice < 8:
			g.goOn()
		default:
			g.totals["restart"]++
			g.files.close()
			g.open(g.dir)
		}
		if g.t.Failed() {
			return
		}
	}
}

// add writes some changes, the first of them with this number. Sometimes the
// broker is killed before all of it is in the file.
func (g *filesGame) add(first int64) {
	if last := int64(len(g.journal)); first > last && last > g.counts && g.dice.Intn(3) == 0 {
		// The last changes were written without waiting for the disk. Now they
		// come once more, together with the new ones.
		again := g.counts + g.dice.Int63n(last-g.counts)
		if err := g.files.write(g.journal[again:]); err != nil {
			g.t.Fatal(err)
		}
		g.totals["written again"]++
	}
	before := g.files.size
	var entries []entry
	for i := range int64(1 + g.dice.Intn(4)) {
		entries = append(entries, entry{number: first + i, term: g.term, change: bytes.Repeat([]byte{byte('a' + g.dice.Intn(26))}, 1+g.dice.Intn(40))})
	}
	if err := g.files.add(entries); err != nil {
		g.t.Fatal(err)
	}
	if g.dice.Intn(4) > 0 {
		g.journal = append(g.journal[:first-1], entries...)
		return
	}

	g.totals["killed while writing"]++
	path := g.files.file.Name()
	written := before + g.dice.Int63n(g.files.size-before+1) // this much made it to the disk
	g.files.close()
	contents, err := os.ReadFile(path)
	if err != nil {
		g.t.Fatal(err)
	}
	for _, e := range entries {
		if before += entrySize(e); before > written {
			break
		}
		g.journal = append(g.journal[:e.number-1], e) // this one is whole
	}
	switch behind := contents[written:]; {
	case len(behind) == 0 || g.dice.Intn(3) == 0:
		contents = contents[:written]
	case g.dice.Intn(2) == 0:
		clear(behind)
	default:
		wrong := behind[0] ^ 1 // by chance the first byte could be the right one
		g.dice.Read(behind)
		behind[0] = wrong
	}
	if err := os.WriteFile(path, contents, 0o644); err != nil {
		g.t.Fatal(err)
	}
	g.open(g.dir)
}

// goOn begins a checkpoint, and the next file with it. Now and then the broker
// is killed before the checkpoint is stored.
func (g *filesGame) goOn() {
	if g.counts < g.files.first {
		return // the file has nothing in it that could go into a checkpoint
	}
	g.totals["next file"]++
	g.next = g.counts
	rest := g.journal[g.next:]
	if len(rest) > 0 {
		g.totals["next file with changes that do not count yet"]++
	}
	if err := g.files.goOn(g.next, rest); err != nil {
		g.t.Fatal(err)
	}
	if g.dice.Intn(4) > 0 {
		g.totals["checkpoint stored"]++
		g.checkpoint = g.next
		g.files.deleteOld(g.checkpoint)
	}
}

// open starts a broker, and checks that it finds what should be there.
func (g *filesGame) open(dir string) {
	last := entry{number: g.checkpoint}
	if g.checkpoint > 0 {
		last.term = g.journal[g.checkpoint-1].term
	}
	g.files = newJournalFiles(dir, true)
	g.files.waitForDisk = func(*os.File) error { return nil }
	g.files.keepOld = g.keepOld
	entries, err := g.files.open(last)
	if err == nil {
		err = g.files.tidyUp(g.checkpoint)
	}
	if err != nil {
		g.t.Fatalf("opening the journal: %v", err)
	}

	first := entries[0].number
	if first > g.checkpoint || entries[0].change != nil {
		g.t.Errorf("the journal begins with change %d (%q), and the checkpoint was made after change %d", first, entries[0].change, g.checkpoint)
	}
	if first < g.checkpoint {
		g.totals["old changes were still there"]++
	}
	if first > 0 && entries[0].term != g.journal[first-1].term {
		g.t.Errorf("change %d is from term %d, want %d", first, entries[0].term, g.journal[first-1].term)
	}
	if !slices.EqualFunc(entries[1:], g.journal[first:], same) {
		g.t.Errorf("after change %d the journal is\n%s\nwant\n%s", first, showAll(entries[1:]), showAll(g.journal[first:]))
	}
}
