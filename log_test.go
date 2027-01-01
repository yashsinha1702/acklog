package main

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// ---- helpers ----

// newLog returns the log of a new partition, in a folder that is deleted when
// the test ends.
func newLog(t *testing.T) *partitionLog {
	t.Helper()
	l := newPartitionLog(filepath.Join(t.TempDir(), "orders", "0.log"))
	t.Cleanup(l.close)
	return l
}

// reopen closes a log and opens its file again, the way the broker does at its
// start. The checkpoint was made just before.
func reopen(t *testing.T, l *partitionLog) *partitionLog {
	t.Helper()
	l.close()
	return openLog(t, l.path, l.size)
}

// asksDisk makes a log safe, and returns whether the disk had to do something for that.
func asksDisk(t *testing.T, l *partitionLog) (asked bool) {
	t.Helper()
	sync := l.waitForDisk
	l.waitForDisk = func(file *os.File) error {
		asked = true
		return sync(file)
	}
	defer func() { l.waitForDisk = sync }()
	if err := l.makeSafe(); err != nil {
		t.Errorf("making a log safe: %v", err)
	}
	return asked
}

// takeFromLeader lets a log take in what another broker sends, until it is this long.
func takeFromLeader(l *partitionLog, sent []byte, size int64) error {
	batches := bytes.NewReader(sent)
	for l.length() < size {
		if err := l.takeNext(batches, size, true); err != nil {
			return err
		}
	}
	return nil
}

// openLog opens the file of a partition, of which size bytes are in the
// checkpoint.
func openLog(t *testing.T, path string, size int64) *partitionLog {
	t.Helper()
	l, err := openPartitionLog(path, size)
	if err != nil {
		t.Fatalf("opening the log: %v", err)
	}
	t.Cleanup(l.close)
	return l
}

// appendMessages appends one batch holding the given messages and returns the
// offset of the first one.
func appendMessages(t *testing.T, l *partitionLog, values ...string) int64 {
	t.Helper()
	offset, err := appendBatch(l, makeBatch(values...))
	if err != nil {
		t.Fatalf("appending: %v", err)
	}
	return offset
}

// appendBatch appends a batch the way the broker does: with what checkBatch
// says about it.
func appendBatch(l *partitionLog, batch []byte) (int64, error) {
	return l.append(batch, infoOf(batch))
}

// ---- appending ----

func TestAppendGivesEachBatchTheNextOffsets(t *testing.T) {
	l := newLog(t)

	first := appendMessages(t, l, "a", "b", "c")
	second := appendMessages(t, l, "d", "e")
	third := appendMessages(t, l, "f")

	if first != 0 || second != 3 || third != 5 {
		t.Errorf("got offsets %d, %d, %d; want 0, 3, 5", first, second, third)
	}
	if l.nextOffset != 6 {
		t.Errorf("the next message would get offset %d, want 6", l.nextOffset)
	}
}

// The file holds the batches exactly as they arrived, except for the two fields
// that the broker fills in: the offset and the leader epoch.
func TestTheFileHoldsTheBatches(t *testing.T) {
	l := newLog(t)
	sent := makeBatch("a", "b", "c")
	copy(sent[12:16], []byte{0xff, 0xff, 0xff, 0xff}) // a producer does not know the leader epoch
	if _, err := appendBatch(l, sent); err != nil {
		t.Fatalf("appending: %v", err)
	}
	appendMessages(t, l, "d", "e")

	first := makeBatch("a", "b", "c") // here the leader epoch is 0
	second := makeBatch("d", "e")
	second[7] = 3 // base offset 3: the last of its 8 bytes
	want := append(first, second...)

	got, err := os.ReadFile(l.path)
	if err != nil {
		t.Fatalf("reading the file: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("the file holds %d bytes that differ from the %d bytes expected", len(got), len(want))
	}
	if l.length() != int64(len(want)) {
		t.Errorf("the log says its file has %d bytes, want %d", l.length(), len(want))
	}
}

// A partition that nobody has sent anything to needs no file. Its topic can
// have a thousand partitions.
func TestTheFileIsMadeForTheFirstBatch(t *testing.T) {
	l := newLog(t)
	if _, err := os.Stat(filepath.Dir(l.path)); err == nil {
		t.Errorf("the folder is there before there is a message")
	}
	if asksDisk(t, l) {
		t.Errorf("the disk was asked to have an empty log")
	}
	appendMessages(t, l, "a")
	if size := fileSize(t, l.path); size != l.size || size == 0 {
		t.Errorf("the file has %d bytes after the first batch, want %d", size, l.size)
	}
}

// Before a restart there were messages, and the checkpoint knows nothing of
// them. They come again from the journal, so the old file must not be in the
// way.
func TestTheFirstBatchReplacesAnOldFile(t *testing.T) {
	l := newLog(t)
	appendMessages(t, l, "a", "b", "c")
	l.close()

	again := newPartitionLog(l.path)
	defer again.close()
	if again.end() != 0 {
		t.Errorf("the log ends at offset %d before the first message, want 0", again.end())
	}
	if offset := appendMessages(t, again, "a"); offset != 0 {
		t.Errorf("the first message got offset %d, want 0", offset)
	}
	batches, next, err := again.read(0, 1000, true)
	if want := storedAt(makeBatch("a"), 0); !bytes.Equal(batches, want) || next != 1 || err != nil {
		t.Errorf("read %v up to offset %d (error %v), want only the one batch", batches, next, err)
	}
	if err := again.cutOff(); err != nil {
		t.Fatal(err)
	}
	if size, want := fileSize(t, l.path), int64(len(makeBatch("a"))); size != want {
		t.Errorf("the file has %d bytes, want the %d of the one batch", size, want)
	}

	// If no messages come, the old file is of no use at all.
	empty := newPartitionLog(l.path)
	for range 2 {
		if err := empty.cutOff(); err != nil {
			t.Fatal(err)
		}
	}
	if exists(l.path) {
		t.Errorf("there are no messages, and there is still a file")
	}
}

// If the disk does not take a batch, the log says so. It does not count the
// batch, and the caller sees to it that nothing more is written (journal.go).
func TestABatchThatCannotBeWritten(t *testing.T) {
	l := newLog(t)
	appendMessages(t, l, "a")
	l.file.Close() // from now on every write fails

	if _, err := appendBatch(l, makeBatch("b")); err == nil {
		t.Fatalf("a write to a closed file was reported as stored")
	}
	if end := l.end(); end != 1 {
		t.Errorf("the log ends at offset %d, want 1", end)
	}

	// The same when not even the file can be made: a file stands where the
	// folder should be.
	noFolder := newLog(t)
	if err := os.WriteFile(filepath.Dir(noFolder.path), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := appendBatch(noFolder, makeBatch("a")); err == nil {
		t.Errorf("a batch was stored without a folder for its file")
	}
}

// ---- reading ----

// threeBatches fills a log with three batches: offsets 0-2, 3-4 and 5. It
// returns the bytes of each batch as they are stored.
func threeBatches(t *testing.T, l *partitionLog) (first, second, third []byte) {
	t.Helper()
	appendMessages(t, l, "a", "b", "c")
	appendMessages(t, l, "d", "e")
	appendMessages(t, l, "f")

	first = makeBatch("a", "b", "c")
	second = makeBatch("d", "e")
	second[7] = 3 // base offset 3
	third = makeBatch("f")
	third[7] = 5 // base offset 5
	return first, second, third
}

func TestReadFromTheStartReturnsEverything(t *testing.T) {
	l := newLog(t)
	first, second, third := threeBatches(t, l)

	got, nextOffset, err := l.read(0, 1000000, true)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := append(append(first, second...), third...)
	if !bytes.Equal(got, want) {
		t.Errorf("got %d bytes that are not the three batches (%d bytes)", len(got), len(want))
	}
	if nextOffset != 6 {
		t.Errorf("got next offset %d, want 6", nextOffset)
	}
}

// A consumer that asks for offset 4 gets the batch that holds it, which starts
// at offset 3. Batches are never cut up; the consumer skips what it has seen.
func TestReadFromTheMiddleOfABatch(t *testing.T) {
	l := newLog(t)
	_, second, third := threeBatches(t, l)

	got, _, err := l.read(4, 1000000, true)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := append(second, third...); !bytes.Equal(got, want) {
		t.Errorf("got %d bytes that are not the second and third batch (%d bytes)", len(got), len(want))
	}
}

func TestReadStopsAtTheByteLimit(t *testing.T) {
	l := newLog(t)
	first, second, _ := threeBatches(t, l)

	// Room for the first two batches and a bit, but not for the third.
	got, _, err := l.read(0, len(first)+len(second)+10, true)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := append(first, second...); !bytes.Equal(got, want) {
		t.Errorf("got %d bytes, want exactly the first two batches (%d bytes)", len(got), len(want))
	}
}

func TestReadWithALimitSmallerThanTheFirstBatch(t *testing.T) {
	l := newLog(t)
	first, _, _ := threeBatches(t, l)

	// When it must return something, the first batch comes back whole.
	got, _, err := l.read(0, 10, true)
	if err != nil || !bytes.Equal(got, first) {
		t.Errorf("when at least one batch is wanted: got %d bytes (error %v), want the first batch", len(got), err)
	}

	// When it need not, nothing comes back.
	got, _, err = l.read(0, 10, false)
	if err != nil || len(got) != 0 {
		t.Errorf("when the limit is strict: got %d bytes (error %v), want none", len(got), err)
	}
}

func TestReadAtTheEndAndBeyond(t *testing.T) {
	l := newLog(t)
	threeBatches(t, l)

	// Offset 6 is where the next message will go: nothing to read yet.
	got, nextOffset, err := l.read(6, 1000000, true)
	if err != nil || len(got) != 0 || nextOffset != 6 {
		t.Errorf("at the end: got %d bytes, next offset %d, error %v; want nothing, 6 and no error", len(got), nextOffset, err)
	}

	for _, offset := range []int64{7, -1} {
		if _, _, err := l.read(offset, 1000000, true); err != errOffsetOutOfRange {
			t.Errorf("offset %d: got error %v, want errOffsetOutOfRange", offset, err)
		}
	}
}

// ---- finding the batches that hold a run of offsets ----

// Three batches with 3, 2 and 1 messages hold the offsets 0-2, 3-4 and 5.
func TestSpanFindsTheBatchesThatHoldARunOfOffsets(t *testing.T) {
	l := newLog(t)
	first, second, third := threeBatches(t, l)
	a, b, c := int64(len(first)), int64(len(second)), int64(len(third))
	everything := 1 << 20 // a byte limit that is never reached here

	cases := []struct {
		what                string
		first, last         int64
		start, end, covered int64
	}{
		{"all of the first batch", 0, 2, 0, a, 2},
		{"one message in the first batch", 1, 1, 0, a, 2},
		{"from the first batch into the second", 2, 3, 0, a + b, 4},
		{"the end of the second batch", 4, 4, a, a + b, 4},
		{"the last message", 5, 5, a + b, a + b + c, 5},
		{"everything", 0, 5, 0, a + b + c, 5},
		{"more than there is", 3, 99, a, a + b + c, 5},
	}
	for _, c := range cases {
		start, end, covered := l.span(c.first, c.last, everything, false)
		if start != c.start || end != c.end || covered != c.covered {
			t.Errorf("%s (offsets %d to %d): got bytes %d to %d, covering up to offset %d; want %d to %d, up to %d",
				c.what, c.first, c.last, start, end, covered, c.start, c.end, c.covered)
		}
	}

	// What span points at is what the file holds there.
	start, end, _ := l.span(3, 5, everything, false)
	piece, err := l.readBytes(start, end)
	if err != nil {
		t.Fatalf("reading: %v", err)
	}
	if want := append(storedAt(second, 3), storedAt(third, 5)...); !bytes.Equal(piece, want) {
		t.Errorf("the bytes of offsets 3 to 5 are not the second and third batch")
	}
}

func TestSpanStopsAtTheByteLimit(t *testing.T) {
	l := newLog(t)
	first, second, _ := threeBatches(t, l)
	a, b := int64(len(first)), int64(len(second))

	// Room for the first two batches and not for the third.
	if start, end, covered := l.span(0, 5, int(a+b), false); start != 0 || end != a+b || covered != 4 {
		t.Errorf("with room for two batches: got bytes %d to %d, up to offset %d; want 0 to %d, up to 4", start, end, covered, a+b)
	}
	// One byte short of the second batch.
	if start, end, covered := l.span(0, 5, int(a+b)-1, false); start != 0 || end != a || covered != 2 {
		t.Errorf("one byte short of two batches: got bytes %d to %d, up to offset %d; want 0 to %d, up to 2", start, end, covered, a)
	}

	// Room for less than the first batch: nothing, unless the caller says
	// that one batch has to come back whatever its size.
	if start, end, covered := l.span(0, 5, int(a)-1, false); start != end || covered != -1 {
		t.Errorf("no room for the first batch: got bytes %d to %d, up to offset %d; want nothing", start, end, covered)
	}
	if start, end, covered := l.span(0, 5, int(a)-1, true); start != 0 || end != a || covered != 2 {
		t.Errorf("no room, but at least one batch asked for: got bytes %d to %d, up to offset %d; want 0 to %d, up to 2", start, end, covered, a)
	}
	if start, end, covered := l.span(3, 5, 0, true); start != a || end != a+b || covered != 4 {
		t.Errorf("at least one batch from offset 3: got bytes %d to %d, up to offset %d; want %d to %d, up to 4", start, end, covered, a, a+b)
	}
}

func TestSpanOfOffsetsTheLogDoesNotHold(t *testing.T) {
	l := newLog(t)
	threeBatches(t, l)

	for _, c := range [][2]int64{{6, 6}, {7, 9}, {-1, 3}, {4, 3}} {
		if start, end, covered := l.span(c[0], c[1], 1<<20, true); start != end || covered != c[0]-1 {
			t.Errorf("offsets %d to %d: got bytes %d to %d, up to offset %d; want nothing", c[0], c[1], start, end, covered)
		}
	}

	empty := newLog(t)
	if start, end, covered := empty.span(0, 0, 1<<20, true); start != end || covered != -1 {
		t.Errorf("an empty log: got bytes %d to %d, up to offset %d; want nothing", start, end, covered)
	}
}

// ---- opening a log again ----

// The list of where batches start lives in memory. It has to be built again
// when the file is opened.
func TestReadAfterReopening(t *testing.T) {
	l := newLog(t)
	_, _, third := threeBatches(t, l)

	reopened := reopen(t, l)
	got, _, err := reopened.read(5, 1000000, true)

	if err != nil || !bytes.Equal(got, third) {
		t.Errorf("got %d bytes (error %v), want the third batch", len(got), err)
	}
	if offset := appendMessages(t, reopened, "g"); offset != 6 {
		t.Errorf("the first message after reopening got offset %d, want 6", offset)
	}
}

// Whatever comes after the length in the checkpoint is not looked at, and it
// does not matter what it is. After a power cut it can be anything. New batches
// are written over it, and at the end of the start the rest is cut off.
func TestWhatComesAfterTheCheckpointDoesNotCount(t *testing.T) {
	good := numbered(makeBatch("c"), 7, 0, 0)
	for what, rest := range map[string][]byte{
		"nothing":              nil,
		"a batch":              storedAt(good, 2),
		"a part of a batch":    storedAt(good, 2)[:30],
		"a damaged batch":      append(storedAt(good, 2)[:70], "x"...),
		"zeroes":               make([]byte, 5000),
		"something else":       []byte("this is not a batch at all"),
		"a batch and a part":   append(storedAt(good, 2), storedAt(good, 3)[:50]...),
		"a batch out of place": storedAt(good, 99),
	} {
		l := newLog(t)
		appendMessages(t, l, "a", "b")
		l.close()
		file, err := os.OpenFile(l.path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatalf("opening the file: %v", err)
		}
		file.Write(rest)
		file.Close()

		reopened := openLog(t, l.path, l.size)
		if end := reopened.end(); end != 2 {
			t.Errorf("%s after the checkpoint: the log ends at offset %d, want 2", what, end)
		}
		if size := fileSize(t, l.path); size != l.size+int64(len(rest)) {
			t.Errorf("%s after the checkpoint: opening the file changed its size to %d bytes", what, size)
		}
		// The batch comes again from the journal, and is a new one.
		if offset, err := appendBatch(reopened, bytes.Clone(good)); err != nil || offset != 2 {
			t.Errorf("%s after the checkpoint: the next batch got offset %d and error %v, want offset 2", what, offset, err)
		}
		if err := reopened.cutOff(); err != nil {
			t.Errorf("%s after the checkpoint: cutting off the rest: %v", what, err)
		}
		want := append(makeBatch("a", "b"), storedAt(good, 2)...)
		if contents, _ := os.ReadFile(l.path); !bytes.Equal(contents, want) {
			t.Errorf("%s after the checkpoint: the file has %d bytes in the end, want the %d bytes of the two batches", what, len(contents), len(want))
		}
	}

	if err := newLog(t).cutOff(); err != nil {
		t.Errorf("a log without a file: %v", err)
	}
}

// What the checkpoint speaks for was confirmed by the disk. If it is not there
// any more, messages are lost that somebody relies on. The broker may not go
// on as if nothing had happened.
func TestADamagedLogIsNotOpened(t *testing.T) {
	damages := map[string]func(contents []byte) []byte{
		"a changed byte in a message":     func(c []byte) []byte { c[len(c)-3] ^= 0xff; return c },
		"a changed byte in a length":      func(c []byte) []byte { c[8] ^= 0x40; return c },
		"a length below zero":             func(c []byte) []byte { c[8] ^= 0x80; return c },
		"a length that is a little short": func(c []byte) []byte { c[11]--; return c },
		"a changed offset":                func(c []byte) []byte { c[7]++; return c },
		"the last byte is missing":        func(c []byte) []byte { return c[:len(c)-1] },
		"the last batch is missing":       func(c []byte) []byte { return c[:len(makeBatch("a", "b"))] },
		"everything is missing":           func(c []byte) []byte { return nil },
	}
	for what, damage := range damages {
		l := newLog(t)
		appendMessages(t, l, "a", "b")
		appendMessages(t, l, "c")
		l.close()
		contents, err := os.ReadFile(l.path)
		if err != nil {
			t.Fatal(err)
		}
		damaged := damage(contents)
		if err := os.WriteFile(l.path, damaged, 0o644); err != nil {
			t.Fatal(err)
		}

		reopened, err := openPartitionLog(l.path, l.size)
		if err == nil {
			reopened.close()
			t.Errorf("%s: the log was opened", what)
			continue
		}
		if !strings.Contains(err.Error(), l.path) {
			t.Errorf("%s: the error %q does not name the file", what, err)
		}
		// Nothing is changed in the file. Somebody may still want to rescue
		// what is in it.
		if left, _ := os.ReadFile(l.path); !bytes.Equal(left, damaged) {
			t.Errorf("%s: the damaged file was changed", what)
		}
	}

	if _, err := openPartitionLog(filepath.Join(t.TempDir(), "0.log"), 100); err == nil {
		t.Errorf("a log was opened whose file is missing")
	}
}

// ---- making a log safe ----

// The checkpoint waits until the disk has the file. It has to do that only if
// something was added since the last time. The folder only matters when the file is new.
func TestMakeSafeOnlyWhenThereIsSomethingNew(t *testing.T) {
	realDir, folders := syncDir, 0
	syncDir = func(dir string) error {
		folders++
		return realDir(dir)
	}
	defer func() { syncDir = realDir }()

	l := newLog(t)
	expect := func(when string, want bool) {
		t.Helper()
		// Whatever is not safe yet is not safe for a clone either.
		if asked := asksDisk(t, l.clone()); asked != want {
			t.Errorf("%s: a clone waited for the disk: %v, want %v", when, asked, want)
		}
		if asked := asksDisk(t, l); asked != want {
			t.Errorf("%s: waited for the disk: %v, want %v", when, asked, want)
		}
	}
	expect("nothing was ever added", false)
	appendMessages(t, l, "a")
	expect("after a batch", true)
	expect("once more", false)
	if folders != 2 {
		t.Errorf("the log and its clone have made a new file safe, and they have waited for its folder %d times, want 2", folders)
	}

	batch := numbered(makeBatch("b"), 7, 0, 0)
	appendBatch(l, bytes.Clone(batch))
	expect("after another batch", true)
	appendAgain(t, l, batch, 1)
	expect("after a batch that was not written again", false)

	l = reopen(t, l)
	expect("after opening the file again", false)

	// A batch that comes while the disk is busy may not be covered.
	l.waitForDisk = func(*os.File) error {
		appendMessages(t, l, "d")
		return nil
	}
	appendMessages(t, l, "c")
	expect("after a batch, and another one comes in the middle", true)
	l.waitForDisk = (*os.File).Sync
	expect("after the one that came in the middle", true)
	expect("once more", false)
	if folders != 2 {
		t.Errorf("the file is not new any more, and the log has waited for its folder %d more times", folders-2)
	}

	appendMessages(t, l, "e")
	l.file.Close()
	for range 2 {
		if err := l.makeSafe(); err == nil {
			t.Errorf("a file that cannot be synced was called safe")
		}
	}
}

// ---- batches that are sent twice ----

// storedAt returns a batch as it looks in the file once the broker has given
// its first message the offset.
func storedAt(batch []byte, offset int64) []byte {
	stored := bytes.Clone(batch)
	binary.BigEndian.PutUint64(stored[0:8], uint64(offset))
	return stored
}

// appendAgain appends a batch that the log already holds, and checks that the
// log answers with the offset of the first copy and writes nothing.
func appendAgain(t *testing.T, l *partitionLog, batch []byte, wantOffset int64) {
	t.Helper()
	sizeBefore := fileSize(t, l.path)
	offset, err := appendBatch(l, bytes.Clone(batch))
	if err != nil || offset != wantOffset {
		t.Errorf("a batch that was sent again got offset %d and error %v, want offset %d like the first copy", offset, err, wantOffset)
	}
	if size := fileSize(t, l.path); size != sizeBefore {
		t.Errorf("the file grew from %d to %d bytes when a batch was sent again", sizeBefore, size)
	}
}

func TestABatchSentTwiceIsWrittenOnce(t *testing.T) {
	l := newLog(t)
	plain := makeBatch("x")
	first := numbered(makeBatch("a", "b"), 7, 0, 0)
	second := numbered(makeBatch("c"), 7, 0, 2)

	// append changes the batch it is given, so each call gets its own copy.
	for i, batch := range [][]byte{plain, first, second} {
		want := []int64{0, 1, 3}[i]
		if offset, err := appendBatch(l, bytes.Clone(batch)); err != nil || offset != want {
			t.Fatalf("batch %d got offset %d and error %v, want offset %d", i, offset, err, want)
		}
	}

	// The producer got no answers, so it sends both batches again. And again.
	for i := 0; i < 2; i++ {
		appendAgain(t, l, first, 1)
		appendAgain(t, l, second, 3)
	}

	if end := l.end(); end != 4 {
		t.Errorf("the log ends at offset %d, want 4", end)
	}
	want := append(append(storedAt(plain, 0), storedAt(first, 1)...), storedAt(second, 3)...)
	got, _, err := l.read(0, 1000000, true)
	if err != nil {
		t.Fatalf("reading: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("a consumer was shown %d bytes, want the three batches once each (%d bytes)", len(got), len(want))
	}

	// A batch without numbers is stored every time it arrives.
	if offset, err := appendBatch(l, bytes.Clone(plain)); err != nil || offset != 4 {
		t.Errorf("the plain batch, sent again, got offset %d and error %v; want it stored at offset 4", offset, err)
	}
}

func TestTheLogRefusesNumberedBatchesOutOfOrder(t *testing.T) {
	l := newLog(t)
	if _, err := appendBatch(l, numbered(makeBatch("a"), 7, 0, 0)); err != nil {
		t.Fatalf("appending: %v", err)
	}
	if _, err := appendBatch(l, numbered(makeBatch("b"), 8, 1, 0)); err != nil {
		t.Fatalf("appending: %v", err)
	}
	sizeBefore := fileSize(t, l.path)

	refused := []struct {
		why   string
		batch []byte
		want  error
	}{
		{"it skips a sequence number", numbered(makeBatch("c"), 7, 0, 2), errOutOfOrderSequence},
		{"its producer is new here and does not start at 0", numbered(makeBatch("c"), 9, 0, 1), errOutOfOrderSequence},
		{"its epoch is new and does not start at 0", numbered(makeBatch("c"), 7, 1, 1), errOutOfOrderSequence},
		{"its epoch is an old one", numbered(makeBatch("c"), 8, 0, 0), errOldProducerEpoch},
	}
	for _, c := range refused {
		if _, err := appendBatch(l, c.batch); err != c.want {
			t.Errorf("a batch was sent although %s: got error %v, want %q", c.why, err, c.want)
		}
	}
	if size := fileSize(t, l.path); size != sizeBefore {
		t.Errorf("the file grew from %d to %d bytes although every batch was refused", sizeBefore, size)
	}
	if end := l.end(); end != 2 {
		t.Errorf("the log ends at offset %d, want 2", end)
	}

	// Refusing a batch is not a failure of the log: the right batch is taken.
	if offset, err := appendBatch(l, numbered(makeBatch("c"), 7, 0, 1)); err != nil || offset != 2 {
		t.Errorf("the batch that was next in line got offset %d and error %v, want offset 2", offset, err)
	}
}

// What a partition knows about its producers is kept in memory only. After a
// restart it must know the same again, from reading the file.
func TestTheLogRemembersItsProducersAfterARestart(t *testing.T) {
	l := newLog(t)
	ab := numbered(makeBatch("a", "b"), 7, 0, 0)
	c := numbered(makeBatch("c"), 8, 3, 0) // another producer, in its epoch 3
	d := numbered(makeBatch("d"), 7, 0, 2)

	appendMessages(t, l, "x") // offset 0
	for i, batch := range [][]byte{ab, c, d} {
		want := []int64{1, 3, 4}[i]
		if offset, err := appendBatch(l, bytes.Clone(batch)); err != nil || offset != want {
			t.Fatalf("batch %d got offset %d and error %v, want offset %d", i, offset, err, want)
		}
	}
	reopened := reopen(t, l)

	// Batches from before the restart are recognised.
	appendAgain(t, reopened, ab, 1)
	appendAgain(t, reopened, c, 3)
	appendAgain(t, reopened, d, 4)

	// The numbering goes on where it was.
	if _, err := appendBatch(reopened, numbered(makeBatch("f"), 7, 0, 4)); err != errOutOfOrderSequence {
		t.Errorf("producer 7 skipped a sequence number after the restart: got error %v, want %q", err, errOutOfOrderSequence)
	}
	if _, err := appendBatch(reopened, numbered(makeBatch("f"), 8, 2, 0)); err != errOldProducerEpoch {
		t.Errorf("producer 8 used an old epoch after the restart: got error %v, want %q", err, errOldProducerEpoch)
	}
	if offset, err := appendBatch(reopened, numbered(makeBatch("e"), 7, 0, 3)); err != nil || offset != 5 {
		t.Errorf("producer 7's next batch got offset %d and error %v, want offset 5", offset, err)
	}
	if offset, err := appendBatch(reopened, numbered(makeBatch("g"), 8, 3, 1)); err != nil || offset != 6 {
		t.Errorf("producer 8's next batch got offset %d and error %v, want offset 6", offset, err)
	}
}

// ---- getting a copy ----

// While a copy is on its way, there are two logs for one file. The new batches go
// into the clone, and nobody sees them. The log itself can go on in the
// meantime, too. When the copy is complete, it goes on where the clone is.
func TestALogAndItsClone(t *testing.T) {
	for _, begun := range []bool{true, false} { // whether there is a file already
		// This is what the leader has.
		theirs := newLog(t)
		batches := [][]byte{numbered(makeBatch("a", "b"), 7, 0, 0), makeBatch("x"), numbered(makeBatch("c"), 7, 0, 2), numbered(makeBatch("d"), 8, 0, 0)}
		var ends []int64
		for _, batch := range batches {
			if _, err := appendBatch(theirs, bytes.Clone(batch)); err != nil {
				t.Fatal(err)
			}
			ends = append(ends, theirs.size)
		}
		contents, err := os.ReadFile(theirs.path)
		if err != nil {
			t.Fatal(err)
		}

		l := newLog(t)
		at := int64(0)
		if begun {
			appendBatch(l, bytes.Clone(batches[0]))
			at = ends[0]
			l.batches = slices.Grow(l.batches, 10)
			l.producers[7].batches = slices.Grow(l.producers[7].batches, 10)
		}
		clone := l.clone()
		if clone.length() != at || clone.end() != l.end() {
			t.Fatalf("the clone has %d bytes and ends at offset %d, want the same as the log: %d bytes, offset %d", clone.length(), clone.end(), at, l.end())
		}
		if err := takeFromLeader(clone, contents[at:], ends[3]); err != nil {
			t.Fatal(err)
		}
		if l.length() != at || len(l.batches) != len(clone.batches)-map[bool]int{true: 3, false: 4}[begun] {
			t.Errorf("the log has %d bytes and %d batches while the copy is on its way, want what it had before", l.length(), len(l.batches))
		}
		if begun && (l.batches[:2][1] != batchPosition{} || l.producers[7].batches[:2][1] != numberedBatch{}) {
			t.Errorf("the clone writes into the lists of the log")
		}

		// The log goes on by itself, with the same batches.
		for i := range 3 {
			if i == 0 && begun {
				continue
			}
			if _, err := appendBatch(l, bytes.Clone(batches[i])); err != nil {
				t.Errorf("batch %d while the copy is on its way: %v", i, err)
			}
			if l.length() != ends[i] || clone.length() != ends[3] {
				t.Errorf("after batch %d the log has %d bytes and the clone %d, want %d and %d", i, l.length(), clone.length(), ends[i], ends[3])
			}
		}
		if !asksDisk(t, clone) {
			t.Errorf("the disk was not asked to have the copy")
		}

		l.become(clone)
		if got, end, err := l.read(0, 1000000, true); !bytes.Equal(got, contents) || end != 5 || err != nil {
			t.Errorf("then the log has %d bytes up to offset %d (error %v), want %d bytes up to offset 5", len(got), end, err, len(contents))
		}
		if asksDisk(t, l) {
			t.Errorf("the disk was asked once more to have the copy")
		}
		// It knows the producers, and goes on as usual.
		appendAgain(t, l, batches[0], 0)
		appendAgain(t, l, batches[3], 4)
		if offset, err := appendBatch(l, numbered(makeBatch("e"), 7, 0, 3)); offset != 5 || err != nil {
			t.Errorf("the next batch got offset %d and error %v, want offset 5", offset, err)
		}
		if again := reopen(t, l); again.end() != 6 {
			t.Errorf("after a restart the log ends at offset %d, want 6", again.end())
		}
	}
}

// What another broker sends is checked before it is written: a damaged batch does
// not get into the file, and neither does anything after it.
func TestOnlyGoodBatchesAreTakenIn(t *testing.T) {
	a, b := makeBatch("a"), storedAt(makeBatch("b"), 1)
	good := append(bytes.Clone(a), b...)
	size := int64(len(good))
	damaged := bytes.Clone(good)
	damaged[len(damaged)-3] ^= 0xff
	short := bytes.Clone(good)
	short[len(a)+11]--

	for _, c := range []struct {
		what  string
		sent  []byte
		size  int64 // how long the leader says that its file is
		wants string
	}{
		{"everything", good, size, ""},
		{"more than was wanted", append(bytes.Clone(good), "more"...), size, ""},
		{"a damaged batch", damaged, size, "the batch at offset 1, position"},
		{"a batch that is too short", short, size, "the batch at offset 1, position"},
		{"a batch out of place", append(bytes.Clone(a), a...), size, "it says that it starts at offset 0"},
		{"a batch that does not end where the file does", good, size - 1, "the batch at offset 1, position"},
		{"a file that ends after a piece of a batch", good, int64(len(a)) + 10, "the batch at offset 1, position"},
		{"not everything", good[:size-1], size, "unexpected EOF"},
		{"only one batch", a, size, "EOF"},
	} {
		l := newLog(t)
		err := takeFromLeader(l, c.sent, c.size)
		want := good
		if c.wants != "" {
			want = a
		}
		if c.wants == "" && err != nil || c.wants != "" && (err == nil || !strings.Contains(err.Error(), c.wants)) {
			t.Errorf("%s was sent: got the error %v, want %q", c.what, err, c.wants)
		}
		if contents, _ := os.ReadFile(l.path); !bytes.Equal(contents, want) || l.size != int64(len(want)) {
			t.Errorf("%s was sent: there are %d bytes in the file and %d in the log, want the %d of the good batches", c.what, len(contents), l.size, len(want))
		}
	}
}

// A broker with an empty disk was stopped while it got its first copy. The file is
// there, and nothing says how much of it is right. It has to find out itself.
func TestWhatIsLeftOfACopy(t *testing.T) {
	a, b, c := numbered(makeBatch("a"), 7, 0, 0), storedAt(makeBatch("b"), 1), storedAt(makeBatch("c"), 2)
	good := append(bytes.Clone(a), b...)
	damaged := bytes.Clone(c)
	damaged[len(damaged)-3] ^= 0xff
	for what, rest := range map[string][]byte{
		"nothing":              nil,
		"a part of a batch":    c[:30],
		"most of a batch":      c[:len(c)-1],
		"a damaged batch":      damaged,
		"a batch out of place": a,
		"zeroes":               make([]byte, 5000),
	} {
		l := newLog(t)
		if err := os.MkdirAll(filepath.Dir(l.path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(l.path, append(bytes.Clone(good), rest...), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := l.salvage(nil); err != nil {
			t.Fatal(err)
		}
		if l.size != int64(len(good)) || l.end() != 2 {
			t.Errorf("%s after two batches: %d bytes up to offset %d are left, want %d up to offset 2", what, l.size, l.end(), len(good))
		}
		if !asksDisk(t, l) {
			t.Errorf("%s after two batches: the disk was not asked to have them", what)
		}

		// The rest comes from the leader.
		if err := takeFromLeader(l, c, int64(len(good)+len(c))); err != nil {
			t.Errorf("%s after two batches: %v", what, err)
		}
		if err := l.cutOff(); err != nil {
			t.Fatal(err)
		}
		if contents, _ := os.ReadFile(l.path); !bytes.Equal(contents, append(bytes.Clone(good), c...)) {
			t.Errorf("%s after two batches: the file has %d bytes in the end, want %d", what, len(contents), len(good)+len(c))
		}
		appendAgain(t, l, a, 0)
	}

	// There does not have to be a file.
	none := newLog(t)
	if err := none.salvage(nil); err != nil || none.size != 0 || none.file != nil {
		t.Errorf("without a file: got the error %v, and %d bytes", err, none.size)
	}

	// When the broker is closed, nobody has to wait until it has read a big file.
	l := newLog(t)
	appendMessages(t, l, "a")
	closing := make(chan struct{})
	close(closing)
	again := newPartitionLog(l.path)
	if err := again.salvage(closing); err != nil || again.size != 0 {
		t.Errorf("it is read although the broker is being closed: %d bytes (error %v)", again.size, err)
	}
	again.close()
}
