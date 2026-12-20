package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// ---- helpers ----

// newLogFile creates an empty partition file in a folder that is deleted when
// the test ends, and returns its path.
func newLogFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "0.log")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatalf("creating the log file: %v", err)
	}
	return path
}

// openLog opens a partition log and closes it again when the test ends.
func openLog(t *testing.T, path string) *partitionLog {
	t.Helper()
	l, err := openPartitionLog(path, false)
	if err != nil {
		t.Fatalf("opening the log: %v", err)
	}
	t.Cleanup(func() { l.close() })
	return l
}

// appendMessages appends one batch holding the given messages and returns the
// offset of the first one.
func appendMessages(t *testing.T, l *partitionLog, values ...string) int64 {
	t.Helper()
	offset, err := l.append(makeBatch(values...), int64(len(values)))
	if err != nil {
		t.Fatalf("appending: %v", err)
	}
	return offset
}

// ---- appending ----

func TestAppendGivesEachBatchTheNextOffsets(t *testing.T) {
	l := openLog(t, newLogFile(t))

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

// The file holds the batches exactly as they arrived, except that each one now
// starts with the offset it was given.
func TestTheFileHoldsTheBatches(t *testing.T) {
	path := newLogFile(t)
	l := openLog(t, path)
	appendMessages(t, l, "a", "b", "c")
	appendMessages(t, l, "d", "e")

	first := makeBatch("a", "b", "c")
	second := makeBatch("d", "e")
	second[7] = 3 // base offset 3: the last of its 8 bytes
	want := append(first, second...)

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the file: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("the file holds %d bytes that differ from the %d bytes expected", len(got), len(want))
	}
}

// Many producers write to the same partition at once. Every batch must get its
// own offset, and the file must not get mixed up.
func TestManyWritersGetDifferentOffsets(t *testing.T) {
	path := newLogFile(t)
	l := openLog(t, path)

	const writers = 20
	offsets := make(chan int64)
	for i := 0; i < writers; i++ {
		go func() {
			offset, err := l.append(makeBatch("x"), 1)
			if err != nil {
				offset = -1
			}
			offsets <- offset
		}()
	}

	seen := make(map[int64]bool)
	for i := 0; i < writers; i++ {
		seen[<-offsets] = true
	}
	for offset := int64(0); offset < writers; offset++ {
		if !seen[offset] {
			t.Errorf("no writer got offset %d", offset)
		}
	}

	// Opening the file again reads every batch back and checks it.
	l.close()
	if reopened := openLog(t, path); reopened.nextOffset != writers {
		t.Errorf("after reopening, the log holds %d messages, want %d", reopened.nextOffset, writers)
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
	l := openLog(t, newLogFile(t))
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
	l := openLog(t, newLogFile(t))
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
	l := openLog(t, newLogFile(t))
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
	l := openLog(t, newLogFile(t))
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
	l := openLog(t, newLogFile(t))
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

// The list of where batches start lives in memory. It has to be built again
// when the file is opened.
func TestReadAfterReopening(t *testing.T) {
	path := newLogFile(t)
	l := openLog(t, path)
	_, _, third := threeBatches(t, l)
	l.close()

	reopened := openLog(t, path)
	got, _, err := reopened.read(5, 1000000, true)

	if err != nil || !bytes.Equal(got, third) {
		t.Errorf("got %d bytes (error %v), want the third batch", len(got), err)
	}
}

// ---- stopping and starting again ----

func TestLogContinuesAfterReopening(t *testing.T) {
	path := newLogFile(t)
	l := openLog(t, path)
	appendMessages(t, l, "a", "b", "c")
	l.close()

	reopened := openLog(t, path)

	if offset := appendMessages(t, reopened, "d"); offset != 3 {
		t.Errorf("the first message after reopening got offset %d, want 3", offset)
	}
}

// The broker is killed halfway through writing a batch. When it starts again,
// the piece must be gone and the complete batches must still be there.
func TestRecoveryRemovesAnIncompleteBatch(t *testing.T) {
	path := newLogFile(t)
	l := openLog(t, path)
	appendMessages(t, l, "a", "b")
	appendMessages(t, l, "c")
	sizeBefore := l.size
	l.close()

	// Put the first 30 bytes of a batch at the end of the file.
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("opening the file: %v", err)
	}
	file.Write(makeBatch("lost")[:30])
	file.Close()

	reopened := openLog(t, path)

	if reopened.size != sizeBefore || reopened.nextOffset != 3 {
		t.Errorf("after recovery: %d bytes and next offset %d; want %d bytes and next offset 3",
			reopened.size, reopened.nextOffset, sizeBefore)
	}
	if stat, _ := os.Stat(path); stat.Size() != sizeBefore {
		t.Errorf("the file is %d bytes long, want %d: the piece was not removed", stat.Size(), sizeBefore)
	}
	if offset := appendMessages(t, reopened, "d"); offset != 3 {
		t.Errorf("the next message got offset %d, want 3", offset)
	}
}

// The last batch is all there, but some of its bytes are wrong. This can
// happen when the machine loses power while the disk is still writing.
func TestRecoveryRemovesADamagedBatch(t *testing.T) {
	path := newLogFile(t)
	l := openLog(t, path)
	appendMessages(t, l, "a", "b")
	sizeOfFirst := l.size
	appendMessages(t, l, "c")
	l.close()

	// Change one byte inside the second batch.
	content, _ := os.ReadFile(path)
	content[len(content)-3] ^= 0xff
	os.WriteFile(path, content, 0o644)

	reopened := openLog(t, path)

	if reopened.size != sizeOfFirst || reopened.nextOffset != 2 {
		t.Errorf("after recovery: %d bytes and next offset %d; want %d bytes and next offset 2",
			reopened.size, reopened.nextOffset, sizeOfFirst)
	}
}

// ---- when the disk fails ----

// After a failed write we do not know what is in the file, so the partition
// must refuse further writes and not guess.
func TestLogStopsTakingWritesAfterAFailure(t *testing.T) {
	l := openLog(t, newLogFile(t))
	appendMessages(t, l, "a")

	l.file.Close() // from now on every write fails

	if _, err := l.append(makeBatch("b"), 1); err == nil {
		t.Fatalf("a write to a closed file was reported as stored")
	}
	if _, err := l.append(makeBatch("c"), 1); err == nil {
		t.Errorf("the log took another write after one had failed")
	}
	if l.nextOffset != 1 {
		t.Errorf("the next offset moved to %d although nothing was stored, want 1", l.nextOffset)
	}
}
