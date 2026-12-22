package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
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
	l := openLog(t, newLogFile(t))

	first := appendMessages(t, l, "a", "b", "c")
	second := appendMessages(t, l, "d", "e")
	third := appendMessages(t, l, "f")

	if first != 0 || second != 3 || third != 5 {
		t.Errorf("got offsets %d, %d, %d; want 0, 3, 5", first, second, third)
	}
	if l.safeOffset != 6 {
		t.Errorf("the next message would get offset %d, want 6", l.safeOffset)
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
			offset, err := appendBatch(l, makeBatch("x"))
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
	if reopened := openLog(t, path); reopened.safeOffset != writers {
		t.Errorf("after reopening, the log holds %d messages, want %d", reopened.safeOffset, writers)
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
// ---- finding the batches that hold a run of offsets ----

// Three batches with 3, 2 and 1 messages hold the offsets 0-2, 3-4 and 5.
func TestSpanFindsTheBatchesThatHoldARunOfOffsets(t *testing.T) {
	l := openLog(t, newLogFile(t))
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
	l := openLog(t, newLogFile(t))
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
	l := openLog(t, newLogFile(t))
	threeBatches(t, l)

	for _, c := range [][2]int64{{6, 6}, {7, 9}, {-1, 3}, {4, 3}} {
		if start, end, covered := l.span(c[0], c[1], 1<<20, true); start != end || covered != c[0]-1 {
			t.Errorf("offsets %d to %d: got bytes %d to %d, up to offset %d; want nothing", c[0], c[1], start, end, covered)
		}
	}

	empty := openLog(t, newLogFile(t))
	if start, end, covered := empty.span(0, 0, 1<<20, true); start != end || covered != -1 {
		t.Errorf("an empty log: got bytes %d to %d, up to offset %d; want nothing", start, end, covered)
	}
}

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
	sizeBefore := l.safeSize
	l.close()

	// Put the first 30 bytes of a batch at the end of the file.
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("opening the file: %v", err)
	}
	file.Write(makeBatch("lost")[:30])
	file.Close()

	reopened := openLog(t, path)

	if reopened.safeSize != sizeBefore || reopened.safeOffset != 3 {
		t.Errorf("after recovery: %d bytes and next offset %d; want %d bytes and next offset 3",
			reopened.safeSize, reopened.safeOffset, sizeBefore)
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
	sizeOfFirst := l.safeSize
	appendMessages(t, l, "c")
	l.close()

	// Change one byte inside the second batch.
	content, _ := os.ReadFile(path)
	content[len(content)-3] ^= 0xff
	os.WriteFile(path, content, 0o644)

	reopened := openLog(t, path)

	if reopened.safeSize != sizeOfFirst || reopened.safeOffset != 2 {
		t.Errorf("after recovery: %d bytes and next offset %d; want %d bytes and next offset 2",
			reopened.safeSize, reopened.safeOffset, sizeOfFirst)
	}
}

// ---- sharing disk syncs ----

// slowDisk makes a log behave as if every disk sync took the given time. It
// returns a counter of the syncs.
func slowDisk(l *partitionLog, delay time.Duration) *atomic.Int64 {
	var syncs atomic.Int64
	l.syncWrites = true
	l.waitForDisk = func() error {
		time.Sleep(delay)
		syncs.Add(1)
		return nil
	}
	return &syncs
}

// Forty producers write at the same moment to a disk that needs 20 ms per
// sync. One sync each would take 800 ms. Sharing them, a few syncs are enough.
func TestWritersShareDiskSyncs(t *testing.T) {
	l := openLog(t, newLogFile(t))
	syncs := slowDisk(l, 20*time.Millisecond)

	const writers = 40
	offsets := make(chan int64)
	for i := 0; i < writers; i++ {
		go func() {
			offset, err := appendBatch(l, makeBatch("x"))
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
	if count := syncs.Load(); count > 10 {
		t.Errorf("%d writers needed %d disk syncs, want them to share a few", writers, count)
	}
}

// The promise behind fsync: when a producer is told its batch is stored, a
// disk sync that began after the batch was written has finished. A sync that
// was already running when the batch was written does not count, because it
// may have missed the batch. This checks the promise for many writers at once.
func TestEveryStoredBatchWasCoveredByASync(t *testing.T) {
	l := openLog(t, newLogFile(t))
	l.syncWrites = true

	// How many bytes of the file the disk has confirmed. A sync confirms the
	// bytes that were in the file when it began.
	var confirmed atomic.Int64
	l.waitForDisk = func() error {
		stat, err := l.file.Stat()
		if err != nil {
			return err
		}
		time.Sleep(100 * time.Microsecond)
		confirmed.Store(stat.Size())
		return nil
	}

	const writers, batchesEach = 20, 50
	batchSize := int64(len(makeBatch("x")))
	problems := make(chan string, writers)
	for i := 0; i < writers; i++ {
		go func() {
			problem := ""
			for j := 0; j < batchesEach; j++ {
				offset, err := appendBatch(l, makeBatch("x"))
				if err != nil {
					problem = err.Error()
					break
				}
				// Every batch holds one message, so the batch with offset n
				// ends at byte (n+1) * batchSize.
				if end := (offset + 1) * batchSize; confirmed.Load() < end {
					problem = fmt.Sprintf("offset %d was reported stored when the disk had confirmed only %d of its %d bytes",
						offset, confirmed.Load(), end)
					break
				}
			}
			problems <- problem
		}()
	}
	for i := 0; i < writers; i++ {
		if problem := <-problems; problem != "" {
			t.Error(problem)
		}
	}
	if end := l.end(); end != writers*batchesEach {
		t.Errorf("the log ends at offset %d, want %d", end, writers*batchesEach)
	}
}

// waitUntilWritten waits until the log has written the messages before the
// given offset, whether or not the disk has confirmed them.
func waitUntilWritten(t *testing.T, l *partitionLog, offset int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		l.mu.Lock()
		written := l.writtenOffset
		l.mu.Unlock()
		if written >= offset {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the log has written up to offset %d, expected it to reach %d", written, offset)
		}
		time.Sleep(time.Millisecond)
	}
}

// Until the disk has confirmed a batch, the producer gets no answer and
// consumers do not see the messages. Otherwise a consumer could read a message
// that is gone again after a power cut.
func TestMessagesStayHiddenUntilTheDiskConfirmsThem(t *testing.T) {
	l := openLog(t, newLogFile(t))
	appendMessages(t, l, "a") // stored before the disk gets slow

	// From here on the test decides when each disk sync finishes.
	syncStarted := make(chan bool)
	letSyncFinish := make(chan bool)
	l.syncWrites = true
	l.waitForDisk = func() error {
		syncStarted <- true
		<-letSyncFinish
		return nil
	}

	// The four batches as they are stored.
	a, b, c, d := makeBatch("a"), makeBatch("b"), makeBatch("c"), makeBatch("d")
	b[7], c[7], d[7] = 1, 2, 3 // base offsets 1, 2 and 3

	// shown returns what a consumer gets that reads from the start and takes
	// at most maxBytes.
	shown := func(maxBytes int) []byte {
		got, _, err := l.read(0, maxBytes, true)
		if err != nil {
			t.Fatalf("reading: %v", err)
		}
		return got
	}
	const everything = 1000000

	// send appends a message in the background and reports when the producer
	// would be answered.
	answered := make(chan string)
	send := func(value string) {
		go func() {
			if _, err := appendBatch(l, makeBatch(value)); err != nil {
				t.Errorf("appending %q: %v", value, err)
			}
			answered <- value
		}()
	}

	// "b" is written and starts a sync, which does not finish yet. "c" and
	// "d" are written while that sync is running.
	send("b")
	<-syncStarted
	send("c")
	waitUntilWritten(t, l, 3)
	send("d")
	waitUntilWritten(t, l, 4)

	if got := shown(everything); !bytes.Equal(got, a) {
		t.Errorf("with three batches unconfirmed, a consumer was shown %d bytes, want only the first batch (%d bytes)", len(got), len(a))
	}
	if got := shown(len(a) + len(b)); !bytes.Equal(got, a) {
		t.Errorf("with three batches unconfirmed, a consumer with room for two batches was shown %d bytes, want only the first batch (%d bytes)", len(got), len(a))
	}
	if end := l.end(); end != 1 {
		t.Errorf("with three batches unconfirmed, the log ended at offset %d, want 1", end)
	}
	// A share group asks by offset, and is not shown them either.
	if start, end, covered := l.span(0, 3, everything, true); start != 0 || end != int64(len(a)) || covered != 0 {
		t.Errorf("with three batches unconfirmed, offsets 0 to 3 are bytes %d to %d, up to offset %d; want only the first batch", start, end, covered)
	}
	if start, end, covered := l.span(0, 2, everything, true); start != 0 || end != int64(len(a)) || covered != 0 {
		t.Errorf("with three batches unconfirmed, offsets 0 to 2 are bytes %d to %d, up to offset %d; want only the first batch", start, end, covered)
	}
	if start, end, covered := l.span(1, 3, everything, true); start != end || covered != 0 {
		t.Errorf("with three batches unconfirmed, offsets 1 to 3 are bytes %d to %d, up to offset %d; want nothing", start, end, covered)
	}
	select {
	case value := <-answered:
		t.Fatalf("the producer of %q was answered before the disk confirmed its batch", value)
	default:
	}

	// The first sync finishes. It began before "c" and "d" were written, so
	// it confirms only "b". The other two need a second sync, which they
	// share.
	letSyncFinish <- true
	if value := <-answered; value != "b" {
		t.Fatalf("the producer of %q was answered first, want b", value)
	}
	<-syncStarted
	if start, end, covered := l.span(0, 3, everything, true); start != 0 || end != int64(len(a)+len(b)) || covered != 1 {
		t.Errorf("with two batches unconfirmed, offsets 0 to 3 are bytes %d to %d, up to offset %d; want the first two batches", start, end, covered)
	}
	if got := shown(everything); !bytes.Equal(got, append(a, b...)) {
		t.Errorf("with two batches unconfirmed, a consumer was shown %d bytes, want the first two batches", len(got))
	}

	// The second sync finishes, and both producers are answered.
	letSyncFinish <- true
	if first, second := <-answered, <-answered; first+second != "cd" && first+second != "dc" {
		t.Fatalf("the producers of %q and %q were answered, want c and d", first, second)
	}
	want := append(append(append(a, b...), c...), d...)
	if got := shown(everything); !bytes.Equal(got, want) {
		t.Errorf("after the disk confirmed everything, a consumer was shown %d bytes, want all four batches", len(got))
	}
}

// If the disk reports a failure, every producer whose batch was waiting for
// that sync must be told, not only the one that happened to start it.
func TestAFailedSyncFailsEveryWaitingWriter(t *testing.T) {
	l := openLog(t, newLogFile(t))
	l.syncWrites = true
	l.waitForDisk = func() error {
		time.Sleep(20 * time.Millisecond)
		return errors.New("the disk is gone")
	}

	const writers = 5
	results := make(chan error)
	for i := 0; i < writers; i++ {
		go func() {
			_, err := appendBatch(l, makeBatch("x"))
			results <- err
		}()
	}
	for i := 0; i < writers; i++ {
		if err := <-results; err == nil {
			t.Errorf("a writer was told its batch was stored although the disk failed")
		}
	}
	if end := l.end(); end != 0 {
		t.Errorf("the log ends at offset %d, want 0: nothing was confirmed", end)
	}
}

// A batch that the disk confirmed is reported as stored, even if the partition
// breaks a moment later, before its producer has been answered.
func TestAConfirmedBatchIsReportedStoredEvenIfTheLogBreaksRightAfter(t *testing.T) {
	l := openLog(t, newLogFile(t))
	syncStarted := make(chan bool)
	letSyncFinish := make(chan bool)
	l.syncWrites = true
	l.waitForDisk = func() error {
		syncStarted <- true
		<-letSyncFinish
		return nil
	}

	stored := make(chan error)
	go func() {
		_, err := appendBatch(l, makeBatch("a"))
		stored <- err
	}()
	<-syncStarted // "a" is written and is waiting for the disk

	l.file.Close() // from now on every write fails
	if _, err := appendBatch(l, makeBatch("b")); err == nil {
		t.Fatalf("a write to a closed file was reported as stored")
	}

	letSyncFinish <- true // the disk confirms "a"
	if err := <-stored; err != nil {
		t.Errorf("the batch the disk confirmed was reported as failed: %v", err)
	}
	if end := l.end(); end != 1 {
		t.Errorf("the log ends at offset %d, want 1", end)
	}
}

// ---- when the disk fails ----

// After a failed write we do not know what is in the file, so the partition
// must refuse further writes and not guess.
func TestLogStopsTakingWritesAfterAFailure(t *testing.T) {
	l := openLog(t, newLogFile(t))
	appendMessages(t, l, "a")

	l.file.Close() // from now on every write fails

	if _, err := appendBatch(l, makeBatch("b")); err == nil {
		t.Fatalf("a write to a closed file was reported as stored")
	}
	if _, err := appendBatch(l, makeBatch("c")); err == nil {
		t.Errorf("the log took another write after one had failed")
	}

	// Even when the disk works again, the log stays shut until a restart:
	// after a failed write nobody knows what the end of the file looks like.
	file, err := os.OpenFile(l.path, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("opening the file again: %v", err)
	}
	l.file = file
	if _, err := appendBatch(l, makeBatch("d")); err == nil {
		t.Errorf("the log took a write after an earlier one had failed")
	}
	if end := l.end(); end != 1 {
		t.Errorf("the log ends at offset %d although nothing was stored, want 1", end)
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
	l := openLog(t, newLogFile(t))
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
	l := openLog(t, newLogFile(t))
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
	path := newLogFile(t)
	l := openLog(t, path)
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
	l.close()

	reopened := openLog(t, path)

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

// The broker stopped while it was writing a numbered batch, and only a piece
// of the batch reached the file. Recovery removes the piece. The partition
// must then not remember the batch: its producer will send it again, and this
// time it has to be stored.
func TestABatchCutOffByACrashIsStoredWhenItIsSentAgain(t *testing.T) {
	path := newLogFile(t)
	l := openLog(t, path)
	if _, err := appendBatch(l, numbered(makeBatch("a"), 7, 0, 0)); err != nil {
		t.Fatalf("appending: %v", err)
	}
	sizeOfFirst := l.safeSize
	second := numbered(makeBatch("b", "c"), 7, 0, 1)
	if _, err := appendBatch(l, bytes.Clone(second)); err != nil {
		t.Fatalf("appending: %v", err)
	}
	l.close()

	// Leave only the first 30 bytes of the second batch in the file.
	if err := os.Truncate(path, sizeOfFirst+30); err != nil {
		t.Fatalf("cutting the file: %v", err)
	}

	reopened := openLog(t, path)
	offset, err := appendBatch(reopened, bytes.Clone(second))
	if err != nil || offset != 1 {
		t.Fatalf("the batch that was cut off, sent again, got offset %d and error %v; want it stored at offset 1", offset, err)
	}
	if end := reopened.end(); end != 3 {
		t.Errorf("the log ends at offset %d, want 3", end)
	}
	if size, want := fileSize(t, reopened.path), sizeOfFirst+int64(len(second)); size != want {
		t.Errorf("the file is %d bytes long, want %d: both batches, whole", size, want)
	}

	// Now it is stored, so one more copy is a repeat.
	appendAgain(t, reopened, second, 1)
}

// A producer sends a batch, hears nothing, and sends it again while the disk
// is still busy with the first copy. The second request must not be answered
// "stored" before the disk has confirmed the first copy: after a power cut
// the batch could be gone.
func TestARepeatIsNotConfirmedBeforeTheFirstCopyIsSafe(t *testing.T) {
	l := openLog(t, newLogFile(t))
	syncStarted := make(chan bool)
	letSyncFinish := make(chan bool)
	l.syncWrites = true
	l.waitForDisk = func() error {
		syncStarted <- true
		<-letSyncFinish
		return nil
	}

	batch := numbered(makeBatch("a"), 7, 0, 0)
	answered := make(chan int64)
	send := func() {
		go func() {
			offset, err := appendBatch(l, bytes.Clone(batch))
			if err != nil {
				t.Errorf("appending: %v", err)
				offset = -1
			}
			answered <- offset
		}()
	}

	send()
	<-syncStarted // the first copy is written, and the disk has not confirmed it
	send()        // the same batch again

	select {
	case offset := <-answered:
		t.Fatalf("a request was answered with offset %d before the disk confirmed the batch", offset)
	case <-time.After(50 * time.Millisecond):
	}

	letSyncFinish <- true
	for i := 0; i < 2; i++ {
		select {
		case offset := <-answered:
			if offset != 0 {
				t.Errorf("a request was answered with offset %d, want 0", offset)
			}
		case <-syncStarted:
			t.Fatalf("the disk was asked to store something a second time: the repeat was written to the file")
		}
	}
	if end := l.end(); end != 1 {
		t.Errorf("the log ends at offset %d, want 1: the batch is stored once", end)
	}
	if size := fileSize(t, l.path); size != int64(len(batch)) {
		t.Errorf("the file is %d bytes long, want %d: the batch once", size, len(batch))
	}
}

// The disk fails while it is storing the first copy of a batch. Nobody may be
// told "stored": not the request that brought the first copy, and not the one
// that brought the batch again.
func TestARepeatFailsWhenTheFirstCopyCouldNotBeMadeSafe(t *testing.T) {
	l := openLog(t, newLogFile(t))
	syncStarted := make(chan bool)
	letSyncFail := make(chan bool)
	l.syncWrites = true
	l.waitForDisk = func() error {
		syncStarted <- true
		<-letSyncFail
		return errors.New("the disk is gone")
	}

	batch := numbered(makeBatch("a"), 7, 0, 0)
	results := make(chan error)
	send := func() {
		go func() {
			_, err := appendBatch(l, bytes.Clone(batch))
			results <- err
		}()
	}

	send()
	<-syncStarted // the first copy is written, and the disk is busy with it
	send()        // the same batch again
	time.Sleep(50 * time.Millisecond)
	letSyncFail <- true

	for i := 0; i < 2; i++ {
		if err := <-results; err == nil {
			t.Errorf("a request was told that the batch is stored although the disk failed")
		}
	}
}
