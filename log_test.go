package main

import (
	"bytes"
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
				offset, err := l.append(makeBatch("x"), 1)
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
			if _, err := l.append(makeBatch(value), 1); err != nil {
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
			_, err := l.append(makeBatch("x"), 1)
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
		_, err := l.append(makeBatch("a"), 1)
		stored <- err
	}()
	<-syncStarted // "a" is written and is waiting for the disk

	l.file.Close() // from now on every write fails
	if _, err := l.append(makeBatch("b"), 1); err == nil {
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

	if _, err := l.append(makeBatch("b"), 1); err == nil {
		t.Fatalf("a write to a closed file was reported as stored")
	}
	if _, err := l.append(makeBatch("c"), 1); err == nil {
		t.Errorf("the log took another write after one had failed")
	}

	// Even when the disk works again, the log stays shut until a restart:
	// after a failed write nobody knows what the end of the file looks like.
	file, err := os.OpenFile(l.path, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("opening the file again: %v", err)
	}
	l.file = file
	if _, err := l.append(makeBatch("d"), 1); err == nil {
		t.Errorf("the log took a write after an earlier one had failed")
	}
	if end := l.end(); end != 1 {
		t.Errorf("the log ends at offset %d although nothing was stored, want 1", end)
	}
}
