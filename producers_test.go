package main

import (
	"math"
	"testing"
)

// ---- helpers ----

// batchFrom describes a batch of a producer that numbers its batches.
func batchFrom(producerID int64, epoch int16, firstSequence int32, messages int64) batchInfo {
	return batchInfo{producerID: producerID, producerEpoch: epoch, firstSequence: firstSequence, messages: messages}
}

// testPartition does with a batch what a partition does, but without a file:
// a repeat gets the offset of its first copy, and any other batch that passes
// the check is "stored" at the next free offset.
type testPartition struct {
	table      producerTable
	nextOffset int64
}

func newTestPartition() *testPartition {
	return &testPartition{table: producerTable{}}
}

func (p *testPartition) offer(info batchInfo) (offset int64, repeat bool, err error) {
	if offset, found := p.table.findRepeat(info); found {
		return offset, true, nil
	}
	if err := p.table.check(info); err != nil {
		return 0, false, err
	}
	offset = p.nextOffset
	p.table.remember(info, offset)
	p.nextOffset += info.messages
	return offset, false, nil
}

// mustStore offers a batch that the test expects to be stored as a new one,
// and returns its offset.
func (p *testPartition) mustStore(t *testing.T, info batchInfo) int64 {
	t.Helper()
	offset, repeat, err := p.offer(info)
	if err != nil || repeat {
		t.Fatalf("batch %+v: got repeat=%v and error %v, want it stored", info, repeat, err)
	}
	return offset
}

// mustRefuse offers a batch that the test expects to be refused.
func (p *testPartition) mustRefuse(t *testing.T, info batchInfo, want error) {
	t.Helper()
	before := p.nextOffset
	_, repeat, err := p.offer(info)
	if err != want || repeat {
		t.Errorf("batch %+v: got repeat=%v and error %v, want error %q", info, repeat, err, want)
	}
	if p.nextOffset != before {
		t.Errorf("batch %+v was refused, but it was stored anyway", info)
	}
}

// ---- one producer ----

func TestAProducersBatchesMustFollowOneAnother(t *testing.T) {
	p := newTestPartition()

	if got := p.mustStore(t, batchFrom(7, 0, 0, 3)); got != 0 { // sequence numbers 0, 1, 2
		t.Errorf("the first batch got offset %d, want 0", got)
	}
	if got := p.mustStore(t, batchFrom(7, 0, 3, 2)); got != 3 { // 3, 4
		t.Errorf("the second batch got offset %d, want 3", got)
	}
	if got := p.mustStore(t, batchFrom(7, 0, 5, 1)); got != 5 { // 5
		t.Errorf("the third batch got offset %d, want 5", got)
	}

	p.mustRefuse(t, batchFrom(7, 0, 7, 1), errOutOfOrderSequence) // skips 6
	p.mustRefuse(t, batchFrom(7, 0, 5, 2), errOutOfOrderSequence) // starts inside what is stored
	p.mustRefuse(t, batchFrom(7, 0, 4, 1), errOutOfOrderSequence) // only part of a stored batch
	p.mustRefuse(t, batchFrom(7, 0, 0, 1), errOutOfOrderSequence) // starts like the first batch, but is shorter

	// None of that changed what the partition expects next.
	if got := p.mustStore(t, batchFrom(7, 0, 6, 1)); got != 6 {
		t.Errorf("the batch after the refused ones got offset %d, want 6", got)
	}
}

func TestANewProducerMustStartAtZero(t *testing.T) {
	p := newTestPartition()

	p.mustRefuse(t, batchFrom(7, 0, 1, 1), errOutOfOrderSequence)
	p.mustRefuse(t, batchFrom(7, 0, 500, 1), errOutOfOrderSequence)
	if len(p.table) != 0 {
		t.Errorf("the partition remembers %d producers, but it stored nothing", len(p.table))
	}

	p.mustStore(t, batchFrom(7, 0, 0, 1))
}

func TestABatchSentTwiceIsNotStoredTwice(t *testing.T) {
	p := newTestPartition()
	p.mustStore(t, batchFrom(8, 0, 0, 10)) // another producer, so that offsets and sequence numbers differ

	first := p.mustStore(t, batchFrom(7, 0, 0, 3))
	second := p.mustStore(t, batchFrom(7, 0, 3, 2))
	if first != 10 || second != 13 {
		t.Fatalf("the batches got offsets %d and %d, want 10 and 13", first, second)
	}

	for i := 0; i < 3; i++ { // a producer may send a batch more than twice
		offset, repeat, err := p.offer(batchFrom(7, 0, 3, 2))
		if err != nil || !repeat || offset != 13 {
			t.Errorf("the newest batch again: got offset %d, repeat=%v, error %v; want the first copy's offset 13", offset, repeat, err)
		}
		offset, repeat, err = p.offer(batchFrom(7, 0, 0, 3))
		if err != nil || !repeat || offset != 10 {
			t.Errorf("an older batch again: got offset %d, repeat=%v, error %v; want the first copy's offset 10", offset, repeat, err)
		}
	}
	if p.nextOffset != 15 {
		t.Errorf("the next free offset is %d, want 15: a repeat must not be stored", p.nextOffset)
	}

	// The producer carries on where it was.
	if got := p.mustStore(t, batchFrom(7, 0, 5, 1)); got != 15 {
		t.Errorf("the next new batch got offset %d, want 15", got)
	}
}

func TestOnlyTheLastBatchesAreRemembered(t *testing.T) {
	p := newTestPartition()

	// Seven batches of one message each: sequence numbers 0 to 6.
	for sequence := int32(0); sequence < 7; sequence++ {
		p.mustStore(t, batchFrom(7, 0, sequence, 1))
	}
	if got := len(p.table[7].batches); got != rememberedBatches {
		t.Errorf("the partition remembers %d batches of the producer, want %d", got, rememberedBatches)
	}

	// The last five are 2 to 6. Each of them is still recognised.
	for sequence := int32(2); sequence < 7; sequence++ {
		offset, repeat, err := p.offer(batchFrom(7, 0, sequence, 1))
		if err != nil || !repeat || offset != int64(sequence) {
			t.Errorf("batch %d again: got offset %d, repeat=%v, error %v; want a repeat at offset %d", sequence, offset, repeat, err, sequence)
		}
	}

	// 0 and 1 are forgotten. They cannot be stored again either, because they
	// do not continue after 6.
	p.mustRefuse(t, batchFrom(7, 0, 0, 1), errOutOfOrderSequence)
	p.mustRefuse(t, batchFrom(7, 0, 1, 1), errOutOfOrderSequence)
}

// ---- epochs ----

func TestANewEpochStartsFromZero(t *testing.T) {
	p := newTestPartition()
	p.mustStore(t, batchFrom(7, 0, 0, 3))
	p.mustStore(t, batchFrom(7, 0, 3, 3))

	// The new epoch does not continue the old numbering.
	p.mustRefuse(t, batchFrom(7, 1, 6, 1), errOutOfOrderSequence)

	// Its first batch has the same numbers as the first batch of the old
	// epoch. That is not a repeat: it is stored.
	if got := p.mustStore(t, batchFrom(7, 1, 0, 3)); got != 6 {
		t.Errorf("the first batch of the new epoch got offset %d, want 6", got)
	}
	// Sent again, it is a repeat of itself and not of the old epoch's batch.
	if offset, repeat, err := p.offer(batchFrom(7, 1, 0, 3)); err != nil || !repeat || offset != 6 {
		t.Errorf("the first batch of the new epoch again: got offset %d, repeat=%v, error %v; want a repeat at offset 6", offset, repeat, err)
	}
	if got := p.mustStore(t, batchFrom(7, 1, 3, 1)); got != 9 {
		t.Errorf("the second batch of the new epoch got offset %d, want 9", got)
	}

	// An epoch may be skipped.
	p.mustRefuse(t, batchFrom(7, 5, 4, 1), errOutOfOrderSequence)
	p.mustStore(t, batchFrom(7, 5, 0, 1))
}

func TestBatchesFromAnOldEpochAreRefused(t *testing.T) {
	p := newTestPartition()
	p.mustStore(t, batchFrom(7, 0, 0, 3))
	p.mustStore(t, batchFrom(7, 1, 0, 2))

	p.mustRefuse(t, batchFrom(7, 0, 3, 1), errOldProducerEpoch) // what the old epoch would have sent next
	p.mustRefuse(t, batchFrom(7, 0, 0, 3), errOldProducerEpoch) // a batch of the old epoch, sent again
	p.mustRefuse(t, batchFrom(7, 0, 0, 2), errOldProducerEpoch) // the numbers of a new batch, with the old epoch

	// The new epoch is not disturbed.
	offset, repeat, err := p.offer(batchFrom(7, 1, 0, 2))
	if err != nil || !repeat || offset != 3 {
		t.Errorf("the new epoch's batch again: got offset %d, repeat=%v, error %v; want a repeat at offset 3", offset, repeat, err)
	}
	p.mustStore(t, batchFrom(7, 1, 2, 1))
}

// ---- several producers ----

func TestProducersAreNumberedSeparately(t *testing.T) {
	p := newTestPartition()

	p.mustStore(t, batchFrom(7, 0, 0, 2)) // offsets 0, 1
	p.mustStore(t, batchFrom(8, 0, 0, 5)) // offsets 2 to 6
	p.mustStore(t, batchFrom(7, 0, 2, 1)) // offset 7
	p.mustStore(t, batchFrom(8, 3, 0, 1)) // offset 8: producer 8 moves to epoch 3

	// Producer 7 is still in epoch 0 and continues after its own last batch.
	p.mustRefuse(t, batchFrom(7, 0, 5, 1), errOutOfOrderSequence)
	if got := p.mustStore(t, batchFrom(7, 0, 3, 1)); got != 9 {
		t.Errorf("producer 7's next batch got offset %d, want 9", got)
	}

	// The same numbers from another producer are not a repeat.
	offset, repeat, err := p.offer(batchFrom(7, 0, 0, 2))
	if err != nil || !repeat || offset != 0 {
		t.Errorf("producer 7's first batch again: got offset %d, repeat=%v, error %v; want a repeat at offset 0", offset, repeat, err)
	}
	if got := p.mustStore(t, batchFrom(9, 0, 0, 2)); got != 10 {
		t.Errorf("producer 9's first batch got offset %d, want 10", got)
	}
}

func TestBatchesWithoutNumbersAreAlwaysStored(t *testing.T) {
	p := newTestPartition()
	plain := batchInfo{producerID: -1, producerEpoch: -1, firstSequence: -1, messages: 2}

	for i := int64(0); i < 3; i++ {
		if got := p.mustStore(t, plain); got != 2*i {
			t.Errorf("plain batch %d got offset %d, want %d", i, got, 2*i)
		}
	}
	if len(p.table) != 0 {
		t.Errorf("the partition remembers %d producers, want none: plain batches have no producer", len(p.table))
	}
}

// ---- the largest sequence number ----

func TestSequenceNumbersStartAgainAfterTheLargest(t *testing.T) {
	const largest = math.MaxInt32

	// A producer would have to send two thousand million messages to get
	// here, so the test puts the partition's memory there directly.
	p := newTestPartition()
	p.table.remember(batchFrom(7, 0, largest-9, 5), 100) // sequence numbers largest-9 to largest-5

	p.mustRefuse(t, batchFrom(7, 0, 0, 1), errOutOfOrderSequence)

	// The next batch ends exactly on the largest number.
	p.mustStore(t, batchFrom(7, 0, largest-4, 5))
	p.mustRefuse(t, batchFrom(7, 0, 1, 1), errOutOfOrderSequence)
	p.mustStore(t, batchFrom(7, 0, 0, 2)) // 0, 1
	p.mustStore(t, batchFrom(7, 0, 2, 1))

	// A batch can also start before the largest number and end after it.
	q := newTestPartition()
	q.table.remember(batchFrom(7, 0, largest-9, 8), 100) // largest-9 to largest-2
	q.mustStore(t, batchFrom(7, 0, largest-1, 4))        // largest-1, largest, 0, 1
	_, repeat, err := q.offer(batchFrom(7, 0, largest-1, 4))
	if err != nil || !repeat {
		t.Errorf("the batch across the largest number again: got repeat=%v, error %v; want a repeat", repeat, err)
	}
	q.mustRefuse(t, batchFrom(7, 0, 0, 1), errOutOfOrderSequence)
	q.mustStore(t, batchFrom(7, 0, 2, 1))
}

func TestSequenceArithmetic(t *testing.T) {
	const largest = math.MaxInt32

	after := []struct{ sequence, want int32 }{
		{0, 1},
		{41, 42},
		{largest - 1, largest},
		{largest, 0},
	}
	for _, c := range after {
		if got := sequenceAfter(c.sequence); got != c.want {
			t.Errorf("after %d comes %d, want %d", c.sequence, got, c.want)
		}
	}

	last := []struct {
		first    int32
		messages int64
		want     int32
	}{
		{0, 1, 0},
		{0, 3, 2},
		{10, 5, 14},
		{largest, 1, largest},
		{largest - 2, 3, largest},
		{largest, 2, 0},
		{largest - 1, 4, 1},
		{0, largest, largest - 1},
		{1, largest, largest},
		{5, largest, 3},
	}
	for _, c := range last {
		info := batchFrom(7, 0, c.first, c.messages)
		if got := info.lastSequence(); got != c.want {
			t.Errorf("a batch of %d messages starting at %d ends at %d, want %d", c.messages, c.first, got, c.want)
		}
	}
}
