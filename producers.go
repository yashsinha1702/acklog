package main

// A producer waits for the broker to answer "stored". If that answer gets
// lost, because the connection broke or the broker restarted, the producer
// cannot know whether its batch arrived. So it sends the batch again. A broker
// that just stored whatever arrives would then hold the batch twice, and
// consumers would get every message in it twice.
//
// To prevent that, a producer can number its batches. It first asks the broker
// for a producer ID, a number that no other producer has (see
// init_producer_id.go). Then it counts the messages it sends to each
// partition: its first batch for a partition starts at sequence number 0, and
// if that batch holds 3 messages, the next one starts at 3. The producer ID
// and the sequence number travel in the header of every batch (see batch.go).
//
// Each partition remembers the last few batches of every producer. A batch
// that arrives is then one of three things:
//
//   - It starts where the producer's last batch ended. Store it.
//
//   - It has the same sequence numbers as a batch that is remembered. It was
//     sent twice. Store nothing, and give the answer that the first copy got.
//
//   - Anything else. A batch got lost on the way, or batches arrived in the
//     wrong order. Refuse it, and the producer will sort it out.
//
// A producer also has an "epoch", a counter that starts at 0. A producer that
// can no longer tell which of its batches arrived gives up on its numbering:
// it raises its epoch and starts again from sequence number 0. A partition
// that has seen the new epoch refuses batches from the old one.
//
// None of this needs its own file. The numbers are part of the batches, so
// when the broker starts, it reads them back from the log (see recover in
// log.go).

import "errors"

// rememberedBatches is how many batches per producer a partition remembers.
// A Kafka client that numbers its batches has at most 5 requests on the way
// to a broker at a time, so a batch that is sent again is always one of the
// last 5.
const rememberedBatches = 5

var (
	// errOutOfOrderSequence is for a batch that neither continues where its
	// producer's last batch ended nor repeats a remembered one.
	errOutOfOrderSequence = errors.New("the batch does not start where the last batch of its producer ended")

	// errOldProducerEpoch is for a batch from an epoch that its producer has
	// already left.
	errOldProducerEpoch = errors.New("the batch is from an earlier epoch of its producer")
)

// producerTable is what one partition remembers about the producers that
// number their batches. The key is the producer ID.
type producerTable map[int64]*producerState

// producerState is what a partition remembers about one producer.
type producerState struct {
	epoch   int16
	batches []numberedBatch // the last batches it stored here, oldest first; never empty
}

// numberedBatch is one stored batch of a producer.
type numberedBatch struct {
	firstSequence int32
	lastSequence  int32
	baseOffset    int64 // the offset that its first message got
}

// findRepeat looks for a remembered batch with the same sequence numbers as
// this one. If there is one, this batch was sent twice, and findRepeat returns
// the offset that the first copy got.
func (t producerTable) findRepeat(info batchInfo) (baseOffset int64, found bool) {
	// A batch without numbers has -1 as its producer ID, and nothing is ever
	// remembered under that.
	p := t[info.producerID]
	if p == nil || p.epoch != info.producerEpoch {
		return 0, false
	}
	for _, b := range p.batches {
		if b.firstSequence == info.firstSequence && b.lastSequence == info.lastSequence() {
			return b.baseOffset, true
		}
	}
	return 0, false
}

// check says whether a batch may be stored. It is for a batch that findRepeat
// did not find.
func (t producerTable) check(info batchInfo) error {
	if !info.numbered() {
		return nil // nothing to check: the producer does not number its batches
	}

	p := t[info.producerID]
	if p == nil || info.producerEpoch > p.epoch {
		// The first batch of a producer, or of a new epoch, starts at 0.
		if info.firstSequence != 0 {
			return errOutOfOrderSequence
		}
		return nil
	}
	if info.producerEpoch < p.epoch {
		return errOldProducerEpoch
	}

	last := p.batches[len(p.batches)-1]
	if info.firstSequence != sequenceAfter(last.lastSequence) {
		return errOutOfOrderSequence
	}
	return nil
}

// remember notes that a batch is stored, and which offset its first message
// got.
func (t producerTable) remember(info batchInfo, baseOffset int64) {
	if !info.numbered() {
		return
	}

	p := t[info.producerID]
	if p == nil || p.epoch != info.producerEpoch {
		// The producer's first batch here, or its first in a new epoch. A new
		// epoch starts from 0 again, so the batches of the old one say
		// nothing about what comes next and are forgotten.
		p = &producerState{epoch: info.producerEpoch}
		t[info.producerID] = p
	}

	p.batches = append(p.batches, numberedBatch{
		firstSequence: info.firstSequence,
		lastSequence:  info.lastSequence(),
		baseOffset:    baseOffset,
	})
	if len(p.batches) > rememberedBatches {
		p.batches = p.batches[1:] // forget the oldest
	}
}

// Sequence numbers are 32 bits and never negative. After the largest one,
// 2147483647, the count goes on from 0.
const sequenceNumbers = 1 << 31 // how many different sequence numbers there are

// sequenceAfter returns the sequence number that follows the given one.
func sequenceAfter(sequence int32) int32 {
	return int32((int64(sequence) + 1) % sequenceNumbers)
}

// lastSequence returns the sequence number of the batch's last message.
func (info batchInfo) lastSequence() int32 {
	return int32((int64(info.firstSequence) + info.messages - 1) % sequenceNumbers)
}
