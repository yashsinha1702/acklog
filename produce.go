package main

import (
	"errors"
	"fmt"
)

// Produce is how messages get into the broker. A request carries record
// batches, each one for a partition of a topic. The response gives, for every
// batch, the offset that its first message got.

const apiKeyProduce = 0

// producedTopic is the part of a Produce request that is for one topic.
type producedTopic struct {
	name    string
	batches []producedBatch
}

// producedBatch is one batch in a Produce request and, once it has been
// handled, what became of it.
type producedBatch struct {
	partition int32
	batch     []byte
	change    *pendingChange // the batch on its way through the journal, unless it was turned away before

	errorCode  int16
	baseOffset int64 // the offset its first message got
}

func (s *Server) handleProduce(header requestHeader, r *reader) ([]byte, error) {
	r.string() // transactional ID: transactions are not supported
	acks := r.int16()
	r.int32() // how long the client will wait: we never keep it waiting

	var topics []producedTopic
	topicCount := r.arrayLength()
	for i := 0; i < topicCount && r.err == nil; i++ {
		t := producedTopic{name: r.string()}
		batchCount := r.arrayLength()
		for j := 0; j < batchCount && r.err == nil; j++ {
			t.batches = append(t.batches, producedBatch{partition: r.int32(), batch: r.bytes()})
		}
		topics = append(topics, t)
	}
	// Nothing has been stored yet. A request that is cut off halfway is
	// dropped as a whole, so the client can safely send it again.
	if r.err != nil {
		return nil, r.err
	}

	// First every batch is handed to the journal, and only then does the broker
	// wait. That way it is one wait for the disk for the whole request.
	for i := range topics {
		for j := range topics[i].batches {
			b := &topics[i].batches[j]
			b.change, b.errorCode = s.addBatch(acks, topics[i].name, b.partition, b.batch)
		}
	}
	somethingFailed, somethingStored := false, false
	for i := range topics {
		for j := range topics[i].batches {
			b := &topics[i].batches[j]
			b.baseOffset = -1
			if b.errorCode == errorNone {
				b.baseOffset, b.errorCode = waitUntilStored(b.change, topics[i].name, b.partition)
			}
			if b.errorCode == errorNone {
				somethingStored = true
			} else {
				somethingFailed = true
			}
		}
	}
	if somethingStored {
		s.newMessages.announce() // wake the consumers that are waiting for messages
	}

	// "acks" says how sure the producer wants to be before it carries on:
	//
	//	 0  do not answer at all
	//	 1  answer when this broker has stored the messages
	//	-1  answer when every broker that keeps up has stored them
	//
	// Here 1 and -1 mean the same: the answer comes when most of the brokers have
	// stored them. Before that, the messages do not count yet.
	if acks == 0 {
		if somethingFailed {
			// There is no response to put the error in. Closing the
			// connection is the only way to tell the producer, and it is what
			// Kafka does too.
			return nil, errors.New("a produce request that wanted no answer could not be stored")
		}
		return nil, nil
	}

	w := newResponse(header)
	w.arrayLength(len(topics))
	for _, t := range topics {
		w.string(t.name)
		w.arrayLength(len(t.batches))
		for _, b := range t.batches {
			w.int32(b.partition)
			w.int16(b.errorCode)
			w.int64(b.baseOffset)

			// The time the broker stored the batch. It is only filled in for
			// topics where the broker stamps the messages; here the
			// producer's own timestamps are kept, and -1 says so.
			w.int64(-1)

			// Version 5 added the oldest offset the partition still holds.
			// Nothing is ever deleted yet, so that is always 0.
			if header.apiVersion >= 5 {
				w.int64(0)
			}
		}
	}
	w.int32(0) // throttle time
	return w.buf, nil
}

// addBatch hands one batch to the journal, which adds it to its partition. If
// there is something wrong with the batch, addBatch turns it away and returns
// an error code.
func (s *Server) addBatch(acks int16, topicName string, partition int32, batch []byte) (*pendingChange, int16) {
	if acks < -1 || acks > 1 {
		return nil, errorInvalidRequiredAcks
	}
	if !s.leads() {
		return nil, errorNotLeader
	}

	t, found := s.topics.get(topicName)
	if !found || partition < 0 || int(partition) >= len(t.partitions) {
		return nil, errorUnknownTopicOrPartition
	}

	if len(batch) > s.cluster.maxBatch() {
		return nil, errorMessageTooLarge
	}

	_, err := checkBatch(batch)
	if err == errOldBatchFormat {
		return nil, errorUnsupportedForMessageFormat
	}
	if err != nil {
		return nil, errorCorruptMessage
	}
	return s.topics.addBatch(t, partition, batch), errorNone
}

// waitUntilStored waits until a batch is stored. It returns the offset that the
// batch's first message got, or -1 and a Kafka error code.
func waitUntilStored(change *pendingChange, topicName string, partition int32) (int64, int16) {
	baseOffset, err := change.wait()
	switch {
	case err == errOutOfOrderSequence:
		return -1, errorOutOfOrderSequenceNumber
	case err == errOldProducerEpoch:
		return -1, errorInvalidProducerEpoch
	case err == errNotLeader:
		return -1, errorNotLeader
	case err != nil:
		logRefused(fmt.Sprintf("storing a batch for %s partition %d", topicName, partition), err)
		return -1, errorKafkaStorage
	}
	return baseOffset, errorNone
}
