package main

import (
	"errors"
	"log"
	"time"
)

// ShareFetch is how a consumer in a share group gets messages. It is to a
// share group what Fetch (fetch.go) is to a consumer group, with three
// differences.
//
// The consumer does not say which offsets it wants. It names partitions, and
// the broker picks messages that are free and locks them for this consumer
// (share_partitions.go). Two consumers that ask at the same moment get
// different messages.
//
// The answer says which messages those are. Messages travel in the record
// batches they arrived in, and a batch is never taken apart. So an answer can
// carry messages that are not for this consumer, because they are in the same
// batch as some that are. Next to the batches there is a list of the offsets
// that were locked for the consumer, and the consumer skips the rest.
//
// And the request carries news the other way too. With it the consumer says
// what became of the messages it was handed before: processed, to be given
// to someone else, or impossible to process. Those are the acknowledgements.
//
//	consumer                                             broker
//	   | -- "open a session for partition 0" ------------> |   locks offsets 0-2
//	   | <-- batches with offsets 0-4; 0-2 are for you --- |
//	   | -- "0-2 are processed" -------------------------> |   0-2 are done,
//	   | <-- the same batches; 3-4 are for you ----------- |   locks offsets 3-4
//
// The partitions are remembered from one request to the next, in a share
// session (share_sessions.go).
//
// A consumer that finds nothing to take is kept waiting, like in Fetch, until
// there is something or until the time it gave runs out. "Something" is a new
// message, or an old one that came free: another consumer gave it back or
// went away, or its lock ran out.
//
// # Limits
//
// The consumer sets a limit on the number of messages and on the bytes of
// record batches. Kafka reads the number of messages loosely: it locks whole
// batches, so a consumer can be handed more than it asked for. acklog never
// locks more than the consumer asked for. It still sends whole batches, so
// from a big batch the consumer is sent everything and may keep only a part.
//
// The consumer also names a least number of bytes to wait for. acklog
// answers as soon as it has one message. Waiting for more would keep messages
// locked for a consumer that has not seen them yet.

const apiKeyShareFetch = 78

// shareFetchRequest is a ShareFetch request, as far as acklog uses it.
type shareFetchRequest struct {
	group, memberID string
	epoch           int32 // of the share session

	maxWait    time.Duration // how long to wait if there is nothing to hand out
	minBytes   int           // 0 means: do not wait at all
	maxBytes   int           // the most bytes of record batches the answer may carry
	maxRecords int           // the most messages to lock

	// The partitions that the request names. The answer is written into the
	// same list, and partitions that only the answer is about are added to
	// it.
	partitions shareFetchPartitions
	forgotten  []partitionID // the partitions to take out of the session
}

// partitionID names a partition the way these requests do: by the ID of its
// topic.
type partitionID struct {
	topic topicID
	index int32
}

// shareFetchPartition is one partition in a ShareFetch request or in its
// answer: what the consumer says about it, and what the broker says back.
type shareFetchPartition struct {
	topic topicID
	index int32
	at    topicPartition // the partition itself, once it has been looked up

	// From the consumer: what became of messages it was handed earlier.
	acks []acknowledgement

	// From the broker.
	errorCode    int16         // why no messages can be taken from the partition
	ackErrorCode int16         // why the acknowledgements were not taken in
	batches      []byte        // record batches, exactly as they are in the log file
	ranges       []lockedRange // the messages in those batches that are locked for the consumer
}

// inAnswer says whether the answer has something to say about the partition:
// an error, what happened to its acknowledgements, or messages.
func (p *shareFetchPartition) inAnswer() bool {
	return p.errorCode != errorNone || len(p.acks) > 0 || len(p.ranges) > 0
}

// shareFetchPartitions is a list of partitions in which each partition is
// only once, however often it comes up.
type shareFetchPartitions struct {
	inOrder []*shareFetchPartition
	byID    map[partitionID]*shareFetchPartition
}

// find returns the entry of a partition. A partition that has none yet is
// given one, at the end of the list.
func (list *shareFetchPartitions) find(topic topicID, index int32) *shareFetchPartition {
	id := partitionID{topic, index}
	p := list.byID[id]
	if p == nil {
		if list.byID == nil {
			list.byID = make(map[partitionID]*shareFetchPartition)
		}
		p = &shareFetchPartition{topic: topic, index: index}
		list.byID[id] = p
		list.inOrder = append(list.inOrder, p)
	}
	return p
}

func (s *Server) handleShareFetch(connection connectionID, header requestHeader, r *reader) ([]byte, error) {
	var req shareFetchRequest
	req.group = r.string()
	req.memberID = r.string()
	req.epoch = r.int32()
	req.maxWait = time.Duration(r.int32()) * time.Millisecond
	req.minBytes = int(r.int32())
	req.maxBytes = int(r.int32())
	req.maxRecords = int(r.int32())
	r.int32() // batch size: how the consumer would like its messages grouped. Not used.

	topicCount := r.arrayLength()
	for i := 0; i < topicCount && r.err == nil; i++ {
		topic := topicID(r.uuid())
		partitionCount := r.arrayLength()
		for j := 0; j < partitionCount && r.err == nil; j++ {
			// A request can name a partition twice: once to take messages
			// from it and once to acknowledge. Here that becomes one entry.
			p := req.partitions.find(topic, r.int32())

			ackCount := r.arrayLength()
			for k := 0; k < ackCount && r.err == nil; k++ {
				ack := acknowledgement{first: r.int64(), last: r.int64()}
				typeCount := r.arrayLength()
				for l := 0; l < typeCount && r.err == nil; l++ {
					ack.types = append(ack.types, r.int8())
				}
				r.skipTaggedFields()
				p.acks = append(p.acks, ack)
			}
			r.skipTaggedFields()
		}
		r.skipTaggedFields()
	}

	topicCount = r.arrayLength()
	for i := 0; i < topicCount && r.err == nil; i++ {
		topic := topicID(r.uuid())
		partitionCount := r.arrayLength()
		for j := 0; j < partitionCount && r.err == nil; j++ {
			req.forgotten = append(req.forgotten, partitionID{topic, r.int32()})
		}
		r.skipTaggedFields()
	}
	r.skipTaggedFields()
	if r.err != nil {
		return nil, r.err
	}

	errorCode, errorMessage, err := s.shareFetch(connection, &req)
	if err != nil {
		return nil, err
	}

	// A request that is refused as a whole has an answer without partitions.
	// In any other answer the partitions are grouped by topic.
	var topics [][]*shareFetchPartition
	if errorCode == errorNone {
		topics = byTopic(req.partitions.inOrder)
	}

	w := newResponse(header)
	w.int32(0) // throttle time
	w.int16(errorCode)
	w.nullableString(errorMessage)
	w.int32(int32(s.shares.lockTime.Milliseconds())) // how long the messages stay locked
	w.arrayLength(len(topics))
	for _, partitions := range topics {
		w.uuid(partitions[0].topic)
		w.arrayLength(len(partitions))
		for _, p := range partitions {
			w.int32(p.index)
			w.int16(p.errorCode)
			w.nullableString("") // no error message
			w.int16(p.ackErrorCode)
			w.nullableString("") // no error message

			// The broker that leads the partition: always us.
			w.int32(nodeID)
			w.int32(noLeaderEpoch)
			w.noTaggedFields()

			w.bytes(p.batches)
			w.arrayLength(len(p.ranges))
			for _, locked := range p.ranges {
				w.int64(locked.first)
				w.int64(locked.last)
				w.int16(locked.deliveries)
				w.noTaggedFields()
			}
			w.noTaggedFields()
		}
		w.noTaggedFields()
	}
	w.arrayLength(0) // where partitions have moved to: ours never move
	w.noTaggedFields()
	return w.buf, nil
}

// byTopic picks the partitions that an answer says something about and
// sorts them into one list per topic, because that is how the response is
// laid out. The topics stay in the order in which they first come up.
func byTopic(partitions []*shareFetchPartition) [][]*shareFetchPartition {
	var topics [][]*shareFetchPartition
	position := make(map[topicID]int) // where the list of each topic is in topics
	for _, p := range partitions {
		if !p.inAnswer() {
			continue
		}
		i, seen := position[p.topic]
		if !seen {
			i = len(topics)
			position[p.topic] = i
			topics = append(topics, nil)
		}
		topics[i] = append(topics[i], p)
	}
	return topics
}

// shareFetch does what a ShareFetch request asks for, and writes what there
// is to say about each partition into the request's list of partitions. The
// steps are always in this order: check the share session, take in the
// acknowledgements, then hand out messages.
//
// A request that is refused as a whole gets an error code and a message for
// the consumer.
func (s *Server) shareFetch(connection connectionID, req *shareFetchRequest) (errorCode int16, errorMessage string, err error) {
	switch {
	case req.group == "":
		return errorInvalidRequest, "the request names no group", nil
	case req.memberID == "":
		return errorInvalidRequest, "the request names no member", nil
	case req.maxRecords < 0:
		return errorInvalidRequest, "the most messages to hand out cannot be less than none", nil
	}

	// Find the partitions that the request names. One that does not exist
	// gets an error of its own, and the rest of the request goes ahead.
	var named, forgotten []topicPartition
	hasAcknowledgements := false
	mayWait := req.minBytes > 0 && req.maxRecords > 0
	for _, p := range req.partitions.inOrder {
		p.at, p.errorCode = s.findPartition(p.topic, p.index)
		if p.errorCode == errorNone {
			named = append(named, p.at)
		} else {
			mayWait = false // an answer with bad news in it does not wait
		}
		if len(p.acks) > 0 {
			hasAcknowledgements = true
		}
	}
	for _, id := range req.forgotten {
		if at, errorCode := s.findPartition(id.topic, id.index); errorCode == errorNone {
			forgotten = append(forgotten, at)
		}
	}

	partitions, errorCode, errorMessage := s.shares.enter(connection, req.group, req.memberID, req.epoch, hasAcknowledgements, named, forgotten)
	if errorCode != errorNone {
		return errorCode, errorMessage, nil
	}

	// The acknowledgements come first. A message that the consumer gives
	// back can be handed out again by this same request.
	for _, p := range req.partitions.inOrder {
		switch {
		case len(p.acks) == 0:
			// nothing to take in
		case p.errorCode != errorNone:
			p.ackErrorCode = p.errorCode // the partition does not exist
		default:
			p.ackErrorCode = s.shares.acknowledge(req.group, req.memberID, p.at, p.acks)
		}
	}

	if req.epoch == closeSessionEpoch {
		s.shares.leave(req.group, req.memberID)
		return errorNone, "", nil
	}

	pieces, err := s.handOutOrWait(req, partitions, mayWait)
	if err != nil {
		return errorNone, "", err
	}

	// The reading is done here, after the messages are locked and outside the
	// share store, so that a slow disk holds up nobody else.
	for _, piece := range pieces {
		p := req.partitions.find(piece.at.topic.id, piece.at.index)
		batches, err := piece.at.log().readBytes(piece.start, piece.end)
		if err != nil {
			// The messages stay locked for a consumer that never gets them.
			// Their locks run out, and then they are handed out again.
			log.Printf("reading %s partition %d: %v", piece.at.topic.name, piece.at.index, err)
			p.errorCode = errorKafkaStorage
			continue
		}
		p.batches, p.ranges = batches, piece.ranges
	}
	return errorNone, "", nil
}

// findPartition looks up a partition by the ID of its topic.
func (s *Server) findPartition(id topicID, index int32) (topicPartition, int16) {
	t, found := s.topics.getByID(id)
	if !found {
		return topicPartition{}, errorUnknownTopicID
	}
	if index < 0 || int(index) >= len(t.partitions) {
		return topicPartition{}, errorUnknownTopicOrPartition
	}
	return topicPartition{topic: t, index: index}, errorNone
}

// handOutOrWait locks messages for the consumer. If there are none to hand
// out and the request may wait, it waits until there are, but no longer than
// the consumer wants.
func (s *Server) handOutOrWait(req *shareFetchRequest, partitions []topicPartition, mayWait bool) ([]handedOut, error) {
	maxWait := min(req.maxWait, s.maxFetchWait)
	deadline := time.Now().Add(maxWait)
	maxBytes := min(req.maxBytes, maxFetchBytes)

	for {
		// Ask for the wake-ups before looking, like Fetch does. Otherwise
		// something that happens between the look and the wait is missed.
		newMessages := s.newMessages.wait()
		freed := s.shares.freed.wait()

		pieces, unlockIn := s.shares.handOut(req.group, req.memberID, partitions, req.maxRecords, maxBytes)
		timeLeft := time.Until(deadline)
		if len(pieces) > 0 || !mayWait || timeLeft <= 0 {
			return pieces, nil
		}

		// Look again when a message has arrived, when one has come free, when
		// the next lock runs out, or one last time when the consumer has
		// waited long enough.
		wait := timeLeft
		if unlockIn > 0 && unlockIn < wait {
			wait = unlockIn
		}
		timer := time.NewTimer(wait)
		select {
		case <-newMessages:
		case <-freed:
		case <-timer.C:
		case <-s.closing:
			timer.Stop()
			return nil, errors.New("the server is closing")
		}
		timer.Stop()
	}
}
