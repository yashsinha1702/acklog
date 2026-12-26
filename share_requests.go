package main

// A consumer in a share group has two requests about messages. ShareFetch
// (share_fetch.go) asks for messages, and can say on the way what became of
// earlier ones. ShareAcknowledge (share_acknowledge.go) only says what became
// of earlier ones. This file has what the two have in common: the partitions
// a request names, the acknowledgements it carries, and how those are taken
// in.

// partitionID names a partition the way these requests do: by the ID of its
// topic.
type partitionID struct {
	topic topicID
	index int32
}

// requestedPartition is one partition in a ShareFetch or ShareAcknowledge
// request, and in the answer to it: what the consumer says about the
// partition, and what the broker says back.
type requestedPartition struct {
	topic topicID
	index int32
	at    topicPartition // the partition itself, once it has been looked up

	// From the consumer: what became of messages it was handed earlier. When
	// that has been taken in, it is on its way through the journal.
	acks   []acknowledgement
	change *pendingChange

	// From the broker.
	errorCode    int16         // why the partition cannot be used
	ackErrorCode int16         // why the acknowledgements were not taken in
	batches      []byte        // record batches, exactly as they are in the log file
	ranges       []lockedRange // the messages in those batches that are locked for the consumer
}

// requestedPartitions is a list of partitions in which each partition is only
// once, however often it comes up.
type requestedPartitions struct {
	inOrder []*requestedPartition
	byID    map[partitionID]*requestedPartition
}

// find returns the entry of a partition. A partition that has none yet is
// given one, at the end of the list.
func (list *requestedPartitions) find(topic topicID, index int32) *requestedPartition {
	id := partitionID{topic, index}
	p := list.byID[id]
	if p == nil {
		if list.byID == nil {
			list.byID = make(map[partitionID]*requestedPartition)
		}
		p = &requestedPartition{topic: topic, index: index}
		list.byID[id] = p
		list.inOrder = append(list.inOrder, p)
	}
	return p
}

// readAcknowledgements reads what a request says became of the messages of
// one partition.
func readAcknowledgements(r *reader) []acknowledgement {
	var acks []acknowledgement
	count := r.arrayLength()
	for i := 0; i < count && r.err == nil; i++ {
		ack := acknowledgement{first: r.int64(), last: r.int64()}
		typeCount := r.arrayLength()
		for j := 0; j < typeCount && r.err == nil; j++ {
			ack.types = append(ack.types, r.int8())
		}
		r.skipTaggedFields()
		acks = append(acks, ack)
	}
	return acks
}

// findPartition looks up a partition by the ID of its topic.
func (s *Server) findPartition(id topicID, index int32) (topicPartition, int16) {
	t, found := s.topics.getByID(id)
	if !found && !s.leads() {
		return topicPartition{}, errorNotLeader // maybe this broker has not heard of the topic yet
	}
	if !found {
		return topicPartition{}, errorUnknownTopicID
	}
	if index < 0 || int(index) >= len(t.partitions) {
		return topicPartition{}, errorUnknownTopicOrPartition
	}
	return topicPartition{topic: t, index: index}, errorNone
}

// takeInAcknowledgements takes in what a request says became of messages,
// partition by partition, and notes for each partition how that went. The
// partitions have to be looked up already.
//
// The consumer may not be told yet that all is well. That has to wait until
// everything is stored, see waitForAcknowledgements.
func (s *Server) takeInAcknowledgements(group, memberID string, partitions []*requestedPartition) {
	for _, p := range partitions {
		switch {
		case len(p.acks) == 0:
			// nothing to take in
		case p.errorCode != errorNone:
			p.ackErrorCode = p.errorCode // the partition does not exist
		default:
			p.change, p.ackErrorCode = s.shares.acknowledge(group, memberID, p.at, p.acks)
		}
	}
}

// waitForAcknowledgements waits until everything is stored that was taken in.
// It comes last, when all changes of a request are on their way through the
// journal. That way it is one wait for the disk, and not one for every
// partition.
func waitForAcknowledgements(partitions []*requestedPartition) {
	for _, p := range partitions {
		if p.change == nil {
			continue
		}
		if _, err := p.change.wait(); err != nil {
			p.ackErrorCode = notStored(err, errorNotLeader)
		}
	}
}

// byTopic sorts partitions into one list per topic, because that is how a
// response is laid out. The topics stay in the order in which they first
// come up.
func byTopic(partitions []*requestedPartition) [][]*requestedPartition {
	var topics [][]*requestedPartition
	position := make(map[topicID]int) // where the list of each topic is in topics
	for _, p := range partitions {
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

// writeNoLeader is for a response that has room for the broker that leads a
// partition now. Kafka fills that in when it is not the broker that was asked,
// to save the consumer a question. Ours have to ask, with Metadata.
func writeNoLeader(w *writer) {
	w.int32(nobody)
	w.int32(noLeaderEpoch)
	w.noTaggedFields()
}
