package main

// OffsetFetch is a group asking where it left off: the offsets it committed
// earlier. A consumer asks when it is given a partition, and starts reading
// from the answer. For a partition the group never committed, the answer is
// -1, and the consumer decides for itself where to start.

const apiKeyOffsetFetch = 9

// noCommittedOffset is the answer for a partition the group never committed.
const noCommittedOffset int64 = -1

func (s *Server) handleOffsetFetch(header requestHeader, r *reader) ([]byte, error) {
	type askedTopic struct {
		name       string
		partitions []int32
	}

	group := r.string()
	var topics []askedTopic
	topicCount := r.arrayLength() // "no list" asks for everything the group has committed
	for i := 0; i < topicCount && r.err == nil; i++ {
		t := askedTopic{name: r.string()}
		partitionCount := r.arrayLength()
		for j := 0; j < partitionCount && r.err == nil; j++ {
			t.partitions = append(t.partitions, r.int32())
		}
		topics = append(topics, t)
	}
	if r.err != nil {
		return nil, r.err
	}

	// Another broker may know about newer offsets than this one, if it leads.
	groupError := errorNone
	if !s.stillLeads() {
		groupError = errorNotCoordinator
		topics, topicCount = nil, 0
	}

	if topicCount < 0 {
		// The list comes sorted by topic, so a topic's partitions follow
		// each other.
		for _, committed := range s.offsets.all(group) {
			if len(topics) == 0 || topics[len(topics)-1].name != committed.topic {
				topics = append(topics, askedTopic{name: committed.topic})
			}
			last := &topics[len(topics)-1]
			last.partitions = append(last.partitions, committed.partition)
		}
	}

	w := newResponse(header)
	w.int32(0) // throttle time
	w.arrayLength(len(topics))
	for _, t := range topics {
		w.string(t.name)
		w.arrayLength(len(t.partitions))
		for _, partition := range t.partitions {
			committed, found := s.offsets.get(group, t.name, partition)
			if !found {
				committed.offset = noCommittedOffset
			}
			w.int32(partition)
			w.int64(committed.offset)
			w.string(committed.metadata) // the consumer's note
			w.int16(errorNone)
		}
	}
	w.int16(groupError)
	return w.buf, nil
}
