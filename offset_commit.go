package main

import "log"

// OffsetCommit is a group saying how far it has read: for each partition, the
// offset of the next message it wants. See offsets.go for how the broker keeps
// them.

const apiKeyOffsetCommit = 8

func (s *Server) handleOffsetCommit(header requestHeader, r *reader) ([]byte, error) {
	type partitionCommit struct {
		offsetCommit
		errorCode int16
	}
	type topicCommit struct {
		name       string
		partitions []partitionCommit
	}

	group := r.string()
	generation := r.int32()
	memberID := r.string()
	r.int64() // how long the broker should keep the offsets: we keep them for good

	var topics []topicCommit
	topicCount := r.arrayLength()
	for i := 0; i < topicCount && r.err == nil; i++ {
		t := topicCommit{name: r.string()}
		partitionCount := r.arrayLength()
		for j := 0; j < partitionCount && r.err == nil; j++ {
			var p partitionCommit
			p.topic = t.name
			p.partition = r.int32()
			p.offset = r.int64()
			p.metadata = r.string()
			t.partitions = append(t.partitions, p)
		}
		topics = append(topics, t)
	}
	if r.err != nil {
		return nil, r.err
	}

	// First the question for the whole request: may this member commit for
	// this group at all? A member that missed a rebalance may not, because
	// its partitions may belong to someone else by now.
	groupError := errorInvalidGroupID
	if group != "" {
		groupError = s.groups.mayCommit(group, memberID, generation)
	}

	// Then each partition on its own.
	var accepted []offsetCommit
	for i := range topics {
		t, topicExists := s.topics.get(topics[i].name)
		for j := range topics[i].partitions {
			p := &topics[i].partitions[j]
			switch {
			case groupError != errorNone:
				p.errorCode = groupError
			case !topicExists || p.partition < 0 || int(p.partition) >= len(t.partitions):
				p.errorCode = errorUnknownTopicOrPartition
			case len(p.metadata) > maxOffsetMetadataSize:
				p.errorCode = errorOffsetMetadataTooLarge
			default:
				accepted = append(accepted, p.offsetCommit)
			}
		}
	}

	if err := s.offsets.commit(group, accepted); err != nil {
		if err != errNotLeader {
			log.Printf("storing offsets for group %q: %v", group, err)
		}
		for i := range topics {
			for j := range topics[i].partitions {
				if p := &topics[i].partitions[j]; p.errorCode == errorNone {
					p.errorCode = notStored(err, errorNotCoordinator)
				}
			}
		}
	}

	w := newResponse(header)
	w.int32(0) // throttle time
	w.arrayLength(len(topics))
	for _, t := range topics {
		w.string(t.name)
		w.arrayLength(len(t.partitions))
		for _, p := range t.partitions {
			w.int32(p.partition)
			w.int16(p.errorCode)
		}
	}
	return w.buf, nil
}
