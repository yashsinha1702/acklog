package main

// ShareAcknowledge is how a consumer in a share group says what became of
// its messages without asking for more. Mostly a consumer has no need for
// it: its next ShareFetch carries the news (share_fetch.go). It needs this
// request when there is no next ShareFetch:
//
//   - When it closes. Its last request says what became of the messages it
//     still has, and closes its share session. Whatever it does not mention
//     is free again at once, for the other consumers of the group.
//   - When the program wants to be sure that its acknowledgements are stored,
//     before it goes on.
//   - When it has messages in hand that it has not passed on to its program
//     yet, so there is nothing to ask for.
//
// The request belongs to the consumer's share session like a ShareFetch, and
// is counted with the same epochs (share_sessions.go). It cannot open a
// session, and it does not change which partitions the session has.
//
//	consumer                                                broker
//	   | -- ShareFetch, epoch 4 ----------------------------> |   locks offsets 7-9
//	   | <-- batches; 7-9 are for you ----------------------- |
//	   | -- ShareAcknowledge, epoch 5: 7-8 are processed ---> |   7-8 are done
//	   | <-- taken in --------------------------------------- |
//	   | -- ShareAcknowledge, epoch -1: that is all --------> |   9 is free again,
//	   | <-- taken in --------------------------------------- |   the session is closed

const apiKeyShareAcknowledge = 79

func (s *Server) handleShareAcknowledge(header requestHeader, r *reader) ([]byte, error) {
	group := r.string()
	memberID := r.string()
	epoch := r.int32()

	var partitions requestedPartitions
	topicCount := r.arrayLength()
	for i := 0; i < topicCount && r.err == nil; i++ {
		topic := topicID(r.uuid())
		partitionCount := r.arrayLength()
		for j := 0; j < partitionCount && r.err == nil; j++ {
			p := partitions.find(topic, r.int32())
			p.acks = append(p.acks, readAcknowledgements(r)...)
			r.skipTaggedFields()
		}
		r.skipTaggedFields()
	}
	r.skipTaggedFields()
	if r.err != nil {
		return nil, r.err
	}

	errorCode, errorMessage := s.shareAcknowledge(group, memberID, epoch, partitions.inOrder)

	// A request that is refused as a whole has an answer without partitions.
	// Any other answer says how it went for every partition that was named.
	var topics [][]*requestedPartition
	if errorCode == errorNone {
		topics = byTopic(partitions.inOrder)
	}

	w := newResponse(header)
	w.int32(0) // throttle time
	w.int16(errorCode)
	w.nullableString(errorMessage)
	w.arrayLength(len(topics))
	for _, sameTopic := range topics {
		w.uuid(sameTopic[0].topic)
		w.arrayLength(len(sameTopic))
		for _, p := range sameTopic {
			w.int32(p.index)
			w.int16(p.ackErrorCode)
			w.nullableString("") // no error message
			writeNoLeader(w)
			w.noTaggedFields()
		}
		w.noTaggedFields()
	}
	w.arrayLength(0) // the addresses of the brokers that lead now: see writeNoLeader
	w.noTaggedFields()
	return w.buf, nil
}

// shareAcknowledge does what a ShareAcknowledge request asks for, and notes
// for every partition how it went. A request that is refused as a whole gets
// an error code and a message for the consumer.
func (s *Server) shareAcknowledge(group, memberID string, epoch int32, partitions []*requestedPartition) (errorCode int16, errorMessage string) {
	switch {
	case group == "":
		return errorInvalidRequest, "the request names no group"
	case memberID == "":
		return errorInvalidRequest, "the request names no member"
	}

	if errorCode, errorMessage := s.shares.enterToAcknowledge(group, memberID, epoch); errorCode != errorNone {
		return errorCode, errorMessage
	}

	for _, p := range partitions {
		p.at, p.errorCode = s.findPartition(p.topic, p.index)
		// This response has one error code for a partition, where the one
		// to ShareFetch has two. A partition that does not exist is told
		// so, whether there was something to acknowledge in it or not.
		p.ackErrorCode = p.errorCode
	}
	s.takeInAcknowledgements(group, memberID, partitions)
	waitForAcknowledgements(partitions)

	if epoch == closeSessionEpoch {
		s.shares.leave(group, memberID)
	}
	return errorNone, ""
}
