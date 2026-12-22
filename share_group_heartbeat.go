package main

// ShareGroupHeartbeat is the one request that a consumer uses for everything
// about being in a share group. It joins with it, says "I am still here" with
// it every few seconds, changes its topics with it, and leaves with it. The
// rules are in share_groups.go; this file reads the request and writes the
// answer.
//
// The request exists in the flexible format only (see wire.go), and in a
// single version, 1. Version 0 was a preview that Kafka has removed again.

const apiKeyShareGroupHeartbeat = 76

func (s *Server) handleShareGroupHeartbeat(header requestHeader, r *reader) ([]byte, error) {
	var req shareHeartbeat
	req.group = r.string()
	req.memberID = r.string()
	req.epoch = r.int32()
	r.string() // the rack, which is where in the data centre the consumer sits: not used

	// The topics the member wants. No array at all means "the same as in my
	// last heartbeat".
	count := r.arrayLength()
	req.topicsSent = count != -1
	for i := 0; i < count && r.err == nil; i++ {
		req.topics = append(req.topics, r.string())
	}
	r.skipTaggedFields()
	if r.err != nil {
		return nil, r.err
	}

	answer := s.groups.shareHeartbeat(req)

	w := newResponse(header)
	w.int32(0) // throttle time
	w.int16(answer.errorCode)
	w.nullableString(answer.errorMessage)
	if answer.errorCode == errorNone {
		w.nullableString(req.memberID)
	} else {
		w.nullableString("") // no member ID
	}
	w.int32(answer.epoch)
	w.int32(int32(answer.heartbeatInterval.Milliseconds()))

	// The partitions the member may take messages from. A part of a response
	// that can be left out starts with one byte: 1 for "here it is", -1 for
	// "left out". Left out means "the same as before".
	if answer.assignmentSent {
		w.int8(1)
		w.arrayLength(len(answer.assignment))
		for _, shared := range answer.assignment {
			w.uuid(shared.id)
			w.arrayLength(len(shared.partitions))
			for _, partition := range shared.partitions {
				w.int32(partition)
			}
			w.noTaggedFields()
		}
		w.noTaggedFields()
	} else {
		w.int8(-1)
	}
	w.noTaggedFields()
	return w.buf, nil
}
