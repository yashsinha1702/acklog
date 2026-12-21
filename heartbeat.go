package main

// Heartbeat is a member telling the broker "I am still here". A member that
// stays silent for longer than its session timeout is removed from the group.
//
// The answer is also how a member finds out about a rebalance: the error
// "rebalance in progress" tells it to join again.

const apiKeyHeartbeat = 12

func (s *Server) handleHeartbeat(header requestHeader, r *reader) ([]byte, error) {
	group := r.string()
	generation := r.int32()
	memberID := r.string()
	if r.err != nil {
		return nil, r.err
	}

	var w writer
	w.int32(header.correlationID)
	w.int32(0) // throttle time
	w.int16(s.groups.heartbeat(group, memberID, generation))
	return w.buf, nil
}
