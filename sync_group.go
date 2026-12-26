package main

// SyncGroup is the second half of a rebalance. After JoinGroup every member
// sends SyncGroup to get its share of the partitions. The leader's request
// carries the shares of all members; the others send none and wait until the
// leader's request has arrived.

const apiKeySyncGroup = 14

func (s *Server) handleSyncGroup(header requestHeader, r *reader) ([]byte, error) {
	group := r.string()
	generation := r.int32()
	memberID := r.string()

	var assignments []memberAssignment
	count := r.arrayLength()
	for i := 0; i < count && r.err == nil; i++ {
		assignments = append(assignments, memberAssignment{memberID: r.string(), assignment: r.bytes()})
	}
	if r.err != nil {
		return nil, r.err
	}

	assignment, errorCode, err := s.groups.sync(group, memberID, generation, assignments)
	if err != nil {
		return nil, err
	}
	if !s.stillLeads() { // see heartbeat.go
		assignment, errorCode = nil, errorNotCoordinator
	}

	w := newResponse(header)
	w.int32(0) // throttle time
	w.int16(errorCode)
	w.bytes(assignment) // this member's share, in the format the members agreed on
	return w.buf, nil
}
