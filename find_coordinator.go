package main

// FindCoordinator answers "which broker looks after this group?". In a
// cluster every group has one broker that keeps its list of members, the
// group's coordinator, and everything a consumer does as a member goes to
// that broker. Here there is a single broker, so the answer is always "this
// one".

const apiKeyFindCoordinator = 10

// A client says what it wants a coordinator for. 0 is a group, whether a
// consumer group or a share group; 1 would be a transaction.
const coordinatorForGroup int8 = 0

func (s *Server) handleFindCoordinator(header requestHeader, r *reader) ([]byte, error) {
	r.string() // the group's name: it makes no difference, every group has the same coordinator
	wantedFor := r.int8()
	if r.err != nil {
		return nil, r.err
	}

	w := newResponse(header)
	w.int32(0) // throttle time
	if wantedFor != coordinatorForGroup {
		w.int16(errorInvalidRequest)
		w.nullableString("acklog only has coordinators for groups")
		w.int32(-1)  // no broker
		w.string("") // no host
		w.int32(-1)  // no port
		return w.buf, nil
	}
	w.int16(errorNone)
	w.nullableString("") // no error message
	us := s.addresses[s.cluster.id-1]
	w.int32(nodeID)
	w.string(us.host)
	w.int32(us.port)
	return w.buf, nil
}
