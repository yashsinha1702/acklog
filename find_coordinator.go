package main

// FindCoordinator answers "which broker looks after this group?". That broker
// keeps the list of the group's members, and everything a consumer does as a
// member goes there. Kafka calls it the group's coordinator, and spreads the
// groups over the brokers. Here it is the leader for all of them.
//
// A broker that does not lead passes this question on (leader.go). So whoever
// answers it is the leader.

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
		w.int32(nobody)
		w.string("") // no host
		w.int32(-1)  // no port
		return w.buf, nil
	}
	address := s.addresses[s.cluster.id-1]
	w.int16(errorNone)
	w.nullableString("") // no error message
	w.int32(s.cluster.id)
	w.string(address.host)
	w.int32(address.port)
	return w.buf, nil
}
