package main

// LeaveGroup is a member saying goodbye, for example when its program shuts
// down. The other members share out its partitions straight away. Without it
// they would only notice once its heartbeats had been missing for the whole
// session timeout.

const apiKeyLeaveGroup = 13

func (s *Server) handleLeaveGroup(header requestHeader, r *reader) ([]byte, error) {
	group := r.string()
	memberID := r.string()
	if r.err != nil {
		return nil, r.err
	}

	var w writer
	w.int32(header.correlationID)
	w.int32(0) // throttle time
	w.int16(s.groups.leave(group, memberID))
	return w.buf, nil
}
