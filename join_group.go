package main

import "time"

// JoinGroup is how a consumer becomes a member of a group, and how a member
// takes part in a rebalance. The answer is held back until the group has
// decided who is in it. See groups.go for the rules.

const apiKeyJoinGroup = 11

func (s *Server) handleJoinGroup(header requestHeader, r *reader) ([]byte, error) {
	req := joinRequest{version: header.apiVersion, clientID: header.clientID}
	req.group = r.string()
	req.sessionTimeout = time.Duration(r.int32()) * time.Millisecond
	req.rebalanceTimeout = time.Duration(r.int32()) * time.Millisecond
	req.memberID = r.string()
	req.protocolType = r.string()
	protocolCount := r.arrayLength()
	for i := 0; i < protocolCount && r.err == nil; i++ {
		req.protocols = append(req.protocols, memberProtocol{name: r.string(), metadata: r.bytes()})
	}
	if r.err != nil {
		return nil, r.err
	}

	answer, err := s.groups.join(req)
	if err != nil {
		return nil, err
	}

	var w writer
	w.int32(header.correlationID)
	w.int32(0) // throttle time
	w.int16(answer.errorCode)
	w.int32(answer.generation)
	w.string(answer.protocol)
	w.string(answer.leader)
	w.string(answer.memberID)
	w.arrayLength(len(answer.members)) // empty unless this member is the leader
	for _, m := range answer.members {
		w.string(m.id)
		w.bytes(m.metadata)
	}
	return w.buf, nil
}
