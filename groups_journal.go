package main

import (
	"bytes"
	"fmt"
	"time"
)

// Who is in a consumer group, and who has which partitions, is in the journal too
// (journal.go). So the members can go on when the broker is restarted, or when another
// broker begins to lead. They keep their partitions, and nothing is shared out anew.
//
// That is more than a comfort. A member goes on with its work for a while when it
// cannot reach the broker. If the next leader did not know that member, it would give
// its partitions to whoever comes first. Then two members would have the same
// partitions, and neither of them would know.
//
// A change has everything about one group, and not just what is different now. So to know
// how things stand, only the last change of a group counts. Its fields:
//
//	bytes  what
//	...    group name (a 2-byte length, then the text)
//	4      generation
//	...    what the group is used for (a 2-byte length, then the text)
//	...    the protocol that the members have in common (the same)
//	...    the member ID of the leader of the group (the same)
//	4      how many members follow, the one that has been there longest first, and for each:
//	...      member ID (a 2-byte length, then the text)
//	4        session timeout in milliseconds
//	4        rebalance timeout in milliseconds
//	4        how many protocols it knows, and for each:
//	...        name (a 2-byte length, then the text)
//	...        the member's data for it (a 4-byte length, then the bytes)
//	...      its share of the partitions (a 4-byte length, then the bytes)
//
// # When it is written
//
// When the leader of the group has shared out the partitions. The members get their
// shares only when the change counts. So every leader after this one knows who has what,
// and every generation in which somebody has got something has a number of its own.
//
// And when nobody is in the group any more. Nobody waits for that. If the broker dies at
// that moment, the next one thinks that the last members are still there, and gives them
// up after a while.
//
// Everything in between is not written: who wants to join, or who has not been heard of
// for too long. If the broker dies in the middle of that, the next one goes on from the
// last time that everybody had a share. A member that was new asks once more, and one that
// is gone is noticed once more.
//
// # Taking over
//
// The journal does not say when a member was heard of last. Maybe it has just talked to
// the old leader. So the new one gives all of them a full session timeout from now on.

// groupChange makes the change for the journal that says how a group stands now.
//
// Whoever calls this holds the lock of the group store, and adds the change to the
// journal before letting go of the lock. That way the changes are in the journal in the
// order in which they happened.
func groupChange(g *group) []byte {
	var change writer
	change.int8(changeGroup)
	change.string(g.name)
	g.writeTo(&change)
	return change.buf
}

// carryOut takes note of what the journal says about a group.
//
// There is nothing to change in the groups that the store works with: they are where the
// change says already, or further. The note is for the next checkpoint, and for whoever
// takes over.
//
// It is a copy. The change may be a small part of a long message from another broker, and
// all of that would stay in memory for as long as the note does.
func (s *groupStore) carryOut(fields *reader) {
	name := fields.string()
	s.stored[name] = bytes.Clone(fields.buf) // the rest of the change
}

// writeTo writes the notes into a checkpoint.
func (s *groupStore) writeTo(fields *writer) {
	fields.arrayLength(len(s.stored))
	for name, state := range s.stored {
		fields.string(name)
		fields.bytes(state)
	}
}

// readFrom reads the notes back from a checkpoint. If there are some already, they are
// older, and these take their place.
func (s *groupStore) readFrom(fields *reader) {
	if len(fields.buf) == 0 {
		return // an older version has made the checkpoint, and it did not know about this
	}
	count := fields.arrayLength()
	for i := 0; i < count && fields.err == nil; i++ {
		name := fields.string()
		s.stored[name] = bytes.Clone(fields.bytes())
	}
}

// readStored returns how the journal says that the groups stand.
func (s *groupStore) readStored() (map[string]*group, error) {
	groups := make(map[string]*group)
	for name, state := range s.stored {
		fields := &reader{buf: state}
		g := readGroup(name, fields)
		if fields.err != nil {
			return nil, fmt.Errorf("reading who is in the group %q: %w", name, fields.err)
		}
		groups[name] = g
	}
	return groups, nil
}

// takeOver makes the store go on where the journal ends.
//
// If this broker has led before, it still has what it knew back then. That is out of date.
// And who is in the share groups is not in the journal: their members join again.
func (s *groupStore) takeOver(term int64) error {
	groups, err := s.readStored()
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, g := range groups {
		for _, m := range g.members {
			m.heartbeatDue = s.now().Add(m.sessionTimeout)
		}
	}
	s.term = term
	s.groups = groups
	s.shareGroups = make(map[string]*shareGroup)
	return nil
}

// shareOut gives every member its share, as the leader of the group has worked it out.
// Nobody hears of that before it is in the journal.
//
// The caller holds the mutex. It is released while the journal is at work.
func (s *groupStore) shareOut(g *group, shares []memberAssignment) error {
	for _, share := range shares {
		if m := g.members[share.memberID]; m != nil {
			m.assignment = share.assignment
		}
	}
	g.sharedOut = true // if the leader sends them once more, that changes nothing
	generation := g.generation
	change := s.journal.addIn(s.term, groupChange(g))

	s.mu.Unlock()
	_, err := change.wait()
	s.mu.Lock()

	if err != nil {
		if err != errNotLeader {
			logRefused(fmt.Sprintf("group %q: the shares of the members could not be stored", g.name), err)
		}
		g.sharedOut = false
		return err
	}
	if g.state == groupSyncing && g.generation == generation { // or another rebalance has begun
		g.state = groupStable
		for _, m := range g.members {
			m.heartbeatDue = s.now().Add(m.sessionTimeout)
		}
		g.changed.announce() // the members that are waiting can have their shares now
	}
	return nil
}

// writeTo writes everything about a group that has to survive.
func (g *group) writeTo(fields *writer) {
	fields.int32(g.generation)
	fields.string(g.protocolType)
	fields.string(g.protocol)
	fields.string(g.leader)
	fields.arrayLength(len(g.members))
	for _, m := range g.sortedMembers() {
		fields.string(m.id)
		fields.int32(int32(m.sessionTimeout.Milliseconds()))
		fields.int32(int32(m.rebalanceTimeout.Milliseconds()))
		fields.arrayLength(len(m.protocols))
		for _, p := range m.protocols {
			fields.string(p.name)
			fields.bytes(p.metadata)
		}
		fields.bytes(m.assignment)
	}
}

// readGroup reads a group back. Every member in it has got its share.
func readGroup(name string, fields *reader) *group {
	g := newGroup(name)
	g.generation = fields.int32()
	g.protocolType = fields.string()
	g.protocol = fields.string()
	g.leader = fields.string()
	memberCount := fields.arrayLength()
	for i := 0; i < memberCount && fields.err == nil; i++ {
		m := g.add(fields.string())
		m.sessionTimeout = time.Duration(fields.int32()) * time.Millisecond
		m.rebalanceTimeout = time.Duration(fields.int32()) * time.Millisecond
		protocolCount := fields.arrayLength()
		for j := 0; j < protocolCount && fields.err == nil; j++ {
			m.protocols = append(m.protocols, memberProtocol{name: fields.string(), metadata: fields.bytes()})
		}
		m.assignment = fields.bytes()
		m.synced = true
		g.state = groupStable
	}
	return g
}
