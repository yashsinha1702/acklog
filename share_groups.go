package main

import (
	"fmt"
	"slices"
	"time"
)

// A share group is Kafka's queue: a set of consumers that take messages from
// the same topics, one message at a time.
//
// In a consumer group (groups.go) every partition belongs to one member, who
// reads it from front to back. In a share group nobody owns a partition. The
// broker hands each message to one member, keeps it locked for that member
// until the member says it is done, and hands it to another member if that
// never happens. So a share group can have more members than its topics have
// partitions, and a slow member holds up only the messages it has taken.
//
// Handing out messages and marking them done is in share_fetch.go. This file
// is the part that comes first: who is in the group. A consumer does all of
// it with one request, ShareGroupHeartbeat, which it sends every few seconds:
//
//   - The first one says "I want to join, and these are my topics". The
//     answer says which partitions the member may take messages from.
//   - The later ones say "I am still here", and can bring a new list of
//     topics. A member that stays silent for too long is removed.
//   - The last one says "I am leaving".
//
// Who gets which partitions is decided here, by the broker. (In a consumer
// group one of the members works it out.) The rule is as simple as it can
// be: every member gets every partition of the topics it asked for. That is
// what makes the group a queue. Any member that is free can take the next
// message, whichever partition it is in.
//
// Kafka itself spreads the partitions out, so that each one is read by as
// few members as it takes to give every member something. A member then has
// fewer partitions to look at. The price is that a message waits for the
// members of its own partition, even while other members are free.
//
// # Epochs
//
// Every share group has an epoch: a count of how often something about the
// group has changed. A member joined or went away, or a member's topics or
// partitions changed.
//
// A member sends the epoch it knows with every heartbeat, and the answer
// brings it up to date. A member that sends anything but its latest epoch or
// the one before has lost track. It is turned away (Kafka says "fenced") and
// joins again from scratch.
//
// The members are kept in memory only, like those of a consumer group. After
// a restart the broker has forgotten them, tells them so, and they join
// again. It is the same when another broker begins to lead.

// Two epochs that a member can send have a meaning of their own.
const (
	joinEpoch  int32 = 0  // "I am not a member yet, let me in"
	leaveEpoch int32 = -1 // "I am leaving"
)

// Kafka's numbers for share groups, as it comes out of the box.
const (
	maxShareGroupSize      = 200              // members in one group
	shareSessionTimeout    = 45 * time.Second // how long a member may go without a heartbeat
	shareHeartbeatInterval = 5 * time.Second  // how often members are asked to send one
)

// shareGroup is a share group that has members right now.
type shareGroup struct {
	epoch   int32
	members map[string]*shareMember
}

// shareMember is one consumer in a share group.
type shareMember struct {
	epoch         int32 // the group's epoch when the member last sent a heartbeat
	previousEpoch int32 // the epoch the member had before that one

	topics     []string      // the topics it asked for, sorted
	assignment []sharedTopic // the partitions it was last told to take messages from

	heartbeatDue time.Time // the member is removed if nothing is heard from it by then
}

// sharedTopic is a topic that a member takes messages from, and the
// partitions of it that the member may use.
type sharedTopic struct {
	id         topicID
	partitions []int32
}

// shareHeartbeat is what a ShareGroupHeartbeat request says.
type shareHeartbeat struct {
	group    string
	memberID string // made up by the consumer, and the same for as long as it runs
	epoch    int32  // the epoch the member knows, or joinEpoch, or leaveEpoch

	// The topics the member wants. To save space a member only sends them
	// when they have changed, so topicsSent says whether there is a list at
	// all. A list that was sent and is empty means "no topics".
	topics     []string
	topicsSent bool
}

// shareHeartbeatAnswer is the answer to a ShareGroupHeartbeat request.
type shareHeartbeatAnswer struct {
	errorCode    int16
	errorMessage string

	epoch             int32         // the member's epoch from now on
	heartbeatInterval time.Duration // when the broker wants to hear from the member again

	// The partitions the member may take messages from. They are only sent
	// when the member cannot know them already, so assignmentSent says
	// whether there is a list at all.
	assignment     []sharedTopic
	assignmentSent bool
}

// shareRefusal is the answer to a heartbeat that is turned down.
func shareRefusal(errorCode int16, message string) shareHeartbeatAnswer {
	return shareHeartbeatAnswer{errorCode: errorCode, errorMessage: message}
}

// shareHeartbeat handles a ShareGroupHeartbeat request.
func (s *groupStore) shareHeartbeat(req shareHeartbeat) shareHeartbeatAnswer {
	switch {
	case req.group == "":
		return shareRefusal(errorInvalidRequest, "the group has no name")
	case req.memberID == "":
		return shareRefusal(errorInvalidRequest, "the member has no ID; a consumer makes up its own")
	case req.epoch < leaveEpoch:
		return shareRefusal(errorInvalidRequest, "the member epoch is 0 to join, -1 to leave, or the one from the broker's last answer")
	case req.epoch == joinEpoch && len(req.topics) == 0:
		return shareRefusal(errorInvalidRequest, "a member that joins has to say which topics it wants")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if inCharge, _ := s.isInCharge(); !inCharge {
		return shareRefusal(errorNotCoordinator, "this broker does not lead, and only the one that does looks after groups")
	}
	if req.epoch == leaveEpoch {
		return s.shareLeave(req)
	}

	g := s.shareGroups[req.group]
	var m *shareMember
	if g != nil {
		m = g.members[req.memberID]
	}

	switch {
	case m == nil && req.epoch != joinEpoch:
		// The consumer thinks it is a member, and we do not know it. It was
		// silent for too long and has been removed, or the broker was
		// restarted and has forgotten everyone, or another broker has led
		// until now. This error makes it join again.
		//
		// When the whole group is unknown, Kafka answers "there is no such
		// group", and clients give up for good when they hear that. Kafka
		// does not forget its groups in a restart. We do, so we give the
		// answer that lets the consumer carry on.
		return shareRefusal(errorUnknownMemberID, "the group has no such member (any more); join again")

	case m == nil:
		if classic := s.groups[req.group]; classic != nil && len(classic.members)+len(classic.promised) > 0 {
			// A group is either a share group or a consumer group. Its
			// members could not work together.
			return shareRefusal(errorGroupIDNotFound, fmt.Sprintf("the group %q is in use as a consumer group, so it cannot be a share group", req.group))
		}
		if g == nil {
			g = &shareGroup{members: make(map[string]*shareMember)}
			s.shareGroups[req.group] = g
		}
		if len(g.members) >= maxShareGroupSize {
			return shareRefusal(errorGroupMaxSizeReached, fmt.Sprintf("the share group already has %d members, the most it can have", maxShareGroupSize))
		}
		m = &shareMember{}
		g.members[req.memberID] = m

	case req.epoch != joinEpoch && req.epoch != m.epoch && req.epoch != m.previousEpoch:
		// The previous epoch is fine: the answer that carried the newer one
		// may have got lost on the way.
		return shareRefusal(errorFencedMemberEpoch,
			fmt.Sprintf("the member sent epoch %d, but its epoch is %d; it has to join again", req.epoch, m.epoch))
	}

	// Has this heartbeat changed anything about the group? A new member
	// always has: it brings topics, and until now it had none.
	changed := false

	if req.topicsSent {
		topics := slices.Clone(req.topics)
		slices.Sort(topics)
		topics = slices.Compact(topics) // a topic that is named twice counts once
		if !slices.Equal(topics, m.topics) {
			m.topics = topics
			changed = true
		}
	}

	// The partitions are worked out again on every heartbeat, because a topic
	// that the member asked for may have been created in the meantime.
	assignment := s.partitionsToShare(m.topics)
	assignmentChanged := !sameAssignment(assignment, m.assignment)
	if assignmentChanged {
		m.assignment = assignment
		changed = true
	}

	if changed {
		g.epoch++
	}
	if m.epoch != g.epoch {
		m.previousEpoch = m.epoch
		m.epoch = g.epoch
	}
	m.heartbeatDue = s.now().Add(shareSessionTimeout)

	answer := shareHeartbeatAnswer{epoch: m.epoch, heartbeatInterval: shareHeartbeatInterval}
	if req.epoch == joinEpoch || req.topicsSent || assignmentChanged {
		// The member is told its partitions when it joins, when it sends
		// its topics, and when the partitions have changed. A member whose
		// last answer got lost sends its topics again for this reason.
		answer.assignment = m.assignment
		answer.assignmentSent = true
	}
	return answer
}

// shareLeave handles the heartbeat of a member that wants to leave. The
// caller holds the mutex.
func (s *groupStore) shareLeave(req shareHeartbeat) shareHeartbeatAnswer {
	g := s.shareGroups[req.group]
	if g == nil || g.members[req.memberID] == nil {
		return shareRefusal(errorUnknownMemberID, "the group has no such member (any more)")
	}
	s.removeShareMember(req.group, req.memberID)
	return shareHeartbeatAnswer{epoch: leaveEpoch}
}

// removeShareMember takes a member out of its group. The caller holds the
// mutex.
//
// A group that nobody is left in is forgotten. Nothing is lost by that: the
// list of members is all that is kept here.
func (s *groupStore) removeShareMember(groupName, memberID string) {
	g := s.shareGroups[groupName]
	delete(g.members, memberID)
	g.epoch++
	if len(g.members) == 0 {
		delete(s.shareGroups, groupName)
	}
}

// removeQuietShareMembers removes the members of share groups whose
// heartbeats have stopped. The caller holds the mutex.
func (s *groupStore) removeQuietShareMembers(now time.Time) {
	for groupName, g := range s.shareGroups {
		for memberID, m := range g.members {
			if now.After(m.heartbeatDue) {
				s.removeShareMember(groupName, memberID)
			}
		}
	}
}

// partitionsToShare works out what a member is given: every partition of
// every topic it asked for. A topic that does not exist is left out.
func (s *groupStore) partitionsToShare(topics []string) []sharedTopic {
	var shared []sharedTopic
	for _, name := range topics {
		t, found := s.findTopic(name)
		if !found {
			continue
		}
		all := make([]int32, len(t.partitions))
		for partition := range all {
			all[partition] = int32(partition)
		}
		shared = append(shared, sharedTopic{id: t.id, partitions: all})
	}
	return shared
}

// sameAssignment reports whether two lists hold the same topics with the
// same partitions, in the same order.
func sameAssignment(a, b []sharedTopic) bool {
	return slices.EqualFunc(a, b, func(x, y sharedTopic) bool {
		return x.id == y.id && slices.Equal(x.partitions, y.partitions)
	})
}
