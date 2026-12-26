package main

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// A consumer group is a set of consumers that share the work of reading a
// topic: each partition is read by exactly one of them. The broker's part in
// this is small but strict.
//
//   - It keeps the list of members. A consumer joins with JoinGroup, says "I
//     am still here" with a Heartbeat every few seconds, and says goodbye with
//     LeaveGroup. A member that stops sending heartbeats is removed.
//
//   - Whenever the list changes, the partitions have to be shared out again.
//     That is a rebalance. The broker does not decide who gets what. It asks
//     every member to join again, picks one of them as the leader and gives it
//     the list of members. The leader works out the shares and sends them
//     back with SyncGroup, and the broker hands each member its share.
//
//   - Every rebalance gets a number, the generation. A request that carries
//     an old generation comes from a consumer that missed a rebalance. It is
//     refused, and the consumer joins again. This is what stops two consumers
//     from both believing a partition is theirs.
//
// This is Kafka's "classic" group protocol. Who is in a group and who has which
// partitions is also in the journal (groups_journal.go), and so is how far the
// group has read (offsets.go). So after a restart the members go on where they
// were.
//
// With several brokers, the one that leads looks after all groups. When
// another one begins to lead, that is like a restart: it knows from the journal
// who the members are, and they go on there.

// A group is in one of four states. The names in brackets are Kafka's.
type groupState int

const (
	groupEmpty   groupState = iota // nobody is in the group (Empty)
	groupJoining                   // a rebalance has begun; waiting for the members to join again (PreparingRebalance)
	groupSyncing                   // the members are known; waiting for the leader to share out the partitions (CompletingRebalance)
	groupStable                    // every member has its share (Stable)
)

// The longest a member may go without a heartbeat. Kafka's limit is the same.
const maxSessionTimeout = 30 * time.Minute

// groupStore keeps the groups: the consumer groups, which this file is about,
// and the share groups (see share_groups.go).
type groupStore struct {
	journal *journal
	closing <-chan struct{}  // closed when the server stops, to end any waiting
	now     func() time.Time // the clock; tests replace it

	// How long a group that was empty waits for more consumers before its
	// first rebalance is decided. See startRebalance.
	firstRebalanceDelay time.Duration

	// newMemberID makes up a name for a new member; tests replace it.
	newMemberID func(clientID string) string

	// findTopic looks up a topic by name. Share groups need it to work out
	// the partitions of the topics that a member asks for.
	findTopic func(name string) (*topic, bool)

	// One mutex guards every group. What happens under it is quick: all the
	// waiting is done with the mutex released.
	mu          sync.Mutex
	term        int64 // the term that the groups are from, see journal.addIn
	groups      map[string]*group
	shareGroups map[string]*shareGroup // only the share groups that have members

	// What the journal says about every consumer group. Only the journal's
	// goroutine uses this.
	stored map[string][]byte
}

type group struct {
	name       string
	state      groupState
	generation int32
	members    map[string]*member
	added      int // counts the members ever added, to know who has been here longest

	protocolType string // what the members use the group for; consumers say "consumer"
	protocol     string // the way of sharing out partitions that the members have in common
	leader       string // the member that shares out the partitions
	sharedOut    bool   // it has done so for this generation, but the journal may not have it yet

	// Member IDs that the broker has handed out and that have not been used
	// to join yet, each with the time until which it is kept.
	promised map[string]time.Time

	// When the rebalance in progress stops waiting: for members to join again
	// while joining, and for members to fetch their share afterwards.
	deadline time.Time

	// A group that was empty does not decide its first rebalance before this
	// time, so that consumers that start together are shared out in one go.
	waitUntil time.Time

	// Announced whenever something about the group changes, to wake up the
	// requests that are waiting.
	changed *signal
}

type member struct {
	id               string
	number           int           // the group's count of members when this one was added
	sessionTimeout   time.Duration // how long it may go without a heartbeat
	rebalanceTimeout time.Duration // how long it may take to join again in a rebalance
	protocols        []memberProtocol
	assignment       []byte // its share of the partitions, as the leader wrote it

	heartbeatDue time.Time // the member is removed if nothing is heard from it by then

	// A member takes part in a rebalance by sending JoinGroup, and the answer
	// is held back until the rebalance is decided.
	joining    bool        // a JoinGroup request of this member is waiting
	joinTicket int         // goes up with each JoinGroup request, so that an older one can tell it was replaced
	joinAnswer *joinAnswer // the answer, once the rebalance is decided

	synced  bool // it has sent SyncGroup since the last rebalance
	waiting int  // how many of its requests are being held back right now
}

// memberProtocol is one way of sharing out partitions that a member knows,
// with data about the member in that protocol's own format (for a consumer:
// the topics it wants). The broker passes the data on without reading it.
type memberProtocol struct {
	name     string
	metadata []byte
}

func newGroupStore(j *journal, findTopic func(name string) (*topic, bool)) *groupStore {
	return &groupStore{
		journal:     j,
		now:         time.Now,
		newMemberID: randomMemberID,
		findTopic:   findTopic,
		groups:      make(map[string]*group),
		shareGroups: make(map[string]*shareGroup),
		stored:      make(map[string][]byte),
	}
}

func newGroup(name string) *group {
	return &group{name: name, members: make(map[string]*member), promised: make(map[string]time.Time), changed: newSignal()}
}

// randomMemberID makes a member ID the way Kafka does: the client's own name,
// a dash, and a random part that no other member will have.
func randomMemberID(clientID string) string {
	if len(clientID) > 100 {
		clientID = clientID[:100] // a member ID has to fit into every response, whatever the client calls itself
	}
	var random [16]byte
	rand.Read(random[:])
	return fmt.Sprintf("%s-%x-%x-%x-%x-%x", clientID, random[0:4], random[4:6], random[6:8], random[8:10], random[10:16])
}

// isInCharge says whether this broker looks after the groups now, which is what
// the leader does. The channel is closed as soon as it does not any more.
func (s *groupStore) isInCharge() (inCharge bool, over <-chan struct{}) {
	term, over := s.journal.leads()
	return term != 0, over
}

// run removes members that have gone quiet and ends rebalances that have
// waited long enough. It checks ten times a second until the server stops.
func (s *groupStore) run() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.tick()
		case <-s.closing:
			return
		}
	}
}

// ---- JoinGroup ----

type joinRequest struct {
	version          int16
	clientID         string
	group            string
	sessionTimeout   time.Duration
	rebalanceTimeout time.Duration
	memberID         string // empty for a consumer that is not a member yet
	protocolType     string
	protocols        []memberProtocol // in the member's order of preference
}

type joinAnswer struct {
	errorCode  int16
	generation int32
	protocol   string
	leader     string
	memberID   string
	members    []joinedMember // everyone in the group; only the leader is told
}

type joinedMember struct {
	id       string
	metadata []byte
}

// join handles a JoinGroup request. It returns when the group has decided who
// is in it, which can take as long as the slowest member takes to join again.
func (s *groupStore) join(req joinRequest) (joinAnswer, error) {
	refuse := func(errorCode int16) (joinAnswer, error) {
		return joinAnswer{errorCode: errorCode, generation: -1, memberID: req.memberID}, nil
	}

	switch {
	case req.group == "":
		return refuse(errorInvalidGroupID)
	case req.sessionTimeout <= 0 || req.sessionTimeout > maxSessionTimeout:
		return refuse(errorInvalidSessionTimeout)
	case req.protocolType == "" || len(req.protocols) == 0:
		return refuse(errorInconsistentGroupProtocol)
	}
	if req.rebalanceTimeout <= 0 {
		req.rebalanceTimeout = req.sessionTimeout
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	inCharge, over := s.isInCharge()
	if !inCharge {
		return refuse(errorNotCoordinator)
	}
	if s.shareGroups[req.group] != nil {
		// The name is in use by a share group. A group is one or the other:
		// the two kinds of members could not work together.
		return refuse(errorInconsistentGroupProtocol)
	}

	g := s.groups[req.group]
	if g == nil {
		if req.memberID != "" {
			// The consumer thinks it is a member of a group we do not have.
			// Maybe it was just joining when the broker was restarted. The
			// error makes the consumer forget its ID and join from scratch.
			return refuse(errorUnknownMemberID)
		}
		g = newGroup(req.group)
		s.groups[req.group] = g
	}
	if !g.canTake(req) {
		return refuse(errorInconsistentGroupProtocol)
	}

	m := g.members[req.memberID]
	_, promised := g.promised[req.memberID]
	switch {
	case req.memberID == "" && req.version >= 4:
		// Since version 4 a new consumer joins in two steps. First it gets an
		// ID, then it joins with that ID. If its first request were answered
		// late and it gave up and tried again, every try would otherwise
		// leave a member behind that nobody is using.
		id := s.newMemberID(req.clientID)
		g.promised[id] = s.now().Add(req.sessionTimeout)
		return joinAnswer{errorCode: errorMemberIDRequired, generation: -1, memberID: id}, nil

	case req.memberID == "":
		m = g.add(s.newMemberID(req.clientID))

	case promised:
		delete(g.promised, req.memberID)
		m = g.add(req.memberID)

	case m == nil:
		return refuse(errorUnknownMemberID)

	case g.state == groupSyncing && sameProtocols(m.protocols, req.protocols):
		// The member has joined this round already. It is asking again, most
		// likely because the first answer got lost, so it gets the same one.
		return g.answerFor(m), nil

	case g.state == groupStable && m.id != g.leader && sameProtocols(m.protocols, req.protocols):
		// Nothing has changed for this member, so there is nothing to
		// rebalance. (The leader is different: when it joins again it wants a
		// rebalance, for example because a topic got more partitions.)
		return g.answerFor(m), nil
	}

	// From here on the member takes part in a rebalance, and its answer waits
	// until the rebalance is decided.
	if len(g.members) == 1 {
		g.protocolType = req.protocolType // it is the only member, so it says what the group is for
	}
	m.protocols = req.protocols
	m.sessionTimeout = req.sessionTimeout
	m.rebalanceTimeout = req.rebalanceTimeout
	if m.joining {
		// An older JoinGroup request of this member is still waiting. The
		// consumer has given up on it, so wake it up to let it end.
		g.changed.announce()
	}
	m.joining = true
	m.joinAnswer = nil
	m.joinTicket++
	ticket := m.joinTicket

	if g.state != groupJoining {
		s.startRebalance(g)
	}
	s.finishJoiningIfEveryoneIsIn(g)

	m.waiting++
	defer func() { m.waiting-- }()
	for {
		changed := g.changed.wait()
		switch {
		case g.members[m.id] != m:
			return refuse(errorUnknownMemberID) // it was removed while it waited
		case m.joinTicket != ticket:
			return joinAnswer{}, errors.New("a newer JoinGroup request from the same member replaced this one")
		case m.joinAnswer != nil:
			answer := *m.joinAnswer
			m.joinAnswer = nil
			return answer, nil
		}

		s.mu.Unlock()
		select {
		case <-changed:
		case <-over:
		case <-s.closing:
		}
		s.mu.Lock()
		if isClosed(s.closing) {
			return joinAnswer{}, errors.New("the server is closing")
		}
		if isClosed(over) {
			return refuse(errorNotCoordinator) // the group is another broker's business now
		}
	}
}

func isClosed(channel <-chan struct{}) bool {
	select {
	case <-channel:
		return true
	default:
		return false
	}
}

// canTake reports whether a consumer fits into the group: it must use the
// group for the same thing as the others, and share at least one protocol
// with all of them.
func (g *group) canTake(req joinRequest) bool {
	others := 0
	for id := range g.members {
		if id != req.memberID {
			others++
		}
	}
	if others == 0 {
		return true
	}
	if req.protocolType != g.protocolType {
		return false
	}
	for _, protocol := range req.protocols {
		if g.othersAllKnow(protocol.name, req.memberID) {
			return true
		}
	}
	return false
}

// othersAllKnow reports whether every member except the given one knows a
// protocol.
func (g *group) othersAllKnow(protocol, except string) bool {
	for id, m := range g.members {
		if id != except && m.metadataFor(protocol) == nil {
			return false
		}
	}
	return true
}

// metadataFor returns the member's data for a protocol, or nil if the member
// does not know the protocol.
func (m *member) metadataFor(protocol string) []byte {
	for _, p := range m.protocols {
		if p.name == protocol {
			if p.metadata == nil {
				return []byte{}
			}
			return p.metadata
		}
	}
	return nil
}

func sameProtocols(a, b []memberProtocol) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].name != b[i].name || !bytes.Equal(a[i].metadata, b[i].metadata) {
			return false
		}
	}
	return true
}

// add puts a new member into the group. The caller fills in the rest of it.
func (g *group) add(id string) *member {
	g.added++
	m := &member{id: id, number: g.added}
	g.members[id] = m
	return m
}

// remove takes a member out of the group.
func (g *group) remove(id string) {
	delete(g.members, id)
	if g.leader == id {
		g.leader = ""
	}
	g.changed.announce() // a request of this member may be waiting
}

// rebalanceTimeout is how long a rebalance waits for members to join again:
// as long as the most patient member allows.
func (g *group) rebalanceTimeout() time.Duration {
	var longest time.Duration
	for _, m := range g.members {
		longest = max(longest, m.rebalanceTimeout)
	}
	return longest
}

// answerFor builds the JoinGroup answer for a member of a group whose
// rebalance is decided.
func (g *group) answerFor(m *member) joinAnswer {
	answer := joinAnswer{generation: g.generation, protocol: g.protocol, leader: g.leader, memberID: m.id}
	if m.id == g.leader && g.state == groupSyncing {
		// The leader is told who is in the group, so that it can share out
		// the partitions.
		for _, other := range g.sortedMembers() {
			answer.members = append(answer.members, joinedMember{id: other.id, metadata: other.metadataFor(g.protocol)})
		}
	}
	return answer
}

// sortedMembers returns the members in the order they were added.
func (g *group) sortedMembers() []*member {
	list := make([]*member, 0, len(g.members))
	for _, m := range g.members {
		list = append(list, m)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].number < list[j].number })
	return list
}

// startRebalance begins a new round: every member has to join again. The
// caller holds the mutex.
func (s *groupStore) startRebalance(g *group) {
	if g.state == groupEmpty {
		// The first consumer of a group is rarely alone for long: a program
		// usually starts several. Decided at once, the first one would be
		// given every partition and would have to hand most of them back a
		// moment later. So the group waits a little for the others.
		g.waitUntil = s.now().Add(s.firstRebalanceDelay)
	}
	g.state = groupJoining
	g.deadline = s.now().Add(g.rebalanceTimeout())
	// Members that are waiting for their share in SyncGroup must be told that
	// the shares are off, so that they join again.
	g.changed.announce()
}

// finishJoiningIfEveryoneIsIn ends the joining early when there is nobody left
// to wait for. The caller holds the mutex.
func (s *groupStore) finishJoiningIfEveryoneIsIn(g *group) {
	if g.state != groupJoining || len(g.promised) > 0 || s.now().Before(g.waitUntil) {
		return
	}
	for _, m := range g.members {
		if !m.joining {
			return
		}
	}
	s.finishJoining(g)
}

// finishJoining decides the rebalance: whoever has joined again is in, and
// everyone else is out. The caller holds the mutex.
func (s *groupStore) finishJoining(g *group) {
	for id, m := range g.members {
		if !m.joining {
			g.remove(id)
		}
	}

	g.generation++
	g.sharedOut = false
	if len(g.members) == 0 {
		g.state = groupEmpty
		s.journal.addIn(s.term, groupChange(g)) // nobody has to wait for that
		g.changed.announce()
		return
	}

	// The leader stays the leader if it is still here. Otherwise the member
	// that has been in the group longest takes over.
	if g.leader == "" {
		g.leader = g.sortedMembers()[0].id
	}
	g.protocol = g.chooseProtocol()
	g.state = groupSyncing
	g.deadline = s.now().Add(g.rebalanceTimeout())

	for _, m := range g.members {
		m.joining = false
		m.synced = false
		m.assignment = nil
		m.heartbeatDue = s.now().Add(m.sessionTimeout)
		answer := g.answerFor(m)
		m.joinAnswer = &answer
	}
	g.changed.announce()
}

// chooseProtocol picks the protocol for this generation. Every member votes
// for the first protocol on its own list that all members know, and the
// protocol with the most votes wins.
func (g *group) chooseProtocol() string {
	votes := make(map[string]int)
	for _, m := range g.members {
		for _, p := range m.protocols {
			if g.othersAllKnow(p.name, m.id) {
				votes[p.name]++
				break
			}
		}
	}

	winner := ""
	for name, count := range votes {
		// On a tie the name that comes first in the alphabet wins, so that
		// the choice does not depend on chance.
		if count > votes[winner] || (count == votes[winner] && name < winner) {
			winner = name
		}
	}
	return winner
}

// ---- SyncGroup ----

// memberAssignment is the share of the partitions that the leader gives to one
// member, in the protocol's own format.
type memberAssignment struct {
	memberID   string
	assignment []byte
}

// sync handles a SyncGroup request: the member asks for its share. The leader
// brings everyone's shares with it. The others wait until the leader has, and
// until the journal has the shares.
func (s *groupStore) sync(groupName, memberID string, generation int32, assignments []memberAssignment) ([]byte, int16, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, over := s.isInCharge()
	g, m, errorCode := s.find(groupName, memberID, generation)
	if errorCode != errorNone {
		return nil, errorCode, nil
	}
	if g.state == groupJoining {
		return nil, errorRebalanceInProgress, nil
	}
	m.synced = true
	m.heartbeatDue = s.now().Add(m.sessionTimeout) // this shows that the member is alive, like a heartbeat
	m.waiting++
	defer func() { m.waiting-- }()

	if g.state == groupSyncing && memberID == g.leader && !g.sharedOut {
		if err := s.shareOut(g, assignments); err != nil {
			return nil, notStored(err, errorNotCoordinator), nil
		}
	}
	for {
		changed := g.changed.wait()
		switch {
		case g.members[memberID] != m:
			return nil, errorUnknownMemberID, nil // it was removed while it waited
		case g.generation != generation || g.state == groupJoining:
			return nil, errorRebalanceInProgress, nil // another rebalance has begun
		case g.state == groupStable:
			return m.assignment, errorNone, nil
		}

		s.mu.Unlock()
		select {
		case <-changed:
		case <-over:
		case <-s.closing:
		}
		s.mu.Lock()
		if isClosed(s.closing) {
			return nil, errorNone, errors.New("the server is closing")
		}
		if isClosed(over) {
			return nil, errorNotCoordinator, nil // the group is another broker's business now
		}
	}
}

// find looks up a member that says it belongs to a generation of a group. The
// caller holds the mutex.
func (s *groupStore) find(groupName, memberID string, generation int32) (*group, *member, int16) {
	if inCharge, _ := s.isInCharge(); !inCharge {
		return nil, nil, errorNotCoordinator
	}
	g := s.groups[groupName]
	if g == nil {
		return nil, nil, errorUnknownMemberID
	}
	m := g.members[memberID]
	if m == nil {
		return nil, nil, errorUnknownMemberID
	}
	if generation != g.generation {
		return nil, nil, errorIllegalGeneration
	}
	return g, m, errorNone
}

// ---- Heartbeat ----

// heartbeat handles a Heartbeat request. The answer is also how a member
// learns that a rebalance has begun and that it has to join again.
func (s *groupStore) heartbeat(groupName, memberID string, generation int32) int16 {
	s.mu.Lock()
	defer s.mu.Unlock()

	g, m, errorCode := s.find(groupName, memberID, generation)
	if errorCode != errorNone {
		return errorCode
	}
	m.heartbeatDue = s.now().Add(m.sessionTimeout)
	if g.state == groupJoining {
		return errorRebalanceInProgress
	}
	return errorNone
}

// ---- LeaveGroup ----

// leave handles a LeaveGroup request. The others share out the partitions
// again straight away, without waiting for the member's heartbeats to stop.
func (s *groupStore) leave(groupName, memberID string) int16 {
	s.mu.Lock()
	defer s.mu.Unlock()

	if inCharge, _ := s.isInCharge(); !inCharge {
		return errorNotCoordinator
	}
	g := s.groups[groupName]
	if g == nil {
		return errorUnknownMemberID
	}
	if _, promised := g.promised[memberID]; promised {
		delete(g.promised, memberID)
		s.finishJoiningIfEveryoneIsIn(g)
		return errorNone
	}
	if g.members[memberID] == nil {
		return errorUnknownMemberID
	}

	g.remove(memberID)
	if g.state != groupJoining {
		s.startRebalance(g)
	}
	s.finishJoiningIfEveryoneIsIn(g)
	return errorNone
}

// ---- committing offsets ----

// commit lets a member note how far the group has got, if it may do that right
// now. It returns a Kafka error code. If there is no error, it has called add,
// which puts the offsets into the journal. The term is for journal.addIn.
//
// Nothing about the group can change in the meantime. So in the journal, the
// offsets are in front of the next time that the partitions are shared out, and
// whoever gets the member's partitions then goes on from there. If the offsets came
// a moment later, they could undo what the next member has noted already.
func (s *groupStore) commit(groupName, memberID string, generation int32, add func(term int64)) (errorCode int16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if errorCode = s.mayCommit(groupName, memberID, generation); errorCode == errorNone {
		add(s.term)
	}
	return errorCode
}

// mayCommit says whether offsets may be committed for a group right now. It
// returns a Kafka error code. The caller holds the mutex.
func (s *groupStore) mayCommit(groupName, memberID string, generation int32) int16 {
	if inCharge, _ := s.isInCharge(); !inCharge {
		return errorNotCoordinator
	}
	if s.shareGroups[groupName] != nil {
		// The name is in use by a share group, and a share group does not
		// keep its place with committed offsets.
		return errorGroupIDNotFound
	}

	g := s.groups[groupName]

	// A generation of -1 comes from a program that only uses the group's
	// name to store offsets and never joins. That is fine as long as no
	// members are using the group.
	if generation < 0 && (g == nil || g.state == groupEmpty) {
		return errorNone
	}
	if g == nil {
		return errorIllegalGeneration
	}

	m := g.members[memberID]
	switch {
	case m == nil:
		// A stranger, or a program without a member ID while members are
		// using the group.
		return errorUnknownMemberID
	case generation != g.generation:
		return errorIllegalGeneration
	case g.state == groupSyncing:
		// The member has joined the new generation and has not got its share
		// yet, so it cannot know which partitions it may commit for.
		return errorRebalanceInProgress
	}
	m.heartbeatDue = s.now().Add(m.sessionTimeout) // a commit shows the member is alive, like a heartbeat
	return errorNone
}

// ---- time ----

// tick does what only the clock can trigger. It removes members whose
// heartbeats have stopped, and it ends rebalances that have waited as long as
// they are allowed to.
func (s *groupStore) tick() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if inCharge, _ := s.isInCharge(); !inCharge {
		return // the groups are another broker's business now
	}
	now := s.now()
	for _, g := range s.groups {
		for id, keepUntil := range g.promised {
			if now.After(keepUntil) {
				delete(g.promised, id)
			}
		}

		someoneLeft := false
		for id, m := range g.members {
			// A member whose request we are holding back cannot send
			// heartbeats, so it is not counted as gone.
			if m.waiting == 0 && now.After(m.heartbeatDue) {
				g.remove(id)
				someoneLeft = true
			}
		}

		// After a rebalance every member has to fetch its share. One that
		// has not done so in time is taken for gone as well.
		if g.state != groupJoining && now.After(g.deadline) {
			for id, m := range g.members {
				if !m.synced {
					g.remove(id)
					someoneLeft = true
				}
			}
		}

		if someoneLeft && g.state != groupJoining {
			s.startRebalance(g)
		}
		if g.state == groupJoining && now.After(g.deadline) {
			s.finishJoining(g)
		}
		s.finishJoiningIfEveryoneIsIn(g)
	}

	s.removeQuietShareMembers(now)
}
