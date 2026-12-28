package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"time"
)

// In the game of kill_test.go there is a consumer group, too. Its members share out the
// partitions of a topic, and every member works on its own ones. This file has the members,
// and what they write down about that.
//
// There are no messages in that topic. A member only notes how far it has got in a
// partition, one step after another. Whoever gets the partition next goes on from there.
//
// The members behave like all kinds of real ones. Mostly a member works, and tells the group
// that it is still there. Some do that all the time, and some only just in time. But a member
// can also leave, or be gone without a word. An answer can get lost, and something that a
// member has sent can arrive much later. And now and then one is busy with something else for
// so long that the group takes it for dead. Then it goes on as if nothing had happened, with
// the broker that it knows. Maybe that is not the leader any more.
//
// What they write down is who has got every partition last, and for how long that member can
// rely on it. So it shows whether the broker keeps its promise: one owner (see report_test.go).

const (
	killTeam       = "billing" // the group; all helpers for these requests use that name
	teamTopic      = "lanes"
	teamPartitions = 5
	teamSession    = 500 * time.Millisecond // so long can a member be quiet before it is out
	teamPatience   = time.Second            // so long has a member to join again, when the partitions are shared out anew
)

// team is what the members of the group write down.
type team struct {
	mu     sync.Mutex
	owners [teamPartitions]owner
	places [teamPartitions]teamPlace
}

// owner is the member that has got a partition last.
type owner struct {
	member     string    // the name of the client
	generation int32     // which time it was that the partitions were shared out
	since      time.Time // when it has heard that the partition is its own
	until      time.Time // how long it can rely on that, unless it hears something else
}

// teamPlace is how far the group has got in a partition.
type teamPlace struct {
	noted int64 // as far as a member was told that this is stored
	tried int64 // the furthest that any member has wanted to note
}

// membership is what a member knows about itself.
type membership struct {
	id         string          // the group has given it this name; if there is none, it is not a member
	generation int32           // which time it is that the partitions are shared out
	partitions map[int32]int64 // the ones that are its own, and how far it has got there, or -1 if it does not know that yet
	toldBy     int             // the broker that has told it so
	broker     int             // the broker that it is with
	conn       net.Conn        // and the connection to it, or nil
}

// share is what one member gets. The leader of the group writes it, and the broker passes
// it on. It says for whom it is, and for which time.
type share struct {
	Member     string
	Generation int32
	Partitions []int32
}

// ---- the members ----

// beAMember is one member of the group.
func (c *client) beAMember(stop chan struct{}) {
	var m membership
	defer m.hangUp()
	for !isClosed(stop) && !c.g.t.Failed() {
		var err error
		if m.partitions == nil {
			err = c.join(&m)
		} else {
			err = c.takesStep(&m)
		}
		if err != nil {
			m.hangUp()
			c.findLeader()
			m.broker = c.choose(c.g.theLeader())
		}
	}
}

// askGroup asks the broker that the member is with. It keeps the connection, like a real
// consumer. So when a broker has stood still for a while, there may be a question already.
func (c *client) askGroup(m *membership, request []byte) (*reader, error) {
	if m.conn == nil {
		conn, err := c.connect(m.broker)
		if err != nil {
			return nil, err
		}
		m.conn = conn
	}
	return c.askOn(m.conn, m.broker, request)
}

func (m *membership) hangUp() {
	if m.conn != nil {
		m.conn.Close()
		m.conn = nil
	}
}

// isBusy is a member that has something else to do, for longer than its group is patient.
// But when it is calm, everybody else is waiting for this one.
func (c *client) isBusy() {
	for end := time.Now().Add(teamSession + rand.N(2*teamSession)); time.Now().Before(end) && !c.g.isCalm.Load(); {
		time.Sleep(10 * time.Millisecond)
	}
}

// join joins the group, or joins it again, and gets partitions to work on. If that does not
// work at once, it is called again.
//
// The group only answers when all others have joined again, too. So a member has to be more
// patient than the group. If it gave up and came again as somebody new, everybody would have
// to wait for the one that it was before.
func (c *client) join(m *membership) error {
	c.patience = teamPatience + rand.N(time.Second)
	defer func() { c.patience = 0 }()
	version := int16(3 + rand.IntN(2)) // from version 4 on, a new member gets its name first
	r, err := c.askGroup(m, joinGroupRequestWithTimeouts(version, m.id, int32(teamSession.Milliseconds()), int32(teamPatience.Milliseconds())))
	if err != nil {
		return err
	}
	joined := decodeJoinGroup(c.g.t, r.buf)
	if joined.errorCode == errorMemberIDRequired {
		m.id = joined.memberID
		return nil
	}
	if joined.errorCode != errorNone {
		return c.isRefused(m, joined.errorCode)
	}
	m.id, m.generation = joined.memberID, joined.generation

	var shares []memberAssignment
	if joined.leader == m.id {
		shares = shareOut(joined)
	}
	if rand.IntN(20) == 0 {
		c.isBusy()
	}
	isLost := rand.IntN(10) == 0 // the answer
	if isLost {
		c.patience = rand.N(50 * time.Millisecond)
	}
	asked := time.Now()
	r, err = c.askGroup(m, syncGroupRequest(2, m.generation, m.id, shares...))
	if err != nil {
		if isLost {
			c.failed[m.broker] = time.Time{} // it can ask the same broker again
		}
		return err
	}
	written, code := decodeSyncGroup(c.g.t, r.buf)
	if code != errorNone {
		return c.isRefused(m, code)
	}
	m.toldBy = m.broker
	c.gets(m, written, asked)
	c.done.Add(1)
	return nil
}

// shareOut is what the leader of the group does: it deals out the partitions like cards.
func shareOut(joined joinAnswer) (shares []memberAssignment) {
	hands := make([][]int32, len(joined.members))
	for n, partition := range rand.Perm(teamPartitions) {
		hands[n%len(hands)] = append(hands[n%len(hands)], int32(partition))
	}
	for i, member := range joined.members {
		written, _ := json.Marshal(share{member.id, joined.generation, hands[i]})
		shares = append(shares, memberAssignment{member.id, written})
	}
	return shares
}

// takesStep is one step of a member that has got its partitions.
func (c *client) takesStep(m *membership) error {
	dice := rand.IntN(1000)
	if c.g.isCalm.Load() {
		dice = 1000
	}
	switch {
	case dice < 2: // it leaves
		c.g.report.count("a member left its group, or was gone without a word", 1)
		c.givesUp(m)
		c.askGroup(m, leaveGroupRequest(2, m.id))
		m.hangUp()
		*m = membership{broker: m.broker}
		return nil
	case dice < 4: // it is gone without a word, and somebody else comes
		c.g.report.count("a member left its group, or was gone without a word", 1)
		c.givesUp(m)
		m.hangUp()
		*m = membership{broker: m.broker}
		return nil
	case dice < 5: // it joins again, for example because it wants to work on another topic, too
		c.givesUp(m)
		return nil
	case dice < 15:
		c.isBusy()
		return c.saysThatItIsThere(m) // it is high time for that
	case dice < 25:
		return c.comesTooLate(m)
	case dice < 30:
		return c.hasLongJobs(m)
	default:
		time.Sleep(rand.N(30 * time.Millisecond))
	}

	partitions := slices.Collect(maps.Keys(m.partitions))
	if len(partitions) == 0 || rand.IntN(4) == 0 {
		return c.saysThatItIsThere(m)
	}
	partition := partitions[rand.IntN(len(partitions))]
	if m.partitions[partition] == -1 {
		return c.asksWhereToGoOn(m, partition)
	}
	return c.notesPlace(m, partition)
}

// saysThatItIsThere is how the group knows that a member is still alive. And the member
// hears whether everything is as it was.
func (c *client) saysThatItIsThere(m *membership) error {
	asked := time.Now()
	r, err := c.askGroup(m, heartbeatRequest(2, m.generation, m.id))
	if err != nil {
		return err
	}
	if code := decodeErrorCode(c.g.t, r.buf); code != errorNone {
		return c.isRefused(m, code)
	}
	c.stillHas(m, asked, asked.Add(teamSession), "was told that all is as it was")
	if m.toldBy != m.broker {
		m.toldBy = m.broker
		c.g.report.count("another broker began to lead, and a member of a consumer group kept its partitions", 1)
	}
	return nil
}

// hasLongJobs is a member that works on something for a while, says that it is there, and works
// on the next thing. It is quiet for as long as it may, but not longer. So all that time it can
// rely on its partitions.
func (c *client) hasLongJobs(m *membership) error {
	for range 5 {
		time.Sleep(rand.N(teamSession))
		if err := c.saysThatItIsThere(m); err != nil || m.partitions == nil {
			return err
		}
	}
	return nil
}

// comesTooLate is a member that sends something and joins its group again, and only then the
// first thing arrives. By now the partitions may belong to others, so nobody may listen to it.
func (c *client) comesTooLate(m *membership) error {
	before := m.generation - 1
	request, read := heartbeatRequest(2, before, m.id), decodeErrorCode
	if rand.IntN(2) == 0 {
		request, read = offsetCommitRequest(4, killTeam, before, m.id, teamTopic, 0, 0, ""), decodeOffsetCommit
	}
	asked := time.Now()
	r, err := c.askGroup(m, request)
	if err != nil {
		return err
	}
	problem := ""
	if read(c.g.t, r.buf) == errorNone {
		problem = fmt.Sprintf("%s has sent something in time number %d, and was heard in time number %d", c.name, before, m.generation)
	}
	c.g.report.check("one owner", asked, time.Now(), problem)
	return nil
}

// asksWhereToGoOn asks how far the group has got in a partition.
func (c *client) asksWhereToGoOn(m *membership, partition int32) error {
	atLeast, began := c.g.teamPlace(partition).noted, time.Now()
	place, err := c.askForPlace(m.broker, killTeam, teamTopic, partition)
	if err != nil {
		return err
	}
	c.g.checkPlace(partition, place, atLeast, began)
	m.partitions[partition] = place
	return nil
}

// notesPlace notes that the member has got one step further in a partition. Whoever may do
// that has still had the partition a moment ago. But maybe the group is about to share out
// everything anew, and is only waiting for this one. The answer does not say that.
func (c *client) notesPlace(m *membership, partition int32) error {
	place := m.partitions[partition] + 1
	c.g.team.mu.Lock()
	at := &c.g.team.places[partition]
	at.tried = max(at.tried, place)
	c.g.team.mu.Unlock()

	asked := time.Now()
	r, err := c.askGroup(m, offsetCommitRequest(4, killTeam, m.generation, m.id, teamTopic, partition, place, ""))
	if err != nil {
		return err
	}
	if code := decodeOffsetCommit(c.g.t, r.buf); code != errorNone {
		return c.isRefused(m, code)
	}
	c.stillHas(m, asked, asked, fmt.Sprintf("could note how far it has got in partition %d", partition))
	m.partitions[partition] = place
	c.g.team.mu.Lock()
	at.noted = max(at.noted, place)
	c.g.team.mu.Unlock()
	return nil
}

// isRefused is what a member makes of an error. If the broker does not lead, it has to look
// for another one, and until then all is as it was. Otherwise it has to join again.
func (c *client) isRefused(m *membership, code int16) error {
	switch code {
	case errorNotCoordinator, errorNotLeader, errorCoordinatorLoadInProgress, errorKafkaStorage:
		return errDoesNotLead
	case errorUnknownMemberID, errorIllegalGeneration:
		if m.partitions != nil {
			c.g.report.count("a member was too late, and had lost its partitions", 1)
		}
		c.givesUp(m)
		if code == errorUnknownMemberID {
			m.id = "" // the group does not know it any more
		}
	case errorRebalanceInProgress:
		c.givesUp(m)
	case errorUnknownTopicOrPartition:
		return c.topicIsGone()
	default:
		c.g.report.wentWrong("%s got an error that it did not expect: %d", c.name, code)
	}
	return nil
}

// ---- what they write down ----

// gets notes that a member has got its partitions. It can rely on them for one session
// after it has asked for them. If nobody hears of it for so long, it is out.
func (c *client) gets(m *membership, written []byte, asked time.Time) {
	now, until := time.Now(), asked.Add(teamSession)
	var got share
	json.Unmarshal(written, &got)
	problem := ""
	if got.Member != m.id || got.Generation != m.generation {
		problem = fmt.Sprintf("%s has got the partitions of another member, or from another time: %s, and it is %s in time number %d", c.name, written, m.id, m.generation)
	}
	c.g.report.check("one owner", asked, now, problem)

	m.partitions = make(map[int32]int64)
	c.g.team.mu.Lock()
	defer c.g.team.mu.Unlock()
	for _, partition := range got.Partitions {
		m.partitions[partition] = -1
		before, problem := c.g.team.owners[partition], ""
		isNews := m.generation > before.generation || m.generation == before.generation && before.member == c.name
		switch {
		case isNews && before.member != c.name && before.until.After(now) && until.After(now):
			problem = fmt.Sprintf("%s has got partition %d, and %s can still rely on it for %v", c.name, partition, before.member, before.until.Sub(now))
		case !isNews && (m.generation == before.generation || until.After(now)):
			problem = fmt.Sprintf("%s has got partition %d in time number %d, and %s had got it in time number %d before", c.name, partition, m.generation, before.member, before.generation)
		}
		c.g.report.check("one owner", asked, now, problem)
		if isNews { // or the answer was on its way for so long that it does not matter any more
			c.g.team.owners[partition] = owner{c.name, m.generation, now, until}
		}
	}
	c.g.report.count("the partitions of a consumer group were shared out, and a member has got its own ones", 1)
}

// stillHas notes that the group has taken a member for one that has its partitions, and until
// when the member can rely on that. how says in which way the group did it.
func (c *client) stillHas(m *membership, asked, until time.Time, how string) {
	now := time.Now()
	c.g.team.mu.Lock()
	defer c.g.team.mu.Unlock()
	for partition := range m.partitions {
		at, problem := &c.g.team.owners[partition], ""
		if at.member == c.name && until.After(at.until) {
			at.until = until
		} else if at.member != c.name && at.since.Before(until) {
			problem = fmt.Sprintf("%s %s, and %s has had its partition %d for %v", c.name, how, at.member, partition, now.Sub(at.since))
		}
		c.g.report.check("one owner", asked, now, problem)
	}
	c.done.Add(1)
}

// givesUp notes that a member does not rely on its partitions any more.
func (c *client) givesUp(m *membership) {
	now := time.Now()
	c.g.team.mu.Lock()
	defer c.g.team.mu.Unlock()
	for partition := range m.partitions {
		if at := &c.g.team.owners[partition]; at.member == c.name && at.until.After(now) {
			at.until = now
		}
	}
	m.partitions = nil
}

func (g *killGame) teamPlace(partition int32) teamPlace {
	g.team.mu.Lock()
	defer g.team.mu.Unlock()
	return g.team.places[partition]
}

// checkPlace checks what a broker has said about how far the group has got in a partition.
func (g *killGame) checkPlace(partition int32, place, atLeast int64, began time.Time) {
	problem, tried := "", g.teamPlace(partition).tried
	if place < atLeast || place > tried {
		problem = fmt.Sprintf("a member asked how far its group has got in partition %d, and heard %d. It has to be between %d and %d", partition, place, atLeast, tried)
	}
	g.report.check("up to date", began, time.Now(), problem)
}

// checkTeam is called in the end. What the members have noted has to be there.
func (g *killGame) checkTeam() {
	c := g.newClient("the one that looks how far the group has got in the end")
	for partition := range int32(teamPartitions) {
		for deadline := time.Now().Add(20 * time.Second); ; {
			began := time.Now()
			place, err := c.askForPlace(g.theLeader(), killTeam, teamTopic, partition)
			if err == nil {
				g.checkPlace(partition, place, g.teamPlace(partition).noted, began)
				break
			}
			if time.Now().After(deadline) {
				g.report.wentWrong("nobody could say how far the group has got in partition %d: %v", partition, err)
				return
			}
			c.findLeader()
		}
	}
}
