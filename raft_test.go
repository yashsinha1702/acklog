package main

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// pretendCluster is several brokers in a made-up world. Every broker follows the real
// rules in raft.go. But the network, the disks and the clocks are not real, and
// do what the test wants.
//
// While a test plays with it, the cluster checks what Raft promises: that there
// are never two leaders in a term, that nothing is lost that counts, and so on.
type pretendCluster struct {
	t         testing.TB
	random    func(n int) int
	maxAppend int
	brokers   []*pretendBroker // broker 1 is the first one

	underWay  []message      // messages that are sent, and did not arrive yet
	blocked   map[route]bool // on these routes every message gets lost
	watch     func(message)  // is called with every message that is sent; can be nil
	disks     int64          // how many disks there have been
	replaced  int            // how many changes had to go, because a leader had something else
	forgotten int            // how many changes brokers have dropped from their memory
	history   []happening    // for when something goes wrong

	// What is known to be true, see check.
	leaders map[int64]int32 // who led in a term
	votes   map[ballot]int32
	written map[place]entry // every change that ever got to a disk
	before  map[place]int64 // and the term of the change before it
	counted []entry         // the changes that count
	since   []int64         // and in which term each of them began to count
}

type (
	happening struct { // something that has happened, to be written with Printf
		format string
		args   []any
	}
	route  struct{ from, to int32 }
	ballot struct { // the vote of a broker in a term
		term  int64
		voter int32
		disk  int64
	}
	place struct{ number, term int64 }
)

// pretendBroker is one broker in a cluster.
type pretendBroker struct {
	id         int32
	raft       *raft // nil while the broker is down
	carriedOut int64 // the last change that it has carried out

	// Its disk, which is still there after the broker was killed. The journal
	// has everything since change 1. That is for the test: the broker itself
	// does not get back what is older than its oldest change.
	term       int64
	votedFor   int32
	disk       int64
	newcomer   bool
	journal    []entry
	checkpoint int64 // the last change that is in its checkpoint, or 0
	oldest     int64 // the oldest change that it still has, or 0

	lost []entry // what was in its journal before it became a newcomer
}

// newPretendCluster returns some brokers that were just started for the first time.
func newPretendCluster(t testing.TB, brokers int) *pretendCluster {
	c := &pretendCluster{
		t:         t,
		maxAppend: maxAppend,
		blocked:   make(map[route]bool),
		leaders:   make(map[int64]int32),
		votes:     make(map[ballot]int32),
		written:   make(map[place]entry),
		before:    make(map[place]int64),
	}
	for id := range int32(brokers) {
		c.disks++
		b := &pretendBroker{id: id + 1, votedFor: nobody, disk: c.disks}
		c.brokers = append(c.brokers, b)
	}
	for _, b := range c.brokers {
		c.start(b.id)
	}
	return c
}

func (c *pretendCluster) broker(id int32) *pretendBroker {
	return c.brokers[id-1]
}

// start starts a broker. It knows what its disk has, and nothing else.
func (c *pretendCluster) start(id int32) {
	b := c.broker(id)
	var others []int32
	for _, other := range c.brokers {
		if other != b {
			others = append(others, other.id)
		}
	}
	random := c.random
	if random == nil {
		// Every broker has the same patience each time, and broker 1 has the
		// least. So it is clear who begins an election.
		random = func(n int) int { return int(id-1) * 3 % n }
	}
	b.raft = newRaft(id, others, b.remembers(), random)
	b.raft.maxAppend = c.maxAppend
	b.carriedOut = b.checkpoint
	if u := b.raft.unsaved(); u.newVote || len(u.entries) > 0 {
		c.failf("broker %d was just started, and wants to write %+v", id, u)
	}
}

// remembers returns what a broker finds on its disk when it is started.
func (b *pretendBroker) remembers() remembered {
	entries := []entry{{}}
	if b.oldest > 0 {
		entries = []entry{{number: b.oldest, term: b.journal[b.oldest-1].term}}
	}
	entries = append(entries, b.journal[b.oldest:]...)
	return remembered{term: b.term, votedFor: b.votedFor, disk: b.disk, newcomer: b.newcomer, entries: entries, checkpoint: b.checkpoint}
}

// makeCheckpoint lets a broker make a checkpoint of all that it has carried
// out, and drop everything before a certain change.
func (c *pretendCluster) makeCheckpoint(id int32, oldest int64) {
	b := c.broker(id)
	b.checkpoint = b.carriedOut
	c.forgotten += int(oldest - b.oldest)
	b.oldest = oldest
	b.raft.forget(oldest)
	c.check(b, int64(len(b.journal)))
}

// copyOf returns a copy of everything that a broker has carried out so far.
func (c *pretendCluster) copyOf(id int32) []entry {
	b := c.broker(id)
	return slices.Clone(b.journal[:b.carriedOut])
}

// putCopy gives a broker such a copy, unless it is of no use to it. Then it has
// that in the place of its own journal, and a checkpoint that stands for all of
// it.
func (c *pretendCluster) putCopy(id int32, journal []entry) (used bool) {
	b := c.broker(id)
	last := journal[len(journal)-1]
	if !b.raft.canUse(last) {
		return false
	}
	b.raft.startFrom(last)
	unsaved := b.raft.unsaved()
	b.term, b.votedFor, b.newcomer = unsaved.term, unsaved.votedFor, unsaved.newcomer
	b.journal, b.checkpoint, b.oldest, b.carriedOut = journal, last.number, last.number, last.number
	b.raft.saved()
	c.check(b, 0)
	return true
}

// kill stops a broker in the middle of whatever it was doing.
func (c *pretendCluster) kill(id int32) {
	c.broker(id).raft = nil
}

// loseDisk kills a broker and takes its disk away. When it is started again, it
// has an empty one.
func (c *pretendCluster) loseDisk(id int32) {
	b := c.broker(id)
	c.disks++
	lost := b.journal
	if b.newcomer {
		lost = b.lost // what it has promised was on the disk before
	}
	*b = pretendBroker{id: id, votedFor: nobody, disk: c.disks, newcomer: true, lost: lost}
}

// never is for work: the broker is not killed.
const never = -1

// workSteps is how many steps there are in work.
const workSteps = 8

// work does everything that the rules want done now, in the order that raft.go
// asks for. After killAfter steps the broker is killed.
func (c *pretendCluster) work(b *pretendBroker, killAfter int) {
	r := b.raft
	unsaved := r.unsaved()
	half := len(unsaved.entries) / 2
	stays := int64(len(b.journal)) // up to here the journal on the disk is right
	if len(unsaved.entries) > 0 {
		stays = unsaved.entries[0].number - 1
	}
	for i, step := range [workSteps]func(){
		func() { c.send(r.takeRequests()) },
		func() { c.carryOut(b, r.takeCommitted()) }, // this can be done at any time
		func() {
			if unsaved.newVote {
				b.term, b.votedFor, b.newcomer = unsaved.term, unsaved.votedFor, unsaved.newcomer
			}
		},
		func() {
			c.replaced += len(b.journal) - int(stays)
			b.journal = b.journal[:stays]
		},
		func() { b.journal = append(b.journal, unsaved.entries[:half]...) },
		func() {
			b.journal = append(b.journal, unsaved.entries[half:]...)
			r.saved()
			if rest := r.unsaved(); rest.newVote || len(rest.entries) > 0 {
				c.failf("broker %d still wants to write %+v", b.id, rest)
			}
		},
		func() { c.send(r.takeAnswers()) },
		func() { c.carryOut(b, r.takeCommitted()) },
	} {
		if i == killAfter {
			c.note("  and is killed after step %d", i)
			c.kill(b.id)
			break
		}
		step()
	}
	c.check(b, stays)
}

// send gives messages to the network.
func (c *pretendCluster) send(messages []message) {
	for _, m := range messages {
		// A broker has one vote in a term, even if it was killed in between.
		if answer, ok := m.body.(voteAnswer); ok && answer.yes && !answer.trial {
			b := ballot{m.term, m.from, c.broker(m.from).disk}
			if other, voted := c.votes[b]; voted && other != m.to {
				c.failf("broker %d voted in term %d for broker %d, and now for broker %d", m.from, m.term, other, m.to)
			}
			c.votes[b] = m.to
		}
		if c.watch != nil {
			c.watch(m)
		}
		if !c.blocked[route{m.from, m.to}] {
			c.underWay = append(c.underWay, m)
		}
	}
}

// carryOut takes in the changes that count, as one broker sees it.
func (c *pretendCluster) carryOut(b *pretendBroker, entries []entry) {
	for _, e := range entries {
		b.carriedOut++
		if e.number != b.carriedOut {
			c.failf("broker %d carries out change %d, and it should be number %d", b.id, e.number, b.carriedOut)
		}
		if e.number > int64(len(b.journal)) || !same(e, b.journal[e.number-1]) {
			c.failf("broker %d carries out %s as change %d, and does not have it on its disk", b.id, show(e), e.number)
		}
		if e.number <= int64(len(c.counted)) {
			if first := c.counted[e.number-1]; !same(e, first) {
				c.failf("broker %d carries out %s as change %d, and another broker had %s there", b.id, show(e), e.number, show(first))
			}
			continue
		}
		// It is the first broker that carries out this change. A broker can say
		// that it has the change, and then lose its disk. That is fine: until it
		// has the change again, it does not vote.
		copies := 0
		for _, other := range c.brokers {
			journal := other.journal
			if other.newcomer {
				journal = other.lost
			}
			if e.number <= int64(len(journal)) && same(e, journal[e.number-1]) {
				copies++
			}
		}
		if copies <= len(c.brokers)/2 {
			c.failf("change %d counts for broker %d, and only %d of %d brokers have it on their disks", e.number, b.id, copies, len(c.brokers))
		}
		c.counted = append(c.counted, e)
		c.since = append(c.since, b.raft.term)
	}
}

// check looks at a broker that has done something. Its journal is new from
// after this change on.
func (c *pretendCluster) check(b *pretendBroker, after int64) {
	// If two journals have a change with the same number and the same term, it
	// is the same change, and so are all changes before it.
	for i := after; i < int64(len(b.journal)); i++ {
		e, before := b.journal[i], int64(0)
		if i > 0 {
			before = b.journal[i-1].term
		}
		p := place{e.number, e.term}
		if first, known := c.written[p]; !known {
			c.written[p], c.before[p] = e, before
		} else if !same(first, e) || c.before[p] != before {
			c.failf("broker %d has %s as change %d after term %d, and another broker had %s after term %d", b.id, show(e), e.number, before, show(first), c.before[p])
		}
		if e.number != i+1 {
			c.failf("broker %d has change %d in place %d", b.id, e.number, i+1)
		}
	}

	r := b.raft
	if r == nil {
		return
	}
	saved := r.part(r.entries[0].number, r.savedEntries)
	if b.term != r.savedTerm || b.votedFor != r.savedVote || b.newcomer != r.savedNewcomer ||
		b.oldest != r.entries[0].number || !slices.EqualFunc(b.journal[b.oldest:], saved, same) {
		c.failf("broker %d has something else on its disk than it thinks", b.id)
	}
	if r.role != leading {
		return
	}
	if other, known := c.leaders[r.term]; known {
		if other != b.id {
			c.failf("brokers %d and %d both lead in term %d", other, b.id, r.term)
		}
		return
	}
	// A new leader. It has to have everything that counted before its term.
	c.leaders[r.term] = b.id
	for i, e := range c.counted {
		if c.since[i] < r.term && (i >= len(b.journal) || !same(e, b.journal[i])) {
			c.failf("broker %d leads in term %d, and does not have change %d, which counts", b.id, r.term, e.number)
		}
	}
}

// note remembers something that has happened.
func (c *pretendCluster) note(format string, args ...any) {
	c.history = append(c.history, happening{format, args})
}

// failf ends the test, and tells what has happened before.
func (c *pretendCluster) failf(format string, args ...any) {
	c.t.Helper()
	var recent []string
	for _, h := range c.history[max(0, len(c.history)-60):] {
		recent = append(recent, fmt.Sprintf(h.format, h.args...))
	}
	c.t.Fatalf("%s\n%s\n%s", fmt.Sprintf(format, args...), strings.Join(recent, "\n"), c)
}

func same(a, b entry) bool {
	return a.number == b.number && a.term == b.term && bytes.Equal(a.change, b.change)
}

// show writes a change with its term behind it, like "a1". An empty change is
// "-".
func show(e entry) string {
	if len(e.change) == 0 {
		return fmt.Sprintf("-%d", e.term)
	}
	return fmt.Sprintf("%s%d", e.change, e.term)
}

func showAll(entries []entry) string {
	var all []string
	for _, e := range entries {
		all = append(all, show(e))
	}
	return strings.Join(all, " ")
}

func (m message) String() string {
	what := ""
	switch body := m.body.(type) {
	case voteRequest:
		what = fmt.Sprintf("vote for me, my journal ends with change %d of term %d (trial: %t)", body.lastNumber, body.lastTerm, body.trial)
	case voteAnswer:
		what = fmt.Sprintf("my vote: %t (trial: %t)", body.yes, body.trial)
	case appendRequest:
		what = fmt.Sprintf("after change %d of term %d comes %q, and %d count", body.after, body.afterTerm, showAll(body.entries), body.committed)
	case appendAnswer:
		what = fmt.Sprintf("that fits: %t, I have %d", body.fits, body.has)
	case diskList:
		what = fmt.Sprintf("I have seen nothing yet, and there are the disks %v", body.disks)
	}
	return fmt.Sprintf("%d to %d in term %d: %s", m.from, m.to, m.term, what)
}

func (c *pretendCluster) String() string {
	var lines []string
	for _, b := range c.brokers {
		state := "is down"
		if b.raft != nil {
			state = fmt.Sprintf("is %s in term %d, %d changes count",
				[]string{"following", "asking", "standing", "leading"}[b.raft.role], b.raft.term, b.raft.committed)
		}
		if b.oldest > 0 {
			state += fmt.Sprintf(", it has forgotten what comes before change %d", b.oldest)
		}
		lines = append(lines, fmt.Sprintf("broker %d %s: %s", b.id, state, showAll(b.journal)))
	}
	return strings.Join(lines, "\n")
}

// rulesFor returns the rules for a broker that finds a whole journal on its
// disk, from change 1 on.
func rulesFor(id int32, others []int32, term int64, votedFor int32, journal []entry, random func(int) int) *raft {
	disk := remembered{term: term, votedFor: votedFor, entries: append([]entry{{}}, journal...)}
	return newRaft(id, others, disk, random)
}

// ---- what a test can do with a cluster ----

// tick lets a little time pass for one broker.
func (c *pretendCluster) tick(id int32) {
	b := c.broker(id)
	b.raft.tick()
	c.work(b, never)
}

// stand lets a broker stand for election, without asking first.
func (c *pretendCluster) stand(id int32) {
	b := c.broker(id)
	b.raft.stand()
	c.work(b, never)
}

// add adds a change on a broker that leads.
func (c *pretendCluster) add(id int32, changes ...string) {
	c.t.Helper()
	b := c.broker(id)
	for _, change := range changes {
		if _, ok := b.raft.add([]byte(change)); !ok {
			c.failf("broker %d does not lead", id)
		}
	}
	c.work(b, never)
}

// deliver lets messages arrive until there are none under way any more, also
// not the answers to them.
func (c *pretendCluster) deliver() {
	for len(c.underWay) > 0 {
		m := c.underWay[0]
		c.underWay = c.underWay[1:]
		c.arrive(m)
	}
}

// arrive lets one message arrive, if it can.
func (c *pretendCluster) arrive(m message) {
	b := c.broker(m.to)
	if b.raft == nil || c.blocked[route{m.from, m.to}] {
		return
	}
	b.raft.receive(m)
	c.work(b, never)
}

// pass lets time pass for all brokers. After every tick all messages arrive.
func (c *pretendCluster) pass(ticks int) {
	for range ticks {
		for _, b := range c.brokers {
			if b.raft != nil {
				c.tick(b.id)
			}
		}
		c.deliver()
	}
}

// cutOff lets every message from and to a broker get lost.
func (c *pretendCluster) cutOff(id int32) {
	for _, other := range c.brokers {
		if other.id != id {
			c.blocked[route{id, other.id}] = true
			c.blocked[route{other.id, id}] = true
		}
	}
}

// heal lets all messages through again.
func (c *pretendCluster) heal() {
	clear(c.blocked)
}

// elect makes a broker the leader.
func (c *pretendCluster) elect(id int32) {
	c.t.Helper()
	c.stand(id)
	c.deliver()
	if c.leader() != id {
		c.failf("broker %d did not win the election", id)
	}
}

// leader returns the broker that leads in the newest term, or nobody.
func (c *pretendCluster) leader() int32 {
	id, term := nobody, int64(0)
	for _, b := range c.brokers {
		if b.raft != nil && b.raft.role == leading && b.raft.term > term {
			id, term = b.id, b.raft.term
		}
	}
	return id
}

// expect checks what is in the journal of a broker, and how much of it counts
// as far as it knows.
func (c *pretendCluster) expect(id int32, journal string, committed int64) {
	c.t.Helper()
	b := c.broker(id)
	if got := showAll(b.journal); got != journal {
		c.failf("the journal of broker %d is %q, want %q", id, got, journal)
	}
	if b.raft != nil && b.raft.committed != committed {
		c.failf("%d changes count for broker %d, want %d", b.raft.committed, id, committed)
	}
}

// expectRole checks what a broker is doing, and in which term.
func (c *pretendCluster) expectRole(id int32, role role, term int64) {
	c.t.Helper()
	if r := c.broker(id).raft; r.role != role || r.term != term {
		c.failf("broker %d has role %d in term %d, want role %d in term %d", id, r.role, r.term, role, term)
	}
}

// ---- who leads ----

func TestAnElection(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.pass(electionTicks - 1)
	for id := int32(1); id <= 3; id++ {
		c.expectRole(id, following, 0) // they still wait for a leader
	}

	// Broker 1 is the first to lose its patience.
	c.pass(1)
	c.expectRole(1, leading, 1)
	c.expectRole(2, following, 1)
	c.expectRole(3, following, 1)
	for _, b := range c.brokers {
		if b.raft.leader != 1 {
			t.Errorf("broker %d thinks that broker %d leads, want broker 1", b.id, b.raft.leader)
		}
	}

	// From now on they hear from the leader, and nobody loses its patience.
	for range 5 * electionTicks {
		c.tick(1)
		c.deliver()
		c.tick(2)
		c.tick(3)
		c.expectRole(1, leading, 1)
		c.expectRole(2, following, 1)
		c.expectRole(3, following, 1)
	}
	c.expect(2, "-1", 1)
}

func TestABrokerWithoutOthers(t *testing.T) {
	c := newPretendCluster(t, 1)
	c.pass(electionTicks)
	c.expectRole(1, leading, 1)
	c.add(1, "a", "b")
	c.expect(1, "-1 a1 b1", 3)

	// It has nobody to ask, so what is on its disk counts.
	c.kill(1)
	c.start(1)
	c.expect(1, "-1 a1 b1", 3)
	c.pass(electionTicks)
	c.expect(1, "-1 a1 b1 -2", 4)
}

// If the leader dies, someone else takes over.
func TestTheNextLeader(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.pass(electionTicks)
	c.add(1, "a")
	c.deliver()
	c.kill(1)

	c.pass(2 * electionTicks)
	c.expectRole(2, leading, 2)
	c.expect(2, "-1 a1 -2", 3)
	c.expect(3, "-1 a1 -2", 3)

	// The old one comes back, and follows.
	c.start(1)
	c.pass(2)
	c.expectRole(1, following, 2)
	c.expect(1, "-1 a1 -2", 3)
}

// A broker has one vote per term. It remembers what it did with it, even if it
// is killed right after.
func TestOneVotePerTerm(t *testing.T) {
	c := newPretendCluster(t, 3)
	b := c.broker(1)
	ask := func(from int32, term int64) bool {
		t.Helper()
		b.raft.receive(message{from: from, to: 1, term: term, body: voteRequest{}})
		c.work(b, never)
		answer := c.underWay[len(c.underWay)-1]
		if answer.to != from {
			t.Errorf("the answer went to broker %d, want broker %d", answer.to, from)
		}
		return answer.body.(voteAnswer).yes
	}

	b.raft.receive(message{from: 3, to: 1, term: 5, body: voteAnswer{}}) // from this it learns about term 5
	if ask(3, 4) {
		t.Errorf("someone got a vote in an old term")
	}
	if !ask(2, 5) {
		t.Errorf("the first one who asked did not get the vote")
	}
	if ask(3, 5) {
		t.Errorf("a second one got a vote in the same term")
	}
	c.kill(1)
	c.start(1)
	if ask(3, 5) {
		t.Errorf("after a restart a second one got a vote in the same term")
	}
	if !ask(2, 5) {
		t.Errorf("the one who has the vote asked again, because the answer got lost, and heard no")
	}
	if !ask(3, 6) {
		t.Errorf("in the next term there was no new vote")
	}
}

// Most of the brokers have to say yes, in this election and not in another one.
func TestWhichAnswersAreVotes(t *testing.T) {
	r := rulesFor(1, []int32{2, 3, 4, 5}, 4, nobody, nil, func(int) int { return 0 })
	r.stand()
	r.receive(message{from: 2, to: 1, term: 5, body: voteAnswer{yes: true}})
	r.stand() // that was not enough, so it tries again in term 6
	for _, m := range []message{
		{from: 3, to: 1, term: 6, body: voteAnswer{yes: true}},
		{from: 3, to: 1, term: 6, body: voteAnswer{yes: true}}, // the same one
		{from: 4, to: 1, term: 6, body: voteAnswer{yes: false}},
		{from: 4, to: 1, term: 6, body: voteAnswer{yes: true, trial: true}}, // it only says that it would
		{from: 4, to: 1, term: 5, body: voteAnswer{yes: true}},              // from the last election
	} {
		if r.receive(m); r.role != standing {
			t.Fatalf("after the message %q the broker has role %d, want role %d", m, r.role, standing)
		}
	}
	r.receive(message{from: 5, to: 1, term: 6, body: voteAnswer{yes: true}})
	if r.role != leading {
		t.Errorf("a broker with three of five votes has role %d, want role %d", r.role, leading)
	}
}

// Whoever gives its vote away gives the other one some time to win.
func TestPatienceAfterAVote(t *testing.T) {
	c := newPretendCluster(t, 3)
	for range electionTicks - 1 {
		c.tick(1)
	}
	c.stand(2)
	c.deliverVotes()
	for range electionTicks - 1 {
		c.tick(1)
		c.expectRole(1, following, 1)
	}
	c.tick(1)
	c.expectRole(1, asking, 1)
}

// Whoever leads has to have every change that counts. So nobody votes for a
// broker whose journal is behind its own.
func TestNoVoteForAJournalThatIsBehind(t *testing.T) {
	journal := []entry{{number: 1, term: 1}, {number: 2, term: 3}, {number: 3, term: 3}}
	for _, c := range []struct {
		lastNumber, lastTerm int64
		want                 bool
	}{
		{lastNumber: 3, lastTerm: 3, want: true},
		{lastNumber: 4, lastTerm: 3, want: true},
		{lastNumber: 2, lastTerm: 3, want: false},
		{lastNumber: 1, lastTerm: 4, want: true}, // shorter, but the end is newer
		{lastNumber: 9, lastTerm: 2, want: false},
		{lastNumber: 0, lastTerm: 0, want: false},
	} {
		for _, trial := range []bool{true, false} {
			r := rulesFor(1, []int32{2, 3}, 4, nobody, journal, func(int) int { return 0 })
			r.receive(message{from: 2, to: 1, term: 5, body: voteRequest{trial: trial, lastNumber: c.lastNumber, lastTerm: c.lastTerm}})
			answer := r.takeAnswers()[0].body.(voteAnswer)
			if answer.yes != c.want || answer.trial != trial {
				t.Errorf("a journal that ends with change %d of term %d: got %+v, want %t (trial: %t)", c.lastNumber, c.lastTerm, answer, c.want, trial)
			}
		}
	}
}

// Broker 1 wins an election that is long over. The vote that it needed was late,
// and in the meantime the others have a leader in the next term, and changes
// that count. Now it leads in an old term, without those changes. That does no
// harm, because nobody listens to it.
func TestALateWinner(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.stand(1)
	c.arrive(c.underWay[1]) // broker 3 votes for it
	late := c.underWay[2]
	if late.from != 3 || late.to != 1 {
		t.Fatalf("the message is %q, want one from broker 3 to broker 1", late)
	}
	c.underWay = nil

	c.cutOff(1)
	c.stand(3)
	c.deliver()
	c.expectRole(3, leading, 2)
	c.add(3, "a")
	c.deliver()

	c.heal()
	c.arrive(late)
	c.expectRole(1, leading, 1)
	c.add(1, "x")
	c.deliver()
	c.expectRole(1, following, 2)
	c.pass(2)
	c.expect(1, "-2 a2", 2)
}

// Before an election a broker asks whether it would win. The others say yes
// only if they do not hear from a leader either.
func TestAskingFirst(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.pass(electionTicks)
	b := c.broker(2)
	yes := func(from int32) bool {
		t.Helper()
		term, votedFor := b.raft.term, b.raft.votedFor
		b.raft.receive(message{from: from, to: 2, term: b.raft.term, body: voteRequest{trial: true, lastNumber: 1, lastTerm: 1}})
		if b.raft.term != term || b.raft.votedFor != votedFor {
			t.Errorf("the question changed the term from %d to %d and the vote from %d to %d", term, b.raft.term, votedFor, b.raft.votedFor)
		}
		answer := b.raft.takeAnswers()[0].body.(voteAnswer)
		if !answer.trial {
			t.Errorf("the answer does not say that it is only the answer to a question")
		}
		return answer.yes
	}

	if yes(3) {
		t.Errorf("a broker that hears from the leader would vote for someone else")
	}
	c.kill(1)
	for range electionTicks - 1 {
		c.tick(2)
	}
	if yes(3) {
		t.Errorf("a broker that heard from the leader not long ago would vote for someone else")
	}
	c.tick(2)
	if !yes(3) || !yes(1) {
		t.Errorf("a broker that does not hear from the leader any more would not vote for another one")
	}

	// The leader itself knows that it is there, even if it took it long to win
	// the election.
	c = newPretendCluster(t, 3)
	c.stand(2)
	for range electionTicks + 2 {
		c.tick(2)
	}
	c.expectRole(2, standing, 1)
	c.deliver()
	c.expectRole(2, leading, 1)
	b = c.broker(2)
	if yes(3) {
		t.Errorf("the leader would vote for someone else")
	}
}

// A broker is cut off from the others for a long time. When it comes back, it
// follows again, and the leader stays the leader.
func TestABrokerThatWasCutOffUpsetsNobody(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.pass(electionTicks + 1)
	c.cutOff(3)
	c.pass(20 * electionTicks)
	c.expectRole(3, asking, 1) // it never begins a new term
	if leader := c.broker(3).raft.leader; leader != nobody {
		t.Errorf("a broker that is cut off says that broker %d leads", leader)
	}
	c.add(1, "a")
	c.pass(1)
	c.expect(3, "-1", 1)

	c.heal()
	c.pass(3 * electionTicks)
	c.expectRole(1, leading, 1)
	c.expectRole(3, following, 1)
	c.expect(3, "-1 a1", 2)
}

// A leader that does not hear from most of the others cannot do anything any
// more. It stops, so that clients look for another one.
func TestALeaderThatIsAloneStops(t *testing.T) {
	c := newPretendCluster(t, 5)
	c.pass(electionTicks)
	c.expectRole(1, leading, 1)
	c.kill(4)
	c.kill(5)
	c.pass(5 * electionTicks)
	c.expectRole(1, leading, 1) // three of five are enough

	c.cutOff(1)
	for range electionTicks - 1 {
		c.tick(1)
	}
	c.expectRole(1, leading, 1)
	c.tick(1)
	c.expectRole(1, following, 1)
	if leader := c.broker(1).raft.leader; leader != nobody {
		t.Errorf("a broker that stopped leading says that broker %d leads", leader)
	}
	if _, ok := c.broker(1).raft.add([]byte("a")); ok {
		t.Errorf("a broker that does not lead added a change")
	}

	// When it leads again, it has the same time as before to hear from them.
	c.heal()
	c.stand(1)
	c.deliverVotes()
	for range electionTicks - 1 {
		c.tick(1)
	}
	c.expectRole(1, leading, 2)
	c.tick(1)
	c.expectRole(1, following, 2)
}

// A long message is on its way from the leader to broker 2, and the network is busy
// with it. They hear nothing else from each other, and broker 3 hears nothing at
// all. As long as something of that message arrives, the leader stays the leader.
func TestAPartOfAMessageIsASignOfLife(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.cutOff(1)
	part := func(from, to int32) {
		c.broker(to).raft.receive(message{from: from, to: to, body: partOfMessage{}})
		c.work(c.broker(to), never)
	}
	for range 5 * electionTicks {
		c.pass(1)
		part(1, 2)
		part(2, 1)
	}
	c.expectRole(1, leading, 1)
	c.expectRole(2, following, 1)

	// Whoever does not lead can send as much as it likes.
	for range 2 * electionTicks {
		c.pass(1)
		part(3, 2)
		part(2, 1)
	}
	if c.broker(2).raft.leader == 1 {
		t.Errorf("broker 2 only hears from broker 3, and still thinks that broker 1 leads")
	}
	c.expectRole(1, leading, 1)
	c.pass(electionTicks)
	c.expectRole(1, following, 1)
}

// Two brokers stand for election at the same moment, and the votes are split.
// Nobody wins. Then one of them loses its patience before the other.
func TestSplitVotes(t *testing.T) {
	c := newPretendCluster(t, 4)
	c.stand(1)
	c.stand(2)
	// Each of them gets the vote of one more broker, and three are needed.
	c.underWay = slices.DeleteFunc(c.underWay, func(m message) bool { return m.from == 1 && m.to == 4 || m.from == 2 && m.to == 3 })
	c.deliver()
	c.expectRole(1, standing, 1)
	c.expectRole(2, standing, 1)
	c.expectRole(3, following, 1)

	c.pass(2 * electionTicks)
	c.expectRole(1, leading, 2)
	c.expectRole(2, following, 2)
}

func TestPatience(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	r := rulesFor(1, []int32{2, 3}, 0, nobody, nil, random.Intn)
	seen := make(map[int]bool)
	for range 1000 {
		ticks := 0
		for r.role = following; r.role == following; ticks++ {
			r.tick()
		}
		seen[ticks] = true
	}
	for ticks := range 3 * electionTicks {
		if want := ticks >= electionTicks && ticks < 2*electionTicks; seen[ticks] != want {
			t.Errorf("a broker lost its patience after %d ticks: %t, want %t", ticks, seen[ticks], want)
		}
	}
}

// ---- copying the journal ----

func TestCopyingTheJournal(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.add(1, "a", "b")
	c.expect(1, "-1 a1 b1", 1) // so far only the leader has them
	c.expect(2, "-1", 0)       // it hears with the next request that the first change counts

	c.deliver()
	c.expect(1, "-1 a1 b1", 3)
	c.expect(2, "-1 a1 b1", 1)
	c.expect(3, "-1 a1 b1", 1)

	c.pass(1)
	c.expect(2, "-1 a1 b1", 3)
	c.expect(3, "-1 a1 b1", 3)
}

// While a broker has not answered, more changes get in line. They all go out
// with the next request.
func TestChangesShareARequest(t *testing.T) {
	c := newPretendCluster(t, 2)
	c.elect(1)
	c.add(1, "a")
	for _, change := range []string{"b", "c", "d"} {
		c.add(1, change)
	}
	if len(c.underWay) != 1 {
		t.Fatalf("%d requests are under way, want 1", len(c.underWay))
	}
	first := c.underWay[0]
	c.underWay = nil
	c.arrive(first)         // to broker 2
	c.arrive(c.underWay[0]) // and the answer back
	second := c.underWay[1] // on which the leader sends the rest
	entries := second.body.(appendRequest).entries
	if got := showAll(entries); got != "b1 c1 d1" {
		t.Errorf("the next request has the changes %q, want %q", got, "b1 c1 d1")
	}
	c.underWay = nil
	c.arrive(second)
	c.deliver()
	c.expect(1, "-1 a1 b1 c1 d1", 5)
}

// Whatever gets lost is sent again with the next tick.
func TestLostMessages(t *testing.T) {
	for _, lost := range []string{"the request", "the answer"} {
		c := newPretendCluster(t, 2)
		c.elect(1)
		c.add(1, "a")
		if lost == "the answer" {
			request := c.underWay[0]
			c.underWay = nil
			c.arrive(request)
		}
		c.underWay = nil
		c.add(1, "b")
		if len(c.underWay) != 0 {
			t.Errorf("%s got lost, and the leader sent something without waiting", lost)
		}
		c.expect(1, "-1 a1 b1", 1)
		c.pass(1)
		c.expect(1, "-1 a1 b1", 3)
		c.expect(2, "-1 a1 b1", 1)
	}
}

// A broker is slow, and does not answer for a while. The leader does not send
// it the same changes again and again, only signs of life.
func TestASlowBroker(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.add(1, "a", "b")
	var slow []message // what broker 3 has not read yet
	c.watch = func(m message) {
		if m.to == 3 {
			slow = append(slow, m)
		}
	}
	first := c.underWay[1]
	if first.to != 3 {
		t.Fatalf("the message is %q, want one to broker 3", first)
	}
	c.underWay = c.underWay[:1]
	c.blocked[route{1, 3}] = true
	c.pass(electionTicks / 2)
	c.add(1, "c")
	c.pass(electionTicks / 2)
	if len(slow) != electionTicks {
		t.Errorf("the leader sent %d messages in %d ticks", len(slow), electionTicks)
	}
	for _, m := range slow {
		if entries := m.body.(appendRequest).entries; len(entries) > 0 {
			t.Errorf("the leader sent %q before there was an answer to the last request", showAll(entries))
		}
	}

	// Now broker 3 reads all of it, and its answers arrive. The leader sends
	// the rest, and only once.
	c.heal()
	late := append([]message{first}, slow...)
	slow = nil
	for _, m := range late {
		c.arrive(m)
	}
	c.deliver()
	c.expect(3, "-1 a1 b1 c1", 4)
	if len(slow) != 1 {
		t.Errorf("the leader sent %q, want one message with the last change", slow)
	}
}

// A broker that has nothing yet gets a long journal in several pieces.
func TestALongJournalIsSentInPieces(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.kill(3)
	c.elect(1)
	for range 10 {
		c.add(1, strings.Repeat("x", 100))
	}
	c.deliver()
	c.start(3)
	c.broker(1).raft.maxAppend = 350

	requests, most := 0, 0
	c.watch = func(m message) {
		if request, ok := m.body.(appendRequest); ok && m.to == 3 && len(request.entries) > 0 {
			requests++
			most = max(most, len(request.entries))
		}
	}
	c.tick(1)
	c.deliver()
	c.watch = nil
	// A change and what comes with it is 116 bytes long. The fourth one gets
	// the request over the limit, and then no more are added.
	if requests != 3 || most != 4 {
		t.Errorf("the journal went out in %d requests with up to %d changes, want 3 requests with up to 4", requests, most)
	}
	if got, want := showAll(c.broker(3).journal), showAll(c.broker(1).journal); got != want {
		t.Errorf("broker 3 has %q, want %q", got, want)
	}

	// A change that is longer than a request may be goes alone.
	c.broker(1).raft.maxAppend = 1
	c.add(1, "a", "b")
	c.deliver()
	c.pass(1)
	if got, want := showAll(c.broker(3).journal), showAll(c.broker(1).journal); got != want {
		t.Errorf("broker 3 has %q, want %q", got, want)
	}
}

// A broker was away, and meanwhile there are new changes and even a new leader.
// It is sent what it misses, and not everything.
func TestOnlyWhatIsMissingIsSent(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.add(1, "a", "b", "c")
	c.deliver()
	c.kill(3)
	c.add(1, "d", "e")
	c.deliver()
	c.elect(2)
	c.start(3)

	var sent []string
	c.watch = func(m message) {
		if request, ok := m.body.(appendRequest); ok && m.to == 3 {
			sent = append(sent, showAll(request.entries))
		}
	}
	c.pass(1)
	c.expect(3, "-1 a1 b1 c1 d1 e1 -2", 7)
	// First the leader only gives a sign of life. Broker 3 says that there is
	// something missing before that, and from where on.
	if want := []string{"", "d1 e1 -2"}; !slices.Equal(sent, want) {
		t.Errorf("broker 3 was sent %q, want %q", sent, want)
	}
}

// Journals can go separate ways. These are the ones from figure 7 of the Raft
// paper: a leader in term 8, and six others that miss changes, or have some
// that never counted, or both. In the end everyone has what the leader has.
func TestJournalsThatWentSeparateWays(t *testing.T) {
	c := newPretendCluster(t, 7)
	for i, terms := range [][]int64{
		{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}, // the leader
		{1, 1, 1, 4, 4, 5, 5, 6, 6},
		{1, 1, 1, 4},
		{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},
		{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7},
		{1, 1, 1, 4, 4, 4, 4},
		{1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
	} {
		b := c.brokers[i]
		b.term = 7
		for number, term := range terms {
			b.journal = append(b.journal, entry{number: int64(number + 1), term: term})
		}
		c.start(b.id)
	}

	requests := make(map[int32]int)
	c.watch = func(m message) {
		if _, ok := m.body.(appendRequest); ok {
			requests[m.to]++
		}
	}
	c.elect(1)
	for id := int32(2); id <= 7; id++ {
		// Never more than this: there is something missing, it does not fit
		// there, and now it fits.
		if requests[id] > 3 {
			t.Errorf("it took %d requests to repair the journal of broker %d, want at most 3", requests[id], id)
		}
	}
	c.pass(1)
	for id := int32(1); id <= 7; id++ {
		c.expect(id, "-1 -1 -1 -4 -4 -5 -5 -6 -6 -6 -8", 11)
	}
}

// A leader is cut off, and does not notice it right away. Meanwhile the others
// have a new one. What the old leader still added never counts, and when it
// comes back, it is replaced.
func TestAnOldLeaderComesBack(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.cutOff(1)
	c.add(1, "x", "y")
	c.elect(2)
	c.add(2, "a")
	c.deliver()
	c.expect(1, "-1 x1 y1", 1)
	c.expect(2, "-1 -2 a2", 3)
	c.expectRole(1, leading, 1)

	c.heal()
	c.tick(1) // it still thinks that it leads, and hears that it does not
	c.deliver()
	c.expectRole(1, following, 2)
	c.pass(2)
	c.expect(1, "-1 -2 a2", 3)
}

// A request arrives a second time, long after the first. The broker has newer
// changes by now, and they stay.
func TestAnOldRequestTakesNothingAway(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.add(1, "a")
	old := slices.Clone(c.underWay)
	c.deliver()
	c.add(1, "b", "c")
	c.deliver()
	c.pass(1)
	for _, m := range old {
		c.arrive(m)
	}
	c.deliver()
	c.expect(1, "-1 a1 b1 c1", 4)
	c.expect(2, "-1 a1 b1 c1", 4)
	c.expect(3, "-1 a1 b1 c1", 4)

	// The leader is not confused by an old answer either.
	for _, p := range c.broker(1).raft.others {
		c.broker(1).raft.receive(message{from: p.id, to: 1, term: 1, body: appendAnswer{fits: true, has: 2}})
		c.broker(1).raft.receive(message{from: p.id, to: 1, term: 1, body: appendAnswer{fits: false, has: 0}})
		if p.has != 4 || p.next != 5 {
			t.Errorf("after an old answer the leader thinks that broker %d has %d changes, and sends change %d next, want 4 and 5", p.id, p.has, p.next)
		}
	}
}

// A broker had some changes and said so. Then another leader replaced them.
// When the first leader leads again, that answer is not true any more, even if
// it arrives only now.
func TestAnAnswerFromAnEarlierTerm(t *testing.T) {
	r := rulesFor(1, []int32{2, 3}, 0, nobody, nil, func(int) int { return 0 })
	lead := func() {
		r.stand()
		r.receive(message{from: 3, to: 1, term: r.term, body: voteAnswer{yes: true}})
		r.takeRequests()
		r.saved()
	}
	answer := message{from: 2, to: 1, term: 1, body: appendAnswer{fits: true, has: 9}}

	lead()
	for range 8 {
		r.add([]byte("x"))
	}
	r.receive(answer)
	if has := r.peer(2).has; has != 9 {
		t.Fatalf("the leader thinks that broker 2 has %d changes, want 9", has)
	}

	// The next leader has only the first of them, which counted already.
	r.receive(message{from: 3, to: 1, term: 2, body: appendRequest{after: 1, afterTerm: 1, entries: []entry{{number: 2, term: 2}}}})
	r.saved()
	lead()
	r.receive(answer)
	if has := r.peer(2).has; has != 0 {
		t.Errorf("the leader thinks that broker 2 has %d changes, and it has not said anything in this term", has)
	}
	if r.committed != 1 {
		t.Errorf("%d changes count, want only the one that did before", r.committed)
	}
}

// A broker led, and was killed and started again. Now it follows, and answers
// to what it sent before that are none of its business.
func TestAnAnswerToAnEarlierLife(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.stand(1)
	c.deliverVotes()
	c.expectRole(1, leading, 1)
	c.restart(1)
	for _, from := range []int32{2, 3} {
		c.arrive(message{from: from, to: 1, term: 1, body: appendAnswer{fits: true, has: 1}})
	}
	c.expectRole(1, following, 1)
	c.expect(1, "-1", 0)
}

// What is in a message stays as it was, whatever the broker that sent it does
// with its journal later.
func TestAMessageStaysAsItIs(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.add(1, "x", "y")
	request := c.underWay[0]
	r := c.broker(1).raft
	r.receive(message{from: 3, to: 1, term: 2, body: appendRequest{after: 1, afterTerm: 1, entries: []entry{{number: 2, term: 2, change: []byte("a")}}}})
	if got := showAll(r.entries[1:]); got != "-1 a2" {
		t.Fatalf("the journal is %q, want %q", got, "-1 a2")
	}
	if got := showAll(request.body.(appendRequest).entries); got != "x1 y1" {
		t.Errorf("the old request has the changes %q now, want %q", got, "x1 y1")
	}

	// It is the same with the list of disks.
	r = newcomer()
	r.tick()
	list := r.takeRequests()[0].body.(diskList)
	r.receive(message{from: 2, to: 1, body: diskList{disks: []int64{0, 7, 0}}})
	if want := []int64{5, 7, 0}; !slices.Equal(r.disks, want) {
		t.Fatalf("the broker knows of the disks %v, want %v", r.disks, want)
	}
	if want := []int64{5, 0, 0}; !slices.Equal(list.disks, want) {
		t.Errorf("the old list is %v now, want %v", list.disks, want)
	}
}

// A broker says that something does not fit, and from where on the leader should
// try again. It may name a change that it has long confirmed, or even none at
// all, because it only names what it knows to count. The leader must not take
// that for an old answer, or it would wait for ever.
func TestTryingAgain(t *testing.T) {
	journal := []entry{{number: 1, term: 1}, {number: 2, term: 2}, {number: 3, term: 2}, {number: 4, term: 2}}
	r := rulesFor(1, []int32{2, 3}, 4, nobody, journal, func(int) int { return 0 })
	r.stand()
	r.receive(message{from: 2, to: 1, term: 5, body: voteAnswer{yes: true}})
	r.takeRequests()

	p := r.peer(3)
	for _, c := range []struct {
		answer appendAnswer
		next   int64 // the change that broker 3 is sent next
	}{
		{appendAnswer{fits: true, has: 1}, 2},
		{appendAnswer{fits: false, has: 3}, 4}, // an old one: that was before the leader went back to change 1
		{appendAnswer{fits: false, has: 0}, 2}, // it does not fit there either
		{appendAnswer{fits: true, has: 5}, 6},
	} {
		r.receive(message{from: 3, to: 1, term: 5, body: c.answer})
		if p.waiting || p.next != c.next {
			t.Errorf("after the answer %+v the leader sends change %d next (still waiting: %t), want change %d", c.answer, p.next, p.waiting, c.next)
		}
		r.takeRequests()
	}
}

// ---- old changes ----

// A broker with a checkpoint does not need what is in it any more. Its journal
// then begins somewhere in the middle, and everything goes on as before.
func TestForgettingOldChanges(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.add(1, "a", "b", "c", "d")
	c.deliver()
	c.pass(1)
	c.makeCheckpoint(1, 5)
	c.makeCheckpoint(2, 3)
	for id, want := range map[int32]string{1: "-1", 2: "-1 c1 d1", 3: "-1 -1 a1 b1 c1 d1"} {
		entries := c.broker(id).raft.entries
		if id == 3 {
			entries = append([]entry{{term: 1}}, entries[1:]...) // "change 0"
		}
		if got := showAll(entries); got != want {
			t.Errorf("broker %d still has the changes %q, want %q", id, got, want)
		}
	}

	// It does not matter who leads, and who was killed in between.
	c.add(1, "e")
	c.deliver()
	c.elect(2)
	c.add(2, "f")
	c.deliver()
	c.restart(1)
	c.elect(3)
	c.elect(1)
	c.add(1, "g")
	c.deliver()
	c.pass(1)
	for id := int32(1); id <= 3; id++ {
		c.expect(id, "-1 a1 b1 c1 d1 e1 -2 f2 -3 -4 g4", 11)
	}

	// To forget something twice makes no difference.
	r := c.broker(1).raft
	r.forget(5)
	r.forget(2)
	if first := r.entries[0].number; first != 5 {
		t.Errorf("the oldest change is number %d, want 5", first)
	}

	// The point of it all is to have the memory back.
	for range 1000 {
		r.add([]byte("h"))
	}
	r.forget(r.last())
	if room := cap(r.entries); room > 10 {
		t.Errorf("one change is left, and there is still memory for %d", room)
	}
}

// A broker was away for so long that the leader does not have the changes any more
// that it needs. The leader tells it so, and nothing else.
func TestABrokerThatIsTooFarBehind(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.add(1, "a")
	c.deliver()
	c.pass(1)
	c.kill(3)
	c.add(1, "b", "c")
	c.deliver()
	c.makeCheckpoint(1, 3) // it still has c, but not b, and that is what broker 3 needs
	c.start(3)

	requests := 0
	c.watch = func(m message) {
		if request, ok := m.body.(appendRequest); ok && m.to == 3 {
			requests++
			if len(request.entries) > 0 {
				t.Errorf("the leader sent %q, and that does not fit to what broker 3 has", showAll(request.entries))
			}
		}
	}
	c.pass(5 * electionTicks)
	c.expectRole(1, leading, 1)
	c.expectRole(3, following, 1)
	c.expect(3, "-1 a1", 0)
	if requests != 5*electionTicks {
		t.Errorf("the leader sent %d requests in %d ticks", requests, 5*electionTicks)
	}
	if !c.broker(1).raft.peer(3).lost || c.broker(1).raft.peer(2).lost {
		t.Errorf("the leader does not know which of the others is too far behind")
	}
	if !c.broker(3).raft.needsCopy || c.broker(2).raft.needsCopy {
		t.Errorf("the brokers themselves do not know which of them is too far behind")
	}
	c.watch = nil

	// Broker 3 waits for a copy, and then broker 1 dies. Broker 2 cannot do
	// anything without broker 3 now. But it has not forgotten anything yet, so it
	// can give broker 3 what it needs.
	c.kill(1)
	c.elect(2)
	c.pass(2)
	c.expect(3, "-1 a1 b1 c1 -2", 5)
	if c.broker(3).raft.needsCopy {
		t.Errorf("broker 3 has everything, and still wants a copy")
	}
}

// A broker that is too far behind gets a copy of everything that the leader has
// carried out. After that the journal goes on.
func TestACopy(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(3)
	c.add(3, "a")
	c.deliver()
	c.pass(1)
	c.cutOff(3)
	c.add(3, "x", "y", "z") // nobody is ever going to have these
	c.elect(1)
	c.add(1, "b", "c")
	c.deliver()
	c.pass(1)
	c.makeCheckpoint(1, 5)
	c.heal()
	c.pass(2)
	c.expect(3, "-1 a1 x1 y1 z1", 2)

	early := c.copyOf(1)
	c.add(1, "d")
	c.deliver()
	if !c.putCopy(3, early) {
		t.Fatal("broker 3 has no use for the copy")
	}
	c.expect(3, "-1 a1 -2 b2 c2", 5)
	c.pass(2)
	c.expect(3, "-1 a1 -2 b2 c2 d2", 6)

	// It is there after a restart, too, and the broker can lead with it.
	c.restart(3)
	c.elect(3)
	c.pass(1)
	for id := int32(1); id <= 3; id++ {
		c.expect(id, "-1 a1 -2 b2 c2 d2 -3", 7)
	}
}

// A copy takes a while. When it is there, the broker may not need it any more.
func TestWhichCopiesAreOfUse(t *testing.T) {
	journal := []entry{{number: 1, term: 1}, {number: 2, term: 1}, {number: 3, term: 2}, {number: 4, term: 2}}
	r := rulesFor(1, []int32{2, 3}, 4, nobody, journal, func(int) int { return 0 })
	r.committed = 2
	for _, c := range []struct {
		number, term int64
		want         bool
	}{
		{1, 1, false}, {2, 1, false}, // it has carried that out itself
		{3, 2, false}, {4, 2, false}, // it has that in its journal
		{3, 3, true}, {4, 3, true}, // it has something else there
		{5, 2, true}, {9, 4, true},
	} {
		if got := r.canUse(entry{number: c.number, term: c.term}); got != c.want {
			t.Errorf("a copy up to change %d of term %d: is it of use? %t, want %t", c.number, c.term, got, c.want)
		}
	}
}

// Broker 2 gets a copy, and has not heard yet of the term that it is from. In it
// is change 2 of term 2. Then broker 1 turns up, which still thinks that it leads
// in term 1, and that broker 2 has the same journal. If broker 2 followed it,
// broker 1 would think that its own change 2 counts. (The test that goes through
// every situation has found this.)
func TestACopyBringsItsTerm(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.pass(1)
	c.cutOff(1)
	c.elect(2)
	c.pass(1)
	c.expect(3, "-1 -2", 2)
	c.loseDisk(2)
	c.start(2)
	c.kill(3) // it could tell broker 2 what it has missed
	c.putCopy(2, c.copyOf(3))
	c.restart(2)
	c.heal()
	c.add(1, "x")
	c.pass(1)
	c.expect(1, "-1 x1", 1)
	c.expect(2, "-1 -2", 2)
	c.expectRole(1, following, 2)
}

// It can look as if a broker were too far behind, and it is not. Here broker 3
// has a change at the end of its journal that does not count. It asks the
// leader to go on after the last change that does as far as it knows, and the
// leader has forgotten that one.
func TestABrokerThatOnlySeemsToBeTooFarBehind(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(3)
	c.add(3, "a", "b")
	c.deliver()
	c.pass(1)
	c.cutOff(3)
	c.add(3, "x")
	c.elect(1)
	c.elect(1)   // the leader thinks that all have the change from its last term
	c.restart(3) // and broker 3 does not know any more what counts
	c.makeCheckpoint(1, 3)
	c.heal()
	c.watch = func(message) {
		if c.broker(1).raft.peer(3).lost {
			t.Errorf("the leader says that broker 3 is too far behind, and it is not")
		}
	}
	c.pass(1)
	if !c.broker(1).raft.tooFarBehind(c.broker(1).raft.peer(3)) {
		t.Errorf("this story does not show what it is meant to show")
	}
	c.pass(3)
	c.expect(3, "-1 a1 b1 -2 -3", 5)
}

// A request arrives that is about changes that this broker has forgotten. It
// does not know any more what they were, but it knows that they counted. So
// they are what the leader has, too.
func TestARequestAboutSomethingForgotten(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	old := message{from: 1, to: 2, term: 1, body: appendRequest{entries: []entry{{number: 1, term: 1}}}}
	c.add(1, "a", "b", "c")
	c.deliver()
	c.pass(1)
	c.makeCheckpoint(2, 3)
	r := c.broker(2).raft
	r.receive(old)
	if answer := r.takeAnswers()[0].body.(appendAnswer); answer != (appendAnswer{fits: true, has: 4}) {
		t.Errorf("the answer is %+v, want that it has 4 changes", answer)
	}
	c.expect(2, "-1 a1 b1 c1", 4)
}

// ---- empty disks ----

// This is why a broker with an empty disk may not just go on. Brokers 1 and 3
// have "a", so it counts, and a client was told that it is stored. Then broker 1
// dies, and broker 3 loses its disk. Now there is nobody left who knows about
// "a". If broker 3 voted for broker 2, the two of them would go on without it.
func TestNobodyLeadsWithoutWhatCounts(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.blocked[route{1, 2}] = true
	c.add(1, "a")
	c.deliver()
	c.expect(1, "-1 a1", 2)
	c.kill(1)
	c.loseDisk(3)
	c.start(3)
	c.heal()
	c.pass(20 * electionTicks)
	if leader := c.leader(); leader != nobody {
		t.Fatalf("broker %d leads, and it does not have everything that counts", leader)
	}

	// Broker 1 is back, and can lead with the vote of broker 2. Now broker 3 gets
	// everything, and then it is as good as the others.
	c.start(1)
	c.pass(5 * electionTicks)
	if leader := c.leader(); leader != 1 || c.broker(3).newcomer {
		t.Fatalf("broker %d leads, want broker 1. Broker 3 is a newcomer: %t", leader, c.broker(3).newcomer)
	}
	c.expect(3, showAll(c.broker(1).journal), int64(len(c.broker(1).journal)))
	c.kill(1)
	c.pass(5 * electionTicks)
	if leader := c.leader(); leader == nobody {
		t.Errorf("two brokers have everything, and nobody leads")
	}
}

// A newcomer gets every change, and says so. But that does not make them count,
// and it does not vote.
func TestANewcomer(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.pass(1)
	c.loseDisk(3)
	c.start(3)
	c.kill(2)
	c.add(1, "a", "b")
	c.deliver()
	c.pass(3)
	c.expect(1, "-1 a1 b1 -1", 1) // the last one is for the newcomer
	c.expect(3, "-1 a1 b1 -1", 1)

	r := c.broker(3).raft
	for _, trial := range []bool{true, false} {
		r.receive(message{from: 2, to: 3, term: 9, body: voteRequest{trial: trial, lastNumber: 9, lastTerm: 9}})
		if answer := r.takeAnswers()[0].body.(voteAnswer); answer.yes {
			t.Errorf("a newcomer votes for broker 2 (trial: %t)", trial)
		}
	}
	c.restart(3)
	for range 5 * electionTicks {
		c.tick(3)
	}
	c.expectRole(3, following, 1)
	if r := c.broker(3).raft; r.leader != nobody {
		t.Errorf("a newcomer has not heard anything for a long time, and thinks that broker %d leads", r.leader)
	}

	// With broker 2 there are two brokers that keep their promises.
	c.start(2)
	c.elect(1)
	c.pass(3)
	c.expect(3, "-1 a1 b1 -1 -2 -2", 6)
	if c.broker(3).newcomer {
		t.Errorf("broker 3 has everything, and is still a newcomer")
	}
}

// The newcomer gets the last change that it needs, and in the same request it
// hears that this one counts. It is still a newcomer until its disk has the
// change. Otherwise the power could go out in between.
func TestANewcomerWaitsForItsDisk(t *testing.T) {
	r := newRaft(3, []int32{1, 2}, remembered{votedFor: nobody, entries: []entry{{}}, disk: 7, newcomer: true}, func(int) int { return 0 })
	request := appendRequest{entries: []entry{{number: 1, term: 1}, {number: 2, term: 1}}, committed: 2, newcomer: 7, enough: 2}
	arrives := func(request appendRequest) (newcomer int64) {
		r.receive(message{from: 1, to: 3, term: 1, body: request})
		r.saved()
		return r.takeAnswers()[0].body.(appendAnswer).newcomer
	}
	if newcomer := arrives(request); newcomer != 7 || !r.newcomer {
		t.Errorf("the disk does not have change 2 yet, and the broker says that it is newcomer %d, want 7", newcomer)
	}
	other := request
	other.newcomer = 6
	if newcomer := arrives(other); newcomer != 7 {
		t.Errorf("a request for another disk arrived, and the broker says that it is newcomer %d, want 7", newcomer)
	}
	if newcomer := arrives(request); newcomer != 0 || r.newcomer {
		t.Errorf("the disk has everything, and the broker says that it is newcomer %d, want 0", newcomer)
	}
}

// Broker 3 loses its disk, is a newcomer, and gets over it. Then it loses the
// next one. What was enough for the first one is not enough now: it has promised
// more since.
func TestANewcomerAgain(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.loseDisk(3)
	c.start(3)
	c.pass(3)
	c.expect(3, "-1 -1", 2)
	c.blocked[route{1, 2}] = true
	c.add(1, "a") // it counts because broker 3 has it
	c.deliver()
	c.expect(1, "-1 -1 a1", 3)

	c.loseDisk(3)
	c.start(3)
	c.pass(3)
	if !c.broker(3).newcomer {
		t.Errorf("broker 2 does not have everything yet, and broker 3 is not a newcomer any more")
	}
	c.heal()
	c.pass(3)
	c.expect(3, "-1 -1 a1 -1", 4)
	if c.broker(3).newcomer {
		t.Errorf("broker 3 is still a newcomer")
	}
}

// An answer arrives late, and it was sent before the disk was lost. For a moment
// the leader thinks that broker 3 still has what it had. That does no harm, and
// the next answer puts it right.
func TestAnAnswerFromBeforeTheDiskWasLost(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.add(1, "a", "b")
	c.deliver()
	c.loseDisk(3)
	c.start(3)
	c.blocked[route{1, 2}] = true
	c.pass(1)
	leader := c.broker(1).raft
	c.arrive(message{from: 3, to: 1, term: 1, body: appendAnswer{fits: true, has: 3}})
	if p := leader.peer(3); p.newcomer != 0 || p.has != 3 {
		t.Fatalf("this story does not show what it is meant to show")
	}
	c.pass(2)
	if p := leader.peer(3); p.newcomer != c.broker(3).disk {
		t.Errorf("the leader does not know that broker 3 is a newcomer")
	}
	c.heal()
	c.pass(3)
	c.expect(3, showAll(c.broker(1).journal), int64(len(c.broker(1).journal)))
	if c.broker(3).newcomer {
		t.Errorf("broker 3 is still a newcomer")
	}
}

// A leader is only in touch with a newcomer. Nothing that it adds can count, so
// it stops.
func TestALeaderWithNobodyButANewcomer(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.pass(1)
	c.kill(2)
	c.loseDisk(3)
	c.start(3)
	c.pass(electionTicks / 2)
	c.expectRole(1, leading, 1)
	c.pass(electionTicks)
	if c.broker(1).raft.role == leading {
		t.Errorf("broker 1 still leads")
	}
}

// ---- the very first start ----

// newcomer returns the rules for broker 1 of three, with the empty disk 5.
func newcomer() *raft {
	disk := nothingYet()
	disk.disk, disk.newcomer = 5, true
	return newRaft(1, []int32{2, 3}, disk, func(int) int { return 0 })
}

// newcomers makes a cluster of brokers that all have empty disks.
func newcomers(t *testing.T, brokers int) *pretendCluster {
	c := newPretendCluster(t, brokers)
	for _, b := range c.brokers {
		c.loseDisk(b.id)
	}
	return c
}

// All brokers are started for the first time. As long as one of them is missing,
// the others wait. It could be the one that knows better.
func TestTheVeryFirstStart(t *testing.T) {
	for brokers := 2; brokers <= 5; brokers++ {
		c := newcomers(t, brokers)
		for _, b := range c.brokers[1:] {
			c.start(b.id)
		}
		c.pass(5 * electionTicks)
		for _, b := range c.brokers[1:] {
			if !b.newcomer || b.term != 0 {
				t.Errorf("%d of %d brokers are there, and broker %d has begun (term %d)", brokers-1, brokers, b.id, b.term)
			}
		}
		c.start(1)
		c.pass(5 * electionTicks)
		if c.leader() == nobody {
			t.Fatalf("all %d brokers are there, and nobody leads", brokers)
		}
		for _, b := range c.brokers {
			if b.newcomer {
				t.Errorf("broker %d of %d is still a newcomer", b.id, brokers)
			}
		}
	}
}

// Two brokers have lost their disks, and the third one was cut off. It has heard
// of an election. That is all it knows, and it is enough: this is not the first
// start.
func TestSomebodyKnowsBetter(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	c.add(1, "a")
	c.deliver()
	c.loseDisk(1)
	c.loseDisk(2)
	c.cutOff(3)
	c.start(1)
	c.start(2)
	c.pass(5 * electionTicks)
	c.heal()
	c.pass(20 * electionTicks)
	if leader := c.leader(); leader != nobody {
		t.Errorf("broker %d leads, and it does not have everything that counts", leader)
	}

	// Somebody can also know better because it has heard of an election just now,
	// or because the file with its vote is gone, but not its journal. Then it tells
	// nobody that this is the first start, and does not believe it when others do.
	hears, finds := newcomer(), newcomer()
	hears.receive(message{from: 2, to: 1, term: 3, body: voteAnswer{}})
	finds.entries = append(finds.entries, entry{number: 1, term: 1})
	for _, r := range []*raft{hears, finds} {
		r.tick()
		if len(r.takeRequests()) != 0 {
			t.Errorf("a broker that knows better sends a list of disks")
		}
		for _, from := range []int32{2, 3} {
			r.receive(message{from: from, to: 1, body: diskList{disks: []int64{5, 6, 7}}})
		}
		if !r.newcomer {
			t.Errorf("a broker that knows better thinks that this is the very first start")
		}
	}
}

// All others wait for the last broker. When it is there, nobody is in a hurry.
// Otherwise all of them would stand for election at the same moment, and split the
// votes.
func TestNobodyIsInAHurryAtTheVeryFirstStart(t *testing.T) {
	r := newcomer()
	for range 5 * electionTicks {
		r.tick()
	}
	for _, from := range []int32{2, 3} {
		r.receive(message{from: from, to: 1, body: diskList{disks: []int64{5, 6, 7}}})
	}
	r.tick()
	if r.newcomer || r.role != following {
		t.Errorf("after the last broker has come, this one is a newcomer: %t, and has the role %d, want that it waits a little", r.newcomer, r.role)
	}
}

// Broker 1 has an empty disk, and asks around. Broker 2 has not seen anything
// yet. After that it hears of an election. Broker 3 was there in that election,
// and now it loses its disk, so it has not seen anything either. If broker 1 only
// counted who says so, it would think that this is the very first start. (The
// test that goes through every situation has found this.)
func TestListsFromDifferentMoments(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.cutOff(2)
	c.elect(1)
	c.loseDisk(1)
	c.start(1)
	c.heal()
	c.blocked[route{3, 1}] = true
	c.blocked[route{3, 2}] = true
	c.tick(2)
	c.tick(1)
	c.deliver()
	c.tick(2)
	c.deliver()
	if disks := c.broker(1).raft.peer(2).disks; disks[0] != c.broker(1).disk || disks[1] != c.broker(2).disk {
		t.Fatalf("broker 1 has the list %v from broker 2, and this story does not show what it is meant to show", disks)
	}

	c.broker(2).raft.hearOf(1)
	c.work(c.broker(2), never)
	c.loseDisk(3)
	c.start(3)
	c.heal()
	c.cutOff(2)
	for range 5 {
		c.tick(1)
		c.tick(3)
		c.deliver()
	}
	if !c.broker(1).newcomer || !c.broker(3).newcomer {
		t.Errorf("there was an election, and a broker thinks that this is the very first start")
	}
}

// ---- which changes count ----

func TestMostOfTheBrokersHaveToHaveIt(t *testing.T) {
	for _, c := range []struct{ brokers, answers int }{{1, 0}, {2, 1}, {3, 1}, {4, 2}, {5, 2}, {6, 3}, {7, 3}} {
		cluster := newPretendCluster(t, c.brokers)
		cluster.elect(1)
		cluster.add(1, "a")
		for i := range c.brokers - 1 {
			want := int64(1)
			if i >= c.answers {
				want = 2
			}
			if got := cluster.broker(1).raft.committed; got != want {
				t.Errorf("%d brokers, and %d of the others have the change: %d changes count, want %d", c.brokers, i, got, want)
			}
			request := cluster.underWay[0]
			cluster.underWay = cluster.underWay[1:]
			cluster.arrive(request)
			cluster.arrive(cluster.underWay[len(cluster.underWay)-1])
			cluster.underWay = cluster.underWay[:len(cluster.underWay)-1]
		}
		if got := cluster.broker(1).raft.committed; got != 2 {
			t.Errorf("%d brokers, and all have the change: %d changes count, want 2", c.brokers, got)
		}
	}
}

// The leader's own copy counts only when it is on its disk. Until then the
// others have to do it without the leader.
func TestTheLeadersOwnDisk(t *testing.T) {
	c := newPretendCluster(t, 3)
	c.elect(1)
	r := c.broker(1).raft
	r.add([]byte("a"))
	r.takeRequests()
	r.receive(message{from: 2, to: 1, term: 1, body: appendAnswer{fits: true, has: 2}})
	if r.committed != 1 {
		t.Errorf("one broker has the change on its disk, and it counts")
	}
	r.saved()
	if r.committed != 2 {
		t.Errorf("two of three brokers have the change on their disks, and it does not count")
	}

	r.add([]byte("b"))
	for _, from := range []int32{2, 3} {
		r.receive(message{from: from, to: 1, term: 1, body: appendAnswer{fits: true, has: 3}})
	}
	if r.committed != 3 {
		t.Errorf("the two others have the change on their disks, and it does not count")
	}
}

// Figure 8 of the Raft paper. A change from an earlier term is on most of the
// disks, and still does not count. A broker with a change from a later term in
// that place can win the next election, and replace it.
func TestAChangeFromAnEarlierTerm(t *testing.T) {
	for _, moreIsCopied := range []bool{false, true} {
		c := newPretendCluster(t, 5)
		c.maxAppend = 1 // one change at a time
		for _, b := range c.brokers {
			b.raft.maxAppend = 1
		}
		c.elect(1)
		c.pass(1)

		// Broker 1 leads in term 2, too. It is killed before anyone gets its
		// change.
		c.restart(1)
		c.stand(1)
		c.deliverVotes()
		c.expectRole(1, leading, 2)
		c.kill(1)
		c.expect(1, "-1 -2", 1)

		// The same happens to broker 5 in term 3.
		c.stand(5)
		c.deliverVotes()
		c.expectRole(5, leading, 3)
		c.kill(5)
		c.expect(5, "-1 -3", 1)

		// Broker 1 leads again, in term 4. Brokers 3 and 4 get the change from
		// term 2, so now three of the five have it. It does not count.
		c.start(1)
		c.stand(1) // in term 3 the others have voted already
		c.stand(1)
		c.deliverVotes()
		c.expectRole(1, leading, 4)
		c.giveOne(1, 3)
		c.giveOne(1, 4)
		c.expect(3, "-1 -2", 1)
		c.expect(4, "-1 -2", 1)
		c.expect(1, "-1 -2 -4", 0) // after its restart it does not know about any change that it counts

		if moreIsCopied {
			// The change from term 4 gets to three of the five. Now both count.
			c.giveOne(1, 3)
			c.giveOne(1, 4)
			c.expect(1, "-1 -2 -4", 3)
		}
		c.kill(1)

		// Broker 5 is back, and has a change from term 3.
		c.start(5)
		c.stand(5) // in term 4 the others have voted already
		c.stand(5)
		c.deliver()
		c.pass(1)
		if moreIsCopied {
			c.expectRole(5, standing, 5) // only broker 2 votes for it
			c.pass(3 * electionTicks)
			c.expect(5, showAll(c.counted), 4)
		} else {
			c.expectRole(5, leading, 5) // it wins, and the change from term 2 is gone
			c.expect(2, "-1 -3 -5", 3)
			c.expect(3, "-1 -3 -5", 3)
		}
	}
}

func (c *pretendCluster) restart(id int32) {
	c.kill(id)
	c.start(id)
}

// deliverVotes lets the messages of an election arrive. All others get lost.
func (c *pretendCluster) deliverVotes() {
	for len(c.underWay) > 0 {
		m := c.underWay[0]
		c.underWay = c.underWay[1:]
		switch m.body.(type) {
		case voteRequest, voteAnswer:
			c.arrive(m)
		}
	}
}

// giveOne lets a broker get one more change from the leader, and lets the
// leader know that. All other messages get lost.
func (c *pretendCluster) giveOne(leader, to int32) {
	had := len(c.broker(to).journal)
	for c.tick(leader); len(c.broker(to).journal) == had; {
		m := c.underWay[0]
		c.underWay = c.underWay[1:]
		if m.from == to || m.to == to {
			c.arrive(m)
		}
	}
	answer := c.underWay[len(c.underWay)-1]
	c.arrive(answer)
	c.underWay = nil
}

// The leader says how many changes count. A broker may have more in its
// journal than what it was just told, and nobody has said that this is right.
func TestWhatNobodyVouchedForDoesNotCount(t *testing.T) {
	journal := []entry{{number: 1, term: 1}, {number: 2, term: 1, change: []byte("x")}, {number: 3, term: 1, change: []byte("y")}}
	r := rulesFor(1, []int32{2, 3}, 2, nobody, journal, func(int) int { return 0 })
	r.receive(message{from: 2, to: 1, term: 2, body: appendRequest{after: 1, afterTerm: 1, committed: 3}})
	if r.committed != 1 {
		t.Errorf("%d changes count, want 1", r.committed)
	}
	if answer := r.takeAnswers()[0].body.(appendAnswer); answer != (appendAnswer{fits: true, has: 1}) {
		t.Errorf("the broker said %+v, want that it has 1 change", answer)
	}
	// And what counts once, counts for good.
	r.receive(message{from: 2, to: 1, term: 2, body: appendRequest{after: 1, afterTerm: 1, committed: 0}})
	if r.committed != 1 {
		t.Errorf("after an older request %d changes count, want 1", r.committed)
	}
}

func TestEveryChangeIsReturnedOnce(t *testing.T) {
	c := newPretendCluster(t, 1)
	c.elect(1)
	r := c.broker(1).raft
	for _, want := range []string{"a1", "b1 c1", ""} {
		for _, change := range strings.Fields(strings.ReplaceAll(want, "1", "")) {
			r.add([]byte(change))
		}
		r.saved()
		if got := showAll(r.takeCommitted()); got != want {
			t.Errorf("got the changes %q, want %q", got, want)
		}
	}
}

// ---- what must never happen ----

func TestMessagesFromStrangers(t *testing.T) {
	r := rulesFor(1, []int32{2, 3}, 1, nobody, nil, func(int) int { return 0 })
	r.receive(message{from: 4, to: 1, term: 9, body: voteRequest{}})
	if r.term != 1 || len(r.takeAnswers()) != 0 {
		t.Errorf("a broker that nobody knows began term %d, and got an answer", r.term)
	}

	// This one is known, but it does not know how many brokers there are.
	r = newcomer()
	for _, disks := range [][]int64{nil, {5}, {5, 6}, {5, 6, 7, 8}} {
		r.receive(message{from: 3, to: 1, body: diskList{disks: disks}})
	}
	if !slices.Equal(r.disks, []int64{5, 0, 0}) {
		t.Errorf("the broker has learned of the disks %v from lists that are too short or too long", r.disks)
	}
}

// If the rules were ever broken, going on would only make it worse. So the
// broker stops.
func TestStoppingWhenTheRulesAreBroken(t *testing.T) {
	expectPanic := func(what, want string, do func()) {
		t.Helper()
		defer func() {
			t.Helper()
			if got := fmt.Sprint(recover()); got != want {
				t.Errorf("%s: got %q, want %q", what, got, want)
			}
		}()
		do()
	}

	c := newPretendCluster(t, 3)
	c.elect(1)
	r := c.broker(1).raft
	expectPanic("a second leader in the same term", "brokers 1 and 2 both lead in term 1", func() {
		r.receive(message{from: 2, to: 1, term: 1, body: appendRequest{}})
	})

	r = c.broker(2).raft
	c.pass(1)
	if r.committed != 1 {
		t.Fatalf("%d changes count, want 1", r.committed)
	}
	expectPanic("another change in the place of one that counts", "broker 2 is to replace change 1, and everything up to 1 counts", func() {
		r.receive(message{from: 3, to: 2, term: 7, body: appendRequest{entries: []entry{{number: 1, term: 6}}}})
	})
}
