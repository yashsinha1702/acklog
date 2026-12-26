package main

import (
	"flag"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

var (
	raftGames     = flag.Int64("raft-games", 1000, "how many games TestRaftGames plays")
	raftFirstGame = flag.Int64("raft-first-game", 1, "the number of the first game; every game goes the same way each time")
)

// Random games. Clients add changes, and everything that can go wrong does:
// messages get lost, come late, twice or in another order, connections break in
// one direction or in both, clocks run at different speeds, brokers are killed
// between any two steps of their work, and disks are lost. Now and then a broker
// makes a checkpoint, and forgets old changes. One that is too far behind then
// gets a copy, and a lot can happen before it has it.
//
// The cluster checks after every step that Raft keeps its promises. When a game
// is over, everything is repaired. Then the brokers have to find one leader,
// have the same journal, and take new changes. Only if so many disks are lost
// that most of the brokers are newcomers, it can be that nobody can lead any more.
// That is better than to go on without something that counts.
//
// If a game goes wrong, it can be played again:
//
//	go test -run TestRaftGames . -raft-first-game 123 -raft-games 1
func TestRaftGames(t *testing.T) {
	totals := make(map[string]int)
	for seed := *raftFirstGame; seed < *raftFirstGame+*raftGames; seed++ {
		g := newRaftGame(t, seed)
		g.play(400)
		g.finish()
		g.addTo(totals)
	}
	for _, what := range slices.Sorted(maps.Keys(totals)) {
		t.Logf("%-60s %9d", what, totals[what])
		enough := int(*raftGames) / 2
		if strings.HasSuffix(what, "in the end") || strings.HasPrefix(what, "copy") {
			enough /= 100 // it can only happen once in a game, or a lot has to happen first
		}
		if *raftGames >= 1000 && totals[what] < enough {
			t.Errorf("%q came up only %d times in %d games", what, totals[what], *raftGames)
		}
	}
}

type raftGame struct {
	*pretendCluster
	seed   int64
	dice   *rand.Rand
	late   []message         // copies of old messages, which are going to turn up again
	copies map[int32][]entry // the copies that brokers are going to get
	counts map[string]int
	added  int // how many changes the clients have added

	// What is different in every game.
	troubles []func(*pretendBroker) // what can happen in a round; what is likely is in here many times
	clocks   []int                  // how fast the clock of each broker runs, in percent
	network  int                    // how many of the messages arrive in a round, in percent
	deadly   int                    // how often a broker is killed while it works, in 1,000 times
	polite   bool                   // whether brokers ask before they stand for election
	careless bool                   // whether the disks of most of the brokers may be lost
	copying  int                    // how long it takes until a copy arrives
}

func newRaftGame(t testing.TB, seed int64) *raftGame {
	dice := rand.New(rand.NewSource(seed))
	oneOf := func(numbers ...int) int { return numbers[dice.Intn(len(numbers))] }

	g := &raftGame{
		pretendCluster: newPretendCluster(t, oneOf(3, 3, 3, 3, 5, 5, 5, 4, 2, 1)),
		seed:           seed,
		dice:           dice,
		copies:         make(map[int32][]entry),
		counts:         make(map[string]int),
		network:        oneOf(30, 60, 100, 150),
		deadly:         oneOf(0, 2, 5, 20),
		polite:         oneOf(0, 1) == 1,
		careless:       oneOf(0, 0, 0, 0, 1) == 1,
		copying:        oneOf(2, 10),
	}
	g.random = dice.Intn
	g.maxAppend = oneOf(1, 50, 1000) // from one change at a time to all at once
	for _, b := range g.brokers {
		g.start(b.id)
		g.clocks = append(g.clocks, oneOf(100, 100, 50, 10))
	}

	// Some games have a bad network, in others brokers are killed all the time,
	// and so on. That gets the brokers into more different situations than a
	// little of everything in every game.
	likely := func(times int, trouble func(*pretendBroker)) {
		g.troubles = append(g.troubles, slices.Repeat([]func(*pretendBroker){trouble}, times)...)
	}
	likely(40, g.clientAdds)
	likely(oneOf(2, 10), g.startAll)
	likely(10, g.repairConnections)
	likely(2*oneOf(0, 1, 1, 3), g.breakConnections)
	likely(3*oneOf(0, 1, 1, 3), g.losePatience)
	likely(6*oneOf(0, 1, 1, 3), g.takeOver)
	likely(3*oneOf(0, 1, 1, 3), g.killOne)
	likely(3*oneOf(0, 0, 1), g.giveUp)
	likely(10*oneOf(0, 1, 1, 3), g.forgetSomething)
	likely(oneOf(0, 1, 1, 3), g.loseOneDisk)
	likely(30, g.giveCopies)
	likely(10*oneOf(0, 1, 1, 3), g.loseMessage)
	likely(5*oneOf(0, 1, 1, 3), g.copyMessages)
	return g
}

// play plays some rounds. In each of them a little time passes, some of the
// messages arrive, and something else happens.
func (g *raftGame) play(rounds int) {
	g.note("game %d with %d brokers", g.seed, len(g.brokers))
	for range rounds {
		if g.leader() != nobody {
			g.happens("round with a leader")
		}
		for _, b := range g.brokers {
			g.tick(b)
		}
		for range len(g.underWay) * g.network / 100 {
			g.messagesArrive()
		}
		g.lateMessages()
		trouble := g.troubles[g.dice.Intn(len(g.troubles))]
		trouble(g.brokers[g.dice.Intn(len(g.brokers))])
	}
}

func (g *raftGame) happens(what string) {
	g.counts[what]++
}

// workWithBadLuck lets a broker do its work. Now and then it is killed on the
// way.
func (g *raftGame) workWithBadLuck(b *pretendBroker) {
	killAfter := never
	if g.dice.Intn(1000) < g.deadly {
		killAfter = g.dice.Intn(workSteps)
		g.happens(fmt.Sprintf("broker killed after %d steps of work", killAfter))
	}
	g.work(b, killAfter)
	if b.raft != nil && b.raft.role == leading && g.leader() != b.id {
		g.happens("an old leader did something, and there is a new one")
	}
}

func (g *raftGame) tick(b *pretendBroker) {
	if b.raft != nil && g.dice.Intn(100) < g.clocks[b.id-1] {
		g.note("broker %d: tick", b.id)
		b.raft.tick()
		g.workWithBadLuck(b)
	}
}

// messagesArrive lets one message arrive. Sometimes others for the same broker
// come right after it, and the broker does the work for all of them at once.
func (g *raftGame) messagesArrive() {
	if len(g.underWay) == 0 {
		return
	}
	m := g.takeMessage()
	b := g.broker(m.to)
	if b.raft == nil || g.blocked[route{m.from, m.to}] {
		return
	}
	g.happens("message arrived")
	g.note("%v", m)
	b.raft.receive(m)
	for range g.dice.Intn(4) {
		if len(g.underWay) == 0 {
			break
		}
		m := g.takeMessage()
		if m.to != b.id || g.blocked[route{m.from, m.to}] {
			g.underWay = append(g.underWay, m)
			continue
		}
		g.happens("message arrived before the work was done")
		g.note("and %v", m)
		b.raft.receive(m)
	}
	g.workWithBadLuck(b)
}

// takeMessage takes one of the messages that are under way, whether it is the
// oldest or not.
func (g *raftGame) takeMessage() message {
	i, last := g.dice.Intn(len(g.underWay)), len(g.underWay)-1
	m := g.underWay[i]
	g.underWay[i] = g.underWay[last]
	g.underWay = g.underWay[:last]
	return m
}

// lateMessages lets some of the copies turn up that copyMessages has made. That
// is most likely at a bad moment: when the broker that gets one stands for
// election or leads, and the message is about an earlier term.
func (g *raftGame) lateMessages() {
	g.late = slices.DeleteFunc(g.late, func(m message) bool {
		chance := 2
		if r := g.broker(m.to).raft; r != nil && r.role >= standing && m.term < r.term {
			chance = 20
		}
		if g.dice.Intn(100) >= chance {
			return false
		}
		g.happens("old message turned up")
		g.note("on its way again: %v", m)
		g.underWay = append(g.underWay, m)
		return true
	})
}

// ---- what can happen in a round ----

// clientAdds adds up to three changes, on a broker that thinks that it leads.
// Sometimes it sends them to the others at once, and its own disk gets them later,
// with whatever comes next. (The rules allow that. The journal always waits.)
func (g *raftGame) clientAdds(*pretendBroker) {
	b := g.leadingOne()
	if b == nil {
		return
	}
	for range 1 + g.dice.Intn(3) {
		g.added++
		change := fmt.Sprintf("%d/", g.added)
		number, _ := b.raft.add([]byte(change))
		g.note("broker %d adds %s as change %d", b.id, change, number)
	}
	if g.dice.Intn(3) == 0 {
		g.happens("disk has to wait")
		g.note("  and does not wait for its disk")
		g.send(b.raft.takeRequests())
		return
	}
	g.workWithBadLuck(b)
}

func (g *raftGame) startAll(*pretendBroker) {
	for _, b := range g.brokers {
		if b.raft == nil {
			g.happens("broker started again")
			g.note("broker %d is started", b.id)
			g.start(b.id)
		}
	}
}

func (g *raftGame) repairConnections(*pretendBroker) {
	g.happens("connections repaired")
	g.note("all connections are fine")
	g.heal()
}

// breakConnections cuts off one broker, or lets some of the routes lose every
// message. A route has one direction, so it can be that broker 1 hears broker 2,
// and broker 2 does not hear broker 1.
func (g *raftGame) breakConnections(b *pretendBroker) {
	if g.dice.Intn(2) == 0 {
		b = g.victim(b)
		g.happens("broker cut off")
		g.note("broker %d is cut off", b.id)
		g.cutOff(b.id)
		return
	}
	for range g.dice.Intn(4) {
		from, to := g.brokers[g.dice.Intn(len(g.brokers))].id, g.brokers[g.dice.Intn(len(g.brokers))].id
		g.happens("route blocked")
		g.note("nothing gets from %d to %d", from, to)
		g.blocked[route{from, to}] = true
	}
}

// losePatience lets a broker want to lead, whether or not there is a leader.
func (g *raftGame) losePatience(b *pretendBroker) {
	if !b.mayStand() {
		return
	}
	if g.polite {
		g.happens("broker asked for votes")
		g.note("broker %d asks for votes", b.id)
		b.raft.ask()
	} else {
		g.happens("broker stood without asking")
		g.note("broker %d stands for election", b.id)
		b.raft.stand()
	}
	g.workWithBadLuck(b)
}

// takeOver cuts off a leader, and lets another broker stand for election. That
// often gives a new leader while the old one still thinks that it leads.
func (g *raftGame) takeOver(b *pretendBroker) {
	leader := g.leadingOne()
	if leader == nil || leader == b || !b.mayStand() {
		return
	}
	g.happens("leader cut off, and another one stood")
	g.note("broker %d is cut off, and broker %d stands for election", leader.id, b.id)
	g.cutOff(leader.id)
	b.raft.stand()
	g.workWithBadLuck(b)
}

// giveUp lets a leader stop, although nothing is wrong as far as the rules know.
func (g *raftGame) giveUp(*pretendBroker) {
	if leader := g.leadingOne(); leader != nil {
		g.happens("leader gave up")
		g.note("broker %d gives up the lead", leader.id)
		leader.raft.giveUp()
		g.workWithBadLuck(leader)
	}
}

func (g *raftGame) killOne(b *pretendBroker) {
	if b = g.victim(b); b.raft != nil {
		g.happens("broker killed at rest")
		g.note("broker %d is killed", b.id)
		g.kill(b.id)
	}
}

// forgetSomething lets a broker make a checkpoint, and forget a part of what is
// in it, or all of that.
func (g *raftGame) forgetSomething(b *pretendBroker) {
	if b.raft == nil || b.carriedOut == b.oldest {
		return
	}
	oldest := b.carriedOut
	if g.dice.Intn(2) == 0 {
		oldest = b.oldest + g.dice.Int63n(b.carriedOut-b.oldest+1)
	}
	g.happens("checkpoint made")
	g.note("broker %d makes a checkpoint after change %d, and forgets what comes before change %d", b.id, b.carriedOut, oldest)
	g.makeCheckpoint(b.id, oldest)
}

// loseOneDisk takes the disk of a broker away. Not everybody may lose what they
// know: one other broker at least has to have heard of an election. Otherwise
// this would look like the very first start, and there is no way to tell.
func (g *raftGame) loseOneDisk(b *pretendBroker) {
	b = g.victim(b)
	know, somebodyKnows := 0, false
	for _, other := range g.brokers {
		if other != b {
			if !other.newcomer {
				know++
			}
			somebodyKnows = somebodyKnows || other.term > 0
		}
	}
	if !somebodyKnows || know <= len(g.brokers)/2 && !b.newcomer && !g.careless {
		return
	}
	g.happens("disk lost")
	if b.newcomer {
		g.happens("disk of a newcomer lost")
	}
	g.note("broker %d is killed, and its disk is gone", b.id)
	g.loseDisk(b.id)
}

// giveCopies looks after the brokers that need a copy. One is taken from a broker
// that thinks that it leads, and it arrives a little or a lot later. By then the
// broker may have got on by itself, or somebody else leads, or it was killed.
func (g *raftGame) giveCopies(*pretendBroker) {
	for _, b := range g.brokers {
		if b.raft == nil {
			continue
		}
		if journal := g.copies[b.id]; journal != nil && g.dice.Intn(g.copying) == 0 {
			delete(g.copies, b.id)
			g.note("broker %d gets a copy up to change %d", b.id, len(journal))
			switch {
			case !g.putCopy(b.id, journal):
				g.happens("copy arrived that was of no use any more")
			case b.raft.leader != g.leader():
				g.happens("copy arrived, and there was another leader by now")
			default:
				g.happens("copy arrived")
			}
		}
		if from := g.leadingOne(); from != nil && from.carriedOut > 0 && b.raft.needsCopy && g.copies[b.id] == nil {
			g.note("broker %d makes a copy up to change %d for broker %d", from.id, from.carriedOut, b.id)
			g.copies[b.id] = g.copyOf(from.id)
		}
	}
}

func (g *raftGame) loseMessage(*pretendBroker) {
	if len(g.underWay) > 0 {
		g.happens("message lost")
		g.note("lost: %v", g.takeMessage())
	}
}

// copyMessages makes copies of all messages that are under way. They are going
// to turn up again, a little or a lot later.
func (g *raftGame) copyMessages(*pretendBroker) {
	g.late = append(g.late, g.underWay...)
}

// leadingOne returns one of the brokers that think that they lead. There can be
// more than one, because an old leader does not notice right away that it is
// over. If there is none, it returns nil.
func (g *raftGame) leadingOne() *pretendBroker {
	var leaders []*pretendBroker
	for _, b := range g.brokers {
		if b.raft != nil && b.raft.role == leading {
			leaders = append(leaders, b)
		}
	}
	if len(leaders) == 0 {
		return nil
	}
	return leaders[g.dice.Intn(len(leaders))]
}

// victim is who some trouble hits: this broker, or half of the time a leader.
func (g *raftGame) victim(b *pretendBroker) *pretendBroker {
	if leader := g.leadingOne(); leader != nil && g.dice.Intn(2) == 0 {
		return leader
	}
	return b
}

// ---- the end of a game ----

// finish repairs everything, and checks that the brokers get along again.
func (g *raftGame) finish() {
	g.note("everything is repaired")
	g.heal()
	g.startAll(nil)
	know := 0
	for _, b := range g.brokers {
		if !b.newcomer {
			know++
		}
	}
	g.pass(20 * electionTicks)

	leader := g.leader()
	if leader == nobody && know <= len(g.brokers)/2 {
		g.happens("too many disks lost in the end")
		return
	}
	if leader == nobody {
		g.failf("game %d: a long time after everything was repaired there is no leader", g.seed)
	}
	for _, b := range g.brokers {
		if p := g.broker(leader).raft.peer(b.id); p != nil && (p.lost != b.raft.needsCopy || (p.newcomer == b.disk) != b.newcomer) {
			g.failf("game %d: the leader thinks that broker %d needs a copy: %t, and that it is a newcomer with disk %d", g.seed, b.id, p.lost, p.newcomer)
		}
		if b.raft.needsCopy {
			g.happens("broker too far behind in the end")
			if !g.putCopy(b.id, g.copyOf(leader)) {
				g.failf("game %d: broker %d is too far behind, and a copy is of no use to it", g.seed, b.id)
			}
		}
	}
	g.pass(3)

	g.add(leader, "last/")
	g.deliver()
	g.pass(1)
	journal := showAll(g.broker(leader).journal)
	for _, b := range g.brokers {
		if showAll(b.journal) != journal || b.carriedOut != int64(len(b.journal)) {
			g.failf("game %d: in the end broker %d has not carried out what is in the journal of the leader, broker %d", g.seed, b.id, leader)
		}
		if b.raft.leader != leader {
			g.failf("game %d: in the end broker %d thinks that broker %d leads, and it is broker %d", g.seed, b.id, b.raft.leader, leader)
		}
		if b.newcomer {
			g.failf("game %d: in the end broker %d is still a newcomer", g.seed, b.id)
		}
	}
}

// mayStand says whether a broker can stand for election.
func (b *pretendBroker) mayStand() bool {
	return b.raft != nil && b.raft.role != leading && !b.raft.newcomer
}

// addTo adds up what has happened in this game and in others.
func (g *raftGame) addTo(totals map[string]int) {
	for what, count := range g.counts {
		totals[what] += count
	}
	seen := make(map[string]bool)
	for _, e := range g.counted {
		if len(e.change) > 0 && seen[string(e.change)] {
			g.failf("game %d: the change %s counts twice", g.seed, e.change)
		}
		seen[string(e.change)] = true
	}
	delete(seen, "")
	totals["change added"] += g.added
	totals["change that counts"] += len(seen)
	totals["change that was lost before it counted"] += g.added + 1 - len(seen)
	totals["change replaced on a disk"] += g.replaced
	totals["change forgotten"] += g.forgotten
	totals["election won"] += len(g.leaders)
}

// ---- broken networks ----

// A connection can break in one direction only: broker 1 still hears broker 2,
// and broker 2 does not hear broker 1 any more. Three brokers have six routes
// between them, so there are 64 ways in which some are broken. This test tries
// all of them, with each of the brokers as the leader before it happens.
//
// Two of three are enough. So if there are two brokers that hear each other,
// changes have to count, and one leader has to stay the leader. If there are
// not, nobody may go on as if it still led.
func TestEveryBrokenNetworkOfThree(t *testing.T) {
	var routes []route
	for from := int32(1); from <= 3; from++ {
		for to := int32(1); to <= 3; to++ {
			if from != to {
				routes = append(routes, route{from, to})
			}
		}
	}
	for network := range 1 << len(routes) {
		for before := int32(1); before <= 3; before++ {
			c := newPretendCluster(t, 3)
			c.elect(before)
			for i, r := range routes {
				if network&(1<<i) != 0 {
					c.blocked[r] = true
				}
			}
			c.note("broker %d led, and then these routes broke: %v", before, c.blocked)
			c.liveWithIt()
		}
	}
}

// Five brokers have 20 routes, and there are a million ways to break them. This
// test tries some.
func TestBrokenNetworksOfFive(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	enough := 0
	for range 1000 {
		c := newPretendCluster(t, 5)
		c.random = random.Intn
		c.elect(int32(1 + random.Intn(5)))
		broken := random.Intn(60) // percent
		for from := int32(1); from <= 5; from++ {
			for to := int32(1); to <= 5; to++ {
				if from != to && random.Intn(100) < broken {
					c.blocked[route{from, to}] = true
				}
			}
		}
		c.note("these routes broke: %v", c.blocked)
		if c.liveWithIt() {
			enough++
		}
	}
	if enough < 300 || enough > 900 {
		t.Errorf("in %d of 1000 networks most of the brokers heard each other, too few or too many for this test to mean much", enough)
	}
}

// liveWithIt checks that the brokers get along with the network as it is. It
// returns whether most of them hear each other.
func (c *pretendCluster) liveWithIt() bool {
	c.t.Helper()
	c.pass(10 * electionTicks)
	leader := c.leader()

	if !c.mostHearEachOther() {
		// Maybe there is a leader that is in touch with enough others, even if
		// those do not hear each other. But then it has to get something done.
		if leader == nobody {
			return false
		}
	} else if leader == nobody {
		c.failf("most of the brokers hear each other, and there is no leader")
	}

	term := c.broker(leader).raft.term
	c.add(leader, "a")
	c.pass(2)
	if r := c.broker(leader).raft; r.committed != r.last() {
		c.failf("broker %d leads, and a new change does not count", leader)
	}
	c.pass(20 * electionTicks)
	if r := c.broker(leader).raft; r.role != leading || r.term != term {
		c.failf("broker %d led in term %d, and did not stay the leader", leader, term)
	}
	return c.mostHearEachOther()
}

// mostHearEachOther returns whether there is a group of most of the brokers in
// which everyone hears everyone.
func (c *pretendCluster) mostHearEachOther() bool {
	var grow func(group []int32, next int32) bool
	grow = func(group []int32, next int32) bool {
		if len(group) > len(c.brokers)/2 {
			return true
		}
		for id := next; id <= int32(len(c.brokers)); id++ {
			hearsAll := true
			for _, other := range group {
				hearsAll = hearsAll && !c.blocked[route{id, other}] && !c.blocked[route{other, id}]
			}
			if hearsAll && grow(append(group, id), id+1) {
				return true
			}
		}
		return false
	}
	return grow(nil, 1)
}
