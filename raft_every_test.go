package main

import (
	"flag"
	"fmt"
	"hash/maphash"
	"slices"
	"strings"
	"testing"
)

// The games in raft_game_test.go find what they stumble over. This file leaves
// nothing to chance. It visits every situation that three brokers can get into
// until a certain number of elections, and checks in each of them that Raft
// keeps its promises.
//
// # What can happen
//
//   - A broker stands for election, even if there is a leader. In raft.go it
//     asks the others first, but that only makes elections rarer.
//   - The leader adds a change. It writes it to its disk, or it only sends it to
//     the others, and leaves its own disk for later.
//   - A broker hears something that another one has said, in any term.
//   - A broker is killed and started again: at rest, or in the middle of its
//     work.
//   - In some of the runs: a broker makes a checkpoint, and forgets everything
//     in its journal that it knows to count.
//
// Each time the real code in raft.go decides what comes of it. The test begins
// with three new brokers and lets everything happen that can happen. That gives
// some new situations, and in each of those everything can happen again, until
// there is nothing new any more.
//
// # Messages
//
// Messages get lost, come late, twice and in another order. So whatever was
// said once can be heard at any later time, or never. The test does not keep
// single messages. It remembers what was said in each term.
//
// # What makes no difference
//
// There would still be far too many situations. Two of them are taken for one
// if they differ only in this:
//
//   - The numbers of the brokers: 1 leads and 2 follows, or the other way round.
//   - What a follower thinks that counts. That is checked, and then forgotten,
//     as if the broker had been started again.
//   - What was said in a term that is over for everyone, or to a broker that
//     does not wait for it any more.
//
// And that a broker has heard of a newer term is only told when it does
// something in that term. Until then it is as if the message were still under
// way.

var (
	raftTerms = flag.Int64("raft-terms", 0, "how many terms TestRaftInEverySituation goes through")
	raftAdds  = flag.Int("raft-adds", 0, "how many changes clients add in TestRaftInEverySituation, besides the one that every leader adds")

	raftCheckpoints = flag.Bool("raft-checkpoints", false, "whether brokers make checkpoints in TestRaftInEverySituation")
)

// To go further than usual:
//
//	go test -run TestRaftInEverySituation -v . -raft-terms 4
func TestRaftInEverySituation(t *testing.T) {
	if *raftTerms > 0 {
		visitEverySituation(t, limits{*raftTerms, *raftAdds, *raftCheckpoints})
		return
	}
	for _, c := range []struct {
		terms       int64
		adds        int
		checkpoints bool
		want        int // how many situations there are
	}{{1, 2, false, 1409}, {2, 1, false, 24275}, {3, 0, false, 83191}, {1, 2, true, 12834}, {2, 0, true, 13387}} {
		if got := visitEverySituation(t, limits{c.terms, c.adds, c.checkpoints}); got != c.want {
			t.Errorf("there are %d situations, and there used to be %d. Were the rules meant to change?", got, c.want)
		}
	}
}

// limits says how far a visit goes.
type limits struct {
	terms       int64
	adds        int
	checkpoints bool // whether brokers make checkpoints
}

// visitEverySituation returns how many situations there are.
func visitEverySituation(t *testing.T, l limits) int {
	first := &situation{said: []*said{{}}}
	for id := int32(1); id <= 3; id++ {
		first.brokers = append(first.brokers, startIn(id, 0, nobody, []entry{{}}))
	}

	// The situations that were seen, each with the one that it came from.
	cameFrom := map[uint64]uint64{first.key(): 0}
	steps, counting := 0, 0
	for level := []*situation{first}; len(level) > 0; {
		var next []*situation
		for _, s := range level {
			s.everythingThatCanHappen(l, func(what func() string, after *situation, wrong string) {
				steps++
				if wrong != "" {
					t.Fatalf("%s\nThis is how it came to that:\n%s%s", wrong, s.whatLedTo(first, cameFrom, l), what())
				}
				key := after.key()
				if _, seen := cameFrom[key]; seen {
					return
				}
				cameFrom[key] = s.key()
				next = append(next, after)
				if len(after.counted()) > 0 {
					counting++
				}
			})
		}
		level = next
	}
	t.Logf("%d terms, %d changes from clients, checkpoints %t: %d situations, in %d of them something counts, and %d things happened",
		l.terms, l.adds, l.checkpoints, len(cameFrom), counting, steps)
	return len(cameFrom)
}

// situation is how three brokers stand at some moment.
type situation struct {
	brokers []*raft // these are never changed
	said    []*said // what was said in term 0, 1, 2 and so on; these are not changed either
	added   int     // how many changes clients have added
}

// said is what the brokers have said in one term.
type said struct {
	votes     [3]int32 // whom each of them gave its vote; 0 is nobody
	leader    int32    // who leads; 0 is nobody
	journal   []entry  // what the leader has in its journal
	committed int64    // how much of that counts
	has       [3]int64 // how much of it each of them has, as it has told the leader
}

// ---- what can happen ----

// everythingThatCanHappen lets everything happen that can happen next within
// the limits. For each it calls then with a function that says what it is, with
// the situation after it, and with what is wrong there, or "".
func (s *situation) everythingThatCanHappen(l limits, then func(what func() string, after *situation, wrong string)) {
	newest := int64(len(s.said) - 1)
	for i, r := range s.brokers {
		if r.role != following {
			after := s.with(i, startIn(r.id, r.term, r.votedFor, onDisk(r)))
			then(func() string { return fmt.Sprintf("broker %d is killed and started again", r.id) }, after, "")
		}

		if r.role != leading {
			for term := r.term; term <= newest && term < l.terms; term++ {
				what := func() string { return fmt.Sprintf("broker %d stands for election in term %d", r.id, term+1) }
				s.happens(i, l, what, func(r *raft) {
					// It has heard of the term before that.
					r.receive(message{from: r.others[0].id, to: r.id, term: term, body: voteAnswer{}})
					r.stand()
				}, then)
			}
		}

		if r.role == leading && s.added < l.adds {
			what := func() string { return fmt.Sprintf("broker %d adds a change", r.id) }
			add := func(r *raft) { r.add([]byte("x")) }
			added := func(what func() string, after *situation, wrong string) {
				after.added++
				then(what, after, wrong)
			}
			s.happens(i, l, what, add, added)

			waits := copyOfRaft(r)
			add(waits)
			after := s.with(i, waits)
			wrong := after.hearFrom(waits, waits.takeRequests())
			forgetWhatMakesNoDifference(waits)
			added(func() string { return what() + ", and its disk has to wait" }, after, wrong)
		}

		for term := range s.said {
			for _, m := range s.canHear(r, int64(term)) {
				s.happens(i, l, m.String, func(r *raft) { r.receive(m) }, then)
			}
		}
	}
}

// canHear returns the messages from one term that a broker can still get. Some
// answers are missing: those that say no. All that they do is to tell a broker
// about a newer term.
func (s *situation) canHear(r *raft, term int64) []message {
	var messages []message
	hears := func(from int32, body any) {
		messages = append(messages, message{from: from, to: r.id, term: term, body: body})
	}
	said := s.said[term]
	for _, p := range r.others {
		other := s.brokers[p.id-1]

		// Someone stands for election, and asks for its vote.
		if other.role == standing && other.term == term {
			hears(p.id, voteRequest{lastNumber: other.last(), lastTerm: other.termOf(other.last())})
		}
		// Someone votes for it, or did so once.
		if said.votes[p.id-1] == r.id {
			hears(p.id, voteAnswer{yes: true})
		}
		// Someone has part of its journal, or had it once.
		if said.leader == r.id && said.has[p.id-1] > 0 {
			hears(p.id, appendAnswer{fits: true, has: said.has[p.id-1]})
		}
	}
	// The leader sends some part of its journal, one change at a time.
	if said.leader != 0 && said.leader != r.id {
		for i, e := range said.journal {
			request := appendRequest{after: int64(i), entries: []entry{e}, committed: said.committed}
			if i > 0 {
				request.afterTerm = said.journal[i-1].term
			}
			hears(said.leader, request)
		}
	}
	return messages
}

// happens lets something happen to a broker. After that the broker does its
// work, or it is killed on the way and started again. When it has done its work,
// it may make a checkpoint.
func (s *situation) happens(i int, l limits, what func() string, happen func(*raft), then func(func() string, *situation, string)) {
	old := s.brokers[i]
	had := onDisk(old)
	r := copyOfRaft(old)
	happen(r)
	requests := r.takeRequests()
	unsaved := r.unsaved()

	// If it is killed, it has sent the requests, but no answers.
	killed := func(when string, term int64, votedFor int32, journal []entry) {
		after := s.with(i, startIn(r.id, term, votedFor, journal))
		wrong := after.hearFrom(r, requests)
		if wrong == "" {
			wrong = after.whatIsWrong()
		}
		then(func() string { return what() + ", and it is killed " + when }, after, wrong)
	}
	if unsaved.newVote || len(unsaved.entries) > 0 {
		killed("before anything is on the disk", old.term, old.votedFor, had)
	}
	if unsaved.newVote && len(unsaved.entries) > 0 {
		killed("when the vote is on the disk", unsaved.term, unsaved.votedFor, had)
	}
	if len(unsaved.entries) > 0 && unsaved.entries[0].number <= old.savedEntries {
		killed("when the end of the journal is cut off", unsaved.term, unsaved.votedFor, had[:unsaved.entries[0].number-old.entries[0].number])
	}

	r.saved()
	r.takeCommitted()
	after := s.with(i, r)
	wrong := after.hearFrom(r, slices.Concat(requests, r.takeAnswers()))
	if wrong == "" {
		wrong = after.whatIsWrong()
	}
	if l.checkpoints && r.committed > r.entries[0].number {
		forgetful := copyOfRaft(r)
		forgetful.forget(r.committed)
		forgetWhatMakesNoDifference(forgetful)
		then(func() string { return what() + ", and it makes a checkpoint" }, after.with(i, forgetful), wrong)
	}
	forgetWhatMakesNoDifference(r)
	then(what, after, wrong)
}

// with returns the situation with another broker in one place.
func (s *situation) with(i int, r *raft) *situation {
	after := &situation{brokers: slices.Clone(s.brokers), said: slices.Clone(s.said), added: s.added}
	after.brokers[i] = r
	return after
}

// onDisk returns the journal the way it is on the disk of a broker. A leader can
// have changes that its disk does not have yet.
func onDisk(r *raft) []entry {
	return r.entries[:r.savedEntries-r.entries[0].number+1]
}

// startIn starts a broker with this on its disk. If it has forgotten something,
// that is because it has a checkpoint.
func startIn(id int32, term int64, votedFor int32, entries []entry) *raft {
	others := slices.DeleteFunc([]int32{1, 2, 3}, func(other int32) bool { return other == id })
	disk := remembered{term: term, votedFor: votedFor, entries: slices.Clone(entries), checkpoint: entries[0].number}
	return newRaft(id, others, disk, func(int) int { return 0 })
}

// wholeJournal returns the journal of a broker, with what it has forgotten. That
// part has counted, so it is known what it was.
func (s *situation) wholeJournal(r *raft) []entry {
	forgotten := r.entries[0].number
	if forgotten == 0 {
		return r.entries[1:]
	}
	return slices.Concat(s.counted()[:forgotten], r.entries[1:])
}

func copyOfRaft(r *raft) *raft {
	c := *r
	c.entries = slices.Clone(r.entries)
	c.others = nil
	for _, p := range r.others {
		other := *p
		c.others = append(c.others, &other)
	}
	return &c
}

// forgetWhatMakesNoDifference makes a broker the same as others that will do
// the same from now on. Time does not count here, because everything can happen
// at any time.
func forgetWhatMakesNoDifference(r *raft) {
	r.leader, r.silence = nobody, 0
	if r.role != leading {
		r.committed, r.carriedOut = r.entries[0].number, r.entries[0].number
	}
	for _, p := range r.others {
		// A leader that waits for an answer sends nothing by itself. What it can
		// send is in canHear.
		*p = peer{id: p.id, saysYes: p.saysYes && r.role == standing, has: p.has, waiting: true}
		if r.role != leading {
			p.has = 0
		}
	}
}

// ---- what was said ----

// hearFrom remembers what a broker has said. It returns what is wrong with it,
// or "".
func (s *situation) hearFrom(r *raft, messages []message) string {
	for int64(len(s.said)) <= r.term {
		s.said = append(s.said, &said{})
	}
	now := *s.said[r.term] // a copy, because other situations have the same one
	s.said[r.term] = &now

	for _, m := range messages {
		if m.term != r.term {
			continue // it says no in a term that it has left since
		}
		switch body := m.body.(type) {
		case voteAnswer:
			if voted := now.votes[r.id-1]; body.yes && voted != 0 && voted != m.to {
				return fmt.Sprintf("broker %d votes for broker %d in term %d, and it had voted for broker %d", r.id, m.to, m.term, voted)
			}
			if body.yes {
				now.votes[r.id-1] = m.to
			}
		case appendAnswer:
			if body.fits {
				now.has[r.id-1] = max(now.has[r.id-1], body.has)
			}
		}
	}

	if r.role != leading {
		return ""
	}
	if now.leader != 0 && now.leader != r.id {
		return fmt.Sprintf("brokers %d and %d both lead in term %d", now.leader, r.id, r.term)
	}
	if r.committed > now.committed {
		copies := 0
		mine := s.wholeJournal(r)
		for _, other := range s.brokers {
			if other.savedEntries >= r.committed && same(s.wholeJournal(other)[r.committed-1], mine[r.committed-1]) {
				copies++
			}
		}
		if copies < 2 {
			return fmt.Sprintf("change %d counts for broker %d, and nobody else has it", r.committed, r.id)
		}
	}
	now.leader, now.journal, now.committed = r.id, s.wholeJournal(r), r.committed
	return ""
}

// ---- what has to be true ----

// whatIsWrong checks what Raft promises: whatever counts in one term is in the
// journal of every later leader, and no broker thinks that anything else
// counts.
func (s *situation) whatIsWrong() string {
	var counted []entry
	for term, said := range s.said {
		if said.leader == 0 {
			continue
		}
		if len(said.journal) < len(counted) || !slices.EqualFunc(said.journal[:len(counted)], counted, same) {
			return fmt.Sprintf("broker %d leads in term %d with the journal %q, and %q counts since an earlier term",
				said.leader, term, showAll(said.journal), showAll(counted))
		}
		if said.committed > int64(len(counted)) {
			counted = said.journal[:said.committed]
		}
	}
	for _, r := range s.brokers {
		if r.committed > int64(len(counted)) {
			return fmt.Sprintf("broker %d thinks that %d changes count, and it is %q", r.id, r.committed, showAll(counted))
		}
		counts := s.wholeJournal(r)[:r.committed]
		if !slices.EqualFunc(counts, counted[:len(counts)], same) {
			return fmt.Sprintf("broker %d thinks that %q counts, and it is %q", r.id, showAll(counts), showAll(counted))
		}
	}
	return ""
}

// counted returns everything that counts.
func (s *situation) counted() []entry {
	var counted []entry
	for _, said := range s.said {
		if said.committed > int64(len(counted)) {
			counted = said.journal[:said.committed]
		}
	}
	return counted
}

// whatLedTo tells how the first situation became this one, step by step.
func (s *situation) whatLedTo(first *situation, cameFrom map[uint64]uint64, l limits) string {
	var keys []uint64
	for key := s.key(); key != first.key(); key = cameFrom[key] {
		keys = append(keys, key)
	}
	slices.Reverse(keys)

	var story strings.Builder
	now := first
	for _, key := range keys {
		var next *situation
		now.everythingThatCanHappen(l, func(what func() string, after *situation, _ string) {
			if next == nil && after.key() == key {
				next = after
				fmt.Fprintln(&story, what())
			}
		})
		now = next
	}
	return story.String()
}

// ---- comparing situations ----

var (
	hashSeed = maphash.MakeSeed()
	orders   = [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
)

// key returns a number that is the same for two situations if there is no
// difference between them that matters. To do so it writes a situation down as
// a row of bytes, in each order of the three brokers, and takes the hash of
// each. The key is the smallest one.
func (s *situation) key() uint64 {
	oldest := min(s.brokers[0].term, s.brokers[1].term, s.brokers[2].term)
	smallest := ^uint64(0)
	var space [512]byte
	for _, order := range orders {
		var place [4]byte // which place a broker has in this order; 0 is for nobody
		for i, broker := range order {
			place[broker+1] = byte(i + 1)
		}
		k := append(space[:0], byte(s.added))
		addJournal := func(entries []entry) {
			k = append(k, byte(len(entries)))
			for _, e := range entries {
				k = append(k, byte(e.term), byte(len(e.change)))
			}
		}

		for _, i := range order {
			r := s.brokers[i]
			k = append(k, byte(r.term), place[max(r.votedFor, 0)], byte(r.role), byte(r.committed), byte(r.entries[0].number), byte(r.savedEntries))
			addJournal(r.entries[1:])
			for _, other := range order {
				if p := r.peer(int32(other + 1)); p != nil {
					k = append(k, byte(p.has))
					if p.saysYes {
						k = append(k, 255)
					}
				}
			}
		}
		for term, said := range s.said {
			k = append(k, place[said.leader], byte(said.committed))
			if int64(term) < oldest {
				addJournal(said.journal[:said.committed]) // nobody can hear the rest any more
				continue
			}
			addJournal(said.journal)
			for _, i := range order {
				vote, has := said.votes[i], said.has[i]
				if vote != 0 {
					if c := s.brokers[vote-1]; c.term != int64(term) || c.role != standing {
						vote = 0 // it does not stand for election any more
					}
				}
				if said.leader != 0 {
					if l := s.brokers[said.leader-1]; l.term != int64(term) || l.role != leading {
						has = 0 // it does not lead any more
					}
				}
				k = append(k, place[vote], byte(has))
			}
		}
		smallest = min(smallest, maphash.Bytes(hashSeed, k))
	}
	return smallest
}

// ---- repairing a journal ----

// The test above is about safety: nothing that counts gets lost. It does not
// notice if a leader sends nothing at all, or waits for ever. This one does,
// for the part of the rules where that is easiest to get wrong.
//
// A leader does not know what another broker has in its journal. It finds out
// from the answers, and those can come late or in another order, so what it
// thinks can be out of date. This test goes through all pairs of short journals
// that there can be, and through everything that a leader could think about the
// other one. Each of the two may have forgotten the beginning of its journal.
// Each time the leader has to bring the other journal in line.
func TestEveryRepair(t *testing.T) {
	repairs := 0
	for _, mine := range shortJournals(3) {
		for _, theirs := range shortJournals(3) {
			common, possible := compareJournals(mine, theirs)
			if !possible {
				continue
			}
			everyView(int64(common), int64(len(mine)), func(v view) {
				repairs++
				c := newPretendCluster(t, 3)
				c.maxAppend = 1
				for i, journal := range [][]entry{mine, mine, theirs} {
					b := c.brokers[i]
					b.term, b.journal = 3, slices.Clone(journal)
				}
				leader, follower := c.broker(1), c.broker(3)
				leader.checkpoint, leader.oldest = v.leaderForgot, v.leaderForgot
				follower.checkpoint, follower.oldest = v.counts, v.forgot
				for id := int32(1); id <= 3; id++ {
					c.start(id)
				}
				c.stand(1)
				c.deliverVotes()
				*leader.raft.peer(3) = peer{id: 3, has: v.has, next: v.next, waiting: v.waiting}

				c.pass(3)
				if got, want := showAll(follower.journal), showAll(leader.journal); got != want {
					t.Fatalf("the leader had %q, broker 3 had %q, and this was how things stood: %+v. In the end broker 3 has %q",
						showAll(mine), showAll(theirs), v, got)
				}
			})
		}
	}
	t.Logf("%d repairs", repairs)
}

// view is what the leader and broker 3 know at the beginning of a repair.
type view struct {
	counts       int64 // up to here, broker 3 knows that its journal counts
	forgot       int64 // this is the oldest change that broker 3 still has
	leaderForgot int64 // and this is the one of the leader
	has          int64 // what broker 3 has confirmed so far
	next         int64 // what the leader wants to send it next
	waiting      bool  // whether the leader waits for an answer
}

// everyView goes through all of them, for a leader with so many changes in its
// journal, of which broker 3 has the first ones too.
func everyView(common, changes int64, do func(view)) {
	for counts := range common + 1 {
		for forgot := range counts + 1 {
			for leaderForgot := range common + 1 {
				for has := range common + 1 {
					for next := has + 1; next <= changes+2; next++ {
						for _, waiting := range []bool{false, true} {
							do(view{counts, forgot, leaderForgot, has, next, waiting})
						}
					}
				}
			}
		}
	}
}

// shortJournals returns all journals with up to this many changes from the
// terms 1 to 3.
func shortJournals(length int) [][]entry {
	all := [][]entry{nil}
	for i := 0; i < len(all); i++ {
		journal := all[i]
		if len(journal) == length {
			continue
		}
		newest := int64(1)
		if len(journal) > 0 {
			newest = journal[len(journal)-1].term
		}
		for term := newest; term <= 3; term++ {
			all = append(all, append(slices.Clone(journal), entry{number: int64(len(journal) + 1), term: term}))
		}
	}
	return all
}

// compareJournals returns how many changes two journals have in common. Not
// every two journals can exist next to each other: if they have the same change
// somewhere, they are the same up to there.
func compareJournals(a, b []entry) (common int, possible bool) {
	for common < min(len(a), len(b)) && same(a[common], b[common]) {
		common++
	}
	for i := common; i < min(len(a), len(b)); i++ {
		if same(a[i], b[i]) {
			return 0, false
		}
	}
	return common, true
}
