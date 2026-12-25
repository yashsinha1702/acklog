package main

// Several brokers can keep the same journal (journal.go), so that nothing is
// lost when one of them dies. This file has the rules by which they agree on
// what is in it. The rules are called Raft, and the paper about them is at
// https://raft.github.io.
//
// # Who leads
//
// One broker leads. Only the leader adds changes to the journal, and it sends
// them to the others, who follow.
//
// Time is cut into terms: term 1, term 2 and so on. In every term there is one
// leader or none, but never two. That is because a leader needs the votes of
// most of the brokers (2 of 3, or 3 of 5), and every broker has one vote per
// term.
//
//	           hears nothing             most of them        gets most of
//	            for a while               say yes             the votes
//	following --------------> asking --------------> standing ----------> leading
//	    ^                       |                       |                    |
//	    +-----------------------+-----------------------+--------------------+
//	                   hears of a leader, or of a newer term
//
// A broker that wants to lead first asks the others whether they would vote
// for it. Only if most say yes, it begins a new term and stands for election.
// Without that question a broker that was cut off from the others would begin
// one term after another, and upset everyone when it comes back.
//
// And a leader that does not hear from most of the brokers any more stops
// leading. Nothing that it adds could count.
//
// # Which changes count
//
// A change counts as soon as most of the brokers have it on their disks. (There
// is one exception, see countCopies.) Then it cannot get lost any more. Any two
// groups of "most of the brokers" have at least one broker in common. So
// whoever becomes the next leader needs the vote of a broker that has the
// change, and a broker only votes for someone whose journal is at least as good
// as its own.
//
// A change that does not count yet can still be lost. It happens when the
// leader dies before enough others have the change. If the next leader does
// not have it, the brokers that do replace it with what the leader has.
//
// # Old changes
//
// The journal here is kept in memory, and it would grow for ever. But once a
// broker has a checkpoint (checkpoint.go), it does not need the changes before
// it any more, and can forget them. So a journal may begin anywhere. What is
// missing at its front has counted, so it is the same on all brokers.
//
// The leader cannot send what it has forgotten. A broker that needs more than
// that is too far behind, and the leader tells it so. Then it gets a copy of
// everything that the leader has carried out (copy.go). The copy stands for all
// changes up to a certain one, and the journal goes on after that.
//
// Getting a copy can take a long time, and meanwhile the broker goes on as
// before. It votes, and if there is a new leader that still has the changes, it
// takes them. It has to: the next leader may need it to get anything done.
//
// # A broker with an empty disk
//
// Everything above hangs on this: a broker keeps its promises. One that has lost
// its disk cannot do that. It may have voted in this term, it may have said that
// it has a change, and it knows nothing about it. If it just went on, it could
// help somebody to lead who does not have everything that counts.
//
// So a broker that is started with an empty disk is a newcomer. It is sent
// everything, like the others. But it does not vote, and its copies do not
// count. It says so in all of its answers, with the number of its disk. That is
// a random number, so no other disk has it.
//
// When the leader hears of a newcomer, it adds an empty change. As soon as that
// one counts, and the newcomer has everything up to there, it is like the others
// again. By then its old promises do not matter any more:
//
//   - The change counts without the newcomer. So most of the brokers have it, and
//     they are brokers that know what they have promised.
//   - Whatever the old disk has helped to make count was in the journal of the
//     leader before that. Now the newcomer has it again.
//   - Whoever has the old disk's vote for a later term cannot win with it. Most
//     of the brokers have a better journal by now: one with this change in it.
//
// # The very first start
//
// In the beginning all brokers have empty disks. If nobody votes, nothing ever
// begins. So every broker that has not seen anything yet, no election and no
// change, tells the others which disks there are as far as it knows. When all of
// them tell the same list, then there was a moment at which all of these disks
// were there, and all of them were empty. So nobody has promised anything, and a
// newcomer is like the others right away.
//
// It takes every single one of them. If one broker cannot be reached, the others
// have to wait. Maybe that is the one that knows better, and they have all lost
// their disks.
//
// Why a list, and not just "I have seen nothing"? Broker 2 may say that, and
// after that hear of an election. Then broker 3, which knew about it all along,
// loses its disk, and says the same. Put together, that looks like the very first
// start to broker 1. But broker 2 has never heard of the new disk of broker 3 as
// long as it had seen nothing itself, so the lists are not the same.
//
// # No network, no disk and no clock
//
// The code in this file only decides. Someone else tells it what happens:
//
//	raft.tick()         a little time has passed
//	raft.receive(m)     a message from another broker is here
//	raft.add(change)    someone wants to add a change to the journal
//	raft.giveUp()       this broker is in no state to lead
//	raft.startFrom(c)   this broker has a copy of everything up to a change
//
// After one or more of these there is work to do. It has to be done in this
// order, and all of it, before the next thing happens:
//
//  1. Send what takeRequests returns.
//  2. Write what unsaved returns to the disk, and wait until the disk has it.
//     Then call saved.
//  3. Send what takeAnswers returns.
//  4. Carry out the changes that takeCommitted returns.
//
// The order matters. An answer is a promise: "you have my vote", or "I have
// these changes". The broker may be killed at any moment, and it has to keep
// its promises after that. So the disk comes first. A request promises
// nothing, and while this broker writes, the others are writing already too.
//
// The last step can also be done between any two of the others. What takeCommitted
// returns counts, and it is on this broker's disk.
//
// If all that has happened is that changes were added, nobody was promised
// anything yet. Then the work may end after step 1, and the rest is done another
// time: unsaved returns the same changes again.
//
// Because nothing else happens in here, a test can play whatever may go wrong
// out there, as often as it likes: messages that get lost, come late, twice or
// in another order, and brokers that are killed between any two steps.

import (
	"fmt"
	"slices"
)

const (
	// electionTicks is how many ticks a broker waits for a word from the
	// leader before it wants to lead itself. To this it adds a random number
	// of up to as many ticks again. Otherwise all followers would lose their
	// patience at the same moment, and split the votes among them.
	electionTicks = 10

	// maxAppend is about how many bytes of changes the leader sends with one
	// request. A change itself can be longer, and then it is sent alone.
	maxAppend = 1024 * 1024

	// nobody stands in the place of a broker's ID.
	nobody int32 = -1
)

// role is what a broker is doing right now. Raft calls them follower,
// pre-candidate, candidate and leader.
type role int

const (
	following role = iota // it goes by what the leader says
	asking                // it asks the others whether they would vote for it
	standing              // it stands for election
	leading               // it has won the election
)

// entry is one change in the journal.
type entry struct {
	number int64 // the first change has number 1
	term   int64 // the term of the leader that added it
	change []byte
}

// remembered is what a broker still knows when it is started: what is on its
// disk.
type remembered struct {
	term     int64 // the newest term that it has heard of
	votedFor int32 // who got its vote in that term, or nobody

	// The journal, as far as it is still there. The first entry has been
	// carried out, and is only there for its number and its term: they say
	// what comes before the second one. A broker that is started for the first
	// time has "change 0 of term 0" there, and nothing else.
	entries []entry

	// Everything up to this change is in the checkpoint. It is 0 if there is
	// none yet.
	checkpoint int64

	disk     int64 // the number of the disk
	newcomer bool  // whether it is a newcomer, see "A broker with an empty disk"
}

// nothingYet is what a broker remembers that has just been started for the first
// time, if it is known that this is not because it has lost its disk.
func nothingYet() remembered {
	return remembered{votedFor: nobody, entries: []entry{{}}}
}

// raft is what one broker knows, and how it decides what to do next.
type raft struct {
	id     int32
	others []*peer
	random func(n int) int // returns a random number from 0 to n-1

	// These four are on the disk as well, see remembered.
	term     int64
	votedFor int32
	entries  []entry
	newcomer bool

	// The numbers of all disks, as far as this broker knows them. That of broker
	// 1 is the first one. This is only for the very first start.
	disks []int64

	role      role
	leader    int32 // who leads in this term, or nobody as long as it does not know
	committed int64 // the number of the last change that counts
	needsCopy bool  // it is too far behind, as it has heard from the leader

	silence  int // for how many ticks it has not heard from a leader
	patience int // after how many ticks of silence it wants to lead

	maxAppend int // the constant above; tests make it smaller

	// What has to be done next, see the top of this file.
	requests      []message
	answers       []message
	savedTerm     int64 // what the disk has of the four above; of the journal it is the last change
	savedVote     int32
	savedEntries  int64
	savedNewcomer bool
	carriedOut    int64 // the last change that takeCommitted has returned
}

// peer is another broker, and what this one knows about it at the moment.
type peer struct {
	id int32

	saysYes bool    // while asking or standing: it said yes
	disks   []int64 // the last list of disks that it has sent, see "The very first start"

	// While leading:
	has      int64 // it has the same journal up to this change, on its disk
	next     int64 // the first change that it is sent with the next request
	waiting  bool  // it has not answered the last request yet
	due      bool  // it gets a request now, even if there is nothing to say
	silence  int   // for how many ticks it has not answered
	heard    bool  // it has answered since this broker leads
	lost     bool  // it is too far behind, and has said so itself
	newcomer int64 // the number of its disk if it is a newcomer, or 0
	enough   int64 // with everything up to this change it is not a newcomer any more
}

// isInTouch says whether the leader has heard from this broker lately. A new
// leader gives everyone the time to say something.
func (p *peer) isInTouch() bool {
	return p.silence < electionTicks
}

// isUp says whether this broker is running, as far as the leader knows. A new
// leader only believes that when it has heard from the broker: after all, there
// was an election because somebody is gone.
func (p *peer) isUp() bool {
	return p.heard && p.isInTouch()
}

// message is what one broker sends to another. The body is one of the types below.
// All but the last one are sent as they are.
type message struct {
	from, to int32
	term     int64 // the term of the broker that sends it
	body     any
}

// voteRequest says: I would like to lead. This is how good my journal is.
type voteRequest struct {
	trial      bool  // it only asks: would you vote for me?
	lastNumber int64 // the last change in its journal
	lastTerm   int64
}

type voteAnswer struct {
	trial bool // the answer to a trial
	yes   bool
}

// diskList says: I have not seen anything yet. And these are the numbers of all
// disks, as far as I know. That of broker 1 is the first one, and 0 is for one
// that I do not know.
type diskList struct {
	disks []int64
}

// appendRequest says: I am the leader. After the change with this number and
// this term, the journal goes on like this.
//
// Every broker gets such a request at every tick, even if there is nothing
// new. That is how it knows that the leader is alive.
type appendRequest struct {
	after     int64
	afterTerm int64
	entries   []entry
	committed int64 // every change up to this number counts

	tooFarBehind bool // if these do not fit: the leader has forgotten what comes before them

	// This is for the newcomer whose disk has this number: with everything up to
	// this change, and when that counts, it is not a newcomer any more.
	newcomer int64
	enough   int64
}

// appendAnswer says whether the entries fit to the journal of the broker that
// got them.
type appendAnswer struct {
	fits bool

	// If they fit: up to this change its journal is now the same as the
	// leader's, and its disk has it. If they do not fit: the leader should try
	// again with the change after this one.
	has int64

	newcomer int64 // the number of its disk if it is a newcomer, or 0
}

// partOfMessage says that a long message is on its way from one broker to the
// other, and that the network needs a while for it. Whoever sends it is alive, and so
// is whoever says that a part has arrived. The network makes this up at both ends
// (listenTo in server.go, and link in cluster.go), so it has no term.
type partOfMessage struct{}

// newRaft returns the rules for a broker that is started.
func newRaft(id int32, others []int32, disk remembered, random func(n int) int) *raft {
	r := &raft{
		id:         id,
		random:     random,
		term:       disk.term,
		votedFor:   disk.votedFor,
		entries:    disk.entries,
		newcomer:   disk.newcomer,
		disks:      make([]int64, len(others)+1),
		leader:     nobody,
		committed:  disk.checkpoint,
		carriedOut: disk.checkpoint,
		maxAppend:  maxAppend,
	}
	for _, other := range others {
		r.others = append(r.others, &peer{id: other})
	}
	r.disks[id-1] = disk.disk
	if len(others) == 0 {
		// There is nobody to ask. What is on its disk counts.
		r.committed = r.last()
	}
	r.savedTerm, r.savedVote, r.savedEntries, r.savedNewcomer = r.term, r.votedFor, r.last(), r.newcomer
	r.bePatient()
	return r
}

// ---- what happens ----

// tick is called again and again, whenever a little time has passed.
func (r *raft) tick() {
	if r.role != leading {
		r.silence++
		if r.silence >= r.patience {
			r.ask()
		}
		if r.sawNothing() {
			for _, p := range r.others {
				r.request(p, diskList{slices.Clone(r.disks)})
			}
		}
		return
	}

	inTouch := 1 // with itself
	for _, p := range r.others {
		p.due = true
		p.silence++
		if p.isInTouch() && p.newcomer == 0 {
			inTouch++
		}
	}
	if inTouch < r.most() {
		// Nothing that this broker adds can count any more. Maybe the others
		// have a new leader already. So it is better to stop, and to let the
		// clients look for that one.
		r.follow(nobody)
	}
}

// add puts a change at the end of the journal, and returns its number. Only
// the leader can do that, and ok is false if this broker does not lead.
//
// That it is added does not mean that it counts. It counts when takeCommitted
// returns it. If this broker stops leading before that, nobody knows yet what
// will become of the change.
func (r *raft) add(change []byte) (number int64, ok bool) {
	if r.role != leading {
		return 0, false
	}
	number = r.last() + 1
	r.entries = append(r.entries, entry{number: number, term: r.term, change: change})
	return number, true
}

// receive takes in a message from another broker.
func (r *raft) receive(m message) {
	from := r.peer(m.from)
	if from == nil {
		return // a broker that nobody has told us about
	}

	r.hearOf(m.term)
	old := m.term < r.term

	switch body := m.body.(type) {
	case voteRequest:
		r.answer(from, voteAnswer{trial: body.trial, yes: !old && r.vote(from, body)})
	case appendRequest:
		if old {
			// This one thinks that it leads. The answer has the newer term in
			// it, and from that it learns that it does not.
			r.answer(from, appendAnswer{})
			return
		}
		r.answer(from, r.appendEntries(from, body))
	case voteAnswer:
		if !old {
			r.countVote(from, body)
		}
	case appendAnswer:
		if !old {
			r.noteAnswer(from, body)
		}
	case diskList:
		if r.sawNothing() && len(body.disks) == len(r.disks) {
			from.disks, r.disks[from.id-1] = body.disks, body.disks[from.id-1]
			r.compareDisks()
		}
	case partOfMessage:
		if r.role == leading {
			from.silence = 0
		} else if from.id == r.leader {
			r.silence = 0
		}
	}
}

// hearOf looks whether somebody has begun a new term. Whatever this broker was in
// the old one, that is over then, and it has a new vote.
func (r *raft) hearOf(term int64) {
	if term > r.term {
		r.term = term
		r.votedFor = nobody
		r.follow(nobody)
	}
}

// ---- elections ----

// ask is called when this broker has not heard from a leader for too long. It
// asks the others whether they would vote for it.
func (r *raft) ask() {
	if r.newcomer {
		// It cannot lead, because it may not have everything that counts. So it
		// just waits for the next leader.
		r.follow(nobody)
		r.bePatient()
		return
	}
	r.role = asking
	r.requestVotes()
}

// stand begins a new term, and stands for election in it.
func (r *raft) stand() {
	r.role = standing
	r.term++
	r.votedFor = r.id
	r.requestVotes()
}

func (r *raft) requestVotes() {
	r.leader = nobody
	r.bePatient() // if this comes to nothing, it asks again after a while
	for _, p := range r.others {
		p.saysYes = false
		r.request(p, voteRequest{trial: r.role == asking, lastNumber: r.last(), lastTerm: r.termOf(r.last())})
	}
	r.countVotes() // for a broker without others its own vote is enough
}

// vote decides about a vote request, and returns whether the answer is yes.
func (r *raft) vote(from *peer, request voteRequest) bool {
	if r.newcomer {
		return false // maybe its vote is gone already, and it does not know
	}

	// Whoever leads has to have every change that counts. So a broker only
	// votes for someone whose journal is at least as good as its own. The
	// better one is the one that ends with the newer term. If both end with
	// the same term, it is the longer one.
	lastTerm := r.termOf(r.last())
	goodEnough := request.lastTerm > lastTerm || request.lastTerm == lastTerm && request.lastNumber >= r.last()
	if !goodEnough {
		return false
	}

	if request.trial {
		// This promises nothing, and nothing has to be remembered. As long as
		// there is a leader, there is no need for another one.
		return r.leader == nobody || r.silence >= electionTicks
	}
	if r.votedFor != nobody && r.votedFor != from.id {
		return false // its vote is gone
	}
	r.votedFor = from.id
	r.bePatient() // give the other one the time to win
	return true
}

// countVote takes in the answer to a vote request.
func (r *raft) countVote(from *peer, answer voteAnswer) {
	expected := r.role == asking && answer.trial || r.role == standing && !answer.trial
	if expected && answer.yes {
		from.saysYes = true
		r.countVotes()
	}
}

// countVotes looks whether most of the brokers have said yes by now. If so, a
// broker that was asking stands for election, and one that stood leads.
func (r *raft) countVotes() {
	votes := 1 // its own
	for _, p := range r.others {
		if p.saysYes {
			votes++
		}
	}
	if votes < r.most() {
		return
	}
	switch r.role {
	case asking:
		r.stand()
	case standing:
		r.lead()
	}
}

// lead is called when this broker has won the election.
func (r *raft) lead() {
	r.role = leading
	r.leader = r.id
	r.silence = 0 // it always hears from itself
	for _, p := range r.others {
		// What this broker knew about the others may not be true any more.
		// Most likely their journals are the same as its own. If not, their
		// answers will tell.
		*p = peer{id: p.id, next: r.last() + 1}
	}

	// An empty change. What is in the journal from earlier terms can only
	// count together with a change from this term (see countCopies), and it
	// should not have to wait until a client wants something.
	r.add(nil)
}

// follow is called when this broker does not lead, or does not lead any more.
// leader is who does, or nobody if that is not known yet.
func (r *raft) follow(leader int32) {
	r.role = following
	r.leader = leader
}

// giveUp makes this broker stop leading, for a reason that these rules know nothing
// about. The next leader may be any broker, and also this one again.
func (r *raft) giveUp() {
	if r.role == leading {
		r.follow(nobody)
	}
}

// sawNothing says whether this broker has not seen anything yet, no election and
// no change.
func (r *raft) sawNothing() bool {
	return r.term == 0 && r.last() == 0
}

// compareDisks is called when another broker has sent its list of disks. If all
// lists are the same by now, this is the very first start.
func (r *raft) compareDisks() {
	for _, p := range r.others {
		if !slices.Equal(p.disks, r.disks) {
			return
		}
	}
	r.newcomer = false
}

// bePatient begins to wait for the leader anew.
func (r *raft) bePatient() {
	r.silence = 0
	r.patience = electionTicks + r.random(electionTicks)
}

// most is how many brokers are more than half of them.
func (r *raft) most() int {
	brokers := len(r.others) + 1
	return brokers/2 + 1
}

// ---- copying the journal ----

// nextAppend returns what a broker is sent next: the changes that it does not
// have yet, as many as fit.
//
// If the last request was not answered yet, it is sent no changes. Maybe it is
// still busy with the last ones, and sending them again and again would only
// make that worse. This request is just a sign of life. If the last one got
// lost, the answer to this one tells: there is nothing new in it. Then the
// changes are sent again.
//
// A broker that seems to be too far behind gets a sign of life as well. It asks
// for the oldest change that this broker still has, and if the other one has
// that too, it is not too far behind after all.
func (r *raft) nextAppend(p *peer) appendRequest {
	after := max(p.next-1, r.entries[0].number)
	count, size := int64(0), 0
	for _, e := range r.part(after, r.last()) {
		if p.waiting || r.tooFarBehind(p) || size >= r.maxAppend {
			break
		}
		size += len(e.change) + 16 // and its number and its term
		count++
	}
	return appendRequest{
		after:     after,
		afterTerm: r.termOf(after),
		entries:   slices.Clone(r.part(after, after+count)),
		committed: r.committed,

		tooFarBehind: r.tooFarBehind(p),
		newcomer:     p.newcomer,
		enough:       p.enough,
	}
}

// tooFarBehind says whether a broker needs a change next that this one has
// forgotten.
func (r *raft) tooFarBehind(p *peer) bool {
	return p.next <= r.entries[0].number
}

// appendEntries is called when a request from the leader arrives.
func (r *raft) appendEntries(from *peer, request appendRequest) appendAnswer {
	if r.role == leading {
		// The one thing that these rules are there to prevent. It is better to
		// stop than to go on with two journals that both seem to count.
		panic(fmt.Sprintf("brokers %d and %d both lead in term %d", r.id, from.id, r.term))
	}
	r.follow(from.id)
	r.bePatient()

	answer := r.takeEntries(request)
	if answer.fits {
		r.needsCopy = false
	} else if request.tooFarBehind {
		r.needsCopy = true
	}
	disk := r.disks[r.id-1]
	if r.newcomer && request.newcomer == disk && min(r.committed, r.savedEntries) >= request.enough {
		// It is not enough to have the changes in memory. If the power went out
		// now, this broker would come back without them, and vote.
		r.newcomer = false
	}
	if r.newcomer {
		answer.newcomer = disk
	}
	return answer
}

// takeEntries puts what the leader has sent into the journal of this broker.
func (r *raft) takeEntries(request appendRequest) appendAnswer {
	if request.after < r.entries[0].number {
		// This broker has forgotten that part, because it has counted. And
		// what counts is the same everywhere.
		return appendAnswer{fits: true, has: r.committed}
	}
	if request.after > r.last() {
		return appendAnswer{has: r.last()} // there are changes missing in between
	}
	if r.termOf(request.after) != request.afterTerm {
		// The journals went separate ways somewhere before that. What counts
		// is the same everywhere, so the leader can go on from there.
		return appendAnswer{has: r.committed}
	}

	for i, e := range request.entries {
		if e.number <= r.last() && r.termOf(e.number) == e.term {
			continue // it has this one already
		}
		// From here on, whatever it has is not what the leader has.
		r.cutOff(e.number)
		r.entries = append(r.entries, request.entries[i:]...)
		break
	}

	// Up to here the two journals are the same. Behind that there may be more
	// in this one, and of that nobody has said that it is right.
	same := request.after + int64(len(request.entries))
	r.committed = max(r.committed, min(request.committed, same))
	return appendAnswer{fits: true, has: same}
}

// cutOff takes the changes from this number on out of the journal.
func (r *raft) cutOff(number int64) {
	if number <= r.committed {
		panic(fmt.Sprintf("broker %d is to replace change %d, and everything up to %d counts", r.id, number, r.committed))
	}
	r.entries = r.entries[:number-r.entries[0].number]
	r.savedEntries = min(r.savedEntries, number-1)
}

// noteAnswer takes in the answer to an append request.
func (r *raft) noteAnswer(from *peer, answer appendAnswer) {
	if r.role != leading {
		return
	}
	from.heard, from.silence = true, 0
	if answer.newcomer != from.newcomer {
		// It has a new disk, or it is not a newcomer any more. What it had on its
		// old disk is gone.
		from.newcomer, from.has = answer.newcomer, 0
		if from.newcomer != 0 {
			from.enough, _ = r.add(nil)
		}
	}
	if answer.fits {
		if answer.has < from.has {
			return // this is about an older request
		}
		from.has = answer.has
		r.countCopies()
	}
	from.lost = !answer.fits && r.tooFarBehind(from) // it does not even have the oldest change that is left
	from.waiting = false
	from.next = max(from.has, answer.has) + 1
}

// countCopies looks up to where most of the brokers have the journal on their
// disks. Everything up to there counts.
//
// There is one exception. If that change is from an earlier term, it does not
// count yet, even if most of the brokers have it. It can still be replaced:
// another broker may have a change from a later term in this place, and then it
// has the better journal and can win the next election. Once a change from
// this term has made it to most of the brokers, that cannot happen any more.
// Then it counts, and everything before it as well.
func (r *raft) countCopies() {
	have := []int64{r.savedEntries}
	for _, p := range r.others {
		if p.newcomer != 0 {
			have = append(have, 0) // its copies do not count
		} else {
			have = append(have, p.has)
		}
	}
	slices.Sort(have)
	number := have[len(have)-r.most()]
	if number > r.committed && r.termOf(number) == r.term {
		r.committed = number
	}
}

// ---- what has to be done ----

// takeRequests returns the messages that can be sent right away.
//
// A broker is not sent more changes before it has answered. While it writes the
// last ones to its disk, new ones get in line, and they all go out together
// with the next request. This is the same idea as in the journal: the busier it
// gets, the more changes share a trip.
func (r *raft) takeRequests() []message {
	if r.role == leading {
		for _, p := range r.others {
			if p.due || !p.waiting && p.next <= r.last() && !r.tooFarBehind(p) {
				r.request(p, r.nextAppend(p))
				p.due = false
				p.waiting = true
			}
		}
	}
	requests := r.requests
	r.requests = nil
	return requests
}

// toSave is what the disk does not have yet.
type toSave struct {
	newVote  bool // whether one of the next three is new
	term     int64
	votedFor int32
	newcomer bool

	// The changes that are new. If the disk has something else under the first
	// of these numbers, that has to go, with everything after it.
	entries []entry
}

// unsaved returns what the disk has to have before the answers may be sent.
func (r *raft) unsaved() toSave {
	return toSave{
		newVote:  r.term != r.savedTerm || r.votedFor != r.savedVote || r.newcomer != r.savedNewcomer,
		term:     r.term,
		votedFor: r.votedFor,
		newcomer: r.newcomer,
		entries:  r.part(r.savedEntries, r.last()),
	}
}

// saved is called when the disk has everything that unsaved returned.
func (r *raft) saved() {
	r.savedTerm, r.savedVote, r.savedEntries, r.savedNewcomer = r.term, r.votedFor, r.last(), r.newcomer
	if r.role == leading {
		r.countCopies() // this broker has one more copy
	}
}

// takeAnswers returns the messages that can be sent when the disk has
// everything.
func (r *raft) takeAnswers() []message {
	answers := r.answers
	r.answers = nil
	return answers
}

// takeCommitted returns the changes that count, in order, as far as the disk of
// this broker has them. Each is returned once. After a restart it begins again with
// the first one after the checkpoint.
//
// Most of the brokers may have a change before this one does. But if it was carried
// out here, and then the journal here ended before it, things would not fit together
// any more (see goOn in journal_files.go).
func (r *raft) takeCommitted() []entry {
	upTo := min(r.committed, r.savedEntries)
	entries := r.part(r.carriedOut, upTo)
	r.carriedOut = upTo
	return entries
}

// forget drops the changes before this one from the memory. All of them, and
// this one, have been carried out and are in the checkpoint.
func (r *raft) forget(number int64) {
	if number <= r.entries[0].number {
		return // they are gone already
	}
	r.entries = slices.Clone(r.part(number-1, r.last()))
	r.entries[0].change = nil // see remembered
}

// canUse says whether a copy of everything up to this change is of any use. It is
// not if this broker has the change already. Then it has got on by itself while
// the copy was made.
func (r *raft) canUse(change entry) bool {
	return change.number > r.committed && (change.number > r.last() || r.termOf(change.number) != change.term)
}

// startFrom puts such a copy in the place of the journal, which goes on after
// this change. What was in it before is in the copy, or it does not count: all
// that does is in the journal of the leader, and that one has another change
// here.
//
// The disk has to have the newest term before it has the copy (see unsaved).
// This broker may not have heard yet of the term that the change is from. If it
// forgot that term again, it could listen to a leader from an earlier one, and
// tell it that it has changes, which are not the ones that this leader means.
func (r *raft) startFrom(change entry) {
	r.hearOf(change.term)
	r.entries = []entry{{number: change.number, term: change.term}}
	r.committed, r.savedEntries, r.carriedOut = change.number, change.number, change.number
	r.needsCopy = false
}

// ---- small things ----

// last returns the number of the last change in the journal, or 0 if there was
// none yet.
func (r *raft) last() int64 {
	return r.entries[len(r.entries)-1].number
}

// termOf returns the term of a change, which must not be forgotten.
func (r *raft) termOf(number int64) int64 {
	return r.entries[number-r.entries[0].number].term
}

// part returns the changes after one number, up to and with another one.
func (r *raft) part(after, upTo int64) []entry {
	first := r.entries[0].number
	return r.entries[after-first+1 : upTo-first+1]
}

// peer returns the other broker with this ID, or nil if there is none.
func (r *raft) peer(id int32) *peer {
	for _, p := range r.others {
		if p.id == id {
			return p
		}
	}
	return nil
}

func (r *raft) request(to *peer, body any) {
	r.requests = append(r.requests, message{from: r.id, to: to.id, term: r.term, body: body})
}

func (r *raft) answer(to *peer, body any) {
	r.answers = append(r.answers, message{from: r.id, to: to.id, term: r.term, body: body})
}
