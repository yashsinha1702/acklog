package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// In this file the journal is not running. The tests do one round after another
// by hand, and look at everything that the broker does in it, in order. That
// order is what the promises to the others hang on.
//
// It is broker 1 of three, and the test plays the other two.
type journalByHand struct {
	*journal
	t   *testing.T
	did []string // what it has done in this round
}

// newJournalByHand returns a broker that is started for the first time. It is not
// a newcomer: it knows that it has nothing to know.
func newJournalByHand(t *testing.T) *journalByHand {
	t.Helper()
	dir := t.TempDir()
	if err := newVoteFile(dir, 1, 3).store(0, nobody, false); err != nil {
		t.Fatal(err)
	}
	return newJournalIn(t, dir)
}

// newJournalIn returns a broker with this folder.
func newJournalIn(t *testing.T, dir string) *journalByHand {
	t.Helper()
	h := &journalByHand{t: t}
	syncFile = h.newFile
	h.start(dir)
	t.Cleanup(func() {
		h.files.close()
		syncFile = (*os.File).Sync
	})
	return h
}

func (h *journalByHand) start(dir string) {
	h.t.Helper()
	files := newJournalFiles(dir, true)
	files.keepOld = 1
	files.waitForDisk = func(*os.File) error {
		h.note("sync")
		return nil
	}
	h.journal = newJournal(files, newVoteFile(dir, 1, 3))
	h.tickTime = time.Hour // no time passes here, unless the test says so
	h.send = func(m message) {
		if _, isList := m.body.(diskList); isList {
			return // this is only for the very first start
		}
		h.note("to %d in term %d: %s", m.to, m.term, inShort(m))
		if _, leads := m.body.(appendRequest); leads {
			// From now on the others can send their clients here (see ask in
			// leader.go).
			if leader, _ := h.currentLeader(); leader != 1 {
				h.t.Errorf("the others hear that broker 1 leads, and it does not know that itself yet")
			}
		}
	}
	h.carryOut = func(change []byte) (outcome, error) {
		h.note("carries out %s", change)
		return outcome{}, nil
	}
	h.takeOver = func() error {
		h.note("takes over")
		return nil
	}
	h.takeCheckpoint = func(number, term int64) func() error {
		h.note("checkpoint after change %d of term %d", number, term)
		return func() error { return nil }
	}
	if err := h.open([]int32{2, 3}, entry{}); err != nil {
		h.t.Fatal(err)
	}
}

// restart does what happens when a broker is killed and started again.
func (h *journalByHand) restart() {
	h.t.Helper()
	h.files.close()
	h.start(h.files.dir)
}

// note remembers something that the broker does.
func (h *journalByHand) note(format string, args ...any) {
	h.did = append(h.did, fmt.Sprintf(format, args...))
}

// newFile is called when the disk is to have a whole new file: the vote, or the
// next file of the journal.
func (h *journalByHand) newFile(file *os.File) error {
	if strings.HasPrefix(filepath.Base(file.Name()), voteFileName) {
		vote := voteFile{path: file.Name(), id: 1, brokers: 3}
		disk, err := vote.load()
		h.note("writes down term %d and vote %d%s", disk.term, disk.votedFor, map[bool]string{true: ", as a newcomer"}[disk.newcomer])
		return err
	}
	h.note("begins a new file with %q", showAll(entriesInFile(h.t, file.Name())))
	return nil
}

func inShort(m message) string {
	switch body := m.body.(type) {
	case voteRequest:
		if body.trial {
			return "would you vote for me?"
		}
		return "vote for me"
	case voteAnswer:
		return fmt.Sprintf("yes: %t", body.yes)
	case appendRequest:
		return strings.TrimSpace(fmt.Sprintf("after change %d, and %d count: %s", body.after, body.committed, showAll(body.entries)))
	case appendAnswer:
		return fmt.Sprintf("fits: %t, I have %d%s", body.fits, body.has, map[bool]string{true: ", and I am a newcomer"}[body.newcomer != 0])
	}
	return "?"
}

// input is what comes in for one round.
type input struct {
	messages []message
	changes  []*pendingChange
	ticked   bool
	last     bool // the broker is being closed
}

// from returns a message from another broker, as the input for a round.
func from(id int32, term int64, body any) input {
	return input{messages: []message{{from: id, to: 1, term: term, body: body}}}
}

// and adds to an input what comes in at the same time.
func (in input) and(other input) input {
	in.messages = append(in.messages, other.messages...)
	in.changes = append(in.changes, other.changes...)
	return in
}

// from clients comes a change like this.
func changeOf(word string, lazy bool) *pendingChange {
	return &pendingChange{change: []byte(word), lazy: lazy, finished: make(chan struct{})}
}

// round lets the broker do a round, and checks what it does.
func (h *journalByHand) round(in input, want ...string) {
	h.t.Helper()
	h.did = nil
	h.journal.round(in.messages, in.changes, in.ticked, in.last)
	if !slices.Equal(h.did, want) {
		h.t.Errorf("the broker did\n\t%s\nwant\n\t%s", strings.Join(h.did, "\n\t"), strings.Join(want, "\n\t"))
	}
}

// lead brings the broker to win an election, with the vote of broker 2.
func (h *journalByHand) lead() {
	h.t.Helper()
	for h.raft.role == following {
		h.journal.round(nil, nil, true, false)
	}
	h.journal.round(from(2, h.raft.term, voteAnswer{trial: true, yes: true}).messages, nil, false, false)
	h.journal.round(from(2, h.raft.term, voteAnswer{yes: true}).messages, nil, false, false)
	if h.raft.role != leading {
		h.t.Fatal("the broker does not lead")
	}
}

// expectOutcome checks what a client was told about its change.
func expectOutcome(t *testing.T, p *pendingChange, want error) {
	t.Helper()
	select {
	case <-p.finished:
		if p.err != want {
			t.Errorf("the client was told %v, want %v", p.err, want)
		}
	default:
		t.Errorf("the client was not told anything, want %v", want)
	}
}

func expectNoOutcome(t *testing.T, p *pendingChange) {
	t.Helper()
	select {
	case <-p.finished:
		t.Errorf("the client was told %v, and nobody can know yet", p.err)
	default:
	}
}

// Whatever a follower says is a promise. So it comes after the disk.
func TestRoundsOfAFollower(t *testing.T) {
	h := newJournalByHand(t)
	h.round(from(2, 3, voteRequest{}),
		"writes down term 3 and vote 2",
		"to 2 in term 3: yes: true")
	h.round(from(2, 3, appendRequest{entries: []entry{{number: 1, term: 3}}}),
		"sync",
		"to 2 in term 3: fits: true, I have 1")

	// Several messages at once need one sync.
	a, b := wordsFrom(2, 3, "a"), wordsFrom(3, 3, "b")
	h.round(from(2, 3, appendRequest{after: 1, afterTerm: 3, entries: a}).and(from(2, 3, appendRequest{after: 2, afterTerm: 3, entries: b})),
		"sync",
		"to 2 in term 3: fits: true, I have 2",
		"to 2 in term 3: fits: true, I have 3")

	// There is nothing new here, but that two of them count.
	h.round(from(2, 3, appendRequest{after: 3, afterTerm: 3, committed: 2}),
		"to 2 in term 3: fits: true, I have 3",
		"carries out a")

	// Clients should go to the leader.
	p := changeOf("x", false)
	h.round(input{changes: []*pendingChange{p}})
	expectOutcome(t, p, errNotLeader)

	// A new term, a vote and new changes, all in one round.
	h.round(from(2, 3, appendRequest{after: 3, afterTerm: 3, committed: 3, entries: wordsFrom(4, 3, "c")}).
		and(from(3, 4, voteRequest{lastNumber: 4, lastTerm: 3})),
		"writes down term 4 and vote 3",
		"sync",
		"to 2 in term 3: fits: true, I have 4",
		"to 3 in term 4: yes: true",
		"carries out b")
	if err := h.ready(); err != errNotLeader {
		t.Errorf("a follower says %v, want %q", err, errNotLeader)
	}

	// It keeps its promises after a restart, too.
	h.restart()
	h.round(from(2, 4, voteRequest{lastNumber: 9, lastTerm: 9}),
		"to 2 in term 4: yes: false")
	h.round(from(3, 4, voteRequest{lastNumber: 4, lastTerm: 3}),
		"to 3 in term 4: yes: true")
}

// A leader can send its changes before its own disk has them. But it counts
// itself only when that is so.
func TestRoundsOfALeader(t *testing.T) {
	h := newJournalByHand(t)
	h.raft.patience = 2
	h.round(input{ticked: true})
	h.round(input{ticked: true},
		"to 2 in term 0: would you vote for me?",
		"to 3 in term 0: would you vote for me?")
	h.round(from(2, 0, voteAnswer{trial: true, yes: true}),
		"to 2 in term 1: vote for me",
		"to 3 in term 1: vote for me",
		"writes down term 1 and vote 1")
	h.round(from(2, 1, voteAnswer{yes: true}),
		"to 2 in term 1: after change 0, and 0 count: -1",
		"to 3 in term 1: after change 0, and 0 count: -1",
		"sync")
	if err := h.ready(); err != errNotLeader {
		t.Errorf("before its first change counts, a new leader says %v, want %q", err, errNotLeader)
	}
	h.round(from(2, 1, appendAnswer{fits: true, has: 1}),
		"takes over")
	if err := h.ready(); err != nil {
		t.Errorf("then it says %v, and it leads", err)
	}

	// Broker 3 does not answer. Broker 2 is enough.
	a := changeOf("a", false)
	h.round(input{changes: []*pendingChange{a}},
		"to 2 in term 1: after change 1, and 1 count: a1",
		"sync")
	expectNoOutcome(t, a)
	h.round(from(2, 1, appendAnswer{fits: true, has: 2}),
		"carries out a")
	expectOutcome(t, a, nil)

	// Nobody waits for b, so there is no sync for it. Broker 2 has it on its disk
	// before this broker does. So it does not count, until there is a reason for
	// a sync here too.
	b, c := changeOf("b", true), changeOf("c", false)
	h.round(input{changes: []*pendingChange{b}},
		"to 2 in term 1: after change 2, and 2 count: b1")
	h.round(from(2, 1, appendAnswer{fits: true, has: 3}).and(input{changes: []*pendingChange{c}}),
		"to 2 in term 1: after change 3, and 2 count: c1",
		"sync",
		"carries out b")
	expectOutcome(t, b, nil)
	expectNoOutcome(t, c)

	// When the broker is closed, everything is made safe.
	h.round(input{changes: []*pendingChange{changeOf("d", true)}, last: true},
		"sync")
}

// However long the last round took, a broker counts one tick for it. Only a leader
// counts more, up to three.
func TestHowTimePasses(t *testing.T) {
	h := newJournalByHand(t)
	for _, c := range []struct {
		role   role
		passed time.Duration // in ticks
		ticked bool
		want   int
	}{
		{following, 0, false, 0}, {following, 0, true, 1}, {following, 5, false, 0}, {following, 5, true, 1},
		{asking, 5, true, 1}, {standing, 5, true, 1},
		{leading, 0, false, 0}, {leading, 0, true, 1}, {leading, 1, false, 0}, {leading, 1, true, 1},
		{leading, 2, false, 2}, {leading, 2, true, 2}, {leading, 3, false, 3}, {leading, 50, true, 3},
	} {
		h.raft.role = c.role
		h.lastTick = time.Now().Add(-c.passed * h.tickTime)
		if got := h.ticks(c.ticked); got != c.want {
			t.Errorf("role %d, %d ticks after the last round, and the clock says that it is time (%t): %d ticks count, want %d", c.role, c.passed, c.ticked, got, c.want)
		}
		if got := h.ticks(false); c.want > 0 && got != 0 {
			t.Errorf("role %d: the same time was counted again", c.role)
		}
	}
}

// What the others have confirmed since the last round counts already. The client gets
// its answer before the leader waits for its disk again. But if the leader's own disk
// does not have the change yet, that comes first.
func TestNobodyWaitsForTheNextSync(t *testing.T) {
	h := newJournalByHand(t)
	h.lead()
	h.round(from(2, 1, appendAnswer{fits: true, has: 1}), "takes over")
	a, b, c, d := changeOf("a", false), changeOf("b", false), changeOf("c", true), changeOf("d", false)
	h.round(input{changes: []*pendingChange{a}},
		"to 2 in term 1: after change 1, and 1 count: a1",
		"sync")
	h.round(from(2, 1, appendAnswer{fits: true, has: 2}).and(input{changes: []*pendingChange{b}}),
		"to 2 in term 1: after change 2, and 2 count: b1",
		"carries out a",
		"sync")
	expectOutcome(t, a, nil)
	expectNoOutcome(t, b)

	// Nobody waits for c, so it is only written. Broker 2 has it on its disk first.
	h.round(from(2, 1, appendAnswer{fits: true, has: 3}), "carries out b")
	h.round(input{changes: []*pendingChange{c}},
		"to 2 in term 1: after change 3, and 3 count: c1")
	h.round(from(2, 1, appendAnswer{fits: true, has: 4}).and(input{changes: []*pendingChange{d}}),
		"to 2 in term 1: after change 4, and 3 count: d1",
		"sync",
		"carries out c")
}

// The clients of an old leader wait for their changes. Then it hears from the
// new leader, which has something else in the same places, and that counts
// already. Nobody may take this for the change of the client.
func TestAnotherChangeInTheSamePlace(t *testing.T) {
	h := newJournalByHand(t)
	h.lead()
	h.round(from(2, 1, appendAnswer{fits: true, has: 1}), "takes over")
	x, y := changeOf("x", false), changeOf("y", false)
	h.round(input{changes: []*pendingChange{x}},
		"to 2 in term 1: after change 1, and 1 count: x1",
		"sync")

	// The message comes first. So y is refused, and does not get into the
	// journal at all.
	theirs := append([]entry{{number: 2, term: 2}}, wordsFrom(3, 2, "a", "b")...)
	h.round(from(3, 2, appendRequest{after: 1, afterTerm: 1, entries: theirs, committed: 3}).and(input{changes: []*pendingChange{y}}),
		"writes down term 2 and vote -1",
		"sync",
		"to 3 in term 2: fits: true, I have 4",
		"carries out a")
	expectOutcome(t, x, errNotLeader)
	expectOutcome(t, y, errNotLeader)
	if err := h.ready(); err != errNotLeader {
		t.Errorf("the old leader says %v, want %q", err, errNotLeader)
	}
	if got, want := showAll(entriesIn(t, h.files.dir)), "-1 x1 -2 a2 b2"; got != want {
		t.Errorf("the journal has %q, want %q", got, want)
	}
}

// Clients wait for a new leader, or for the end of this one. They are woken up
// when there is something new, and not before.
func TestAChangeOfTheLeaderIsAnnounced(t *testing.T) {
	h := newJournalByHand(t)
	step := func(in input, wantLeader int32, wantTerm int64, wantNews bool) {
		t.Helper()
		_, changed := h.currentLeader()
		_, over := h.leads()
		h.journal.round(in.messages, in.changes, in.ticked, in.last)
		leader, _ := h.currentLeader()
		term, _ := h.leads()
		if leader != wantLeader || term != wantTerm {
			t.Errorf("broker %d is the leader, and broker 1 leads in term %d; want broker %d and term %d", leader, term, wantLeader, wantTerm)
		}
		if isClosed(changed) != wantNews || isClosed(over) != wantNews {
			t.Errorf("there was news: %t (and %t for those who wait for the end of this leader), want %t", isClosed(changed), isClosed(over), wantNews)
		}
	}
	tick := input{ticked: true}

	step(tick, nobody, 0, false)
	step(from(2, 1, appendRequest{entries: []entry{{number: 1, term: 1}}}), 2, 0, true)
	step(from(2, 1, appendRequest{after: 1, afterTerm: 1}), 2, 0, false)
	for h.raft.silence < h.raft.patience-1 {
		step(tick, 2, 0, false)
	}
	step(tick, nobody, 0, true)
	step(from(3, 1, voteAnswer{trial: true, yes: true}), nobody, 0, false)
	step(from(3, 2, voteAnswer{yes: true}), 1, 0, true)
	step(from(3, 2, appendAnswer{fits: true, has: 2}), 1, 2, true)
	step(tick, 1, 2, false)
	step(input{changes: []*pendingChange{changeOf("a", false)}}, 1, 2, false)
	step(from(2, 5, voteRequest{lastNumber: 9, lastTerm: 4}), nobody, 0, true)
}

// A leader knows which brokers are up: those that it has heard from since it
// leads, and lately. By the time when it takes over, it knows that already.
func TestWhichBrokersAreUp(t *testing.T) {
	h := newJournalByHand(t)
	expect := func(want ...int32) {
		t.Helper()
		if up, inSync := h.brokers(); !slices.Equal(up, want) || !slices.Equal(inSync, want) {
			t.Errorf("brokers %v are up, and %v keep up, want %v", up, inSync, want)
		}
	}
	atTakeOver := []int32{}
	h.takeOver = func() error {
		atTakeOver, _ = h.brokers()
		return nil
	}
	h.lead()
	expect(1)
	h.journal.round(from(2, 1, appendAnswer{fits: true, has: 1}).messages, nil, false, false)
	expect(1, 2)
	if !slices.Equal(atTakeOver, []int32{1, 2}) {
		t.Errorf("when it took over, brokers %v were up, want 1 and 2", atTakeOver)
	}
	h.journal.round(from(3, 1, appendAnswer{fits: true, has: 1}).messages, nil, false, false)
	expect(1, 2, 3)
	for range electionTicks - 1 {
		h.journal.round(from(2, 1, appendAnswer{fits: true, has: 1}).messages, nil, true, false)
		expect(1, 2, 3)
	}
	h.journal.round(from(2, 1, appendAnswer{fits: true, has: 1}).messages, nil, true, false)
	expect(1, 2)
	h.journal.round(from(3, 1, appendAnswer{fits: true, has: 1}).messages, nil, false, false)
	expect(1, 2, 3)
}

// A broker can be up, and still not keep up: it has lost its disk, or it needs
// changes that the leader has forgotten. The log says so once.
func TestWhichBrokersKeepUp(t *testing.T) {
	lines := captureLog(t)
	h := newJournalByHand(t)
	h.lead()
	h.round(from(2, 1, appendAnswer{fits: true, has: 1}), "takes over")
	h.round(input{changes: []*pendingChange{changeOf("a", false)}},
		"to 2 in term 1: after change 1, and 1 count: a1",
		"sync")
	h.round(from(2, 1, appendAnswer{fits: true, has: 2}), "carries out a")
	h.raft.forget(2)
	for _, c := range []struct {
		what   string
		answer appendAnswer
		inSync []int32
		logged string
	}{
		{"it does not have change 1", appendAnswer{fits: false, has: 0}, []int32{1, 2}, "broker 3 is too far behind: it needs change 1, and this broker only has the changes from 3 on"},
		{"it has a copy", appendAnswer{fits: true, has: 2}, []int32{1, 2, 3}, ""},
		{"it has lost its disk", appendAnswer{fits: true, has: 2, newcomer: 7}, []int32{1, 2}, "broker 3 has started with an empty folder"},
		{"it has everything again", appendAnswer{fits: true, has: 3}, []int32{1, 2, 3}, ""},
		{"it has lost the next disk", appendAnswer{fits: true, has: 3, newcomer: 8}, []int32{1, 2}, "broker 3 has started with an empty folder"},
	} {
		lines.clear()
		for range 3 {
			h.journal.round(from(3, 1, c.answer).messages, nil, false, false)
		}
		if up, inSync := h.brokers(); !slices.Equal(up, []int32{1, 2, 3}) || !slices.Equal(inSync, c.inSync) {
			t.Errorf("%s: brokers %v are up, and %v keep up, want all of them and %v", c.what, up, inSync, c.inSync)
		}
		if got := strings.Count(lines.String(), "\n"); c.logged == "" && got != 0 || c.logged != "" && (got != 1 || !strings.Contains(lines.String(), c.logged)) {
			t.Errorf("%s: the log has %q, want one line with %q", c.what, lines, c.logged)
		}
	}
}

// For a broker that has lost its disk the leader adds an empty change, like the one
// that it began with. But it leads already. If it took over once more, it would
// forget what the clients have done since.
func TestTakingOverOnlyOnce(t *testing.T) {
	captureLog(t)
	h := newJournalByHand(t)
	h.lead()
	h.round(from(2, 1, appendAnswer{fits: true, has: 1}), "takes over")
	h.round(from(3, 1, appendAnswer{fits: true, has: 1, newcomer: 7}),
		"to 2 in term 1: after change 1, and 1 count: -1",
		"to 3 in term 1: after change 1, and 1 count: -1",
		"sync")
	h.round(from(2, 1, appendAnswer{fits: true, has: 2}))
	if h.raft.carriedOut != 2 {
		t.Errorf("%d changes were carried out, want 2", h.raft.carriedOut)
	}
}

// A new leader finds changes in its journal from the leaders before it. It takes
// over when it has carried out all of them, and not before.
func TestTakingOverComesLast(t *testing.T) {
	h := newJournalByHand(t)
	h.round(from(2, 1, appendRequest{entries: append([]entry{{number: 1, term: 1}}, wordsFrom(2, 1, "a")...)}),
		"writes down term 1 and vote -1",
		"sync",
		"to 2 in term 1: fits: true, I have 2")
	h.round(from(3, 2, appendRequest{after: 2, afterTerm: 1, entries: append([]entry{{number: 3, term: 2}}, wordsFrom(4, 2, "b")...)}),
		"writes down term 2 and vote -1",
		"sync",
		"to 3 in term 2: fits: true, I have 4")

	h.restart()
	h.lead()
	h.round(from(2, 3, appendAnswer{fits: true, has: 5}),
		"carries out a",
		"carries out b",
		"takes over")
	if err := h.ready(); err != nil {
		t.Errorf("the new leader says %v", err)
	}
}

// A checkpoint is made in the middle of things: there are changes that do not
// count yet, and a newer term has begun.
func TestACheckpointInTheMiddle(t *testing.T) {
	h := newJournalByHand(t)
	h.setSize(1)
	h.round(from(2, 3, appendRequest{entries: wordsFrom(1, 3, "a", "b", "c", "d")}),
		"writes down term 3 and vote -1",
		"sync",
		"to 2 in term 3: fits: true, I have 4") // and no checkpoint, because nothing counts yet
	h.round(from(2, 3, appendRequest{after: 4, afterTerm: 3, committed: 2}).
		and(from(3, 5, voteRequest{lastNumber: 9, lastTerm: 4})),
		"writes down term 5 and vote 3",
		"to 2 in term 3: fits: true, I have 4",
		"to 3 in term 5: yes: true",
		"carries out a",
		"carries out b",
		"checkpoint after change 2 of term 3",
		`begins a new file with "c3 d3"`)
	h.checkpoints.Wait()

	// What did not count yet is in both files.
	if got, want := journalFileNames(t, h.files.dir), "1 3"; got != want {
		t.Errorf("the journal has the files %s, want %s", got, want)
	}
	if got, want := showAll(entriesIn(t, h.files.dir)), "a3 b3 c3 d3 c3 d3"; got != want {
		t.Errorf("the files have %q, want %q", got, want)
	}

	// It goes on in the new file.
	h.round(from(3, 5, appendRequest{after: 3, afterTerm: 3, entries: wordsFrom(4, 5, "x"), committed: 3}),
		"sync",
		"to 3 in term 5: fits: true, I have 4",
		"carries out c",
		"checkpoint after change 3 of term 3",
		`begins a new file with "x5"`)
	h.checkpoints.Wait()
	if got, want := showAll(entriesIn(t, h.files.dir)), "c3 d3 x5 x5"; got != want {
		t.Errorf("then the files have %q, want %q", got, want)
	}
}

// It is time for a checkpoint, and nobody waits for the last changes. They go
// into the new file, and that file is safe. So there is no need to make the old
// one safe as well.
func TestACheckpointBeforeALazyChangeIsSafe(t *testing.T) {
	h := newJournalByHand(t)
	h.lead()
	h.round(from(2, 1, appendAnswer{fits: true, has: 1}), "takes over")
	h.setSize(1)
	h.round(input{changes: []*pendingChange{changeOf("a", true)}},
		"to 2 in term 1: after change 1, and 1 count: a1",
		"checkpoint after change 1 of term 1",
		`begins a new file with "a1"`)
	h.checkpoints.Wait()
	h.forgetOldChanges() // if the checkpoint was quick, this has happened already
	h.setSize(1000)

	// The disk has everything, so a tick only gives the others a sign of life.
	h.round(input{ticked: true},
		"to 2 in term 1: after change 1, and 1 count:",
		"to 3 in term 1: after change 1, and 1 count:")
	h.round(input{changes: []*pendingChange{changeOf("b", false)}},
		"sync")
	if got, want := showAll(entriesIn(t, h.files.dir)), "-1 a1 a1 b1"; got != want {
		t.Errorf("the files have %q, want %q", got, want)
	}
}

// A broker with an empty folder does not vote, until it has everything that the
// leader wants it to have. That it is a newcomer no more is a promise as well: the
// others hear of it when it is on the disk.
func TestRoundsOfANewcomer(t *testing.T) {
	lines := captureLog(t)
	h := newJournalIn(t, t.TempDir())
	if got := strings.Count(lines.String(), "this broker has an empty folder"); got != 1 {
		t.Errorf("that the folder is empty was logged %d times, want once", got)
	}
	disk := h.raft.disks[0]
	h.did = nil
	h.round(from(3, 3, voteRequest{lastNumber: 9, lastTerm: 2}),
		"writes down term 3 and vote -1, as a newcomer",
		"to 3 in term 3: yes: false")
	h.round(from(2, 3, appendRequest{entries: wordsFrom(1, 3, "a"), committed: 1}),
		"sync",
		"to 2 in term 3: fits: true, I have 1, and I am a newcomer",
		"carries out a")

	// The leader has heard of it. Change 2 is the one that decides, and it is not
	// enough to have it in memory.
	sign := appendRequest{after: 2, afterTerm: 3, committed: 2, newcomer: disk, enough: 2}
	h.round(from(2, 3, appendRequest{after: 1, afterTerm: 3, committed: 2, newcomer: disk, enough: 2, entries: wordsFrom(2, 3, "b")}),
		"sync",
		"to 2 in term 3: fits: true, I have 2, and I am a newcomer",
		"carries out b")
	h.restart()
	h.round(from(2, 3, appendRequest{after: 2, afterTerm: 3, committed: 2, newcomer: disk + 1, enough: 2}),
		"to 2 in term 3: fits: true, I have 2, and I am a newcomer",
		"carries out a",
		"carries out b")
	h.round(from(2, 3, sign),
		"writes down term 3 and vote -1",
		"to 2 in term 3: fits: true, I have 2")
	h.restart()
	h.round(from(3, 4, voteRequest{lastNumber: 2, lastTerm: 3}),
		"writes down term 4 and vote 3",
		"to 3 in term 4: yes: true")
	if got := strings.Count(lines.String(), "votes from now on"); got != 1 {
		t.Errorf("that the broker votes again was logged %d times, want once", got)
	}
}

// A broker is too far behind, and gets a copy of everything up to change 70. The
// newest term comes first, then the copy, and only then the leader hears of it.
func TestRoundsOfABrokerThatGetsACopy(t *testing.T) {
	h := newJournalByHand(t)
	expect := func(when string, wantCopy bool) {
		t.Helper()
		if needsCopy, leader := h.isTooFarBehind(); needsCopy != wantCopy || leader != 2 {
			t.Errorf("%s: it needs a copy: %t, and broker %d leads; want %t, and broker 2", when, needsCopy, leader, wantCopy)
		}
	}
	h.round(from(2, 3, appendRequest{entries: wordsFrom(1, 3, "a", "b"), committed: 1}),
		"writes down term 3 and vote -1",
		"sync",
		"to 2 in term 3: fits: true, I have 2",
		"carries out a")
	expect("at first", false)
	h.round(from(2, 3, appendRequest{after: 50, afterTerm: 3, committed: 60}),
		"to 2 in term 3: fits: false, I have 2")
	expect("when something is missing", false)
	h.round(from(2, 3, appendRequest{after: 50, afterTerm: 3, committed: 60, tooFarBehind: true}),
		"to 2 in term 3: fits: false, I have 2")
	expect("when the leader has forgotten it", true)

	// Meanwhile somebody has begun term 5, and change 70 is from there.
	h.did = nil
	if err := h.startFrom(entry{number: 70, term: 5}, func() error { h.note("stores the copy"); return nil }); err != nil {
		t.Fatal(err)
	}
	want := []string{"writes down term 5 and vote -1", `begins a new file with ""`, "stores the copy"}
	if !slices.Equal(h.did, want) {
		t.Errorf("the broker did %q, want %q", h.did, want)
	}
	h.noteProgress()
	expect("with the copy", false)
	if got := h.progress(); got != 70 {
		t.Errorf("then it has carried out everything up to change %d, want 70", got)
	}

	// The old leader does not count any more, and the journal goes on.
	h.round(from(2, 3, appendRequest{after: 2, afterTerm: 3, entries: wordsFrom(3, 3, "c"), committed: 3}),
		"to 2 in term 5: fits: false, I have 0")
	h.round(from(3, 5, appendRequest{after: 69, afterTerm: 5, entries: wordsFrom(70, 5, "x", "y"), committed: 71}),
		"to 3 in term 5: fits: true, I have 70")
	h.round(from(3, 5, appendRequest{after: 70, afterTerm: 5, entries: wordsFrom(71, 5, "y"), committed: 71}),
		"sync",
		"to 3 in term 5: fits: true, I have 71",
		"carries out y")
	if got, want := journalFileNames(t, h.files.dir)+": "+showAll(entriesIn(t, h.files.dir)), "71: y5"; got != want {
		t.Errorf("the journal has %q, want %q", got, want)
	}
}
