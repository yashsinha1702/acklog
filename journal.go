package main

// Whatever the broker stores goes into one list first: every batch of
// messages, every new topic, every offset that a consumer group commits, and
// what share groups do with their messages. That list is the journal.
//
// Every change goes the same way:
//
//  1. It is written at the end of the journal, which is a file, and the broker
//     waits until the disk has it (journal_files.go).
//  2. From a certain moment on, the change counts.
//  3. It is carried out: a batch is added to the file of its partition, a new
//     topic to the list of topics, and so on. Then whoever asked for the
//     change gets an answer.
//
// If there is only one broker, a change counts as soon as its disk has it.
//
// If there are several, they all keep the same journal. One of them leads, and
// takes the changes from the clients. It sends them to the others, and a change
// counts when most of the brokers have it on their disks. So it is still there
// if one of three brokers is gone for good. Who leads, and which changes count,
// is decided by the rules in raft.go. A single broker follows them too. It has
// the only vote, so it leads right away.
//
// If a broker is stopped somewhere in between, nothing is lost. At the next
// start it carries out what is in the journal, and is back where it was. If it
// was away for so long that the others do not have the changes any more that it
// has missed, or if its disk is gone, it gets a copy of everything (copy.go).
//
// This writes every message twice. It is worth it for three reasons:
//
//   - One wait for the disk is enough for everything that has come in,
//     whatever it is and whichever partition it is for. Before there was a
//     journal, every partition had to wait for a file of its own.
//   - Everything is in one order, so after a crash it all fits together. There
//     is no committed offset for a message that is gone.
//   - Brokers that carry out the same list end up with the same data.
//
// # Keeping it short
//
// A list that only grows would fill the disk one day, and it would take longer
// and longer to carry it out at the start. So when a file has become long, the
// broker makes a checkpoint: it writes down how everything stands after the
// last change that it has carried out (checkpoint.go). The changes up to that
// one are not needed any more. The journal goes on in a new file, and once the
// disk has the checkpoint, the old file can be deleted.

import (
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

const (
	// journalSize is how long a file of the journal gets, in megabytes,
	// before the broker makes a checkpoint. The flag -journal-size changes it.
	journalSize = 64

	// maxRound is about how many bytes of changes are written at once. If more
	// are in line, the rest has to wait for the next round. Otherwise a few
	// big requests could need a lot of memory, and hold up everyone else.
	maxRound = 16 * 1024 * 1024

	// maxOtherFields is more than what a change can have next to a batch of
	// messages, and more than what a message to another broker can have next to
	// the changes in it.
	maxOtherFields = 1024
)

var (
	// errJournalClosed is for a change that comes when the broker is stopping.
	errJournalClosed = errors.New("the journal is closed")

	errChangeTooLong = errors.New("the change is too long")

	// errNotLeader is for a change that comes to a broker that does not lead,
	// or that stopped leading before the change counted. In the second case
	// nobody knows yet what becomes of the change: the next leader may have it
	// or not.
	errNotLeader = errors.New("this broker does not lead")
)

// journal is the list of changes, together with the goroutine that writes
// them down and carries them out.
type journal struct {
	files *journalFiles // the journal on the disk
	vote  *voteFile     // what the disk has about elections
	raft  *raft         // the rules by which the brokers agree on the journal
	send  func(message) // sends a message to another broker, and does not wait for anything

	// carryOut does what a change says (step 3 above). It is called for one
	// change after another, in the order of the journal. An error means that
	// the broker could not do it, for example because the disk is full.
	carryOut func(change []byte) (outcome, error)

	// takeOver is called when this broker begins to lead. By then it has
	// carried out every change from the leaders before it.
	takeOver func() error

	// takeCheckpoint notes how everything stands after the change with the
	// given number and term. It is called between two changes, so it has to be
	// quick. The function that it returns does the slow part, which is to store
	// the note on the disk. More changes are carried out in the meantime.
	takeCheckpoint func(number, term int64) (store func() error)

	tickTime  time.Duration // how long a tick of the clock is in raft.go
	maxChange int           // how long a change can be
	wake      chan struct{} // tells run that something has arrived, or that it is time to stop
	stopped   chan struct{} // closed when run has come to its end

	mu              sync.Mutex
	rounds          int64            // how many rounds have begun
	inLine          []*pendingChange // the changes that wait for the next round, in order
	messages        []message        // what other brokers have sent, in order
	closed          bool
	leading         int64     // the term in which this broker leads and has taken over, or 0
	leader          int32     // who leads as far as this broker knows, or nobody
	gaveUpAt        time.Time // when this broker last stopped being the leader
	up, inSync      []int32   // if this broker leads: which ones are running, and which of them keep up
	carriedOut      int64     // the last change that was carried out as of the last round
	broken          error     // set when something went wrong, see fail
	checkpointAfter int64     // how many bytes a file gets before it is time for a checkpoint
	checkpointing   bool      // whether a checkpoint is being stored
	oldest          int64     // the oldest change that is still in the files, as of the last checkpoint

	needsCopy     bool          // whether this broker is too far behind
	hangs         bool          // whether the disk hangs, see hanging_disk.go
	leaderChanged *signal       // announced when leading or leader changes
	gaveUp        chan struct{} // tells the server that this broker led, and that its disk hangs
	failed        chan struct{} // closed when something went wrong, see fail

	// The files, the rules and the fields below belong to the goroutine in run.
	// It holds this lock while it does a round. Whoever holds it in between can
	// use them, too, and whatever the changes are carried out on (see copy.go).
	atWork   sync.Mutex
	waiting  []*pendingChange // the changes that are in the journal and do not count yet, in order
	lastTick time.Time        // when time has last passed for the rules, see ticks

	// What was true after the last round, for the log.
	knownLeader    int32
	knownTerm      int64
	knownLost      map[int32]bool  // which brokers were too far behind
	knownNewcomers map[int32]int64 // the numbers of their disks, see raft.go
	knownNewcomer  bool            // whether this broker is one

	checkpoints sync.WaitGroup // counts the checkpoint that is being stored
}

// pendingChange is a change on its way through the journal.
type pendingChange struct {
	change []byte
	lazy   bool  // nobody waits for it, see addLazily
	number int64 // where it is in the journal, once it is there
	term   int64

	finished chan struct{} // closed when it is known what came of the change
	outcome  outcome
	err      error
}

// outcome is what came of a change that has been carried out.
type outcome struct {
	number  int64 // for a batch the offset of its first message, for producer IDs the first of them
	refused error // why nothing was changed after all, for example: the topic exists already
}

// wait waits until the change has been carried out, and returns what came of
// it. An error means that the change was refused, that this broker does not
// lead, or that it cannot store anything any more.
func (p *pendingChange) wait() (number int64, err error) {
	<-p.finished
	if p.err != nil {
		return 0, p.err
	}
	return p.outcome.number, p.outcome.refused
}

func (p *pendingChange) finish(result outcome, err error) {
	p.outcome, p.err = result, err
	close(p.finished)
}

func finishAll(changes []*pendingChange, err error) {
	for _, p := range changes {
		p.finish(outcome{}, err)
	}
}

func newJournal(files *journalFiles, vote *voteFile) *journal {
	return &journal{
		files:           files,
		vote:            vote,
		send:            func(message) {},
		takeOver:        func() error { return nil },
		tickTime:        tickTime,
		maxChange:       maxRequestSize + maxOtherFields,
		wake:            make(chan struct{}, 1),
		stopped:         make(chan struct{}),
		checkpointAfter: journalSize * 1024 * 1024,
		leader:          nobody,
		up:              []int32{vote.id},
		inSync:          []int32{vote.id},
		leaderChanged:   newSignal(),
		gaveUp:          make(chan struct{}, 1),
		failed:          make(chan struct{}),
		knownLeader:     nobody,
		knownLost:       make(map[int32]bool),
		knownNewcomers:  make(map[int32]int64),
		lastTick:        time.Now(),
	}
}

// ---- what comes in ----

// add puts a change in line for the journal, and returns at once. The caller
// then calls wait, to find out what came of it.
//
// Changes are written and carried out in the order in which they were added.
// So if changes have to stay in order, it is enough to hold a lock while
// adding them.
func (j *journal) add(change []byte) *pendingChange {
	return j.putInLine(&pendingChange{change: change})
}

// addLazily is for a change that nobody waits for, because it would do no harm
// if a power cut took it away. It is written like any other change, but it is no
// reason to wait for the disk. The next change that somebody waits for does
// that for both, or the next tick.
func (j *journal) addLazily(change []byte) {
	j.putInLine(&pendingChange{change: change, lazy: true})
}

func (j *journal) putInLine(p *pendingChange) *pendingChange {
	p.finished = make(chan struct{})
	if len(p.change) > j.maxChange {
		p.finish(outcome{}, errChangeTooLong)
		return p
	}

	j.mu.Lock()
	defer j.mu.Unlock()

	if j.closed {
		p.finish(outcome{}, errJournalClosed)
		return p
	}
	j.inLine = append(j.inLine, p)
	j.wakeUp()
	return p
}

// receive takes in a message from another broker, and returns at once.
func (j *journal) receive(m message) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if !j.hangs {
		j.messages = append(j.messages, m)
		j.wakeUp()
		return
	}
	// Nobody is going to take it in, see hanging_disk.go. But if it is from a leader,
	// clients can go there.
	if _, isLeader := m.body.(appendRequest); isLeader {
		j.changeLeader(m.from)
	}
}

// wakeUp tells run that there is something to do.
func (j *journal) wakeUp() {
	select {
	case j.wake <- struct{}{}:
	default: // it has been told already, and did not get to it yet
	}
}

// whatArrived takes what has come in since the last round, or as much of it as
// fits in a round.
func (j *journal) whatArrived() (messages []message, changes []*pendingChange, closed bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.rounds++

	count, size := 0, 0
	for count < len(j.inLine) && size < maxRound {
		size += len(j.inLine[count].change)
		count++
	}
	changes = j.inLine[:count]
	j.inLine = append([]*pendingChange(nil), j.inLine[count:]...)
	if len(j.inLine) > 0 {
		j.wakeUp() // for the rest
	}
	messages, j.messages = j.messages, nil
	return messages, changes, j.closed && len(j.inLine) == 0
}

// ---- round by round ----

// run does the work of the journal, round by round, until it is closed.
//
// While it waits for the disk, more changes get in line. The next round takes
// all of them at once, so they share the next wait. The busier the broker is,
// the more changes each wait covers.
func (j *journal) run() {
	defer close(j.stopped)
	clock := time.NewTicker(j.tickTime)
	defer clock.Stop()

	for {
		ticked := false
		select {
		case <-j.wake:
		case <-clock.C:
			ticked = true
		}
		messages, changes, last := j.whatArrived()
		j.round(messages, changes, ticked, last)
		if last {
			// These do not count yet, and this broker is not going to find out
			// whether they ever will.
			finishAll(j.waiting, errJournalClosed)
			return
		}
	}
}

// round does everything that there is to do now. It waits for the disk, unless
// all that came in is changes that nobody waits for. last says that the journal
// is being closed after this round.
func (j *journal) round(messages []message, changes []*pendingChange, ticked, last bool) {
	j.atWork.Lock()
	defer j.atWork.Unlock()

	if err := j.failure(); err != nil {
		finishAll(changes, err)
		return
	}
	somebodyWaits := ticked || last || len(messages) > 0

	for _, m := range messages {
		j.raft.receive(m)
	}
	if j.hasHung() {
		j.raft.giveUp()
	}
	for range j.ticks(ticked) {
		j.raft.tick()
	}
	for _, p := range changes {
		somebodyWaits = somebodyWaits || !p.lazy
		number, ok := j.raft.add(p.change)
		if !ok {
			p.finish(outcome{}, errNotLeader)
			continue
		}
		p.number, p.term = number, j.raft.term
		j.waiting = append(j.waiting, p)
	}
	j.noteLeader()
	j.noteOthers()

	err := j.work(somebodyWaits)
	if err == nil {
		err = j.checkpointIfLong()
	}
	if err != nil {
		// Whatever could not be carried out now is not going to be, and neither
		// is anything after it.
		finishAll(j.waiting, j.fail(err))
		j.waiting = nil
		return
	}
	j.noteProgress()
	j.forgetOldChanges()
}

// ticks returns how many ticks have passed for the rules since the last round.
//
// It is one at most, however long that round took. If the disk has kept this
// broker busy for a second, it must not think that the others were silent for a
// second: their messages may just be waiting here.
//
// But a leader that is cut off should notice that soon, also if its disk is slow. Its
// clients stay with it until then, and hear nothing new. So a leader counts up to
// three.
func (j *journal) ticks(ticked bool) int {
	passed := int(time.Since(j.lastTick) / j.tickTime)
	switch {
	case j.raft.role == leading && passed > 1:
		passed = min(passed, 3)
	case ticked:
		passed = 1
	default:
		return 0
	}
	j.lastTick = time.Now()
	return passed
}

// noteProgress notes how far this broker is, for those who want to know.
func (j *journal) noteProgress() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.carriedOut, j.needsCopy = j.raft.carriedOut, j.raft.needsCopy
}

// work does what the rules want done now, in the order that they ask for. The
// top of raft.go says why the order matters.
//
// If nobody waits for the disk, work stops when everything is written. To the
// rules it looks as if the disk were still busy: they are going to ask for the
// same changes to be saved again.
func (j *journal) work(somebodyWaits bool) error {
	for _, m := range j.raft.takeRequests() {
		j.send(m)
	}
	if j.raft.role == leading {
		// The others may have confirmed some changes since the last round. The clients
		// that wait for those should not have to wait for this disk once more.
		if err := j.carryOutCommitted(); err != nil {
			return err
		}
	}

	unsaved := j.raft.unsaved()
	if unsaved.newVote {
		if err := j.vote.store(unsaved.term, unsaved.votedFor, unsaved.newcomer); err != nil {
			return err
		}
	}
	if err := j.files.write(unsaved.entries); err != nil {
		return err
	}
	if !somebodyWaits {
		return nil
	}
	if err := j.files.makeSafe(); err != nil {
		return err
	}
	j.raft.saved()

	for _, m := range j.raft.takeAnswers() {
		j.send(m)
	}
	return j.carryOutCommitted()
}

func (j *journal) carryOutCommitted() error {
	for _, e := range j.raft.takeCommitted() {
		if err := j.carryOutEntry(e); err != nil {
			return err
		}
	}
	return nil
}

// carryOutEntry carries out a change that counts. If somebody here waits for
// it, they get their answer.
func (j *journal) carryOutEntry(e entry) error {
	var result outcome
	var err error
	if len(e.change) > 0 {
		result, err = j.carryOut(e.change)
	} else if j.raft.role == leading && e.term == j.raft.term && e.term != j.leading {
		// This is the empty change that this broker began with as the leader. So
		// everything from the leaders before it has been carried out by now.
		if err = j.takeOver(); err == nil {
			j.setLeading(e.term)
		}
	}
	if err != nil {
		return err
	}
	if len(j.waiting) > 0 && j.waiting[0].number == e.number && j.waiting[0].term == e.term {
		j.waiting[0].finish(result, nil)
		j.waiting = j.waiting[1:]
	}
	return nil
}

// noteLeader looks who leads now. If it is not this broker any more, everyone
// who still waits for a change here is told so.
//
// This comes before the other brokers hear anything from this one. So when they
// send a client's request here, because this broker leads, it knows that too
// (see ask in leader.go).
func (j *journal) noteLeader() {
	if j.raft.role != leading {
		j.setLeading(0)
		finishAll(j.waiting, errNotLeader)
		j.waiting = nil
	}
	j.setLeader(j.raft.leader)

	if j.knownNewcomer && !j.raft.newcomer {
		log.Print("this broker has everything that it needs, and votes from now on")
	}
	j.knownNewcomer = j.raft.newcomer
	if j.raft.leader == j.knownLeader && j.raft.term == j.knownTerm {
		return
	}
	if len(j.raft.others) > 0 {
		if j.raft.leader != nobody {
			log.Printf("broker %d leads (term %d)", j.raft.leader, j.raft.term)
		} else if j.knownLeader != nobody {
			log.Printf("broker %d does not lead any more, or cannot be reached", j.knownLeader)
		}
	}
	j.knownLeader, j.knownTerm = j.raft.leader, j.raft.term
}

// noteOthers looks how the other brokers are doing, if this one leads. When one
// of them is too far behind, or has lost its disk, there is a line in the log.
func (j *journal) noteOthers() {
	if len(j.raft.others) == 0 {
		return
	}
	up, inSync := []int32{j.raft.id}, []int32{j.raft.id}
	for _, p := range j.raft.others {
		lost := j.raft.role == leading && p.lost
		if p.newcomer != 0 && p.newcomer != j.knownNewcomers[p.id] {
			log.Printf("broker %d has started with an empty folder: until it has everything, it does not vote, and its copies do not count", p.id)
		}
		if lost && !j.knownLost[p.id] {
			log.Printf("broker %d is too far behind: it needs change %d, and this broker only has the changes from %d on. So it gets a copy of everything",
				p.id, p.next, j.raft.entries[0].number+1)
		}
		j.knownLost[p.id], j.knownNewcomers[p.id] = lost, p.newcomer
		if p.isUp() {
			up = append(up, p.id)
			if !lost && p.newcomer == 0 {
				inSync = append(inSync, p.id)
			}
		}
	}
	slices.Sort(up)
	slices.Sort(inSync)

	j.mu.Lock()
	defer j.mu.Unlock()
	j.up, j.inSync = up, inSync
}

// setLeading notes in which term this broker leads, or with 0 that it does not.
func (j *journal) setLeading(term int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.hangs {
		term = 0 // everyone has been told already that this broker does not lead
	}
	if term != j.leading {
		j.leading = term
		j.leaderChanged.announce()
	}
}

func (j *journal) setLeader(leader int32) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.changeLeader(leader)
}

// changeLeader is setLeader for someone who holds the mutex already.
func (j *journal) changeLeader(leader int32) {
	if leader == j.leader {
		return
	}
	if j.leader == j.vote.id {
		j.gaveUpAt = time.Now()
	}
	j.leader = leader
	j.leaderChanged.announce()
}

// hasJustLed says whether this broker was the leader until a moment ago, and does not
// know who is the next one.
func (j *journal) hasJustLed(moment time.Duration) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.leader == nobody && time.Since(j.gaveUpAt) < moment
}

// leads returns the term in which this broker leads, or 0 if it does not lead.
// As soon as that is not true any more, the channel is closed.
//
// A new leader leads from the moment when it has carried out everything from
// the leaders before it. A single broker always leads.
func (j *journal) leads() (term int64, changed <-chan struct{}) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.leading, j.leaderChanged.wait()
}

// currentLeader returns who leads as far as this broker knows, or nobody. As
// soon as that is not true any more, the channel is closed.
//
// A broker that has won an election is the leader right away, even if it still
// has to carry out something before it leads.
func (j *journal) currentLeader() (leader int32, changed <-chan struct{}) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.leader, j.leaderChanged.wait()
}

// ready returns why the journal does not take changes now, or nil if it does.
func (j *journal) ready() error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.broken == nil && j.leading == 0 {
		return errNotLeader
	}
	return j.broken
}

// isTooFarBehind says whether this broker needs a copy (copy.go), and returns
// the leader that can give it one, or nobody.
func (j *journal) isTooFarBehind() (needsCopy bool, leader int32) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.needsCopy, j.leader
}

// progress returns the last change that this broker has carried out.
func (j *journal) progress() int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.carriedOut
}

// brokers returns the IDs of the brokers that are running, and of those that
// also keep up with the leader. Only the leader knows that.
func (j *journal) brokers() (up, inSync []int32) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.up, j.inSync
}

// fail records that something went wrong: with writing the journal, with
// carrying out a change, or with a checkpoint. From now on the broker stores
// nothing more, and everyone who asks for a change is told so.
//
// Going on would be wrong. After a failed write nobody knows how much of it is
// in the file, and a change may not be carried out if the one before it was
// not. When the broker is started again, it goes by what the disk has.
//
// A single broker still lets clients read. If there are other brokers, this one
// does not talk to them any more, and if it was the leader, they choose another
// one. Clients should go there, so this broker stops (see Listen).
func (j *journal) fail(err error) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.broken == nil {
		j.broken = fmt.Errorf("the broker cannot store anything until it is started again: %w", err)
		log.Print(j.broken)
		close(j.failed)
	}
	return j.broken
}

// failure returns what went wrong, or nil.
func (j *journal) failure() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.broken
}

// setSize sets how many bytes a file of the journal gets before the broker makes
// a checkpoint.
func (j *journal) setSize(bytes int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.checkpointAfter = bytes
}

// close finishes the changes that are in line, as far as this broker can do that
// alone, and closes the journal.
func (j *journal) close() {
	j.mu.Lock()
	j.closed = true
	j.mu.Unlock()
	j.wakeUp()

	<-j.stopped
	j.checkpoints.Wait()
	j.files.close()
}

// ---- checkpoints ----

// checkpointIfLong makes a checkpoint if the file of the journal has become
// long. It notes how things stand now, lets the journal go on in a new file,
// and has the note stored in the background.
//
// While the last checkpoint is still being stored, there is no next one, and
// the file grows a little longer.
func (j *journal) checkpointIfLong() error {
	number := j.raft.carriedOut
	j.mu.Lock()
	due := j.files.size >= j.checkpointAfter && !j.checkpointing && number >= j.files.first
	if due {
		j.checkpointing = true
	}
	j.mu.Unlock()
	if !due {
		return nil
	}

	store := j.takeCheckpoint(number, j.raft.termOf(number))
	if err := j.files.goOn(number, j.raft.part(number, j.raft.last())); err != nil {
		return err
	}

	j.checkpoints.Add(1)
	go func() {
		defer j.checkpoints.Done()
		if err := store(); err != nil {
			j.fail(fmt.Errorf("making a checkpoint: %w", err))
			return
		}
		oldest := j.files.deleteOld(number)

		j.mu.Lock()
		defer j.mu.Unlock()
		j.checkpointing = false
		j.oldest = oldest
	}()
	return nil
}

// startFrom puts a copy in the place of the journal: a copy of everything up to
// this change. store puts its checkpoint on the disk. The caller holds atWork, and
// calls noteProgress when everything else is in its place, too.
//
// All of this is on the disk before the leader hears of it.
func (j *journal) startFrom(change entry, store func() error) error {
	j.raft.startFrom(change)
	if unsaved := j.raft.unsaved(); unsaved.newVote {
		if err := j.vote.store(unsaved.term, unsaved.votedFor, unsaved.newcomer); err != nil {
			return err
		}
	}
	if err := j.files.startFrom(change, store); err != nil {
		return err
	}
	j.raft.saved()
	return nil
}

// forgetOldChanges drops changes from the memory that nobody needs any more.
// The files are what is kept for a broker that is a little behind, and the
// memory has the same changes as they do. A broker without others keeps
// nothing.
func (j *journal) forgetOldChanges() {
	oldest := j.raft.carriedOut
	if len(j.raft.others) > 0 {
		j.mu.Lock()
		oldest = j.oldest
		j.mu.Unlock()
	}
	j.raft.forget(oldest)
}

// ---- when the broker starts ----

// open reads the journal, and carries out what is known to count: for a single
// broker everything, and otherwise nothing yet. It is called once, before
// start. The storage is where it was at the checkpoint, which was made after
// the change with this number and term.
func (j *journal) open(others []int32, checkpoint entry) error {
	disk, err := j.vote.load()
	if err != nil {
		return err
	}
	files, err := j.files.list()
	if err != nil {
		return err
	}
	if len(files) == 0 && disk.term == 0 {
		// Nothing has ever been stored here.
		if err := j.files.goOn(0, nil); err != nil {
			return err
		}
	}
	disk.checkpoint = checkpoint.number
	if disk.entries, err = j.files.open(checkpoint); err != nil {
		return err
	}

	j.raft = newRaft(j.vote.id, others, disk, rand.IntN)
	if j.knownNewcomer = j.raft.newcomer; j.knownNewcomer {
		log.Print("this broker has an empty folder. Either all brokers are new, or it has lost its disk. " +
			"It does not vote until it has heard from all others, or has everything that the leader has")
	}
	for _, e := range j.raft.takeCommitted() {
		if len(e.change) == 0 {
			continue
		}
		if _, err := j.carryOut(e.change); err != nil {
			return fmt.Errorf("%s: carrying out change %d: %w", j.files.pathWith(e.number), e.number, err)
		}
	}
	return nil
}

// start begins with the work. A single broker leads right away, so it takes
// changes as soon as start has returned.
func (j *journal) start() error {
	if len(j.raft.others) == 0 {
		j.raft.ask()
		j.noteLeader()
		if err := j.work(true); err != nil {
			return err
		}
	} else {
		go j.watch()
	}
	go j.run()
	return nil
}
