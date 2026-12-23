package main

import (
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The tests have their own clock. after(3) is three seconds after an
// arbitrary moment.
var testClockStart = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func after(seconds float64) time.Time {
	return testClockStart.Add(time.Duration(seconds * float64(time.Second)))
}

// picture draws a shared partition: its start offset, then one character for
// every message in its list. A dot is a free message, an x is a done one, and
// a locked message shows the first letter of the member that has it.
// "3|ab.x" is a partition that starts at offset 3, where offset 3 is locked
// for a, offset 4 for b, offset 5 is free and offset 6 is done.
func picture(p *sharedPartition) string {
	var list strings.Builder
	for _, m := range p.messages {
		switch m.state {
		case messageFree:
			list.WriteByte('.')
		case messageLocked:
			list.WriteByte(m.owner[0])
		case messageDone:
			list.WriteByte('x')
		}
	}
	return fmt.Sprintf("%d|%s", p.start, list.String())
}

func expectPicture(t *testing.T, p *sharedPartition, want string) {
	t.Helper()
	if got := picture(p); got != want {
		t.Errorf("the partition is %q, want %q", got, want)
	}
}

// take hands a member the next free messages of a partition, at most limit
// of them, with a lock of 30 seconds from now. It returns what was handed
// out.
func take(p *sharedPartition, member string, logEnd int64, limit int, now time.Time) []lockedRange {
	first, last, found := p.freeRun(logEnd, limit)
	if !found {
		return nil
	}
	return p.lock(member, first, last, now.Add(shareLockTime))
}

// one makes an acknowledgement that says the same about every message from
// first to last.
func one(first, last int64, what int8) acknowledgement {
	return acknowledgement{first: first, last: last, types: []int8{what}}
}

func expectRanges(t *testing.T, got []lockedRange, want ...lockedRange) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("handed out %v, want %v", got, want)
	}
}

// The README and the comments give these numbers, and they are the ones a
// Kafka broker has out of the box.
func TestTheNumbersForSharedPartitionsAreKafkas(t *testing.T) {
	if shareLockTime != 30*time.Second || maxDeliveries != 5 || maxMessagesInPlay != 2000 {
		t.Errorf("a lock lasts %v, a message is handed out %d times, and a list holds %d messages; want 30s, 5 and 2000",
			shareLockTime, maxDeliveries, maxMessagesInPlay)
	}
}

func TestANewPartitionHandsOutFromTheFirstMessage(t *testing.T) {
	p := &sharedPartition{}

	got := take(p, "a", 5, 3, after(0))
	expectRanges(t, got, lockedRange{first: 0, last: 2, deliveries: 1})
	expectPicture(t, p, "0|aaa")

	for i, m := range p.messages {
		if m.owner != "a" || !m.lockedUntil.Equal(after(30)) || m.deliveries != 1 {
			t.Errorf("message %d is locked for %q until %v after %d deliveries; want for a, until 30 seconds from now, after 1",
				i, m.owner, m.lockedUntil.Sub(testClockStart), m.deliveries)
		}
	}
}

func TestTwoMembersGetDifferentMessages(t *testing.T) {
	p := &sharedPartition{}

	take(p, "a", 10, 3, after(0))
	got := take(p, "b", 10, 5, after(0))
	expectRanges(t, got, lockedRange{first: 3, last: 7, deliveries: 1})
	expectPicture(t, p, "0|aaabbbbb")
}

func TestNothingIsHandedOutPastTheEndOfTheLog(t *testing.T) {
	p := &sharedPartition{}

	if got := take(p, "a", 0, 5, after(0)); got != nil {
		t.Errorf("an empty log handed out %v", got)
	}
	if p.hasFree(0) {
		t.Error("an empty log claims to have a free message")
	}

	got := take(p, "a", 2, 5, after(0))
	expectRanges(t, got, lockedRange{first: 0, last: 1, deliveries: 1})
	if got := take(p, "b", 2, 5, after(0)); got != nil {
		t.Errorf("with every message locked, b was handed %v", got)
	}
	if p.hasFree(2) {
		t.Error("with every message locked, the partition claims to have a free one")
	}

	// A message arrives.
	if !p.hasFree(3) {
		t.Error("the new message does not count as free")
	}
	got = take(p, "b", 3, 5, after(0))
	expectRanges(t, got, lockedRange{first: 2, last: 2, deliveries: 1})
}

func TestAConsumerThatWantsNoMessagesGetsNone(t *testing.T) {
	p := &sharedPartition{}

	for _, limit := range []int{0, -1} {
		if _, _, found := p.freeRun(5, limit); found {
			t.Errorf("a run was found for a limit of %d messages", limit)
		}
	}
	expectPicture(t, p, "0|")
}

func TestTheStartMovesPastTheMessagesThatAreDone(t *testing.T) {
	p := &sharedPartition{}
	take(p, "a", 10, 5, after(0))

	// Done in the middle: the start cannot move yet.
	if code := p.acknowledge("a", []acknowledgement{one(1, 2, ackAccept)}); code != errorNone {
		t.Fatalf("accepting offsets 1-2: error %d", code)
	}
	expectPicture(t, p, "0|axxaa")

	// The first message is done: the start moves past all three.
	if code := p.acknowledge("a", []acknowledgement{one(0, 0, ackAccept)}); code != errorNone {
		t.Fatalf("accepting offset 0: error %d", code)
	}
	expectPicture(t, p, "3|aa")

	// And when everything is done, the list is empty.
	if code := p.acknowledge("a", []acknowledgement{one(3, 4, ackAccept)}); code != errorNone {
		t.Fatalf("accepting offsets 3-4: error %d", code)
	}
	expectPicture(t, p, "5|")

	got := take(p, "b", 10, 2, after(1))
	expectRanges(t, got, lockedRange{first: 5, last: 6, deliveries: 1})
	expectPicture(t, p, "5|bb")
}

func TestAReleasedMessageIsHandedOutAgain(t *testing.T) {
	p := &sharedPartition{}
	take(p, "a", 3, 3, after(0))

	if code := p.acknowledge("a", []acknowledgement{one(1, 1, ackRelease)}); code != errorNone {
		t.Fatalf("releasing offset 1: error %d", code)
	}
	expectPicture(t, p, "0|a.a")
	if !p.hasFree(3) {
		t.Error("the released message does not count as free")
	}

	// The second time round its delivery count says so.
	got := take(p, "b", 3, 3, after(1))
	expectRanges(t, got, lockedRange{first: 1, last: 1, deliveries: 2})
	expectPicture(t, p, "0|aba")
	if m := p.messages[1]; m.owner != "b" || !m.lockedUntil.Equal(after(31)) {
		t.Errorf("offset 1 is locked for %q until %v; want for b, until 31", m.owner, m.lockedUntil.Sub(testClockStart))
	}
}

func TestOnlyMessagesNextToEachOtherAreHandedOutTogether(t *testing.T) {
	p := &sharedPartition{}
	take(p, "a", 20, 4, after(0))
	p.acknowledge("a", []acknowledgement{one(1, 1, ackRelease), one(3, 3, ackRelease)})
	expectPicture(t, p, "0|a.a.")

	// Offset 1 is free, offset 2 is not: the run ends there.
	got := take(p, "b", 20, 10, after(0))
	expectRanges(t, got, lockedRange{first: 1, last: 1, deliveries: 2})

	// The next run starts at offset 3 and goes on into the messages that
	// were never handed out. They have a different delivery count, so they
	// are reported apart.
	got = take(p, "b", 20, 4, after(0))
	expectRanges(t, got,
		lockedRange{first: 3, last: 3, deliveries: 2},
		lockedRange{first: 4, last: 6, deliveries: 1})
	expectPicture(t, p, "0|ababbbb")
}

func TestARunIsNeverLongerThanTheLimit(t *testing.T) {
	p := &sharedPartition{}

	for _, limit := range []int{1, 2, 7} {
		first, last, found := p.freeRun(100, limit)
		if !found || int(last-first+1) != limit {
			t.Errorf("limit %d: the run is offsets %d to %d (found: %v)", limit, first, last, found)
		}
	}

	// Also when the run starts inside the list.
	take(p, "a", 100, 10, after(0))
	p.acknowledge("a", []acknowledgement{one(2, 8, ackRelease)})
	for _, limit := range []int{1, 3, 7} {
		first, last, _ := p.freeRun(100, limit)
		if first != 2 || int(last-first+1) != limit {
			t.Errorf("limit %d: the run is offsets %d to %d, want %d messages from offset 2", limit, first, last, limit)
		}
	}
}

func TestOnlyALockedMessageCanBeAcknowledged(t *testing.T) {
	p := &sharedPartition{}
	take(p, "a", 10, 2, after(0)) // offsets 0-1
	take(p, "b", 10, 2, after(0)) // offsets 2-3
	take(p, "a", 10, 2, after(0)) // offsets 4-5
	p.acknowledge("a", []acknowledgement{one(0, 0, ackAccept), one(4, 4, ackAccept), one(5, 5, ackRelease)})
	expectPicture(t, p, "1|abbx.")

	cases := []struct {
		what   string
		member string
		ack    acknowledgement
	}{
		{"a message that was done long ago", "a", one(0, 0, ackAccept)},
		{"a message that is done", "a", one(4, 4, ackAccept)},
		{"a message that is locked for someone else", "a", one(2, 2, ackAccept)},
		{"a message that was given back", "a", one(5, 5, ackAccept)},
		{"a message that was never handed out", "a", one(6, 6, ackAccept)},
		{"a message that does not exist yet", "a", one(500, 500, ackAccept)},
		{"a range that starts before the list", "a", one(0, 1, ackAccept)},
		{"a range that ends after the list", "b", one(2, 6, ackAccept)},
		{"a range with someone else's message in it", "b", one(1, 3, ackAccept)},
		{"a range as long as offsets go", "b", one(2, 1<<62, ackAccept)},
		{"a member that has nothing", "c", one(1, 1, ackAccept)},
		// Messages that nobody has are not locked "for nobody".
		{"a member without a name, a message that was given back", "", one(5, 5, ackAccept)},
		{"a member without a name, a message that is done", "", one(4, 4, ackRelease)},
	}
	for _, c := range cases {
		if code := p.acknowledge(c.member, []acknowledgement{c.ack}); code != errorInvalidRecordState {
			t.Errorf("%s: error %d, want %d", c.what, code, errorInvalidRecordState)
		}
		expectPicture(t, p, "1|abbx.")
	}
}

func TestAnAcknowledgementThatMakesNoSenseIsRefused(t *testing.T) {
	p := &sharedPartition{}
	take(p, "a", 10, 4, after(0))

	cases := []struct {
		what string
		ack  acknowledgement
	}{
		{"it says nothing", acknowledgement{first: 0, last: 1}},
		{"it says two things about three messages", acknowledgement{first: 0, last: 2, types: []int8{ackAccept, ackAccept}}},
		{"it says three things about two messages", acknowledgement{first: 0, last: 1, types: []int8{ackAccept, ackAccept, ackAccept}}},
		{"it ends before it starts", one(2, 1, ackAccept)},
		{"it starts before the first offset there is", one(-1, 1, ackAccept)},
		{"its range is longer than a number can say", one(0, 1<<63-1, ackAccept)},
		{"it uses a number that means nothing", one(0, 1, 9)},
		{"it asks for more time, which acklog does not give", one(0, 1, 4)},
		{"it uses a negative number", one(0, 1, -1)},
		{"one of its many is a number that means nothing", acknowledgement{first: 0, last: 2, types: []int8{ackAccept, 7, ackAccept}}},
	}
	for _, c := range cases {
		if code := p.acknowledge("a", []acknowledgement{c.ack}); code != errorInvalidRequest {
			t.Errorf("%s: error %d, want %d", c.what, code, errorInvalidRequest)
		}
		expectPicture(t, p, "0|aaaa")
	}
}

func TestAnAcknowledgementCanSaySomethingElseAboutEveryMessage(t *testing.T) {
	p := &sharedPartition{}
	take(p, "a", 10, 5, after(0))

	ack := acknowledgement{first: 0, last: 4, types: []int8{ackRelease, ackAccept, ackRelease, ackReject, ackGap}}
	if code := p.acknowledge("a", []acknowledgement{ack}); code != errorNone {
		t.Fatalf("error %d", code)
	}
	expectPicture(t, p, "0|.x.xx")

	// Each of the three ways to be done, on its own.
	for _, what := range []int8{ackAccept, ackReject, ackGap} {
		p := &sharedPartition{}
		take(p, "a", 10, 2, after(0))
		if code := p.acknowledge("a", []acknowledgement{one(0, 1, what)}); code != errorNone {
			t.Fatalf("type %d: error %d", what, code)
		}
		expectPicture(t, p, "2|")
	}
}

func TestAcknowledgementsAreTakenAllOrNotAtAll(t *testing.T) {
	p := &sharedPartition{}
	take(p, "a", 10, 4, after(0))
	take(p, "b", 10, 2, after(0))
	before := "0|aaaabb"

	bad := [][]acknowledgement{
		// The last one is wrong.
		{one(0, 1, ackAccept), one(2, 2, ackRelease), one(4, 4, ackAccept)},
		// The first one is wrong.
		{one(5, 5, ackAccept), one(0, 3, ackAccept)},
		// A range goes wrong halfway through.
		{one(2, 5, ackAccept)},
		// The same message twice.
		{one(0, 2, ackAccept), one(2, 3, ackAccept)},
		{one(1, 1, ackRelease), one(1, 1, ackAccept)},
		// One that makes no sense, after good ones.
		{one(0, 0, ackAccept), one(1, 1, 9)},
	}
	for i, acks := range bad {
		if code := p.acknowledge("a", acks); code == errorNone {
			t.Errorf("case %d: no error", i)
		}
		expectPicture(t, p, before)
	}

	// The same without the mistakes goes through, in any order.
	good := []acknowledgement{one(3, 3, ackAccept), one(0, 1, ackAccept), one(2, 2, ackRelease)}
	if code := p.acknowledge("a", good); code != errorNone {
		t.Fatalf("error %d", code)
	}
	expectPicture(t, p, "2|.xbb")
}

func TestALockRunsOut(t *testing.T) {
	p := &sharedPartition{}
	take(p, "a", 3, 3, after(0))

	// Just before the 30 seconds are over, nothing has changed, and the
	// member can still acknowledge.
	p.unlockExpired(after(29.999))
	expectPicture(t, p, "0|aaa")
	if code := p.acknowledge("a", []acknowledgement{one(0, 0, ackAccept)}); code != errorNone {
		t.Fatalf("acknowledging in time: error %d", code)
	}

	// At 30 seconds the rest is free again.
	p.unlockExpired(after(30))
	expectPicture(t, p, "1|..")
	if !p.hasFree(3) {
		t.Error("the messages whose lock ran out do not count as free")
	}

	// Too late for the member that had them.
	if code := p.acknowledge("a", []acknowledgement{one(1, 2, ackAccept)}); code != errorInvalidRecordState {
		t.Errorf("acknowledging after the lock ran out: error %d, want %d", code, errorInvalidRecordState)
	}

	// Another member gets them, and its lock is its own.
	got := take(p, "b", 3, 3, after(40))
	expectRanges(t, got, lockedRange{first: 1, last: 2, deliveries: 2})
	p.unlockExpired(after(69.999))
	expectPicture(t, p, "1|bb")
	if code := p.acknowledge("a", []acknowledgement{one(1, 1, ackAccept)}); code != errorInvalidRecordState {
		t.Errorf("a acknowledging what is now b's: error %d, want %d", code, errorInvalidRecordState)
	}
	p.unlockExpired(after(70))
	expectPicture(t, p, "1|..")
}

func TestOnlyTheLocksThatHaveRunOutAreTakenAway(t *testing.T) {
	p := &sharedPartition{}
	take(p, "a", 10, 2, after(0))
	take(p, "b", 10, 2, after(10))
	take(p, "c", 10, 2, after(20))

	p.unlockExpired(after(40))
	expectPicture(t, p, "0|....cc")
}

// A message that keeps coming back is handed out five times, and then the
// broker gives up on it.
func TestAMessageIsGivenUpOnAfterFiveDeliveries(t *testing.T) {
	ways := map[string]func(p *sharedPartition, now time.Time){
		"its lock runs out": func(p *sharedPartition, now time.Time) {
			p.unlockExpired(now.Add(shareLockTime))
		},
		"the member gives it back": func(p *sharedPartition, now time.Time) {
			if code := p.acknowledge("a", []acknowledgement{one(0, 0, ackRelease)}); code != errorNone {
				t.Fatalf("releasing: error %d", code)
			}
		},
		"the member's session ends": func(p *sharedPartition, now time.Time) {
			p.unlockAll("a")
		},
	}
	for name, comeBack := range ways {
		p := &sharedPartition{name: "test"}

		for delivery := 1; delivery <= maxDeliveries; delivery++ {
			now := after(float64(delivery) * 100)
			got := take(p, "a", 2, 1, now)
			expectRanges(t, got, lockedRange{first: 0, last: 0, deliveries: int16(delivery)})
			comeBack(p, now)

			if delivery < maxDeliveries {
				expectPicture(t, p, "0|.")
			}
		}

		// After the fifth time it is done, and the next message is at the
		// front.
		expectPicture(t, p, "1|")
		got := take(p, "a", 2, 1, after(1000))
		expectRanges(t, got, lockedRange{first: 1, last: 1, deliveries: 1})
		if t.Failed() {
			t.Fatalf("(when %s)", name)
		}
	}
}

// Giving up on one message leaves the messages around it alone.
func TestGivingUpInTheMiddleOfTheList(t *testing.T) {
	p := &sharedPartition{name: "test"}
	take(p, "a", 3, 3, after(0))
	p.acknowledge("a", []acknowledgement{one(1, 1, ackRelease)})
	for i := 0; i < maxDeliveries-1; i++ {
		take(p, "b", 3, 1, after(0))
		p.acknowledge("b", []acknowledgement{one(1, 1, ackRelease)})
	}
	expectPicture(t, p, "0|axa")
}

func TestASessionThatEndsGivesBackOnlyItsOwnMessages(t *testing.T) {
	p := &sharedPartition{}
	take(p, "a", 10, 2, after(0))
	take(p, "b", 10, 2, after(0))
	take(p, "a", 10, 2, after(0))
	p.acknowledge("a", []acknowledgement{one(0, 0, ackAccept)})
	expectPicture(t, p, "1|abbaa")

	p.unlockAll("a")
	expectPicture(t, p, "1|.bb..")

	// Giving back does not count as a delivery, and does not undo one.
	got := take(p, "c", 10, 1, after(0))
	expectRanges(t, got, lockedRange{first: 1, last: 1, deliveries: 2})

	p.unlockAll("nobody")
	expectPicture(t, p, "1|cbb..")

	// Messages that nobody has do not belong to a member without a name. A
	// done message in particular must stay done.
	p.acknowledge("b", []acknowledgement{one(3, 3, ackAccept)})
	p.unlockAll("")
	expectPicture(t, p, "1|cbx..")
}

func TestTheListStopsGrowingAtItsLimit(t *testing.T) {
	p := &sharedPartition{name: "test"}
	const logEnd = 3 * maxMessagesInPlay

	got := take(p, "a", logEnd, logEnd, after(0))
	expectRanges(t, got, lockedRange{first: 0, last: maxMessagesInPlay - 1, deliveries: 1})
	if p.hasFree(logEnd) {
		t.Error("the list is full, and the partition still claims to have a free message")
	}

	// Everything but the first message is done. The start cannot move, so
	// there is still no room.
	if code := p.acknowledge("a", []acknowledgement{one(1, maxMessagesInPlay-1, ackAccept)}); code != errorNone {
		t.Fatalf("error %d", code)
	}
	if p.hasFree(logEnd) || len(p.messages) != maxMessagesInPlay {
		t.Errorf("with the first message stuck: free message %v, list of %d", p.hasFree(logEnd), len(p.messages))
	}

	// The stuck message is given back. It is free, the rest still has to
	// wait.
	p.unlockExpired(after(30))
	got = take(p, "b", logEnd, logEnd, after(30))
	expectRanges(t, got, lockedRange{first: 0, last: 0, deliveries: 2})

	// It is done at last: the start jumps, and the next 2,000 are in play.
	if code := p.acknowledge("b", []acknowledgement{one(0, 0, ackAccept)}); code != errorNone {
		t.Fatalf("error %d", code)
	}
	expectPicture(t, p, fmt.Sprintf("%d|", maxMessagesInPlay))
	got = take(p, "b", logEnd, logEnd, after(30))
	expectRanges(t, got, lockedRange{first: maxMessagesInPlay, last: 2*maxMessagesInPlay - 1, deliveries: 1})

	// One slot comes free at the front: exactly one more message is in play.
	p.acknowledge("b", []acknowledgement{one(maxMessagesInPlay, maxMessagesInPlay, ackAccept)})
	got = take(p, "c", logEnd, logEnd, after(30))
	expectRanges(t, got, lockedRange{first: 2 * maxMessagesInPlay, last: 2 * maxMessagesInPlay, deliveries: 1})
}

func TestWhenTheNextLockRunsOut(t *testing.T) {
	p := &sharedPartition{}
	if _, anyLocked := p.nextUnlock(); anyLocked {
		t.Error("an empty partition reports a lock")
	}

	take(p, "a", 10, 2, after(5))
	take(p, "b", 10, 2, after(3))
	take(p, "c", 10, 2, after(8))
	if when, anyLocked := p.nextUnlock(); !anyLocked || !when.Equal(after(33)) {
		t.Errorf("the next lock runs out at %v (any: %v), want at 33", when.Sub(testClockStart), anyLocked)
	}

	// Without b's lock, a's is the next.
	p.acknowledge("b", []acknowledgement{one(2, 3, ackRelease)})
	if when, _ := p.nextUnlock(); !when.Equal(after(35)) {
		t.Errorf("the next lock runs out at %v, want at 35", when.Sub(testClockStart))
	}

	p.unlockAll("a")
	p.unlockAll("c")
	if _, anyLocked := p.nextUnlock(); anyLocked {
		t.Error("a partition with nothing locked reports a lock")
	}
}

// The last test plays a long random game with a shared partition and, next
// to it, with a second copy of the rules that is written as plainly as
// possible: one entry per offset, from offset 0, nothing ever dropped. After
// every move the two have to agree about every message.
func TestSharedPartitionAgainstAPlainCopyOfTheRules(t *testing.T) {
	type plainMessage struct {
		state      messageState
		owner      string
		until      time.Time
		deliveries int16
	}

	for seed := int64(1); seed <= 6; seed++ {
		random := rand.New(rand.NewSource(seed))
		p := &sharedPartition{name: "test"}
		plain := make([]plainMessage, 200_000)
		members := []string{"a", "b", "c"}
		logEnd := int64(0)
		now := after(0)

		// Half of the games are played by greedy consumers with a slow
		// clock: they take a lot and seldom give back, which fills the list
		// to its limit. In the other half messages come back all the time.
		greedy := seed%2 == 0
		mostToTake, longestStep, releaseOneIn := 150, 12, 4
		if greedy {
			mostToTake, longestStep, releaseOneIn = 900, 3, 40
		}

		giveBackPlain := func(m *plainMessage) {
			if m.deliveries >= maxDeliveries {
				*m = plainMessage{state: messageDone}
			} else {
				*m = plainMessage{state: messageFree, deliveries: m.deliveries}
			}
		}
		// The first offset that is not done, in the plain copy. It only ever
		// moves forward, so the search goes on from where it was.
		start := int64(0)
		plainStart := func() int64 {
			for start < logEnd && plain[start].state == messageDone {
				start++
			}
			return start
		}
		// The offset after the last message that can have been handed out.
		// Nothing from there on has ever been touched.
		inPlayEnd := func() int64 {
			return min(logEnd, plainStart()+maxMessagesInPlay)
		}

		for move := 0; move < 1500; move++ {
			member := members[random.Intn(len(members))]

			switch random.Intn(10) {
			case 0, 1: // messages arrive
				logEnd += int64(random.Intn(150))

			case 2, 3, 4: // a member takes messages
				limit := random.Intn(mostToTake)
				got := take(p, member, logEnd, limit, now)

				// The plain way to find the same run.
				first := plainStart()
				for first < inPlayEnd() && plain[first].state != messageFree {
					first++
				}
				count := int64(0)
				for first+count < inPlayEnd() && count < int64(limit) && plain[first+count].state == messageFree {
					m := &plain[first+count]
					*m = plainMessage{state: messageLocked, owner: member, until: now.Add(shareLockTime), deliveries: m.deliveries + 1}
					count++
				}

				handed := int64(0)
				for _, r := range got {
					for offset := r.first; offset <= r.last; offset++ {
						handed++
						if offset < first || offset >= first+count {
							t.Fatalf("seed %d move %d: offset %d was handed out, the plain copy hands out %d messages from %d", seed, move, offset, count, first)
						}
						if plain[offset].deliveries != r.deliveries {
							t.Fatalf("seed %d move %d: offset %d is reported at delivery %d, want %d", seed, move, offset, r.deliveries, plain[offset].deliveries)
						}
					}
				}
				if handed != count {
					t.Fatalf("seed %d move %d: %d messages were handed out, want %d", seed, move, handed, count)
				}

			case 5, 6, 7: // a member acknowledges
				// Most of the time it is a run of messages that the member
				// has. Sometimes it is a range picked blindly, which is
				// nearly always wrong.
				first := plainStart() + int64(random.Intn(60)) - 5
				last := first + int64(random.Intn(40))
				if random.Intn(4) != 0 {
					var mine []int64
					for offset := plainStart(); offset < inPlayEnd(); offset++ {
						if plain[offset].state == messageLocked && plain[offset].owner == member {
							mine = append(mine, offset)
						}
					}
					if len(mine) == 0 {
						continue
					}
					first = mine[random.Intn(len(mine))]
					last = first
					for more := random.Intn(150); more > 0 && plain[last+1].state == messageLocked && plain[last+1].owner == member; more-- {
						last++
					}
				}

				ack := acknowledgement{first: first, last: last}
				// What it says: to give the message back, or one of the three
				// ways of saying that it is done.
				say := func() int8 {
					if random.Intn(releaseOneIn) == 0 {
						return ackRelease
					}
					return []int8{ackAccept, ackReject, ackGap}[random.Intn(3)]
				}
				if random.Intn(2) == 0 {
					ack.types = []int8{say()}
				} else {
					for offset := first; offset <= last; offset++ {
						ack.types = append(ack.types, say())
					}
				}
				code := p.acknowledge(member, []acknowledgement{ack})

				allowed := first >= 0
				for offset := first; allowed && offset <= last; offset++ {
					allowed = plain[offset].state == messageLocked && plain[offset].owner == member
				}
				if allowed != (code == errorNone) {
					t.Fatalf("seed %d move %d: acknowledging %d-%d for %s gave error %d, and the plain copy says allowed=%v", seed, move, first, last, member, code, allowed)
				}
				if allowed {
					for offset := first; offset <= last; offset++ {
						what := ack.types[0]
						if len(ack.types) > 1 {
							what = ack.types[offset-first]
						}
						if what == ackRelease {
							giveBackPlain(&plain[offset])
						} else {
							plain[offset] = plainMessage{state: messageDone}
						}
					}
				}

			case 8: // time passes, and locks run out
				now = now.Add(time.Duration(random.Intn(longestStep)) * time.Second)
				p.unlockExpired(now)
				for i := range plain[:inPlayEnd()] {
					if plain[i].state == messageLocked && !now.Before(plain[i].until) {
						giveBackPlain(&plain[i])
					}
				}

			case 9: // now and then a member's session ends
				if random.Intn(3) != 0 {
					continue
				}
				p.unlockAll(member)
				for i := range plain[:inPlayEnd()] {
					if plain[i].state == messageLocked && plain[i].owner == member {
						giveBackPlain(&plain[i])
					}
				}
			}

			// The two have to agree about every message.
			if p.start != plainStart() {
				t.Fatalf("seed %d move %d: the start is %d, the plain copy says %d", seed, move, p.start, plainStart())
			}
			if len(p.messages) > maxMessagesInPlay {
				t.Fatalf("seed %d move %d: the list has %d messages", seed, move, len(p.messages))
			}
			for offset := p.start; offset < inPlayEnd(); offset++ {
				var got sharedMessage // a message after the list is free and was never handed out
				if i := offset - p.start; i < int64(len(p.messages)) {
					got = p.messages[i]
				}
				want := plain[offset]
				if got.state != want.state || got.owner != want.owner || !got.lockedUntil.Equal(want.until) || got.deliveries != want.deliveries {
					t.Fatalf("seed %d move %d: offset %d is %+v, the plain copy says %+v", seed, move, offset, got, want)
				}
				if got.deliveries > maxDeliveries {
					t.Fatalf("seed %d move %d: offset %d was handed out %d times", seed, move, offset, got.deliveries)
				}
			}
		}
	}
}

// ---- a log that has become shorter ----

func TestCutOffAt(t *testing.T) {
	cases := []struct {
		logEnd int64
		want   string
		cut    bool
	}{
		{logEnd: 20, want: "5|aab.x..", cut: false},
		{logEnd: 12, want: "5|aab.x..", cut: false}, // the log ends right after what we know
		{logEnd: 11, want: "5|aab.x.", cut: true},
		{logEnd: 7, want: "5|aa", cut: true},
		{logEnd: 5, want: "5|", cut: true},
		{logEnd: 3, want: "3|", cut: true},
		{logEnd: 0, want: "0|", cut: true},
	}
	for _, c := range cases {
		p := &sharedPartition{start: 5}
		p.lock("a", 5, 6, after(30))
		p.lock("b", 7, 7, after(30))
		p.lock("c", 8, 11, after(30))
		p.acknowledge("c", []acknowledgement{one(9, 9, ackAccept)})
		p.unlockAll("c")
		if cut := p.cutOffAt(c.logEnd); cut != c.cut {
			t.Errorf("a log that ends at %d: cut off: %v, want %v", c.logEnd, cut, c.cut)
		}
		expectPicture(t, p, c.want)
	}

	// Everything is done, and the log ends exactly there: nothing to forget.
	p := &sharedPartition{start: 5}
	if p.cutOffAt(5) {
		t.Error("something was forgotten from a partition that is done with the whole log")
	}
}
