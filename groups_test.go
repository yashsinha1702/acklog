package main

import (
	"fmt"
	"testing"
	"time"
)

// ---- helpers ----

// testGroups is a group store for tests. Its clock only moves when the test
// moves it, and its member IDs are easy to read: "member-1", "member-2", ...
//
// All the tests here use one group, "billing".
type testGroups struct {
	*groupStore
	t       *testing.T
	clock   time.Time
	storage *storage
	members int // how many have got an ID so far
}

func newTestGroups(t *testing.T) *testGroups {
	tg := &testGroups{t: t, clock: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	tg.open(openTestStorage(t, t.TempDir(), false))
	return tg
}

// open takes the groups from a storage.
func (tg *testGroups) open(st *storage) {
	closing := make(chan struct{})
	tg.t.Cleanup(func() { close(closing) }) // ends the requests that are still waiting when the test is over
	tg.storage, tg.groupStore = st, st.groups
	tg.closing = closing
	tg.now = func() time.Time { return tg.clock }
	tg.newMemberID = func(string) string {
		tg.members++
		return fmt.Sprintf("member-%d", tg.members)
	}
	if err := tg.takeOver(tg.term); err != nil { // once more, now with the clock of the test
		tg.t.Fatal(err)
	}
}

// restart stops the broker and starts it again.
func (tg *testGroups) restart() {
	tg.t.Helper()
	tg.open(restartedStorage(tg.t, tg.storage))
}

// leadsAgain lets the broker lead again, after another one has led.
func (tg *testGroups) leadsAgain(term int64) {
	tg.t.Helper()
	if err := tg.takeOver(tg.term); err != nil {
		tg.t.Fatal(err)
	}
	tg.journal.setLeading(term)
}

// tryCommit returns whether a member may commit offsets, as an error code.
func (tg *testGroups) tryCommit(group, memberID string, generation int32) int16 {
	return tg.commit(group, memberID, generation, func(int64) {})
}

// advance moves the clock forward and lets the store act on the new time.
func (tg *testGroups) advance(by time.Duration) {
	tg.mu.Lock()
	tg.clock = tg.clock.Add(by)
	tg.mu.Unlock()
	tg.tick()
}

// joinRequestFor builds the JoinGroup request of a consumer: 10 seconds
// without a heartbeat and it is out, 30 seconds to join again in a rebalance.
// Without protocols given, the consumer knows one, "range".
func joinRequestFor(memberID string, protocols ...string) joinRequest {
	req := joinRequest{
		version:          4,
		clientID:         "test",
		group:            "billing",
		sessionTimeout:   10 * time.Second,
		rebalanceTimeout: 30 * time.Second,
		memberID:         memberID,
		protocolType:     "consumer",
	}
	if len(protocols) == 0 {
		protocols = []string{"range"}
	}
	for _, name := range protocols {
		req.protocols = append(req.protocols, memberProtocol{name: name, metadata: []byte(name + " data")})
	}
	return req
}

// getID does the first of the two steps of joining: it asks for a member ID.
func (tg *testGroups) getID(protocols ...string) string {
	tg.t.Helper()
	answer, err := tg.join(joinRequestFor("", protocols...))
	if err != nil || answer.errorCode != errorMemberIDRequired || answer.memberID == "" {
		tg.t.Fatalf("asking for a member ID gave error code %d, ID %q, error %v", answer.errorCode, answer.memberID, err)
	}
	return answer.memberID
}

// joinLater sends a JoinGroup request in the background, because the answer
// can be held back. The channel delivers the answer when there is one. A
// request that ends with an error instead of an answer delivers error code -1.
func (tg *testGroups) joinLater(req joinRequest) <-chan joinAnswer {
	answers := make(chan joinAnswer, 1)
	go func() {
		answer, err := tg.join(req)
		if err != nil {
			answer.errorCode = -1
		}
		answers <- answer
	}()
	return answers
}

// answerTo waits for the answer to a request that was sent with joinLater.
func (tg *testGroups) answerTo(answers <-chan joinAnswer) joinAnswer {
	tg.t.Helper()
	select {
	case answer := <-answers:
		return answer
	case <-time.After(5 * time.Second):
		tg.t.Fatalf("the JoinGroup request was not answered")
		return joinAnswer{}
	}
}

// syncResult is the answer to a SyncGroup request.
type syncResult struct {
	assignment string
	errorCode  int16
}

// syncLater sends a SyncGroup request in the background.
func (tg *testGroups) syncLater(memberID string, generation int32, assignments ...memberAssignment) <-chan syncResult {
	results := make(chan syncResult, 1)
	go func() {
		assignment, errorCode, err := tg.sync("billing", memberID, generation, assignments)
		if err != nil {
			errorCode = -1
		}
		results <- syncResult{assignment: string(assignment), errorCode: errorCode}
	}()
	return results
}

func (tg *testGroups) syncAnswer(results <-chan syncResult) syncResult {
	tg.t.Helper()
	select {
	case result := <-results:
		return result
	case <-time.After(5 * time.Second):
		tg.t.Fatalf("the SyncGroup request was not answered")
		return syncResult{}
	}
}

// waitUntilHeld waits until the store is holding back exactly n requests.
// After starting a request in the background, a test uses it to be sure the
// request has arrived before it takes the next step.
func (tg *testGroups) waitUntilHeld(n int) {
	tg.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		tg.mu.Lock()
		held := 0
		if g := tg.groups["billing"]; g != nil {
			for _, m := range g.members {
				held += m.waiting
			}
		}
		tg.mu.Unlock()

		if held == n {
			return
		}
		if time.Now().After(deadline) {
			tg.t.Fatalf("%d requests are being held back, expected %d", held, n)
		}
		time.Sleep(time.Millisecond)
	}
}

// look returns the group's state, generation and number of members.
func (tg *testGroups) look() (groupState, int32, int) {
	tg.mu.Lock()
	defer tg.mu.Unlock()
	g := tg.groups["billing"]
	if g == nil {
		return groupEmpty, 0, 0
	}
	return g.state, g.generation, len(g.members)
}

func (tg *testGroups) expectGroup(state groupState, generation int32, members int) {
	tg.t.Helper()
	gotState, gotGeneration, gotMembers := tg.look()
	if gotState != state || gotGeneration != generation || gotMembers != members {
		tg.t.Errorf("the group is in state %d, generation %d, with %d members; want state %d, generation %d, %d members",
			gotState, gotGeneration, gotMembers, state, generation, members)
	}
}

// stableGroup brings n consumers into the group and through a whole
// rebalance. It returns their member IDs; the first is the leader. Every
// member's share of the partitions is "share of <its ID>".
func (tg *testGroups) stableGroup(n int) []string {
	tg.t.Helper()

	// All of them ask for an ID first. While an ID is handed out and not yet
	// used, the group waits for it, so they all land in the same generation.
	var ids []string
	for i := 0; i < n; i++ {
		ids = append(ids, tg.getID())
	}
	var pending []<-chan joinAnswer
	for i, id := range ids {
		pending = append(pending, tg.joinLater(joinRequestFor(id)))
		if i < n-1 {
			tg.waitUntilHeld(i + 1)
		}
	}
	for i, answers := range pending {
		answer := tg.answerTo(answers)
		if answer.errorCode != errorNone || answer.generation != 1 || answer.leader != ids[0] {
			tg.t.Fatalf("member %d joined with error code %d, generation %d, leader %q", i, answer.errorCode, answer.generation, answer.leader)
		}
	}
	tg.syncEveryone(ids, 1)
	return ids
}

// syncEveryone finishes a rebalance: the leader (the first ID) hands out the
// shares, and every member fetches its own.
func (tg *testGroups) syncEveryone(ids []string, generation int32) {
	tg.t.Helper()
	var shares []memberAssignment
	for _, id := range ids {
		shares = append(shares, memberAssignment{memberID: id, assignment: []byte("share of " + id)})
	}
	for i, id := range ids {
		var result syncResult
		if i == 0 {
			result = tg.syncAnswer(tg.syncLater(id, generation, shares...))
		} else {
			result = tg.syncAnswer(tg.syncLater(id, generation))
		}
		if result.errorCode != errorNone || result.assignment != "share of "+id {
			tg.t.Fatalf("%s fetched its share and got error code %d, share %q", id, result.errorCode, result.assignment)
		}
	}
}

// ---- joining ----

// A new consumer joins in two steps: it gets an ID, then joins with it. Alone
// in the group, it becomes the leader at once.
func TestTheFirstMemberLeadsTheGroup(t *testing.T) {
	tg := newTestGroups(t)

	id := tg.getID()
	if id != "member-1" {
		t.Fatalf("the first member got the ID %q", id)
	}
	tg.expectGroup(groupEmpty, 0, 0) // having an ID is not being a member yet

	answer := tg.answerTo(tg.joinLater(joinRequestFor(id)))
	if answer.errorCode != errorNone || answer.generation != 1 || answer.protocol != "range" ||
		answer.leader != id || answer.memberID != id {
		t.Fatalf("joining gave %+v", answer)
	}
	// As the leader it is told who is in the group: itself.
	if len(answer.members) != 1 || answer.members[0].id != id || string(answer.members[0].metadata) != "range data" {
		t.Errorf("the leader was told the members are %+v", answer.members)
	}
	tg.expectGroup(groupSyncing, 1, 1)

	// It works out the shares (all partitions to itself) and sends them back.
	tg.syncEveryone([]string{id}, 1)
	tg.expectGroup(groupStable, 1, 1)

	if code := tg.heartbeat("billing", id, 1); code != errorNone {
		t.Errorf("a heartbeat in a stable group got error code %d", code)
	}
}

// Older versions of JoinGroup have no first step: the broker picks an ID and
// the consumer is a member straight away.
func TestBeforeVersion4AConsumerJoinsInOneStep(t *testing.T) {
	tg := newTestGroups(t)

	req := joinRequestFor("")
	req.version = 3
	answer := tg.answerTo(tg.joinLater(req))
	if answer.errorCode != errorNone || answer.memberID != "member-1" || answer.leader != "member-1" || answer.generation != 1 {
		t.Errorf("joining gave %+v", answer)
	}
}

func TestBadJoinRequestsAreRefused(t *testing.T) {
	tg := newTestGroups(t)
	tg.stableGroup(1)

	change := func(how func(*joinRequest)) joinRequest {
		req := joinRequestFor("")
		how(&req)
		return req
	}
	cases := []struct {
		what string
		req  joinRequest
		want int16
	}{
		{"no group name", change(func(r *joinRequest) { r.group = "" }), errorInvalidGroupID},
		{"a session timeout of zero", change(func(r *joinRequest) { r.sessionTimeout = 0 }), errorInvalidSessionTimeout},
		{"a session timeout of a day", change(func(r *joinRequest) { r.sessionTimeout = 24 * time.Hour }), errorInvalidSessionTimeout},
		{"no protocols", change(func(r *joinRequest) { r.protocols = nil }), errorInconsistentGroupProtocol},
		{"no protocol type", change(func(r *joinRequest) { r.protocolType = "" }), errorInconsistentGroupProtocol},
		{"another protocol type than the group's", change(func(r *joinRequest) { r.protocolType = "connect" }), errorInconsistentGroupProtocol},
		{"an ID the group never gave out", joinRequestFor("member-99"), errorUnknownMemberID},
		{"an ID for a group that does not exist", change(func(r *joinRequest) { r.group, r.memberID = "shipping", "member-1" }), errorUnknownMemberID},
	}
	for _, c := range cases {
		answer := tg.answerTo(tg.joinLater(c.req))
		if answer.errorCode != c.want {
			t.Errorf("%s: got error code %d, want %d", c.what, answer.errorCode, c.want)
		}
	}
	tg.expectGroup(groupStable, 1, 1) // none of this disturbed the group
}

// ---- the first rebalance of a new group ----

// The consumers of one program usually start together. A new group waits a
// moment before it decides its first rebalance, so that they are all part of
// it. Otherwise the first one is given everything and has to hand most of it
// back a moment later.
func TestANewGroupWaitsAMomentForMoreConsumers(t *testing.T) {
	tg := newTestGroups(t)
	tg.firstRebalanceDelay = 3 * time.Second

	first := tg.getID()
	firstJoin := tg.joinLater(joinRequestFor(first))
	tg.waitUntilHeld(1)
	tg.expectGroup(groupJoining, 0, 1) // it is the only one, and still the group is not decided

	tg.advance(2 * time.Second)
	second := tg.getID()
	secondJoin := tg.joinLater(joinRequestFor(second))
	tg.waitUntilHeld(2)
	tg.expectGroup(groupJoining, 0, 2)

	tg.advance(2 * time.Second) // 4 seconds after the first consumer arrived

	firstAnswer, secondAnswer := tg.answerTo(firstJoin), tg.answerTo(secondJoin)
	if firstAnswer.generation != 1 || len(firstAnswer.members) != 2 || secondAnswer.generation != 1 {
		t.Fatalf("the two consumers were answered with %+v and %+v, want both in generation 1", firstAnswer, secondAnswer)
	}
	tg.syncEveryone([]string{first, second}, 1)

	// Only a group that was empty waits. This one has members now, so its
	// next rebalance is decided as soon as everyone has joined again.
	thirdJoin := tg.joinLater(joinRequestFor(tg.getID()))
	tg.waitUntilHeld(1)
	tg.joinLater(joinRequestFor(first))
	tg.waitUntilHeld(2)
	tg.joinLater(joinRequestFor(second))
	if answer := tg.answerTo(thirdJoin); answer.errorCode != errorNone || answer.generation != 2 {
		t.Errorf("the third consumer was answered with %+v, want generation 2 without any wait", answer)
	}
}

// The wait is never longer than a consumer is willing to spend on a rebalance
// (30 seconds here).
func TestTheFirstRebalanceWaitsNoLongerThanTheRebalanceTimeout(t *testing.T) {
	tg := newTestGroups(t)
	tg.firstRebalanceDelay = time.Minute

	join := tg.joinLater(joinRequestFor(tg.getID()))
	tg.waitUntilHeld(1)
	tg.advance(29 * time.Second)
	tg.expectGroup(groupJoining, 0, 1)

	tg.advance(2 * time.Second)
	if answer := tg.answerTo(join); answer.errorCode != errorNone || answer.generation != 1 {
		t.Errorf("after 31 seconds the consumer was answered with %+v, want generation 1", answer)
	}
}

// ---- rebalancing ----

// When a second consumer joins, the first one learns about it from its next
// heartbeat and joins again. Then the leader shares out the partitions anew.
func TestASecondMemberMakesTheGroupRebalance(t *testing.T) {
	tg := newTestGroups(t)
	first := tg.stableGroup(1)[0]

	second := tg.getID()
	tg.expectGroup(groupStable, 1, 1) // asking for an ID changes nothing yet
	secondJoin := tg.joinLater(joinRequestFor(second))
	tg.waitUntilHeld(1)
	tg.expectGroup(groupJoining, 1, 2)

	if code := tg.heartbeat("billing", first, 1); code != errorRebalanceInProgress {
		t.Fatalf("the first member's heartbeat got error code %d, want %d (rebalance in progress)", code, errorRebalanceInProgress)
	}
	firstJoin := tg.joinLater(joinRequestFor(first))

	// Now everyone is in, and both are answered.
	firstAnswer, secondAnswer := tg.answerTo(firstJoin), tg.answerTo(secondJoin)
	if firstAnswer.errorCode != errorNone || firstAnswer.generation != 2 || firstAnswer.leader != first {
		t.Errorf("the first member's answer is %+v", firstAnswer)
	}
	if secondAnswer.errorCode != errorNone || secondAnswer.generation != 2 || secondAnswer.leader != first {
		t.Errorf("the second member's answer is %+v", secondAnswer)
	}
	if len(firstAnswer.members) != 2 || firstAnswer.members[0].id != first || firstAnswer.members[1].id != second {
		t.Errorf("the leader was told the members are %+v", firstAnswer.members)
	}
	if len(secondAnswer.members) != 0 {
		t.Errorf("a member that is not the leader was told the members: %+v", secondAnswer.members)
	}
	tg.expectGroup(groupSyncing, 2, 2)

	// The second member asks for its share before the leader has sent the
	// shares, so it has to wait.
	secondSync := tg.syncLater(second, 2)
	tg.waitUntilHeld(1)
	firstSync := tg.syncLater(first, 2,
		memberAssignment{memberID: first, assignment: []byte("partitions 0 and 1")},
		memberAssignment{memberID: second, assignment: []byte("partitions 2 and 3")})

	if got := tg.syncAnswer(firstSync); got.errorCode != errorNone || got.assignment != "partitions 0 and 1" {
		t.Errorf("the leader's share is %+v", got)
	}
	if got := tg.syncAnswer(secondSync); got.errorCode != errorNone || got.assignment != "partitions 2 and 3" {
		t.Errorf("the second member's share is %+v", got)
	}
	tg.expectGroup(groupStable, 2, 2)
}

func TestAMemberThatLeavesMakesTheGroupRebalance(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(2)

	if code := tg.leave("billing", ids[1]); code != errorNone {
		t.Fatalf("leaving got error code %d", code)
	}
	tg.expectGroup(groupJoining, 1, 1)
	if code := tg.heartbeat("billing", ids[1], 1); code != errorUnknownMemberID {
		t.Errorf("a heartbeat from the member that left got error code %d, want %d", code, errorUnknownMemberID)
	}

	if code := tg.heartbeat("billing", ids[0], 1); code != errorRebalanceInProgress {
		t.Fatalf("the remaining member's heartbeat got error code %d, want %d", code, errorRebalanceInProgress)
	}
	answer := tg.answerTo(tg.joinLater(joinRequestFor(ids[0])))
	if answer.errorCode != errorNone || answer.generation != 2 || len(answer.members) != 1 {
		t.Errorf("the remaining member's answer is %+v", answer)
	}
}

// When the leader leaves, the member that has been in the group longest
// becomes the leader.
func TestWhenTheLeaderLeavesAnotherMemberLeads(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(3)

	tg.leave("billing", ids[0])
	third := tg.joinLater(joinRequestFor(ids[2]))
	tg.waitUntilHeld(1)
	second := tg.joinLater(joinRequestFor(ids[1]))

	if answer := tg.answerTo(second); answer.leader != ids[1] || len(answer.members) != 2 {
		t.Errorf("the second member's answer is %+v, want it to lead a group of 2", answer)
	}
	if answer := tg.answerTo(third); answer.leader != ids[1] || len(answer.members) != 0 {
		t.Errorf("the third member's answer is %+v", answer)
	}
}

func TestTheLastMemberLeavingEmptiesTheGroup(t *testing.T) {
	tg := newTestGroups(t)
	id := tg.stableGroup(1)[0]

	tg.leave("billing", id)
	tg.expectGroup(groupEmpty, 2, 0)
	if code := tg.leave("billing", id); code != errorUnknownMemberID {
		t.Errorf("leaving twice got error code %d, want %d", code, errorUnknownMemberID)
	}

	// The group can be used again, even for something else.
	req := joinRequestFor(tg.getID("eager"))
	req.protocolType = "connect"
	req.protocols = []memberProtocol{{name: "eager"}}
	if answer := tg.answerTo(tg.joinLater(req)); answer.errorCode != errorNone || answer.generation != 3 || answer.protocol != "eager" {
		t.Errorf("joining the emptied group gave %+v", answer)
	}
}

// The leader may join again at any time to ask for a rebalance, for example
// when a topic got more partitions. Any other member that joins again with
// nothing changed just gets the current answer.
func TestOnlyTheLeaderCanForceARebalanceByJoiningAgain(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(2)

	answer := tg.answerTo(tg.joinLater(joinRequestFor(ids[1])))
	if answer.errorCode != errorNone || answer.generation != 1 || answer.leader != ids[0] {
		t.Errorf("the second member joined again and got %+v", answer)
	}
	tg.expectGroup(groupStable, 1, 2)

	tg.joinLater(joinRequestFor(ids[0]))
	tg.waitUntilHeld(1)
	tg.expectGroup(groupJoining, 1, 2)
}

// A member that joins again with different data about itself (for a consumer:
// other topics) does need a rebalance.
func TestAMemberWithChangedDataForcesARebalance(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(2)

	req := joinRequestFor(ids[1])
	req.protocols[0].metadata = []byte("now also wants the topic payments")
	tg.joinLater(req)
	tg.waitUntilHeld(1)
	tg.expectGroup(groupJoining, 1, 2)
}

// If the answer to JoinGroup gets lost on the way, the member asks again and
// must get the same answer, not a new rebalance.
func TestALostJoinAnswerCanBeAskedForAgain(t *testing.T) {
	tg := newTestGroups(t)
	id := tg.getID()
	first := tg.answerTo(tg.joinLater(joinRequestFor(id)))

	again := tg.answerTo(tg.joinLater(joinRequestFor(id)))
	if again.errorCode != errorNone || again.generation != first.generation || again.leader != first.leader || len(again.members) != 1 {
		t.Errorf("asking again gave %+v, the first answer was %+v", again, first)
	}
	tg.expectGroup(groupSyncing, 1, 1)
}

// A consumer that gave up on a JoinGroup request and sent a new one must not
// leave the old one waiting for ever.
func TestANewerJoinRequestReplacesAnOlderOne(t *testing.T) {
	tg := newTestGroups(t)
	first := tg.stableGroup(1)[0]
	second := tg.getID()

	older := tg.joinLater(joinRequestFor(second))
	tg.waitUntilHeld(1)
	newer := tg.joinLater(joinRequestFor(second))

	if answer := tg.answerTo(older); answer.errorCode != -1 {
		t.Errorf("the older request was answered with %+v, want it to end with an error", answer)
	}
	tg.waitUntilHeld(1)
	tg.joinLater(joinRequestFor(first))
	if answer := tg.answerTo(newer); answer.errorCode != errorNone || answer.generation != 2 {
		t.Errorf("the newer request was answered with %+v", answer)
	}
}

// ---- protocols ----

func TestMembersMustHaveAProtocolInCommon(t *testing.T) {
	tg := newTestGroups(t)
	tg.stableGroup(1) // knows "range"

	answer, _ := tg.join(joinRequestFor("", "roundrobin"))
	if answer.errorCode != errorInconsistentGroupProtocol {
		t.Errorf("a consumer with no protocol in common got error code %d, want %d", answer.errorCode, errorInconsistentGroupProtocol)
	}
	tg.getID("roundrobin", "range") // this one fits
}

// Every member votes for the first protocol on its list that all members
// know.
func TestTheGroupPicksAProtocolByVote(t *testing.T) {
	tg := newTestGroups(t)

	// Two prefer "sticky", one prefers "range", and all three know both.
	lists := [][]string{{"sticky", "range"}, {"range", "sticky"}, {"sticky", "range"}}
	var pending []<-chan joinAnswer
	var ids []string
	for _, list := range lists {
		ids = append(ids, tg.getID(list...))
	}
	for i, id := range ids {
		pending = append(pending, tg.joinLater(joinRequestFor(id, lists[i]...)))
		if i < len(ids)-1 {
			tg.waitUntilHeld(i + 1)
		}
	}
	for _, answers := range pending {
		if answer := tg.answerTo(answers); answer.protocol != "sticky" {
			t.Errorf("the group picked %q, want sticky", answer.protocol)
		}
	}

	// The leader gets every member's data for the protocol that was picked.
	tg.mu.Lock()
	leaderView := tg.groups["billing"].answerFor(tg.groups["billing"].members[ids[0]])
	tg.mu.Unlock()
	for _, m := range leaderView.members {
		if string(m.metadata) != "sticky data" {
			t.Errorf("the leader got %q for %s, want its data for sticky", m.metadata, m.id)
		}
	}
}

// ---- requests from members that are behind ----

func TestRequestsFromOutsideTheGroupAreRefused(t *testing.T) {
	tg := newTestGroups(t)
	id := tg.stableGroup(1)[0]

	if code := tg.heartbeat("billing", id, 0); code != errorIllegalGeneration {
		t.Errorf("a heartbeat with an old generation got error code %d, want %d", code, errorIllegalGeneration)
	}
	if code := tg.heartbeat("billing", "member-99", 1); code != errorUnknownMemberID {
		t.Errorf("a heartbeat from a stranger got error code %d, want %d", code, errorUnknownMemberID)
	}
	if code := tg.heartbeat("shipping", id, 1); code != errorUnknownMemberID {
		t.Errorf("a heartbeat for a group that does not exist got error code %d, want %d", code, errorUnknownMemberID)
	}
	if got := tg.syncAnswer(tg.syncLater(id, 7)); got.errorCode != errorIllegalGeneration {
		t.Errorf("a SyncGroup with a wrong generation got error code %d, want %d", got.errorCode, errorIllegalGeneration)
	}
	if got := tg.syncAnswer(tg.syncLater("member-99", 1)); got.errorCode != errorUnknownMemberID {
		t.Errorf("a SyncGroup from a stranger got error code %d, want %d", got.errorCode, errorUnknownMemberID)
	}
	if code := tg.leave("billing", "member-99"); code != errorUnknownMemberID {
		t.Errorf("a stranger leaving got error code %d, want %d", code, errorUnknownMemberID)
	}
}

// A member that asks for its share while a new rebalance is starting is told
// to join again.
func TestAskingForAShareDuringARebalanceIsRefused(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(2)

	// The leader asks for a rebalance. Both join generation 2, and the second
	// asks for its share and waits.
	leaderJoin := tg.joinLater(joinRequestFor(ids[0]))
	tg.waitUntilHeld(1)
	tg.answerTo(tg.joinLater(joinRequestFor(ids[1])))
	tg.answerTo(leaderJoin)
	tg.expectGroup(groupSyncing, 2, 2)
	waitingSync := tg.syncLater(ids[1], 2)
	tg.waitUntilHeld(1)

	// A newcomer starts the next rebalance before the leader has sent the shares.
	newcomer := tg.getID()
	tg.joinLater(joinRequestFor(newcomer))

	if got := tg.syncAnswer(waitingSync); got.errorCode != errorRebalanceInProgress {
		t.Errorf("the waiting member got error code %d, want %d (rebalance in progress)", got.errorCode, errorRebalanceInProgress)
	}
	if got := tg.syncAnswer(tg.syncLater(ids[0], 2)); got.errorCode != errorRebalanceInProgress {
		t.Errorf("the leader got error code %d, want %d", got.errorCode, errorRebalanceInProgress)
	}
}

// getIDAndJoinLater brings a newcomer into the group far enough to start a
// rebalance, and returns its ID.
func (tg *testGroups) getIDAndJoinLater() string {
	tg.t.Helper()
	id := tg.getID()
	tg.joinLater(joinRequestFor(id))
	tg.waitUntilHeld(1)
	return id
}

// ---- time ----

// Whoever fetches its share is alive. That counts from then on, and not from the
// moment when the leader sent the shares.
func TestFetchingAShareCountsAsAHeartbeat(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(2)
	tg.advance(8 * time.Second)
	tg.syncAnswer(tg.syncLater(ids[1], 1))
	tg.heartbeat("billing", ids[0], 1)
	tg.advance(8 * time.Second)
	tg.expectGroup(groupStable, 1, 2)
	tg.advance(3 * time.Second) // 11 seconds after both of them were heard of last
	tg.expectGroup(groupEmpty, 2, 0)
}

// A member that goes quiet for longer than its session timeout (10 seconds
// here) is taken out, and the others rebalance.
func TestAMemberWhoseHeartbeatsStopIsRemoved(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(2)

	tg.advance(6 * time.Second)
	tg.heartbeat("billing", ids[0], 1) // only the first one is still there
	tg.advance(6 * time.Second)

	tg.expectGroup(groupJoining, 1, 1)
	if code := tg.heartbeat("billing", ids[1], 1); code != errorUnknownMemberID {
		t.Errorf("the removed member's late heartbeat got error code %d, want %d", code, errorUnknownMemberID)
	}
	if answer := tg.answerTo(tg.joinLater(joinRequestFor(ids[0]))); answer.generation != 2 || len(answer.members) != 1 {
		t.Errorf("the remaining member's answer is %+v", answer)
	}
}

// Committing an offset shows that a member is alive just as a heartbeat does.
func TestACommitCountsAsAHeartbeat(t *testing.T) {
	tg := newTestGroups(t)
	id := tg.stableGroup(1)[0]

	tg.advance(6 * time.Second)
	if code := tg.tryCommit("billing", id, 1); code != errorNone {
		t.Fatalf("the commit got error code %d", code)
	}
	tg.advance(6 * time.Second)
	tg.expectGroup(groupStable, 1, 1)
}

// A rebalance does not wait for ever. A member that keeps sending heartbeats
// but does not join again within the rebalance timeout (30 seconds here) is
// left out.
func TestARebalanceLeavesOutMembersThatDoNotJoinAgain(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(2)

	newcomer := tg.getID()
	newcomerJoin := tg.joinLater(joinRequestFor(newcomer))
	tg.waitUntilHeld(1)
	leaderJoin := tg.joinLater(joinRequestFor(ids[0]))
	tg.waitUntilHeld(2)

	// The second member stays alive but never joins again.
	for i := 0; i < 3; i++ {
		tg.advance(9 * time.Second)
		if code := tg.heartbeat("billing", ids[1], 1); code != errorRebalanceInProgress {
			t.Fatalf("after %d seconds the second member's heartbeat got error code %d", 9*(i+1), code)
		}
	}
	tg.expectGroup(groupJoining, 1, 3)
	tg.advance(4 * time.Second) // 31 seconds in all

	if answer := tg.answerTo(leaderJoin); answer.generation != 2 || len(answer.members) != 2 {
		t.Errorf("the leader's answer is %+v, want a generation 2 with 2 members", answer)
	}
	if answer := tg.answerTo(newcomerJoin); answer.generation != 2 {
		t.Errorf("the newcomer's answer is %+v", answer)
	}
	if code := tg.heartbeat("billing", ids[1], 1); code != errorUnknownMemberID {
		t.Errorf("the member that was left out got error code %d, want %d", code, errorUnknownMemberID)
	}
}

// While a member's JoinGroup request is held back it cannot send heartbeats.
// When the rebalance is finally decided, its session timeout starts afresh:
// it must not be thrown out for the silence it had no way to break.
func TestAMemberIsNotBlamedForALongRebalance(t *testing.T) {
	tg := newTestGroups(t)
	first := tg.stableGroup(1)[0]

	second := tg.getID()
	secondJoin := tg.joinLater(joinRequestFor(second))
	tg.waitUntilHeld(1)

	// The first member takes 18 seconds to join again, much longer than the
	// second one's session timeout of 10 seconds.
	for i := 0; i < 2; i++ {
		tg.advance(9 * time.Second)
		tg.heartbeat("billing", first, 1)
	}
	tg.answerTo(tg.joinLater(joinRequestFor(first)))
	tg.answerTo(secondJoin)
	tg.waitUntilHeld(0)

	tg.advance(time.Second)
	tg.expectGroup(groupSyncing, 2, 2)
}

// The same goes for a member that waits for its share while the leader takes
// its time working the shares out.
func TestAMemberIsNotBlamedForASlowLeader(t *testing.T) {
	tg := newTestGroups(t)
	ids := []string{tg.getID(), tg.getID()}
	leaderJoin := tg.joinLater(joinRequestFor(ids[0]))
	tg.waitUntilHeld(1)
	tg.answerTo(tg.joinLater(joinRequestFor(ids[1])))
	tg.answerTo(leaderJoin)

	waitingForShare := tg.syncLater(ids[1], 1)
	tg.waitUntilHeld(1)
	for i := 0; i < 2; i++ { // the leader needs 12 seconds, and stays alive meanwhile
		tg.advance(6 * time.Second)
		tg.heartbeat("billing", ids[0], 1)
	}
	tg.syncAnswer(tg.syncLater(ids[0], 1))
	tg.syncAnswer(waitingForShare)
	tg.waitUntilHeld(0)

	tg.advance(time.Second)
	tg.expectGroup(groupStable, 1, 2)
}

// After a rebalance every member has to fetch its share. One that does not,
// within the rebalance timeout, is removed even if its heartbeats keep coming.
func TestAMemberThatNeverFetchesItsShareIsRemoved(t *testing.T) {
	tg := newTestGroups(t)
	ids := []string{tg.getID(), tg.getID()}
	first := tg.joinLater(joinRequestFor(ids[0]))
	tg.waitUntilHeld(1)
	tg.answerTo(tg.joinLater(joinRequestFor(ids[1])))
	tg.answerTo(first)

	// Only the leader goes on to SyncGroup.
	tg.syncAnswer(tg.syncLater(ids[0], 1, memberAssignment{memberID: ids[0], assignment: []byte("everything")}))
	tg.expectGroup(groupStable, 1, 2)

	for i := 0; i < 4; i++ {
		tg.advance(8 * time.Second)
		tg.heartbeat("billing", ids[0], 1)
		tg.heartbeat("billing", ids[1], 1)
	}
	tg.expectGroup(groupJoining, 1, 1)
	if code := tg.heartbeat("billing", ids[1], 1); code != errorUnknownMemberID {
		t.Errorf("the member that never fetched its share got error code %d, want %d", code, errorUnknownMemberID)
	}
}

// A consumer that got an ID and then disappeared holds a rebalance up only
// until the ID is forgotten, after its session timeout.
func TestAnIDThatIsNeverUsedIsForgotten(t *testing.T) {
	tg := newTestGroups(t)
	first := tg.stableGroup(1)[0]

	neverUsed := tg.getID()
	second := tg.getID()
	secondJoin := tg.joinLater(joinRequestFor(second))
	tg.waitUntilHeld(1)
	firstJoin := tg.joinLater(joinRequestFor(first))
	tg.waitUntilHeld(2)
	tg.expectGroup(groupJoining, 1, 2) // both are in, but the group still waits for the third ID

	tg.advance(11 * time.Second)

	if answer := tg.answerTo(firstJoin); answer.generation != 2 || len(answer.members) != 2 {
		t.Errorf("the first member's answer is %+v", answer)
	}
	tg.answerTo(secondJoin)
	if answer, _ := tg.join(joinRequestFor(neverUsed)); answer.errorCode != errorUnknownMemberID {
		t.Errorf("joining with the forgotten ID got error code %d, want %d", answer.errorCode, errorUnknownMemberID)
	}
}

// ---- committing offsets ----

func TestWhoMayCommitOffsets(t *testing.T) {
	tg := newTestGroups(t)

	// A program that never joins can still store offsets under a group name.
	// It sends generation -1 and no member ID.
	if code := tg.tryCommit("reports", "", -1); code != errorNone {
		t.Errorf("a commit without membership for an unused group got error code %d", code)
	}
	if code := tg.tryCommit("reports", "member-1", 3); code != errorIllegalGeneration {
		t.Errorf("a member's commit for a group that does not exist got error code %d, want %d", code, errorIllegalGeneration)
	}

	ids := []string{tg.getID(), tg.getID()}
	first := tg.joinLater(joinRequestFor(ids[0]))
	tg.waitUntilHeld(1)
	tg.answerTo(tg.joinLater(joinRequestFor(ids[1])))
	tg.answerTo(first)

	// The members have joined but do not have their shares yet.
	if code := tg.tryCommit("billing", ids[0], 1); code != errorRebalanceInProgress {
		t.Errorf("a commit before the shares are out got error code %d, want %d", code, errorRebalanceInProgress)
	}
	tg.syncEveryone(ids, 1)

	cases := []struct {
		what       string
		memberID   string
		generation int32
		want       int16
	}{
		{"a member of the current generation", ids[1], 1, errorNone},
		{"a member with an old generation", ids[1], 0, errorIllegalGeneration},
		{"a stranger", "member-99", 1, errorUnknownMemberID},
		{"a program without membership, while members use the group", "", -1, errorUnknownMemberID},
	}
	for _, c := range cases {
		if code := tg.tryCommit("billing", c.memberID, c.generation); code != c.want {
			t.Errorf("%s: got error code %d, want %d", c.what, code, c.want)
		}
	}

	// While a rebalance is gathering the members, a member may still commit
	// what it has read so far. That is how it avoids reading it twice.
	tg.getIDAndJoinLater()
	if code := tg.tryCommit("billing", ids[1], 1); code != errorNone {
		t.Errorf("a commit while the group is joining got error code %d", code)
	}
}

// ---- stopping ----

func TestClosingTheServerEndsTheWaiting(t *testing.T) {
	tg := newTestGroups(t)
	closing := make(chan struct{})
	tg.closing = closing
	tg.stableGroup(1)

	waiting := tg.joinLater(joinRequestFor(tg.getID()))
	tg.waitUntilHeld(1)
	close(closing)

	if answer := tg.answerTo(waiting); answer.errorCode != -1 {
		t.Errorf("the waiting request was answered with %+v, want it to end with an error", answer)
	}
}

// ---- several brokers ----

// Only the leader looks after groups. A broker that does not lead any more says
// so to everyone. When it leads again, it goes by what the journal says by then.
// Here nothing has happened in between, so the members can go on.
func TestGroupsAreWithTheLeader(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(2)
	newcomer := tg.getID() // somebody has only got an ID, and that is not in the journal

	tg.journal.setLeading(0)
	for what, code := range map[string]int16{
		"JoinGroup of a new member": tg.answerTo(tg.joinLater(joinRequestFor(""))).errorCode,
		"JoinGroup of a member":     tg.answerTo(tg.joinLater(joinRequestFor(ids[1]))).errorCode,
		"SyncGroup":                 tg.syncAnswer(tg.syncLater(ids[1], 1)).errorCode,
		"Heartbeat":                 tg.heartbeat("billing", ids[0], 1),
		"LeaveGroup":                tg.leave("billing", ids[1]),
		"a commit of a member":      tg.tryCommit("billing", ids[0], 1),
		"a commit of a stranger":    tg.tryCommit("shipping", "", -1),
	} {
		if code != errorNotCoordinator {
			t.Errorf("%s on a broker that does not lead: error code %d, want %d", what, code, errorNotCoordinator)
		}
	}
	tg.advance(time.Hour)

	tg.leadsAgain(5)
	tg.expectGroup(groupStable, 1, 2)
	if code := tg.heartbeat("billing", ids[0], 1); code != errorNone {
		t.Errorf("a member from the first time sends a heartbeat: error code %d", code)
	}
	if code := tg.tryCommit("billing", ids[1], 1); code != errorNone {
		t.Errorf("a member from the first time commits: error code %d", code)
	}
	if answer := tg.answerTo(tg.joinLater(joinRequestFor(newcomer))); answer.errorCode != errorUnknownMemberID {
		t.Errorf("the one that only had an ID joins: error code %d, want %d", answer.errorCode, errorUnknownMemberID)
	}
}

// Members whose requests are held back are told as soon as the broker does not
// lead any more. It makes no difference if it leads again by then.
func TestWaitingMembersHearThatTheBrokerDoesNotLead(t *testing.T) {
	for _, next := range []int64{0, 3} {
		tg := newTestGroups(t)
		ids := tg.stableGroup(2)
		join := tg.joinLater(joinRequestFor(ids[0])) // the leader of the group wants a rebalance, and the other one has not heard of it yet
		tg.waitUntilHeld(1)
		tg.journal.setLeading(next)
		if answer := tg.answerTo(join); answer.errorCode != errorNotCoordinator || answer.memberID != ids[0] {
			t.Errorf("then in term %d: the JoinGroup request got %+v, want error code %d", next, answer, errorNotCoordinator)
		}

		tg = newTestGroups(t)
		first, second := tg.getID(), tg.getID()
		firstJoin := tg.joinLater(joinRequestFor(first))
		tg.waitUntilHeld(1)
		tg.answerTo(tg.joinLater(joinRequestFor(second)))
		tg.answerTo(firstJoin)
		sync := tg.syncLater(second, 1) // it waits for the shares, which the first one has to send
		tg.waitUntilHeld(1)
		tg.journal.setLeading(next)
		if got := tg.syncAnswer(sync); got.errorCode != errorNotCoordinator {
			t.Errorf("then in term %d: the SyncGroup request got error code %d, want %d", next, got.errorCode, errorNotCoordinator)
		}
	}
}
