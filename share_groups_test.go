package main

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// ---- helpers ----

// testShareGroups is a group store for the tests of share groups. Its clock
// only moves when the test moves it, and it finds the topics that the test
// has made with addTopic.
//
// All the tests here use one share group, "workers".
type testShareGroups struct {
	*testGroups
	topics map[string]*topic
}

func newTestShareGroups(t *testing.T) *testShareGroups {
	sg := &testShareGroups{testGroups: newTestGroups(t), topics: make(map[string]*topic)}
	sg.findTopic = func(name string) (*topic, bool) {
		found, ok := sg.topics[name]
		return found, ok
	}
	return sg
}

// addTopic makes a topic that the groups can find. Only its ID and its number
// of partitions matter here, so the partitions have no files behind them.
func (sg *testShareGroups) addTopic(name string, partitions int) *topic {
	made := &topic{name: name, id: newTopicID(), partitions: make([]*partitionLog, partitions)}
	sg.topics[name] = made
	return made
}

// joinShare sends a member's first heartbeat: "let me in, these are my
// topics".
func (sg *testShareGroups) joinShare(memberID string, topics ...string) shareHeartbeatAnswer {
	return sg.shareHeartbeat(shareHeartbeat{group: "workers", memberID: memberID, epoch: joinEpoch, topics: topics, topicsSent: true})
}

// beat sends a later heartbeat: "I am still here, and this is the epoch I
// know".
func (sg *testShareGroups) beat(memberID string, epoch int32) shareHeartbeatAnswer {
	return sg.shareHeartbeat(shareHeartbeat{group: "workers", memberID: memberID, epoch: epoch})
}

// beatWithTopics sends a later heartbeat that also brings the member's list
// of topics.
func (sg *testShareGroups) beatWithTopics(memberID string, epoch int32, topics ...string) shareHeartbeatAnswer {
	return sg.shareHeartbeat(shareHeartbeat{group: "workers", memberID: memberID, epoch: epoch, topics: topics, topicsSent: true})
}

// leaveShare sends a member's last heartbeat: "I am leaving".
func (sg *testShareGroups) leaveShare(memberID string) shareHeartbeatAnswer {
	return sg.shareHeartbeat(shareHeartbeat{group: "workers", memberID: memberID, epoch: leaveEpoch})
}

// members returns how many members the share group "workers" has.
func (sg *testShareGroups) members() int {
	sg.mu.Lock()
	defer sg.mu.Unlock()
	g := sg.shareGroups["workers"]
	if g == nil {
		return 0
	}
	return len(g.members)
}

// allOf is what a member is given of a topic: every partition.
func allOf(t *topic) sharedTopic {
	shared := sharedTopic{id: t.id}
	for partition := range t.partitions {
		shared.partitions = append(shared.partitions, int32(partition))
	}
	return shared
}

// expectBeat checks an answer that is not a refusal: its epoch, and the
// partitions it carries. Without topics given, the answer must carry no list
// of partitions at all.
func expectBeat(t *testing.T, what string, answer shareHeartbeatAnswer, epoch int32, assignment ...sharedTopic) {
	t.Helper()
	if answer.errorCode != errorNone || answer.errorMessage != "" {
		t.Fatalf("%s: refused with error code %d (%s)", what, answer.errorCode, answer.errorMessage)
	}
	if answer.epoch != epoch {
		t.Errorf("%s: the answer has epoch %d, want %d", what, answer.epoch, epoch)
	}
	if answer.heartbeatInterval != 5*time.Second {
		t.Errorf("%s: the answer asks for the next heartbeat in %v, want 5s", what, answer.heartbeatInterval)
	}
	if answer.assignmentSent != (assignment != nil) {
		t.Errorf("%s: the answer carries partitions: %v, want %v", what, answer.assignmentSent, assignment != nil)
	}
	if !sameAssignment(answer.assignment, assignment) {
		t.Errorf("%s: the answer carries the partitions %v, want %v", what, answer.assignment, assignment)
	}
}

// noTopics is the list of partitions of a member that is given nothing. It is
// a list, as opposed to no list.
var noTopics = []sharedTopic{}

// expectRefusal checks an answer that turns the member down.
func expectRefusal(t *testing.T, what string, answer shareHeartbeatAnswer, errorCode int16) {
	t.Helper()
	if answer.errorCode != errorCode {
		t.Errorf("%s: got error code %d (%s), want %d", what, answer.errorCode, answer.errorMessage, errorCode)
	}
	if answer.errorMessage == "" {
		t.Errorf("%s: the refusal does not say why", what)
	}
	if answer.epoch != 0 || answer.heartbeatInterval != 0 || answer.assignmentSent || answer.assignment != nil {
		t.Errorf("%s: the refusal carries more than the error: %+v", what, answer)
	}
}

// ---- joining ----

func TestTheFirstHeartbeatJoinsAShareGroup(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 3)

	answer := sg.joinShare("ana", "orders")

	expectBeat(t, "joining", answer, 1, allOf(orders))
	if got := answer.assignment[0].partitions; !slices.Equal(got, []int32{0, 1, 2}) {
		t.Errorf("the member was given the partitions %v, want 0, 1 and 2", got)
	}
	if sg.members() != 1 {
		t.Errorf("the group has %d members, want 1", sg.members())
	}
}

// Nobody owns a partition in a share group: whoever asks for a topic gets
// all of it, however many members there are.
func TestEveryMemberGetsEveryPartitionOfItsTopics(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 3)
	payments := sg.addTopic("payments", 1)

	expectBeat(t, "ana, who wants both topics", sg.joinShare("ana", "orders", "payments"), 1, allOf(orders), allOf(payments))
	expectBeat(t, "ben, who wants both topics", sg.joinShare("ben", "payments", "orders"), 2, allOf(orders), allOf(payments))
	expectBeat(t, "cy, who wants one topic", sg.joinShare("cy", "payments"), 3, allOf(payments))

	// More members than partitions is fine, too.
	expectBeat(t, "dee, the third member on one partition", sg.joinShare("dee", "payments"), 4, allOf(payments))
}

// A member may name a topic twice, and in any order. It is given each topic
// once, in the order of the names.
func TestTopicsNamedTwiceCountOnce(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 2)
	payments := sg.addTopic("payments", 2)

	answer := sg.joinShare("ana", "payments", "orders", "payments")

	expectBeat(t, "joining", answer, 1, allOf(orders), allOf(payments))
}

func TestBadShareHeartbeatsAreRefused(t *testing.T) {
	sg := newTestShareGroups(t)
	sg.addTopic("orders", 3)

	good := shareHeartbeat{group: "workers", memberID: "ana", epoch: joinEpoch, topics: []string{"orders"}, topicsSent: true}
	bad := map[string]func(*shareHeartbeat){
		"no group name":             func(req *shareHeartbeat) { req.group = "" },
		"no member ID":              func(req *shareHeartbeat) { req.memberID = "" },
		"an epoch below -1":         func(req *shareHeartbeat) { req.epoch = -2 },
		"joining without topics":    func(req *shareHeartbeat) { req.topics, req.topicsSent = nil, false },
		"joining with no topics":    func(req *shareHeartbeat) { req.topics = []string{} },
		"leaving without a name":    func(req *shareHeartbeat) { req.epoch, req.group = leaveEpoch, "" },
		"leaving without an ID":     func(req *shareHeartbeat) { req.epoch, req.memberID = leaveEpoch, "" },
		"a heartbeat without an ID": func(req *shareHeartbeat) { req.epoch, req.memberID = 1, "" },
	}
	for what, spoil := range bad {
		req := good
		spoil(&req)
		expectRefusal(t, what, sg.shareHeartbeat(req), errorInvalidRequest)
	}
	if sg.members() != 0 {
		t.Errorf("a refused heartbeat left %d members behind", sg.members())
	}

	expectBeat(t, "the request that all of them were made from", sg.shareHeartbeat(good), 1, allOf(sg.topics["orders"]))
}

// ---- epochs ----

// A heartbeat that changes nothing is answered with the same epoch and no
// list of partitions: the member has them already.
func TestAHeartbeatThatChangesNothingKeepsTheEpoch(t *testing.T) {
	sg := newTestShareGroups(t)
	sg.addTopic("orders", 3)
	sg.joinShare("ana", "orders")

	for i := 0; i < 3; i++ {
		expectBeat(t, "a heartbeat", sg.beat("ana", 1), 1)
	}
}

// When someone joins, the group has changed, and every member is moved to
// the new epoch at its next heartbeat. Its partitions are the same, so they
// are not sent again.
func TestANewMemberRaisesEveryonesEpoch(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 3)

	expectBeat(t, "ana joining", sg.joinShare("ana", "orders"), 1, allOf(orders))
	expectBeat(t, "ben joining", sg.joinShare("ben", "orders"), 2, allOf(orders))

	expectBeat(t, "ana's next heartbeat", sg.beat("ana", 1), 2)
	expectBeat(t, "ana's heartbeat after that", sg.beat("ana", 2), 2)
	expectBeat(t, "ben's next heartbeat", sg.beat("ben", 2), 2)
}

// The answer that told a member its new epoch can get lost. The member then
// still has the epoch before it, and that has to be good enough.
func TestAHeartbeatWithThePreviousEpochIsAccepted(t *testing.T) {
	sg := newTestShareGroups(t)
	sg.addTopic("orders", 3)
	sg.joinShare("ana", "orders") // epoch 1
	sg.joinShare("ben", "orders") // epoch 2
	sg.beat("ana", 1)             // ana is told about epoch 2, and the answer gets lost

	expectBeat(t, "ana, still at epoch 1", sg.beat("ana", 1), 2)
	expectBeat(t, "ana, once more", sg.beat("ana", 1), 2)
}

// An epoch that the member was never given, or one from further back than
// the previous one, means the member has lost track. It has to join again.
func TestAHeartbeatWithAnotherEpochIsFenced(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 3)
	sg.joinShare("ana", "orders") // epoch 1
	sg.joinShare("ben", "orders") // epoch 2
	sg.beat("ana", 1)             // ana: epoch 2, before that 1
	sg.joinShare("cy", "orders")  // epoch 3
	sg.beat("ana", 2)             // ana: epoch 3, before that 2

	expectRefusal(t, "an epoch from the future", sg.beat("ana", 4), errorFencedMemberEpoch)
	expectRefusal(t, "an epoch from two changes ago", sg.beat("ana", 1), errorFencedMemberEpoch)

	// Being fenced does not remove the member, and it changes nothing for
	// the others.
	if sg.members() != 3 {
		t.Errorf("the group has %d members, want 3", sg.members())
	}
	expectBeat(t, "ben, who is not concerned", sg.beat("ben", 2), 3)

	// The fenced member joins again under its old ID and is told its
	// partitions once more. Nothing about the group has changed, so the
	// epoch stays.
	expectBeat(t, "ana joining again", sg.joinShare("ana", "orders"), 3, allOf(orders))
	expectBeat(t, "ana's next heartbeat", sg.beat("ana", 3), 3)
}

// A consumer that says it is a member, of a group or with an ID that we do
// not know, is told to join again. That is what a consumer hears after the
// broker was restarted, so it must not be an error that makes it give up.
func TestAStrangerIsToldToJoinAgain(t *testing.T) {
	sg := newTestShareGroups(t)
	sg.addTopic("orders", 3)

	expectRefusal(t, "a member of a group that does not exist", sg.beat("ana", 5), errorUnknownMemberID)
	if sg.members() != 0 {
		t.Errorf("the stranger was let in")
	}

	sg.joinShare("ana", "orders")
	expectRefusal(t, "an unknown member of a group that exists", sg.beat("ben", 1), errorUnknownMemberID)
	expectRefusal(t, "the same, with its topics", sg.beatWithTopics("ben", 1, "orders"), errorUnknownMemberID)
	if sg.members() != 1 {
		t.Errorf("the group has %d members, want 1", sg.members())
	}
}

// ---- topics ----

func TestAMemberCanChangeItsTopics(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 3)
	payments := sg.addTopic("payments", 1)
	sg.joinShare("ana", "orders")

	expectBeat(t, "adding a topic", sg.beatWithTopics("ana", 1, "orders", "payments"), 2, allOf(orders), allOf(payments))
	expectBeat(t, "a heartbeat without topics", sg.beat("ana", 2), 2)

	// Sending the same topics again changes nothing, and still the member is
	// told its partitions: it may be asking because an answer got lost.
	expectBeat(t, "the same topics again", sg.beatWithTopics("ana", 2, "payments", "orders"), 2, allOf(orders), allOf(payments))

	expectBeat(t, "dropping a topic", sg.beatWithTopics("ana", 2, "payments"), 3, allOf(payments))

	// A member may stay in the group with no topics at all.
	expectBeat(t, "dropping every topic", sg.beatWithTopics("ana", 3), 4, noTopics...)
	if sg.members() != 1 {
		t.Errorf("the group has %d members, want 1", sg.members())
	}
}

// New topics are a change to the group even when they bring no partitions,
// as with a topic that does not exist.
func TestChangedTopicsRaiseTheEpochEvenWithTheSamePartitions(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 3)
	sg.joinShare("ana", "orders")

	expectBeat(t, "adding a topic that does not exist", sg.beatWithTopics("ana", 1, "orders", "refunds"), 2, allOf(orders))
	expectBeat(t, "the next heartbeat", sg.beat("ana", 2), 2)
}

// A member can ask for a topic that does not exist. It gets nothing for it,
// until the topic is created: then the next heartbeat hands it out.
func TestATopicCreatedLaterIsHandedOutAtTheNextHeartbeat(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 3)

	expectBeat(t, "joining", sg.joinShare("ana", "orders", "refunds"), 1, allOf(orders))
	expectBeat(t, "a heartbeat before the topic exists", sg.beat("ana", 1), 1)

	refunds := sg.addTopic("refunds", 2)

	expectBeat(t, "the first heartbeat after the topic was created", sg.beat("ana", 1), 2, allOf(orders), allOf(refunds))
	expectBeat(t, "the heartbeat after that", sg.beat("ana", 2), 2)
}

// A member whose only topic does not exist is in the group all the same.
func TestAMemberCanWaitForATopicThatDoesNotExist(t *testing.T) {
	sg := newTestShareGroups(t)

	expectBeat(t, "joining", sg.joinShare("ana", "refunds"), 1, noTopics...)
	expectBeat(t, "a heartbeat", sg.beat("ana", 1), 1)

	refunds := sg.addTopic("refunds", 2)
	expectBeat(t, "the heartbeat after the topic was created", sg.beat("ana", 1), 2, allOf(refunds))
}

// Two lists of partitions are the same when they hold the same topics with
// the same partitions, in the same order.
func TestSameAssignment(t *testing.T) {
	a, b := topicID{1}, topicID{2}
	list := []sharedTopic{{id: a, partitions: []int32{0, 1}}, {id: b, partitions: []int32{0}}}

	same := [][]sharedTopic{
		{{id: a, partitions: []int32{0, 1}}, {id: b, partitions: []int32{0}}},
	}
	different := [][]sharedTopic{
		nil,
		{{id: a, partitions: []int32{0, 1}}},
		{{id: a, partitions: []int32{0, 1}}, {id: a, partitions: []int32{0}}},    // another topic
		{{id: a, partitions: []int32{0, 1}}, {id: b, partitions: []int32{0, 1}}}, // more partitions
		{{id: a, partitions: []int32{0, 2}}, {id: b, partitions: []int32{0}}},    // another partition
		{{id: b, partitions: []int32{0}}, {id: a, partitions: []int32{0, 1}}},    // another order
	}
	for _, other := range same {
		if !sameAssignment(list, other) {
			t.Errorf("%v and %v should count as the same", list, other)
		}
	}
	for _, other := range different {
		if sameAssignment(list, other) || sameAssignment(other, list) {
			t.Errorf("%v and %v should count as different", list, other)
		}
	}
	if !sameAssignment(nil, []sharedTopic{}) {
		t.Errorf("no partitions and an empty list of partitions should count as the same")
	}
}

// ---- leaving ----

func TestAMemberThatLeavesIsForgotten(t *testing.T) {
	sg := newTestShareGroups(t)
	sg.addTopic("orders", 3)
	sg.joinShare("ana", "orders") // epoch 1
	sg.joinShare("ben", "orders") // epoch 2

	answer := sg.leaveShare("ana")

	if answer.errorCode != errorNone || answer.epoch != leaveEpoch || answer.assignmentSent {
		t.Errorf("leaving was answered with error code %d, epoch %d, partitions: %v; want no error, epoch -1, no partitions",
			answer.errorCode, answer.epoch, answer.assignmentSent)
	}
	if sg.members() != 1 {
		t.Errorf("the group has %d members, want 1", sg.members())
	}
	expectRefusal(t, "a heartbeat after leaving", sg.beat("ana", 1), errorUnknownMemberID)
	expectRefusal(t, "leaving a second time", sg.leaveShare("ana"), errorUnknownMemberID)

	// The group has changed, so the member that stays is moved on.
	expectBeat(t, "ben's next heartbeat", sg.beat("ben", 2), 3)
}

func TestLeavingAGroupOneIsNotInIsRefused(t *testing.T) {
	sg := newTestShareGroups(t)

	expectRefusal(t, "leaving a group that does not exist", sg.leaveShare("ana"), errorUnknownMemberID)
	if len(sg.shareGroups) != 0 {
		t.Errorf("the refused request left a group behind")
	}
}

// A share group with no members is not kept. The next consumer starts a new
// one.
func TestAGroupThatNobodyIsLeftInIsForgotten(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 3)
	sg.joinShare("ana", "orders")
	sg.joinShare("ben", "orders")

	sg.leaveShare("ana")
	sg.leaveShare("ben")

	if len(sg.shareGroups) != 0 {
		t.Errorf("the empty group is still kept")
	}
	expectBeat(t, "the next consumer", sg.joinShare("cy", "orders"), 1, allOf(orders))
}

// ---- time ----

func TestAShareMemberWhoseHeartbeatsStopIsRemoved(t *testing.T) {
	sg := newTestShareGroups(t)
	sg.addTopic("orders", 3)
	sg.joinShare("ana", "orders") // epoch 1
	sg.joinShare("ben", "orders") // epoch 2

	// Both stay silent for almost as long as they may. Then ben sends a
	// heartbeat and ana does not.
	sg.advance(44 * time.Second)
	expectBeat(t, "ben, after 44 seconds", sg.beat("ben", 2), 2)
	sg.advance(1 * time.Second)
	if sg.members() != 2 {
		t.Fatalf("after exactly 45 seconds of silence from ana the group has %d members, want 2", sg.members())
	}
	sg.advance(1 * time.Second)

	if sg.members() != 1 {
		t.Fatalf("after 46 seconds without a heartbeat from ana the group has %d members, want 1", sg.members())
	}
	expectRefusal(t, "ana, when she comes back", sg.beat("ana", 2), errorUnknownMemberID)
	expectBeat(t, "ben, who is moved on because the group changed", sg.beat("ben", 2), 3)

	// Every heartbeat gives a member the full time again, whether it brings
	// news or not.
	for i := 0; i < 5; i++ {
		sg.advance(40 * time.Second)
		expectBeat(t, "ben, 40 seconds later", sg.beat("ben", 3), 3)
	}
}

// When the last member goes silent, the group goes with it.
func TestAShareGroupOfSilentMembersIsForgotten(t *testing.T) {
	sg := newTestShareGroups(t)
	sg.addTopic("orders", 3)
	sg.joinShare("ana", "orders")
	sg.joinShare("ben", "orders")

	sg.advance(46 * time.Second)

	if len(sg.shareGroups) != 0 {
		t.Errorf("the group is still kept, with %d members", sg.members())
	}
}

// A heartbeat that is turned away does not count as a sign of life.
func TestARefusedHeartbeatDoesNotKeepAMemberIn(t *testing.T) {
	sg := newTestShareGroups(t)
	sg.addTopic("orders", 3)
	sg.joinShare("ana", "orders")

	sg.advance(30 * time.Second)
	expectRefusal(t, "a heartbeat with a wrong epoch", sg.beat("ana", 9), errorFencedMemberEpoch)
	sg.advance(16 * time.Second)

	if sg.members() != 0 {
		t.Errorf("46 seconds after its last good heartbeat the member is still in the group")
	}
}

// ---- how many, and of which kind ----

func TestAShareGroupTakesNoMoreThan200Members(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 3)
	for i := 1; i <= 200; i++ {
		expectBeat(t, fmt.Sprintf("member %d joining", i), sg.joinShare(fmt.Sprintf("member-%d", i), "orders"), int32(i), allOf(orders))
	}

	expectRefusal(t, "member 201", sg.joinShare("member-201", "orders"), errorGroupMaxSizeReached)
	if sg.members() != 200 {
		t.Errorf("the group has %d members, want 200", sg.members())
	}

	// Those who are in are not affected, and may join again.
	expectBeat(t, "a member's heartbeat", sg.beat("member-7", 7), 200)
	expectBeat(t, "a member joining again", sg.joinShare("member-7", "orders"), 200, allOf(orders))

	// When one leaves, there is room for one more.
	sg.leaveShare("member-8")
	expectBeat(t, "member 201, trying again", sg.joinShare("member-201", "orders"), 202, allOf(orders))
}

// A group is either a consumer group or a share group. While it has members
// of one kind, a consumer of the other kind is turned away.
func TestAGroupIsAShareGroupOrAConsumerGroup(t *testing.T) {
	sg := newTestShareGroups(t)
	sg.addTopic("orders", 3)

	// "billing" is a consumer group with one member.
	consumers := sg.stableGroup(1)
	joinBilling := shareHeartbeat{group: "billing", memberID: "ana", epoch: joinEpoch, topics: []string{"orders"}, topicsSent: true}

	refused := sg.shareHeartbeat(joinBilling)
	expectRefusal(t, "joining a consumer group as a share consumer", refused, errorGroupIDNotFound)
	if !strings.Contains(refused.errorMessage, "billing") || !strings.Contains(refused.errorMessage, "consumer group") {
		t.Errorf("the refusal %q does not say that billing is a consumer group", refused.errorMessage)
	}
	if len(sg.shareGroups) != 0 {
		t.Errorf("the refused share consumer left a share group behind")
	}

	// "workers" is a share group with one member.
	sg.joinShare("ben", "orders")
	joinWorkers := joinRequestFor("")
	joinWorkers.group = "workers"

	answer, err := sg.join(joinWorkers)
	if err != nil || answer.errorCode != errorInconsistentGroupProtocol {
		t.Errorf("joining a share group as an ordinary consumer gave error code %d and error %v, want code %d", answer.errorCode, err, errorInconsistentGroupProtocol)
	}

	// A program that only stores offsets under a group's name, without
	// joining, is turned away from a share group too. (A generation of -1 is
	// how such a program is told apart.)
	if errorCode := sg.mayCommit("workers", "", -1); errorCode != errorGroupIDNotFound {
		t.Errorf("storing offsets under the name of a share group gave error code %d, want %d", errorCode, errorGroupIDNotFound)
	}
	if errorCode := sg.mayCommit("nobody-uses-this-name", "", -1); errorCode != errorNone {
		t.Errorf("storing offsets under an unused name gave error code %d, want none", errorCode)
	}

	// Once the members have gone, the name is free for the other kind.
	if errorCode := sg.leave("billing", consumers[0]); errorCode != errorNone {
		t.Fatalf("the consumer could not leave: error code %d", errorCode)
	}
	if answer := sg.shareHeartbeat(joinBilling); answer.errorCode != errorNone {
		t.Errorf("billing has no consumers left, and a share consumer was still refused: %d (%s)", answer.errorCode, answer.errorMessage)
	}

	sg.leaveShare("ben")
	if answer, err := sg.join(joinWorkers); err != nil || answer.errorCode != errorMemberIDRequired {
		t.Errorf("workers has no share consumers left, and an ordinary consumer got error code %d and error %v", answer.errorCode, err)
	}
}

// An ordinary consumer joins in two steps. Between them it is not a member
// yet, but the group is already being used as a consumer group.
func TestAConsumerThatIsHalfwayInKeepsShareConsumersOut(t *testing.T) {
	sg := newTestShareGroups(t)
	sg.addTopic("orders", 3)
	sg.getID() // the first step: the consumer has an ID for "billing" and has not joined with it

	answer := sg.shareHeartbeat(shareHeartbeat{group: "billing", memberID: "ana", epoch: joinEpoch, topics: []string{"orders"}, topicsSent: true})

	expectRefusal(t, "a share consumer", answer, errorGroupIDNotFound)
}

// ---- several brokers ----

// Only the leader looks after share groups, like after any other group.
func TestShareGroupsAreWithTheLeader(t *testing.T) {
	sg := newTestShareGroups(t)
	orders := sg.addTopic("orders", 2)
	expectBeat(t, "joining", sg.joinShare("ana", "orders"), 1, allOf(orders))

	sg.journal.setLeading(0)
	expectRefusal(t, "a member of a broker that does not lead any more", sg.beat("ana", 1), errorNotCoordinator)
	expectRefusal(t, "a new member", sg.joinShare("bo", "orders"), errorNotCoordinator)
	expectRefusal(t, "a member that leaves", sg.leaveShare("ana"), errorNotCoordinator)

	sg.journal.setLeading(5)
	expectRefusal(t, "a member from the first time", sg.beat("ana", 1), errorUnknownMemberID)
	if members := sg.members(); members != 0 {
		t.Errorf("the broker leads again, and the group has %d members, want none", members)
	}
	expectBeat(t, "joining again", sg.joinShare("ana", "orders"), 1, allOf(orders))
}
