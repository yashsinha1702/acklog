package main

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// testShares is a share store for tests. It has a clock that only the test
// moves, and topics whose messages it can hand out.
type testShares struct {
	*shareStore
	t       *testing.T
	dataDir string
	topics  *topicStore
	clock   time.Time
}

func newTestShares(t *testing.T) *testShares {
	t.Helper()
	return openTestShares(t, t.TempDir())
}

// openTestShares opens the share store of a data folder, with its topics. A
// test that opens the same folder twice sees what a restart would.
func openTestShares(t *testing.T, dataDir string) *testShares {
	t.Helper()
	topics := openStore(t, dataDir)
	store, err := openShareStore(filepath.Join(dataDir, sharesFileName), topics, false)
	if err != nil {
		t.Fatalf("opening the share store: %v", err)
	}
	t.Cleanup(store.close)

	ts := &testShares{shareStore: store, t: t, dataDir: dataDir, topics: topics, clock: after(0)}
	ts.now = func() time.Time { return ts.clock }
	return ts
}

// restarted opens the same data folder once more, as if the broker had been
// killed at this moment and started again. The test may not go on with the
// old store: the new one has taken over the files.
func (ts *testShares) restarted() *testShares {
	ts.t.Helper()
	again := openTestShares(ts.t, ts.dataDir)
	again.clock = ts.clock
	return again
}

// ifRestarted returns the store that a restart at this moment would give. It
// works on a copy of the state file, so the test can go on with the old store.
func (ts *testShares) ifRestarted() *testShares {
	ts.t.Helper()
	contents, err := os.ReadFile(ts.state.path)
	if err != nil {
		ts.t.Fatal(err)
	}
	copied := filepath.Join(ts.t.TempDir(), sharesFileName)
	if err := os.WriteFile(copied, contents, 0o644); err != nil {
		ts.t.Fatal(err)
	}
	store, err := openShareStore(copied, ts.topics, false)
	if err != nil {
		ts.t.Fatalf("opening the copy: %v", err)
	}
	ts.t.Cleanup(store.close)
	store.now = func() time.Time { return ts.clock }
	return &testShares{shareStore: store, t: ts.t, topics: ts.topics, clock: ts.clock}
}

func (ts *testShares) advance(d time.Duration) {
	ts.clock = ts.clock.Add(d)
}

// partition returns one partition of a topic. A topic that does not exist
// yet is created, with three partitions.
func (ts *testShares) partition(topicName string, index int32) topicPartition {
	ts.t.Helper()
	found, exists := ts.topics.get(topicName)
	if !exists {
		mustCreate(ts.t, ts.topics, topicName, 3)
		found, _ = ts.topics.get(topicName)
	}
	return topicPartition{topic: found, index: index}
}

// fill writes record batches to a partition, one for every number: a batch
// with that many messages. It returns how many bytes each batch takes.
func (ts *testShares) fill(at topicPartition, batchSizes ...int) (bytes []int64) {
	ts.t.Helper()
	for _, size := range batchSizes {
		batch := makeBatch(strings.Split(strings.Repeat("m", size), "")...)
		if _, err := appendBatch(at.log(), batch); err != nil {
			ts.t.Fatalf("appending: %v", err)
		}
		bytes = append(bytes, int64(len(batch)))
	}
	return bytes
}

// open opens a share session for a member, on a connection, with the given
// partitions.
func (ts *testShares) open(connection connectionID, group, member string, partitions ...topicPartition) {
	ts.t.Helper()
	_, code, message := ts.enter(connection, group, member, openSessionEpoch, false, partitions, nil)
	if code != errorNone {
		ts.t.Fatalf("opening a session for %s in %s: error %d (%s)", member, group, code, message)
	}
}

// handOut hands out messages, and fails the test if the state file cannot be
// written.
func (ts *testShares) handOut(group, member string, partitions []topicPartition, maxRecords, maxBytes int) ([]handedOut, time.Duration) {
	ts.t.Helper()
	pieces, unlockIn, err := ts.shareStore.handOut(group, member, partitions, maxRecords, maxBytes)
	if err != nil {
		ts.t.Fatalf("handing out messages: %v", err)
	}
	return pieces, unlockIn
}

// picture draws the state of a partition for a group, see picture in
// share_partitions_test.go.
func (ts *testShares) picture(group string, at topicPartition) string {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return picture(ts.partitionFor(group, at))
}

func (ts *testShares) expectPicture(group string, at topicPartition, want string) {
	ts.t.Helper()
	if got := ts.picture(group, at); got != want {
		ts.t.Errorf("for %s, %s partition %d is %q, want %q", group, at.topic.name, at.index, got, want)
	}
}

// woken reports whether the consumers that wait for a free message have been
// woken up since the channel was taken.
func woken(waiting <-chan struct{}) bool {
	select {
	case <-waiting:
		return true
	default:
		return false
	}
}

// ---- sessions ----

func TestTheRequestsOfAShareSessionAreCounted(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.open(1, "g", "a", p0)

	// After the opening request the session expects 1, then 2, and so on.
	for epoch := int32(1); epoch <= 4; epoch++ {
		got, code, _ := ts.enter(1, "g", "a", epoch, false, nil, nil)
		if code != errorNone || !reflect.DeepEqual(got, []topicPartition{p0}) {
			t.Fatalf("epoch %d: error %d, partitions %v", epoch, code, got)
		}
	}

	// A request that comes twice, one that is behind, one that jumped ahead:
	// all refused, with a message that says what was expected.
	for _, epoch := range []int32{4, 1, 6, 99, -2, math.MinInt32} {
		got, code, message := ts.enter(1, "g", "a", epoch, false, nil, nil)
		if code != errorInvalidShareSessionEpoch || got != nil || !strings.Contains(message, "expects epoch 5") {
			t.Errorf("epoch %d when 5 is expected: error %d (%s), partitions %v; want error %d", epoch, code, message, got, errorInvalidShareSessionEpoch)
		}
	}

	// A refused request does not count: 5 is still the next.
	if _, code, _ := ts.enter(1, "g", "a", 5, false, nil, nil); code != errorNone {
		t.Errorf("epoch 5 after refused requests: error %d", code)
	}
}

func TestARequestNeedsAShareSession(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)

	for _, epoch := range []int32{1, 7, closeSessionEpoch, -5} {
		got, code, message := ts.enter(1, "g", "a", epoch, false, []topicPartition{p0}, nil)
		if code != errorShareSessionNotFound || got != nil || message == "" {
			t.Errorf("epoch %d without a session: error %d (%s), partitions %v; want error %d", epoch, code, message, got, errorShareSessionNotFound)
		}
	}
	if len(ts.sessions) != 0 {
		t.Errorf("refused requests left %d sessions behind", len(ts.sessions))
	}

	// A session is for one member of one group.
	ts.open(1, "g", "a", p0)
	if _, code, _ := ts.enter(1, "g", "b", 1, false, nil, nil); code != errorShareSessionNotFound {
		t.Errorf("another member using the session: error %d, want %d", code, errorShareSessionNotFound)
	}
	if _, code, _ := ts.enter(1, "other", "a", 1, false, nil, nil); code != errorShareSessionNotFound {
		t.Errorf("the member in another group using the session: error %d, want %d", code, errorShareSessionNotFound)
	}
	if _, code, _ := ts.enter(1, "g", "a", 1, false, nil, nil); code != errorNone {
		t.Errorf("the member itself: error %d", code)
	}
}

func TestOpeningASessionAgainStartsFromScratch(t *testing.T) {
	ts := newTestShares(t)
	p0, p1, p2 := ts.partition("orders", 0), ts.partition("orders", 1), ts.partition("orders", 2)
	ts.open(1, "g", "a", p0, p1)
	ts.enter(1, "g", "a", 1, false, nil, nil)
	ts.enter(1, "g", "a", 2, false, nil, nil)

	// The new session has only the partitions of its own opening request,
	// and counts from the beginning.
	ts.open(2, "g", "a", p2)
	if _, code, _ := ts.enter(2, "g", "a", 3, false, nil, nil); code != errorInvalidShareSessionEpoch {
		t.Errorf("going on with the old count: error %d, want %d", code, errorInvalidShareSessionEpoch)
	}
	got, code, _ := ts.enter(2, "g", "a", 1, false, nil, nil)
	if code != errorNone || !reflect.DeepEqual(got, []topicPartition{p2}) {
		t.Errorf("the first request in the new session: error %d, partitions %v; want only partition 2", code, got)
	}
	if session := ts.sessions[sessionKey{"g", "a"}]; session.connection != 2 {
		t.Errorf("the new session belongs to connection %d, want 2", session.connection)
	}
}

func TestTheOpeningRequestCannotAcknowledge(t *testing.T) {
	ts := newTestShares(t)
	p0, p1 := ts.partition("orders", 0), ts.partition("orders", 1)

	got, code, message := ts.enter(1, "g", "a", openSessionEpoch, true, []topicPartition{p0}, nil)
	if code != errorInvalidRequest || got != nil || message == "" {
		t.Errorf("error %d (%s), partitions %v; want error %d", code, message, got, errorInvalidRequest)
	}
	if len(ts.sessions) != 0 {
		t.Error("the refused request opened a session")
	}

	// And it does not take the place of a session that is there.
	ts.open(1, "g", "a", p0)
	ts.enter(1, "g", "a", 1, false, nil, nil)
	if _, code, _ := ts.enter(2, "g", "a", openSessionEpoch, true, []topicPartition{p1}, nil); code != errorInvalidRequest {
		t.Errorf("error %d, want %d", code, errorInvalidRequest)
	}
	got, code, _ = ts.enter(1, "g", "a", 2, false, nil, nil)
	if code != errorNone || !reflect.DeepEqual(got, []topicPartition{p0}) {
		t.Errorf("the old session after the refused request: error %d, partitions %v", code, got)
	}
}

func TestPartitionsAreAddedToASessionAndTakenOut(t *testing.T) {
	ts := newTestShares(t)
	p0, p1, p2 := ts.partition("orders", 0), ts.partition("orders", 1), ts.partition("orders", 2)
	q0 := ts.partition("payments", 0)
	ts.open(1, "g", "a", p0, p0, p1) // one of them twice
	if got := ts.sessions[sessionKey{"g", "a"}].partitions; !reflect.DeepEqual(got, []topicPartition{p0, p1}) {
		t.Fatalf("the session has %v, want partitions 0 and 1 once each", got)
	}

	// The partitions of a session, whatever order a request goes through
	// them in.
	partitions := func() []topicPartition {
		return ts.sessions[sessionKey{"g", "a"}].partitions
	}
	steps := []struct {
		what        string
		add, forget []topicPartition
		want        []topicPartition
	}{
		{"nothing changes", nil, nil, []topicPartition{p0, p1}},
		{"one is added", []topicPartition{p2}, nil, []topicPartition{p0, p1, p2}},
		{"one that is there is added again", []topicPartition{p1}, nil, []topicPartition{p0, p1, p2}},
		{"one of another topic is added", []topicPartition{q0, q0}, nil, []topicPartition{p0, p1, p2, q0}},
		{"one is taken out", nil, []topicPartition{p1}, []topicPartition{p0, p2, q0}},
		{"one that is not there is taken out", nil, []topicPartition{p1}, []topicPartition{p0, p2, q0}},
		{"one in, one out", []topicPartition{p1}, []topicPartition{p0}, []topicPartition{p2, q0, p1}},
		{"the same one in and out", []topicPartition{p0}, []topicPartition{p0}, []topicPartition{p2, q0, p1}},
		{"all out", nil, []topicPartition{p1, p2, q0}, []topicPartition{}},
		{"one in again", []topicPartition{p2}, nil, []topicPartition{p2}},
	}
	for i, step := range steps {
		got, code, _ := ts.enter(1, "g", "a", int32(i+1), false, step.add, step.forget)
		if code != errorNone {
			t.Fatalf("%s: error %d", step.what, code)
		}
		if !reflect.DeepEqual(partitions(), step.want) && len(partitions())+len(step.want) > 0 {
			t.Errorf("%s: the session has %v, want %v", step.what, partitions(), step.want)
		}
		if len(got) != len(step.want) {
			t.Errorf("%s: the request goes through %d partitions, want %d", step.what, len(got), len(step.want))
		}
	}
}

// When a consumer's limits are reached, the partitions that have not had
// their turn give nothing. So every request starts one partition further on.
func TestEveryRequestStartsWithAnotherPartition(t *testing.T) {
	ts := newTestShares(t)
	p0, p1, p2 := ts.partition("orders", 0), ts.partition("orders", 1), ts.partition("orders", 2)

	got, _, _ := ts.enter(1, "g", "a", openSessionEpoch, false, []topicPartition{p0, p1, p2}, nil)
	if !reflect.DeepEqual(got, []topicPartition{p0, p1, p2}) {
		t.Errorf("the opening request goes through %v", got)
	}
	want := [][]topicPartition{{p1, p2, p0}, {p2, p0, p1}, {p0, p1, p2}, {p1, p2, p0}}
	for i, order := range want {
		got, _, _ := ts.enter(1, "g", "a", int32(i+1), false, nil, nil)
		if !reflect.DeepEqual(got, order) {
			t.Errorf("request %d goes through the partitions %d %d %d, want %d %d %d", i+1,
				got[0].index, got[1].index, got[2].index, order[0].index, order[1].index, order[2].index)
		}
	}

	// What a request is given is its own: changing it does not change the
	// session.
	got, _, _ = ts.enter(1, "g", "a", 5, false, nil, nil)
	got[0], got[1], got[2] = p0, p0, p0
	if session := ts.sessions[sessionKey{"g", "a"}].partitions; !reflect.DeepEqual(session, []topicPartition{p0, p1, p2}) {
		t.Errorf("the session's partitions changed to %v", session)
	}

	// A session without partitions is nothing to go through.
	ts.open(1, "g", "b")
	if got, code, _ := ts.enter(1, "g", "b", 1, false, nil, nil); code != errorNone || len(got) != 0 {
		t.Errorf("a session without partitions: error %d, partitions %v", code, got)
	}
}

func TestTheEpochStartsAgainAfterTheLargestNumber(t *testing.T) {
	ts := newTestShares(t)
	ts.open(1, "g", "a", ts.partition("orders", 0))
	ts.sessions[sessionKey{"g", "a"}].epoch = math.MaxInt32

	if _, code, _ := ts.enter(1, "g", "a", math.MaxInt32, false, nil, nil); code != errorNone {
		t.Fatalf("the largest epoch: error %d", code)
	}
	// Not 0, which would open a new session, and not a negative number.
	if _, code, _ := ts.enter(1, "g", "a", 1, false, nil, nil); code != errorNone {
		t.Errorf("epoch 1 after the largest: error %d", code)
	}
	if _, code, _ := ts.enter(1, "g", "a", 2, false, nil, nil); code != errorNone {
		t.Errorf("epoch 2 after that: error %d", code)
	}
}

func TestAClosingRequestIsGivenNoPartitions(t *testing.T) {
	ts := newTestShares(t)
	p0, p1 := ts.partition("orders", 0), ts.partition("orders", 1)
	ts.open(1, "g", "a", p0)

	// It cannot add partitions either. And until leave is called, the
	// session is still there.
	got, code, _ := ts.enter(1, "g", "a", closeSessionEpoch, true, []topicPartition{p1}, nil)
	if code != errorNone || got != nil {
		t.Errorf("error %d, partitions %v; want no error and no partitions", code, got)
	}
	session := ts.sessions[sessionKey{"g", "a"}]
	if session == nil || !reflect.DeepEqual(session.partitions, []topicPartition{p0}) || session.epoch != 1 {
		t.Errorf("after a closing request the session is %+v", session)
	}

	ts.leave("g", "a")
	if _, code, _ := ts.enter(1, "g", "a", 1, false, nil, nil); code != errorShareSessionNotFound {
		t.Errorf("after leaving: error %d, want %d", code, errorShareSessionNotFound)
	}
	ts.leave("g", "a") // leaving twice is harmless
}

// A request that only acknowledges is counted like one that asks for
// messages. What it cannot do is open a session.
func TestARequestThatOnlyAcknowledgesIsCountedToo(t *testing.T) {
	ts := newTestShares(t)
	p0, p1 := ts.partition("orders", 0), ts.partition("orders", 1)
	ts.open(1, "g", "a", p0, p1)

	// The two kinds of request share one count.
	if code, message := ts.enterToAcknowledge("g", "a", 1); code != errorNone || message != "" {
		t.Fatalf("epoch 1: error %d (%s)", code, message)
	}
	if _, code, _ := ts.enter(1, "g", "a", 2, false, nil, nil); code != errorNone {
		t.Fatalf("epoch 2, asking for messages: error %d", code)
	}
	if code, _ := ts.enterToAcknowledge("g", "a", 3); code != errorNone {
		t.Fatalf("epoch 3: error %d", code)
	}

	// The session expects 4. Anything else is refused, with a message that
	// says so, and does not count.
	for _, epoch := range []int32{3, 1, 5, 99, -2, math.MinInt32} {
		code, message := ts.enterToAcknowledge("g", "a", epoch)
		if code != errorInvalidShareSessionEpoch || !strings.Contains(message, "expects epoch 4") {
			t.Errorf("epoch %d when 4 is expected: error %d (%s), want error %d", epoch, code, message, errorInvalidShareSessionEpoch)
		}
	}
	if code, _ := ts.enterToAcknowledge("g", "a", 4); code != errorNone {
		t.Errorf("epoch 4 after refused requests: error %d", code)
	}

	// Acknowledging changes nothing about where the session takes messages
	// from, or about whose connection it belongs to.
	session := ts.sessions[sessionKey{"g", "a"}]
	if !reflect.DeepEqual(session.partitions, []topicPartition{p0, p1}) || session.connection != 1 || session.epoch != 5 {
		t.Errorf("the session is %+v, want partitions 0 and 1, connection 1 and epoch 5", session)
	}
}

func TestARequestThatOnlyAcknowledgesCannotOpenASession(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)

	code, message := ts.enterToAcknowledge("g", "a", openSessionEpoch)
	if code != errorInvalidShareSessionEpoch || message == "" {
		t.Errorf("without a session: error %d (%s), want error %d and a message", code, message, errorInvalidShareSessionEpoch)
	}
	if len(ts.sessions) != 0 {
		t.Error("the refused request opened a session")
	}

	// Nor does it start a session over that is there.
	ts.open(1, "g", "a", p0)
	ts.enter(1, "g", "a", 1, false, nil, nil)
	if code, _ := ts.enterToAcknowledge("g", "a", openSessionEpoch); code != errorInvalidShareSessionEpoch {
		t.Errorf("with a session: error %d, want %d", code, errorInvalidShareSessionEpoch)
	}
	if session := ts.sessions[sessionKey{"g", "a"}]; session.epoch != 2 || len(session.partitions) != 1 {
		t.Errorf("after the refused request the session is %+v, want it untouched at epoch 2", session)
	}

	// Without a session there is nothing to acknowledge in, at any epoch.
	for _, epoch := range []int32{1, 7, closeSessionEpoch, -5} {
		if code, message := ts.enterToAcknowledge("g", "b", epoch); code != errorShareSessionNotFound || message == "" {
			t.Errorf("epoch %d without a session: error %d (%s), want error %d and a message", epoch, code, message, errorShareSessionNotFound)
		}
	}
}

func TestARequestThatOnlyAcknowledgesCanBeTheLastOfItsSession(t *testing.T) {
	ts := newTestShares(t)
	ts.open(1, "g", "a", ts.partition("orders", 0))
	ts.enterToAcknowledge("g", "a", 1)

	// The closing request is accepted whatever the session expects next, and
	// it is not counted. Until leave is called, the session is still there.
	if code, _ := ts.enterToAcknowledge("g", "a", closeSessionEpoch); code != errorNone {
		t.Fatalf("the closing request: error %d", code)
	}
	if session := ts.sessions[sessionKey{"g", "a"}]; session == nil || session.epoch != 2 {
		t.Errorf("after a closing request the session is %+v, want it there, still at epoch 2", session)
	}

	ts.leave("g", "a")
	if code, _ := ts.enterToAcknowledge("g", "a", 2); code != errorShareSessionNotFound {
		t.Errorf("after leaving: error %d, want %d", code, errorShareSessionNotFound)
	}
}

func TestTheEpochStartsAgainAfterTheLargestNumberForAcknowledgingToo(t *testing.T) {
	ts := newTestShares(t)
	ts.open(1, "g", "a", ts.partition("orders", 0))
	ts.sessions[sessionKey{"g", "a"}].epoch = math.MaxInt32

	if code, _ := ts.enterToAcknowledge("g", "a", math.MaxInt32); code != errorNone {
		t.Fatalf("the largest epoch: error %d", code)
	}
	if code, _ := ts.enterToAcknowledge("g", "a", 1); code != errorNone {
		t.Errorf("epoch 1 after the largest: error %d", code)
	}
}

// ---- handing out ----

func TestHandOutLocksAsManyMessagesAsTheConsumerAsksFor(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	sizes := ts.fill(p0, 3, 2, 1) // offsets 0-2, 3-4 and 5

	// Four messages are the first batch and half of the second. The second
	// batch travels whole.
	pieces, _ := ts.handOut("g", "a", []topicPartition{p0}, 4, 1<<20)
	want := []handedOut{{at: p0, start: 0, end: sizes[0] + sizes[1], ranges: []lockedRange{{first: 0, last: 3, deliveries: 1}}}}
	if !reflect.DeepEqual(pieces, want) {
		t.Fatalf("handed out %+v, want %+v", pieces, want)
	}
	ts.expectPicture("g", p0, "0|aaaa")

	// The next consumer gets the rest: the second half of the second batch
	// and the third.
	pieces, _ = ts.handOut("g", "b", []topicPartition{p0}, 4, 1<<20)
	want = []handedOut{{at: p0, start: sizes[0], end: sizes[0] + sizes[1] + sizes[2], ranges: []lockedRange{{first: 4, last: 5, deliveries: 1}}}}
	if !reflect.DeepEqual(pieces, want) {
		t.Fatalf("handed out %+v, want %+v", pieces, want)
	}
	ts.expectPicture("g", p0, "0|aaaabb")

	// And then there is nothing left.
	if pieces, _ := ts.handOut("g", "c", []topicPartition{p0}, 4, 1<<20); pieces != nil {
		t.Errorf("with everything locked, handed out %+v", pieces)
	}
}

func TestTheLocksLastAsLongAsTheStoreSays(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 2)

	ts.lockTime = 7 * time.Second
	ts.advance(100 * time.Second)
	ts.handOut("g", "a", []topicPartition{p0}, 5, 1<<20)

	ts.mu.Lock()
	until := ts.partitionFor("g", p0).messages[0].lockedUntil
	ts.mu.Unlock()
	if !until.Equal(after(107)) {
		t.Errorf("locked until %v, want 7 seconds after the clock's 100", until.Sub(testClockStart))
	}
}

// A consumer is only promised messages that are in the batches it is sent.
// The byte limit decides which batches those are.
func TestHandOutLocksOnlyWhatTheBatchesCarry(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	sizes := ts.fill(p0, 3, 2, 4) // offsets 0-2, 3-4 and 5-8

	// Room for the first two batches, and the consumer wants 8 messages. It
	// gets the 5 that fit.
	pieces, _ := ts.handOut("g", "a", []topicPartition{p0}, 8, int(sizes[0]+sizes[1]))
	want := []handedOut{{at: p0, start: 0, end: sizes[0] + sizes[1], ranges: []lockedRange{{first: 0, last: 4, deliveries: 1}}}}
	if !reflect.DeepEqual(pieces, want) {
		t.Fatalf("handed out %+v, want %+v", pieces, want)
	}
	ts.expectPicture("g", p0, "0|aaaaa")

	// One byte short of the third batch, and nothing else to send: the
	// first batch of an answer goes out whatever its size.
	pieces, _ = ts.handOut("g", "b", []topicPartition{p0}, 8, int(sizes[2])-1)
	want = []handedOut{{at: p0, start: sizes[0] + sizes[1], end: sizes[0] + sizes[1] + sizes[2], ranges: []lockedRange{{first: 5, last: 8, deliveries: 1}}}}
	if !reflect.DeepEqual(pieces, want) {
		t.Fatalf("handed out %+v, want %+v", pieces, want)
	}
}

func TestTheByteLimitIsStrictAfterTheFirstBatch(t *testing.T) {
	ts := newTestShares(t)
	p0, p1, p2 := ts.partition("orders", 0), ts.partition("orders", 1), ts.partition("orders", 2)
	sizes := ts.fill(p0, 3, 3)
	ts.fill(p1, 3)
	ts.fill(p2, 1)

	// No room at all: the first batch of the first partition is sent, and
	// that is it. Nothing is locked anywhere else.
	pieces, _ := ts.handOut("g", "a", []topicPartition{p0, p1, p2}, 100, 0)
	want := []handedOut{{at: p0, start: 0, end: sizes[0], ranges: []lockedRange{{first: 0, last: 2, deliveries: 1}}}}
	if !reflect.DeepEqual(pieces, want) {
		t.Fatalf("handed out %+v, want %+v", pieces, want)
	}
	ts.expectPicture("g", p0, "0|aaa")
	ts.expectPicture("g", p1, "0|")
	ts.expectPicture("g", p2, "0|")
}

func TestALimitIsForAllPartitionsTogether(t *testing.T) {
	ts := newTestShares(t)
	p0, p1, p2 := ts.partition("orders", 0), ts.partition("orders", 1), ts.partition("orders", 2)
	ts.fill(p0, 3)
	ts.fill(p1, 3)
	ts.fill(p2, 3)

	// Five messages: three from the first partition, two from the second,
	// none from the third.
	pieces, _ := ts.handOut("g", "a", []topicPartition{p0, p1, p2}, 5, 1<<20)
	if len(pieces) != 2 || pieces[0].at != p0 || pieces[1].at != p1 {
		t.Fatalf("handed out %+v, want pieces of partitions 0 and 1", pieces)
	}
	ts.expectPicture("g", p0, "0|aaa")
	ts.expectPicture("g", p1, "0|aa")
	ts.expectPicture("g", p2, "0|")

	// The partitions are gone through in the order given.
	pieces, _ = ts.handOut("g", "b", []topicPartition{p2, p1, p0}, 2, 1<<20)
	if len(pieces) != 1 || pieces[0].at != p2 {
		t.Fatalf("handed out %+v, want a piece of partition 2", pieces)
	}
	ts.expectPicture("g", p2, "0|bb")

}

func TestTheByteLimitIsForAllPartitionsTogether(t *testing.T) {
	// Two partitions with one batch each. With room for both batches, both
	// are handed out. One byte less, and the second one has to wait.
	for _, short := range []int64{0, 1} {
		ts := newTestShares(t)
		p0, p1 := ts.partition("orders", 0), ts.partition("orders", 1)
		first := ts.fill(p0, 3)[0]
		second := ts.fill(p1, 3)[0]

		pieces, _ := ts.handOut("g", "a", []topicPartition{p0, p1}, 100, int(first+second-short))
		if short == 0 {
			want := []handedOut{
				{at: p0, start: 0, end: first, ranges: []lockedRange{{first: 0, last: 2, deliveries: 1}}},
				{at: p1, start: 0, end: second, ranges: []lockedRange{{first: 0, last: 2, deliveries: 1}}},
			}
			if !reflect.DeepEqual(pieces, want) {
				t.Errorf("with room for both: handed out %+v, want %+v", pieces, want)
			}
		} else {
			if len(pieces) != 1 || pieces[0].at != p0 {
				t.Errorf("one byte short: handed out %+v, want only a piece of partition 0", pieces)
			}
			ts.expectPicture("g", p1, "0|")
		}
	}
}

func TestEveryShareGroupGetsEveryMessage(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 3)

	for _, group := range []string{"billing", "shipping"} {
		pieces, _ := ts.handOut(group, "a", []topicPartition{p0}, 10, 1<<20)
		if len(pieces) != 1 || !reflect.DeepEqual(pieces[0].ranges, []lockedRange{{first: 0, last: 2, deliveries: 1}}) {
			t.Errorf("group %s was handed %+v, want offsets 0-2", group, pieces)
		}
	}

	// What one group does with a message is nothing to the other.
	ts.acknowledge("billing", "a", p0, []acknowledgement{one(0, 2, ackAccept)})
	ts.expectPicture("billing", p0, "3|")
	ts.expectPicture("shipping", p0, "0|aaa")
}

// A group keeps track of every partition on its own: partition 0 of one
// topic is not partition 0 of another, and not partition 1 of the same.
func TestEveryPartitionIsKeptTrackOfOnItsOwn(t *testing.T) {
	ts := newTestShares(t)
	orders0, orders1, payments0 := ts.partition("orders", 0), ts.partition("orders", 1), ts.partition("payments", 0)
	for _, at := range []topicPartition{orders0, orders1, payments0} {
		ts.fill(at, 2)
	}

	ts.handOut("g", "a", []topicPartition{orders0}, 10, 1<<20)
	for _, at := range []topicPartition{orders1, payments0} {
		pieces, _ := ts.handOut("g", "b", []topicPartition{at}, 10, 1<<20)
		if len(pieces) != 1 || !reflect.DeepEqual(pieces[0].ranges, []lockedRange{{first: 0, last: 1, deliveries: 1}}) {
			t.Errorf("%s partition %d handed out %+v, want its own offsets 0-1", at.topic.name, at.index, pieces)
		}
	}
	ts.expectPicture("g", orders0, "0|aa")
	ts.expectPicture("g", orders1, "0|bb")
	ts.expectPicture("g", payments0, "0|bb")
}

func TestHandOutGivesBackTheMessagesWhoseLockRanOut(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 3)
	ts.handOut("g", "a", []topicPartition{p0}, 2, 1<<20)

	ts.advance(shareLockTime - time.Millisecond)
	pieces, _ := ts.handOut("g", "b", []topicPartition{p0}, 10, 1<<20)
	if len(pieces) != 1 || !reflect.DeepEqual(pieces[0].ranges, []lockedRange{{first: 2, last: 2, deliveries: 1}}) {
		t.Fatalf("before the lock ran out, b was handed %+v, want only offset 2", pieces)
	}

	ts.advance(time.Millisecond)
	pieces, _ = ts.handOut("g", "b", []topicPartition{p0}, 10, 1<<20)
	if len(pieces) != 1 || !reflect.DeepEqual(pieces[0].ranges, []lockedRange{{first: 0, last: 1, deliveries: 2}}) {
		t.Fatalf("after the lock ran out, b was handed %+v, want offsets 0-1 at their second delivery", pieces)
	}
	ts.expectPicture("g", p0, "0|bbb")
}

func TestHandOutSaysWhenTheNextLockRunsOut(t *testing.T) {
	ts := newTestShares(t)
	p0, p1 := ts.partition("orders", 0), ts.partition("orders", 1)
	both := []topicPartition{p0, p1}

	// Nothing is locked, and there is nothing to hand out.
	if pieces, unlockIn := ts.handOut("g", "a", both, 10, 1<<20); pieces != nil || unlockIn != 0 {
		t.Errorf("with nothing locked: pieces %+v, next unlock in %v", pieces, unlockIn)
	}

	ts.fill(p0, 1)
	ts.fill(p1, 1)
	ts.handOut("g", "a", []topicPartition{p1}, 10, 1<<20)
	ts.advance(10 * time.Second)
	ts.handOut("g", "b", []topicPartition{p0}, 10, 1<<20)
	ts.advance(5 * time.Second)

	// The lock on partition 1 is 15 seconds old, the one on partition 0 is
	// 5 seconds old.
	if pieces, unlockIn := ts.handOut("g", "c", both, 10, 1<<20); pieces != nil || unlockIn != 15*time.Second {
		t.Errorf("pieces %+v, next unlock in %v; want nothing, and 15s", pieces, unlockIn)
	}
	if _, unlockIn := ts.handOut("g", "c", []topicPartition{p0}, 10, 1<<20); unlockIn != 25*time.Second {
		t.Errorf("for partition 0 alone the next unlock is in %v, want 25s", unlockIn)
	}

	// A consumer that wants no messages is told the same.
	if pieces, unlockIn := ts.handOut("g", "c", both, 0, 1<<20); pieces != nil || unlockIn != 15*time.Second {
		t.Errorf("wanting nothing: pieces %+v, next unlock in %v", pieces, unlockIn)
	}
}

// ---- acknowledging ----

func TestALockThatRanOutCannotBeUsedToAcknowledge(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 4)
	ts.handOut("g", "a", []topicPartition{p0}, 10, 1<<20)

	ts.advance(shareLockTime - time.Millisecond)
	if code := ts.acknowledge("g", "a", p0, []acknowledgement{one(0, 1, ackAccept)}); code != errorNone {
		t.Fatalf("acknowledging in time: error %d", code)
	}

	// Nobody has looked at the partition since the lock ran out. It still
	// does not count.
	ts.advance(time.Millisecond)
	if code := ts.acknowledge("g", "a", p0, []acknowledgement{one(2, 3, ackAccept)}); code != errorInvalidRecordState {
		t.Errorf("acknowledging too late: error %d, want %d", code, errorInvalidRecordState)
	}
	ts.expectPicture("g", p0, "2|..")
}

func TestAcknowledgingAPartitionThatWasNeverHandedOut(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 4)

	if code := ts.acknowledge("g", "a", p0, []acknowledgement{one(0, 1, ackAccept)}); code != errorInvalidRecordState {
		t.Errorf("error %d, want %d", code, errorInvalidRecordState)
	}
	if code := ts.acknowledge("g", "a", p0, nil); code != errorNone {
		t.Errorf("acknowledging nothing: error %d", code)
	}
}

// ---- waking up the consumers that wait ----

// A consumer waits when its partitions have nothing free. It has to be woken
// when one of them has something again, and it should not be woken for
// nothing.
func TestWaitingConsumersAreWokenWhenAMessageComesFree(t *testing.T) {
	type game struct {
		*testShares
		p0 topicPartition
	}
	// Every case starts like this: 5 messages, a has 0-2 and b has 3-4.
	start := func(t *testing.T) game {
		ts := newTestShares(t)
		p0 := ts.partition("orders", 0)
		ts.fill(p0, 5)
		ts.open(1, "g", "a", p0)
		ts.open(2, "g", "b", p0)
		ts.handOut("g", "a", []topicPartition{p0}, 3, 1<<20)
		ts.handOut("g", "b", []topicPartition{p0}, 3, 1<<20)
		ts.expectPicture("g", p0, "0|aaabb")
		return game{ts, p0}
	}

	cases := []struct {
		what  string
		do    func(g game)
		wakes bool
	}{
		{"a member gives a message back", func(g game) {
			g.acknowledge("g", "a", g.p0, []acknowledgement{one(1, 1, ackRelease)})
		}, true},
		{"a member says its messages are processed", func(g game) {
			g.acknowledge("g", "a", g.p0, []acknowledgement{one(0, 2, ackAccept)})
		}, false},
		{"a member rejects a message", func(g game) {
			g.acknowledge("g", "a", g.p0, []acknowledgement{one(1, 1, ackReject)})
		}, false},
		{"an acknowledgement is refused", func(g game) {
			g.acknowledge("g", "a", g.p0, []acknowledgement{one(1, 1, ackRelease), one(4, 4, ackAccept)})
		}, false},
		{"a session ends", func(g game) {
			g.leave("g", "b")
		}, true},
		{"a connection ends", func(g game) {
			g.connectionClosed(1)
		}, true},
		{"another connection ends", func(g game) {
			g.connectionClosed(3)
		}, false},
		{"a lock has run out, and a member acknowledges", func(g game) {
			g.advance(shareLockTime)
			g.acknowledge("g", "c", g.p0, nil)
		}, true},
		{"a lock has run out, and a consumer that wants nothing looks", func(g game) {
			g.advance(shareLockTime)
			g.handOut("g", "c", []topicPartition{g.p0}, 0, 1<<20)
		}, true},
		{"a lock has run out, and a consumer takes some of what was locked", func(g game) {
			g.advance(shareLockTime)
			g.handOut("g", "c", []topicPartition{g.p0}, 2, 1<<20)
		}, true},
		{"a lock has run out, and a consumer takes all of what was locked", func(g game) {
			g.advance(shareLockTime)
			g.handOut("g", "c", []topicPartition{g.p0}, 5, 1<<20)
		}, false},
		{"no lock has run out, and a consumer looks", func(g game) {
			g.advance(shareLockTime - time.Millisecond)
			g.handOut("g", "c", []topicPartition{g.p0}, 5, 1<<20)
		}, false},
		{"a member gives back a message when there is a free one already", func(g game) {
			g.acknowledge("g", "a", g.p0, []acknowledgement{one(1, 1, ackRelease)})
			waiting := g.freed.wait()
			g.acknowledge("g", "a", g.p0, []acknowledgement{one(2, 2, ackRelease)})
			if woken(waiting) {
				g.t.Error("the second message that came free woke the consumers again")
			}
		}, true},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			g := start(t)
			waiting := g.freed.wait()
			c.do(g)
			if woken(waiting) != c.wakes {
				t.Errorf("woken: %v, want %v (the partition is now %s)", !c.wakes, c.wakes, g.picture("g", g.p0))
			}
		})
	}
}

// When the list of a partition is full, consumers wait although the log has
// messages that were never handed out. They are woken when the start moves.
func TestWaitingConsumersAreWokenWhenAFullListGetsRoom(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, maxMessagesInPlay, 10)

	pieces, _ := ts.handOut("g", "a", []topicPartition{p0}, 1<<20, 1<<20)
	if len(pieces) != 1 || pieces[0].ranges[0].last != maxMessagesInPlay-1 {
		t.Fatalf("handed out %+v, want the first %d messages", pieces, maxMessagesInPlay)
	}
	if pieces, _ := ts.handOut("g", "b", []topicPartition{p0}, 10, 1<<20); pieces != nil {
		t.Fatalf("with a full list, b was handed %+v", pieces)
	}

	// A message in the middle is done: still no room.
	waiting := ts.freed.wait()
	ts.acknowledge("g", "a", p0, []acknowledgement{one(5, 5, ackAccept)})
	if woken(waiting) {
		t.Error("woken although the list is still full")
	}

	// The first message is done: the start moves, and there is room for one.
	ts.acknowledge("g", "a", p0, []acknowledgement{one(0, 0, ackAccept)})
	if !woken(waiting) {
		t.Error("not woken when the list got room")
	}
	pieces, _ = ts.handOut("g", "b", []topicPartition{p0}, 10, 1<<20)
	if len(pieces) != 1 || !reflect.DeepEqual(pieces[0].ranges, []lockedRange{{first: maxMessagesInPlay, last: maxMessagesInPlay, deliveries: 1}}) {
		t.Errorf("b was handed %+v, want the one message there is room for", pieces)
	}
}

// ---- sessions that end ----

func TestASessionThatEndsGivesBackWhatItsMemberHolds(t *testing.T) {
	ts := newTestShares(t)
	p0, p1, p2 := ts.partition("orders", 0), ts.partition("orders", 1), ts.partition("orders", 2)
	for _, at := range []topicPartition{p0, p1, p2} {
		ts.fill(at, 4)
	}
	ts.open(1, "g", "a", p0, p1, p2)
	ts.open(2, "g", "b", p0)
	ts.open(1, "other", "a", p0)
	for _, at := range []topicPartition{p0, p1, p2} {
		ts.handOut("g", "a", []topicPartition{at}, 2, 1<<20)
	}
	ts.handOut("g", "b", []topicPartition{p0}, 2, 1<<20)
	ts.handOut("other", "a", []topicPartition{p0}, 2, 1<<20)

	// The member took partition 2 out of its session. What it holds there
	// is not the session's business any more.
	ts.enter(1, "g", "a", 1, false, nil, []topicPartition{p2})

	ts.leave("g", "a")
	ts.expectPicture("g", p0, "0|..bb")
	ts.expectPicture("g", p1, "0|..")
	ts.expectPicture("g", p2, "0|aa")
	ts.expectPicture("other", p0, "0|aa") // the same member ID in another group is another member

	if len(ts.sessions) != 2 {
		t.Errorf("%d sessions are left, want the 2 that did not end", len(ts.sessions))
	}
}

func TestAConnectionThatEndsTakesItsSessionsWithIt(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 6)
	ts.open(1, "g", "a", p0)
	ts.open(1, "other", "a", p0)
	ts.open(2, "g", "b", p0)
	ts.handOut("g", "a", []topicPartition{p0}, 2, 1<<20)
	ts.handOut("g", "b", []topicPartition{p0}, 2, 1<<20)
	ts.handOut("other", "a", []topicPartition{p0}, 2, 1<<20)

	ts.connectionClosed(1)
	ts.expectPicture("g", p0, "0|..bb")
	ts.expectPicture("other", p0, "0|..")
	if _, code, _ := ts.enter(1, "g", "a", 1, false, nil, nil); code != errorShareSessionNotFound {
		t.Errorf("a's session after its connection ended: error %d, want %d", code, errorShareSessionNotFound)
	}
	if _, code, _ := ts.enter(2, "g", "b", 1, false, nil, nil); code != errorNone {
		t.Errorf("b's session, on another connection: error %d", code)
	}
}

// A consumer that reconnects quickly can open its new session before the
// broker has noticed that the old connection is gone. The old connection
// must not take the new session with it.
func TestTheOldConnectionOfAReplacedSessionDoesNotEndTheNewOne(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 4)
	ts.open(1, "g", "a", p0)
	ts.handOut("g", "a", []topicPartition{p0}, 2, 1<<20)

	ts.open(2, "g", "a", p0)
	ts.connectionClosed(1)

	if _, code, _ := ts.enter(2, "g", "a", 1, false, nil, nil); code != errorNone {
		t.Errorf("the new session after the old connection ended: error %d", code)
	}
	// What the member took in its old session is still locked for it, and
	// it can acknowledge it in the new one.
	ts.expectPicture("g", p0, "0|aa")
	if code := ts.acknowledge("g", "a", p0, []acknowledgement{one(0, 1, ackAccept)}); code != errorNone {
		t.Errorf("acknowledging in the new session: error %d", code)
	}

	ts.connectionClosed(2)
	if len(ts.sessions) != 0 {
		t.Errorf("%d sessions are left after both connections ended", len(ts.sessions))
	}
}
