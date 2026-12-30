package main

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- helpers ----

// mustAcknowledge takes in what a member says about its messages.
func (ts *testShares) mustAcknowledge(group, member string, at topicPartition, acks ...acknowledgement) {
	ts.t.Helper()
	if code := ts.acknowledge(group, member, at, acks); code != errorNone {
		ts.t.Fatalf("%s acknowledging %v: error %d", member, acks, code)
	}
}

// expectHandedOut hands out messages of one partition to a member and checks
// which ones it got.
func (ts *testShares) expectHandedOut(group, member string, at topicPartition, limit int, want ...lockedRange) {
	ts.t.Helper()
	pieces, _ := ts.handOut(group, member, []topicPartition{at}, limit, maxFetchBytes)
	var got []lockedRange
	for _, piece := range pieces {
		got = append(got, piece.ranges...)
	}
	if !reflect.DeepEqual(got, want) {
		ts.t.Errorf("%s was handed %v, want %v", member, got, want)
	}
}

// ---- the change in the journal ----

// The layout of the change, byte by byte. A later version of the broker has to
// read what this one writes, so this may not change.
func TestShareChangeBytes(t *testing.T) {
	key := sharedPartitionKey{group: "jobs", topic: topicID{0xaa, 0xbb, 15: 0xcc}, index: 2}
	p := &sharedPartition{start: 258}
	p.lock("ana", 258, 262, after(30))
	p.acknowledge("ana", []acknowledgement{one(260, 260, ackAccept), one(261, 262, ackRelease)})
	expectPicture(t, p, "258|aax..")

	want := []byte{
		4,                              // the kind of change
		0, 0, 0, 4, 'j', 'o', 'b', 's', // group
		0xaa, 0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xcc, // topic ID
		0, 0, 0, 2, // partition
		0, 0, 0, 0, 0, 0, 1, 2, // everything before offset 258 is done
		0, 0, 0, 3, // runs: 3
		1,    // locked
		0, 1, // handed out once
		0, 0, 0, 2, // 2 messages: 258 and 259
		2,    // done
		0, 0, // for a done message nobody counts
		0, 0, 0, 1, // 1 message: 260
		0,    // free
		0, 1, // handed out once
		0, 0, 0, 2, // 2 messages: 261 and 262
	}
	got := shareChange(key, p)
	if !bytes.Equal(got, want) {
		t.Fatalf("bytes of the change\n got: %v\nwant: %v", got, want)
	}

	// Read back, a locked message is locked for nobody in particular.
	fields := &reader{buf: got[1:]}
	gotKey := readPartitionKey(fields)
	back := readSharedPartition(fields)
	if fields.err != nil || gotKey != key || back.start != 258 {
		t.Errorf("read back: %+v from offset %d (error: %v), want %+v from offset 258", gotKey, back.start, fields.err, key)
	}
	locked := sharedMessage{state: messageLocked, deliveries: 1}
	free := sharedMessage{state: messageFree, deliveries: 1}
	if want := []sharedMessage{locked, locked, {state: messageDone}, free, free}; !reflect.DeepEqual(back.messages, want) {
		t.Errorf("read back: %+v, want %+v", back.messages, want)
	}
}

// Whatever state a partition is in, it comes back from the journal the same.
func TestEveryStateOfAPartitionFitsInAChange(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		p := &sharedPartition{start: random.Int63()}
		runs := random.Intn(6)
		if i%50 == 0 {
			runs = maxMessagesInPlay // nearly every message in a state of its own
		}
		for range runs {
			m := sharedMessage{state: messageState(random.Intn(3)), deliveries: int16(random.Intn(6))}
			for n := 1 + random.Intn(4); n > 0 && len(p.messages) < maxMessagesInPlay; n-- {
				p.messages = append(p.messages, m)
			}
		}
		key := sharedPartitionKey{group: strings.Repeat("g", random.Intn(300)), index: random.Int31()}
		random.Read(key.topic[:])

		fields := &reader{buf: shareChange(key, p)[1:]}
		gotKey := readPartitionKey(fields)
		back := readSharedPartition(fields)
		if fields.err != nil || len(fields.buf) != 0 || gotKey != key || !reflect.DeepEqual(back, p) {
			t.Fatalf("partition %d came back different: %+v %+v (error: %v)", i, gotKey, back, fields.err)
		}
	}
}

// ---- after a restart ----

func TestAShareGroupCarriesOnWhereItWas(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 10)
	ts.expectHandedOut("g", "a", p0, 6, lockedRange{first: 0, last: 5, deliveries: 1})
	ts.mustAcknowledge("g", "a", p0, one(0, 0, ackAccept), one(1, 1, ackRelease), one(2, 2, ackReject), one(4, 4, ackGap))
	ts.expectPicture("g", p0, "1|.xaxa")

	// What was done is done. What was locked is free, for anyone.
	again := ts.restarted()
	p0 = again.partition("orders", 0)
	again.expectPicture("g", p0, "1|.x.x.")

	// The messages that were handed out before say so. The others are new.
	again.expectHandedOut("g", "b", p0, 10, lockedRange{first: 1, last: 1, deliveries: 2})
	again.expectHandedOut("g", "b", p0, 10, lockedRange{first: 3, last: 3, deliveries: 2})
	again.expectHandedOut("g", "b", p0, 10, lockedRange{first: 5, last: 5, deliveries: 2}, lockedRange{first: 6, last: 9, deliveries: 1})
	again.mustAcknowledge("g", "b", p0, one(1, 1, ackAccept), one(3, 3, ackAccept), one(5, 9, ackAccept))

	last := again.restarted()
	last.expectPicture("g", last.partition("orders", 0), "10|")
	last.expectHandedOut("g", "a", last.partition("orders", 0), 10)
}

// Every group has its own state for every partition of every topic.
func TestARestartMixesNothingUp(t *testing.T) {
	ts := newTestShares(t)
	want := make(map[string]string)
	for i, group := range []string{"g", "h", ""} {
		for j, topicName := range []string{"orders", "payments"} {
			for index := int32(0); index < 3; index++ {
				at := ts.partition(topicName, index)
				if i == 0 {
					ts.fill(at, 100)
				}
				// A different number of done messages everywhere.
				done := int64(1 + 6*i + 3*j + int(index))
				ts.handOut(group, "a", []topicPartition{at}, 50, maxFetchBytes)
				ts.mustAcknowledge(group, "a", at, one(0, done-1, ackAccept))
				want[fmt.Sprint(group, topicName, index)] = fmt.Sprintf("%d|%s", done, strings.Repeat(".", 50-int(done)))
			}
		}
	}

	again := ts.restarted()
	if len(again.partitions) != len(want) {
		t.Errorf("after the restart there are %d partitions, want %d", len(again.partitions), len(want))
	}
	for _, group := range []string{"g", "h", ""} {
		for _, topicName := range []string{"orders", "payments"} {
			for index := int32(0); index < 3; index++ {
				again.expectPicture(group, again.partition(topicName, index), want[fmt.Sprint(group, topicName, index)])
			}
		}
	}
	// A group that did nothing before has everything ahead of it.
	again.expectPicture("i", again.partition("orders", 0), "0|")
}

// The count of hand-outs goes on after a restart, even if the message was out
// at the moment of the crash. So a message that crashes the broker along with
// its consumers does not go round for ever.
func TestTheBrokerGivesUpOnAMessageAcrossRestarts(t *testing.T) {
	lines := captureLog(t)
	ts := newTestShares(t)
	ts.fill(ts.partition("orders", 0), 2)

	for deliveries := int16(1); deliveries <= maxDeliveries; deliveries++ {
		if lines.String() != "" {
			t.Fatalf("before hand-out %d the broker logged %q", deliveries, lines)
		}
		ts.expectHandedOut("g", "a", ts.partition("orders", 0), 1, lockedRange{first: 0, last: 0, deliveries: deliveries})
		ts = ts.restarted()
	}

	want := `share group "g", topic "orders" partition 0: giving up on the message at offset 0: it was handed out 5 times and never finished`
	if strings.Count(lines.String(), "giving up") != 1 || !strings.Contains(lines.String(), want) {
		t.Errorf("the broker logged %q, want one line with %q", lines, want)
	}
	ts.expectHandedOut("g", "a", ts.partition("orders", 0), 10, lockedRange{first: 1, last: 1, deliveries: 1})
}

func TestAGroupWithAVeryLongName(t *testing.T) {
	group := strings.Repeat("long ", 20_000)
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 5)
	ts.handOut(group, "a", []topicPartition{p0}, 5, maxFetchBytes)
	ts.mustAcknowledge(group, "a", p0, one(0, 2, ackAccept))

	again := ts.restarted()
	again.expectPicture(group, again.partition("orders", 0), "3|..")
}

// ---- what is written when ----

func TestWhatShareGroupsWriteAndWhen(t *testing.T) {
	ts := &testShares{t: t, storage: openTestStorage(t, t.TempDir(), true), clock: after(0)}
	ts.shareStore = ts.storage.shares
	ts.now = func() time.Time { return ts.clock }
	journal := ts.storage.journal
	p0, p1, p2 := ts.partition("orders", 0), ts.partition("orders", 1), ts.partition("orders", 2)
	all := []topicPartition{p0, p1, p2}

	var syncs atomic.Int64
	journal.files.waitForDisk = func(*os.File) error {
		syncs.Add(1)
		return nil
	}
	settle(t, ts.storage)
	written := lastChange(t, ts.storage.dir)
	syncs.Store(0)
	// Changes that come at the same moment can share a wait, so there may be fewer.
	expect := func(what string, changes, waits int64) {
		t.Helper()
		settle(t, ts.storage) // this is one change and one wait itself
		if got := lastChange(t, ts.storage.dir) - written - 1; got != changes {
			t.Errorf("%s: %d changes, want %d", what, got, changes)
		}
		if got := syncs.Load() - 1; got < min(waits, 1) || got > waits {
			t.Errorf("%s: the broker waited for the disk %d times, want %d at most", what, got, waits)
		}
		written = lastChange(t, ts.storage.dir)
		syncs.Store(0)
	}

	ts.open(1, "g", "a", all...)
	expect("opening a session", 0, 0)
	ts.handOut("g", "a", all, 100, maxFetchBytes)
	expect("asking when there is nothing", 0, 0)

	for _, at := range all {
		ts.fill(at, 10)
	}
	expect("three batches of messages", 3, 3)
	ts.handOut("g", "a", all, 25, maxFetchBytes)
	expect("handing out messages from three partitions", 3, 3)
	ts.expectPicture("g", p2, "0|aaaaa")

	if code := ts.acknowledge("g", "a", p0, []acknowledgement{one(0, 3, ackAccept), one(50, 50, ackAccept)}); code != errorInvalidRecordState {
		t.Errorf("acknowledging a message that was not handed out: error %d", code)
	}
	expect("acknowledgements that are refused", 0, 0)
	ts.mustAcknowledge("g", "a", p0, one(0, 3, ackAccept), one(4, 5, ackRelease))
	expect("acknowledgements that are taken in", 1, 1)

	// Locks that end by themselves. A restart right after comes to the same.
	ts.leave("g", "a")
	ts.expectPicture("g", p0, "4|......")
	expect("a session that ends", 0, 0)
	again := ts.ifRestarted()
	for index := int32(0); index < 3; index++ {
		again.expectPicture("g", again.partition("orders", index), ts.picture("g", ts.partition("orders", index)))
	}
	expect("looking at a copy", 1, 1) // the copy has made sure that everything is written

	ts.open(2, "g", "b", all...)
	ts.handOut("g", "b", all, 100, maxFetchBytes)
	expect("handing out again", 3, 3)
	ts.connectionClosed(2)
	expect("a connection that ends", 0, 0)
	ts.handOut("g", "c", all, 100, maxFetchBytes)
	expect("handing out once more", 3, 3)
	ts.advance(shareLockTime)
	if code := ts.acknowledge("g", "c", p0, []acknowledgement{one(4, 4, ackAccept)}); code != errorInvalidRecordState {
		t.Errorf("acknowledging too late: error %d", code)
	}
	expect("a lock that runs out", 0, 0)
	again = ts.ifRestarted()
	again.expectPicture("g", again.partition("orders", 0), ts.picture("g", p0))
	again.expectHandedOut("g", "d", again.partition("orders", 0), 1, lockedRange{first: 4, last: 4, deliveries: 4})
}

// Checkpoints come and go while a group works. That may not change what the
// next broker finds.
func TestShareGroupsAndCheckpoints(t *testing.T) {
	ts := newTestShares(t)
	ts.storage.journal.setSize(2000)
	p0, p1 := ts.partition("orders", 0), ts.partition("orders", 1)
	ts.fill(p0, 300)
	ts.fill(p1, 300)
	ts.handOut("g", "looks only", []topicPartition{ts.partition("orders", 2)}, 1, maxFetchBytes)

	for offset := int64(0); offset < 300; offset++ {
		ts.handOut("g", "a", []topicPartition{p0, p1}, 1, maxFetchBytes)
		ts.handOut("g", "a", []topicPartition{p1, p0}, 1, maxFetchBytes)
		ts.mustAcknowledge("g", "a", p0, one(offset, offset, ackAccept))
		if offset%10 != 0 {
			continue
		}
		again := ts.ifRestarted()
		if len(again.partitions) != 2 {
			t.Fatalf("after a restart the group has %d partitions, want the 2 that messages were handed out from", len(again.partitions))
		}
		again.expectPicture("g", again.partition("orders", 0), strings.ReplaceAll(ts.picture("g", p0), "a", "."))
		again.expectPicture("g", again.partition("orders", 1), strings.ReplaceAll(ts.picture("g", p1), "a", "."))
	}
	// 900 changes of 80 to 100 bytes went through the journal.
	if files := journalFileNames(t, ts.storage.dir); files == "1" {
		t.Errorf("there was no checkpoint, so this test does not mean much")
	}
}

// ---- telling the consumer ----

// The promise to a consumer: whatever it hears is on the disk. That goes for the
// messages that are locked for it, and for what it says about them.
func TestAConsumerIsToldOnlyWhenTheDiskHasIt(t *testing.T) {
	server, orders := serverWithOrders(t, 6, 1)
	server.storage.journal.files.syncWrites = true
	begins, finish := blockDisk(server.storage.journal)

	// afterTheDisk sends a request of Ana's that needs the disk, and returns the answer.
	// meanwhile is called while she waits.
	//
	// Mostly the disk is needed once. But if she says something and asks for more with the
	// same request, that makes two changes. Now and then the journal begins with the first one
	// when the second one is not there yet.
	afterTheDisk := func(what string, request []byte, meanwhile func()) []byte {
		t.Helper()
		answers := make(chan []byte, 1)
		go func() {
			response, err := server.handleRequestOn(1, request)
			if err != nil {
				t.Errorf("%s: unexpected error: %v", what, err)
			}
			answers <- response
		}()
		<-begins
		meanwhile()
		for {
			select {
			case early := <-answers:
				t.Errorf("%s was answered before the disk had it", what)
				return early
			case <-time.After(50 * time.Millisecond):
			}
			finish <- nil
			select {
			case answer := <-answers:
				return answer
			case <-begins:
			}
		}
	}
	nothing := func() {}

	request := shareFetchFor("workers", "ana", 0, of(orders, 0))
	request.maxRecords = 4
	answer := decodeShareFetch(t, afterTheDisk("the first ShareFetch", request.bytes(), nothing))
	expectLocked(t, answer, orders, 0, lockedRange{first: 0, last: 3, deliveries: 1})

	// With one request Ana can say something and ask for more. And nobody has to wait for
	// her: Bo hears at once that there is nothing left for him.
	request = shareFetchFor("workers", "ana", 1, of(orders, 0, one(0, 1, ackAccept)))
	answer = decodeShareFetch(t, afterTheDisk("the second ShareFetch", request.bytes(), func() {
		eventually(t, "Ana has everything that is left", func() bool { return stateOf(server, "workers", orders, 0) == "2|aaaaa" })
		expectLocked(t, shareFetch(t, server, 2, shareFetchFor("workers", "bo", 0, of(orders, 0))), orders, 0)
	}))
	expectLocked(t, answer, orders, 0, lockedRange{first: 4, last: 6, deliveries: 1})
	if code := answer.partition(orders, 0).ackErrorCode; code != errorNone {
		t.Errorf("what Ana said was refused with error %d", code)
	}

	// Now there is nothing left for her. But what she says needs the disk, too, whichever
	// way she says it.
	fetch := func(epoch int32, acks ...acknowledgement) []byte {
		return shareFetchFor("workers", "ana", epoch, of(orders, 0, acks...)).bytes()
	}
	acknowledge := func(epoch int32, ack acknowledgement) []byte {
		return shareAcknowledgeBytes("workers", "ana", epoch, of(orders, 0, ack))
	}
	answer = decodeShareFetch(t, afterTheDisk("a ShareFetch that gets nothing", fetch(2, one(2, 2, ackAccept)), nothing))
	expectLocked(t, answer, orders, 0)
	if answer := decodeShareAcknowledge(t, afterTheDisk("ShareAcknowledge", acknowledge(3, one(3, 3, ackAccept)), nothing)); answer.errorOf(t, orders, 0) != errorNone {
		t.Errorf("ShareAcknowledge: %+v", answer)
	}
	afterTheDisk("a ShareFetch that closes the session", fetch(closeSessionEpoch, one(4, 4, ackAccept)), nothing)
	afterTheDisk("a ShareFetch that opens another session", fetch(openSessionEpoch), nothing)
	afterTheDisk("a ShareAcknowledge that closes the session", acknowledge(closeSessionEpoch, one(5, 5, ackAccept)), nothing)

	// If nothing was taken in, there is nothing to wait for.
	if code := shareAcknowledge(t, server, "workers", "bo", 1, of(orders, 0, one(3, 3, ackAccept))).errorOf(t, orders, 0); code != errorInvalidRecordState {
		t.Errorf("acknowledging a message that is done: error %d", code)
	}
	server.storage.journal.files.waitForDisk = (*os.File).Sync
}

// While the disk is busy with something else, everything that a request changes gets in
// line. So the next sync covers all of it.
func TestAllChangesOfARequestShareOneSync(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	produceTo(t, server, "orders", 1, 3)
	produceTo(t, server, "orders", 2, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1), of(orders, 2)))
	server.storage.journal.files.syncWrites = true
	begins, finish := blockDisk(server.storage.journal)
	server.topics.addBatch(orders, 0, makeBatch("a"))
	<-begins

	answered := make(chan bool)
	go func() {
		shareAcknowledge(t, server, "workers", "ana", 1,
			of(orders, 0, one(0, 2, ackAccept)), of(orders, 1, one(0, 2, ackAccept)), of(orders, 2, one(0, 0, ackAccept)))
		answered <- true
	}()
	waitForLine(t, server.storage.journal, 3)
	finish <- nil
	<-begins
	finish <- nil
	<-answered

	// With one request Ana can say something about her messages and ask for more, too.
	server.topics.addBatch(orders, 1, makeBatch("b"))
	<-begins
	go func() {
		got := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 2, of(orders, 2, one(1, 2, ackAccept))))
		expectLocked(t, got, orders, 0, lockedRange{first: 3, last: 3, deliveries: 1})
		answered <- true
	}()
	waitForLine(t, server.storage.journal, 2)
	finish <- nil
	<-begins
	finish <- nil
	<-answered
	server.storage.journal.files.waitForDisk = (*os.File).Sync
}

// Thirty consumers each finish a message at the same moment, on a disk that
// needs 20 ms per sync. Taking turns would take 600 ms.
func TestConsumersShareSyncs(t *testing.T) {
	const consumers = 30
	server, orders := serverWithOrders(t, consumers)
	for i := range consumers {
		request := shareFetchFor("workers", fmt.Sprint("consumer ", i), 0, of(orders, 0))
		request.maxRecords = 1
		expectLocked(t, shareFetch(t, server, connectionID(1+i), request), orders, 0, lockedRange{first: int64(i), last: int64(i), deliveries: 1})
	}
	var syncs atomic.Int64
	server.storage.journal.files.syncWrites = true
	server.storage.journal.files.waitForDisk = func(*os.File) error {
		time.Sleep(20 * time.Millisecond)
		syncs.Add(1)
		return nil
	}

	var all sync.WaitGroup
	for i := range consumers {
		all.Add(1)
		go func() {
			defer all.Done()
			request := shareAcknowledgeBytes("workers", fmt.Sprint("consumer ", i), 1, of(orders, 0, one(int64(i), int64(i), ackAccept)))
			if _, err := server.handleRequest(request); err != nil {
				t.Errorf("consumer %d: %v", i, err)
			}
		}()
	}
	all.Wait()
	if got := stateOf(server, "workers", orders, 0); got != fmt.Sprint(consumers, "|") {
		t.Errorf("the partition is %q, want everything done", got)
	}
	if count := syncs.Load(); count == 0 || count > 10 {
		t.Errorf("%d consumers needed %d disk syncs, want them to share a few", consumers, count)
	}
}

// ---- when the disk fails ----

// If the journal cannot be written, a consumer hears that its messages were
// not taken in, and no more messages are handed out until the broker is
// started again. What was stored before is still there then.
func TestShareGroupsStopWhenTheJournalCannotBeWritten(t *testing.T) {
	failures := map[string]func(j *journal){
		"a write fails": func(j *journal) { j.files.file.Close() },
		"a sync fails": func(j *journal) {
			j.files.syncWrites = true
			j.files.waitForDisk = func(*os.File) error { return errors.New("the disk is on fire") }
		},
	}
	for what, breakJournal := range failures {
		t.Run(what, func(t *testing.T) {
			lines := captureLog(t)
			server, orders := serverWithOrders(t, 6)
			produceTo(t, server, "orders", 1, 3)
			open := shareFetchFor("workers", "ana", 0, of(orders, 0))
			open.maxRecords = 4
			shareFetch(t, server, 1, open)
			shareAcknowledge(t, server, "workers", "ana", 1, of(orders, 0, one(0, 0, ackAccept)))

			breakJournal(server.storage.journal)
			answer := shareAcknowledge(t, server, "workers", "ana", 2, of(orders, 0, one(1, 1, ackAccept)), of(orders, 1))
			if answer.errorCode != errorNone || answer.errorOf(t, orders, 0) != errorKafkaStorage || answer.errorOf(t, orders, 1) != errorNone {
				t.Errorf("acknowledging: %+v, want error %d for partition 0", answer, errorKafkaStorage)
			}

			// From now on it is the same for every request, of every consumer.
			// Nothing is locked for nobody in vain.
			for epoch := int32(3); epoch <= 20; epoch++ {
				if epoch%2 == 0 {
					if code := shareAcknowledge(t, server, "workers", "ana", epoch, of(orders, 0, one(2, 2, ackAccept))).errorOf(t, orders, 0); code != errorKafkaStorage {
						t.Fatalf("ShareAcknowledge %d: error %d, want %d", epoch, code, errorKafkaStorage)
					}
					continue
				}
				answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", epoch, of(orders, 1), of(orders, 0, one(3, 3, ackAccept))))
				if answer.errorCode != errorKafkaStorage || !strings.Contains(answer.errorMessage, "cannot store") || len(answer.partitions) != 0 {
					t.Fatalf("ShareFetch %d: error %d (%q) and %d partitions; want error %d, a message that says why and no partitions",
						epoch, answer.errorCode, answer.errorMessage, len(answer.partitions), errorKafkaStorage)
				}
			}
			if answer := shareFetch(t, server, 2, shareFetchFor("workers", "bo", 0, of(orders, 1))); answer.errorCode != errorKafkaStorage {
				t.Errorf("another consumer: error %d, want %d", answer.errorCode, errorKafkaStorage)
			}
			if got := stateOf(server, "workers", orders, 1); got != "0|" {
				t.Errorf("partition 1 is %q, want it untouched", got)
			}
			if logged := lines.String(); strings.Count(logged, "cannot store anything") != 1 || strings.Contains(logged, "giving up") {
				t.Errorf("the broker logged %q, want one line about the failure", logged)
			}

			// The broker is started again, on a disk that works.
			server = restarted(t, server)
			orders, _ = server.topics.get("orders")
			got := stateOf(server, "workers", orders, 0)
			if what == "a write fails" && got != "1|..." {
				t.Errorf("after the restart the partition is %q, want %q", got, "1|...")
			}
			// After a failed sync, what was written may be there or not. Here
			// it is: only the sync was a pretended one.
			if what == "a sync fails" && got != "2|.." {
				t.Errorf("after the restart the partition is %q, want %q", got, "2|..")
			}
			expectLocked(t, shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 1))), orders, 1, lockedRange{first: 0, last: 2, deliveries: 1})
		})
	}
}

// One wait for the disk is for all the partitions of a request, and so is the
// bad news if it fails. A partition that was refused keeps its own error.
func TestAFailedSyncIsToldForEveryPartition(t *testing.T) {
	captureLog(t)
	server, orders := serverWithOrders(t, 3)
	produceTo(t, server, "orders", 1, 3)
	produceTo(t, server, "orders", 2, 3)
	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1), of(orders, 2)))

	server.storage.journal.files.syncWrites = true
	server.storage.journal.files.waitForDisk = func(*os.File) error { return errors.New("the disk is on fire") }
	answer := shareAcknowledge(t, server, "workers", "ana", 1,
		of(orders, 0, one(0, 2, ackAccept)), of(orders, 1, one(7, 7, ackAccept)), of(orders, 2, one(0, 0, ackRelease)))
	for index, want := range []int16{errorKafkaStorage, errorInvalidRecordState, errorKafkaStorage} {
		if code := answer.errorOf(t, orders, int32(index)); code != want {
			t.Errorf("partition %d: error %d, want %d", index, code, want)
		}
	}
}

// If it cannot be written down that messages are locked for a consumer, it does not
// get them. After a restart they are handed out for the first time.
func TestAHandOutThatCannotBeWrittenDown(t *testing.T) {
	captureLog(t)
	server, orders := serverWithOrders(t, 3)
	server.storage.journal.files.file.Close()

	// To Ana this is about the partition. Bo comes later, and the broker knows by then
	// that it cannot store anything.
	if p := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0))).partition(orders, 0); p == nil || p.errorCode != errorKafkaStorage || len(p.ranges) > 0 {
		t.Errorf("Ana was answered %+v, want error %d and no messages", p, errorKafkaStorage)
	}
	if answer := shareFetch(t, server, 2, shareFetchFor("workers", "bo", 0, of(orders, 0))); answer.errorCode != errorKafkaStorage {
		t.Errorf("Bo was answered with error %d, want %d", answer.errorCode, errorKafkaStorage)
	}

	server = restarted(t, server)
	orders, _ = server.topics.get("orders")
	expectLocked(t, shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0))), orders, 0, lockedRange{first: 0, last: 2, deliveries: 1})
}

// A real client asks again as soon as it has an answer, also if the answer
// was an error. So a consumer that is willing to wait is told after that
// time, and not thousands of times a second.
func TestAConsumerWaitsForTheNewsThatTheJournalIsBroken(t *testing.T) {
	captureLog(t)
	server, orders := serverWithOrders(t, 3)
	server.storage.journal.files.file.Close()
	if code, _ := server.topics.create("payments", 1, false); code != errorKafkaStorage {
		t.Errorf("creating a topic: error %d, want %d", code, errorKafkaStorage)
	}

	request := shareFetchFor("workers", "ana", 0, of(orders, 0))
	request.maxWaitMs = 300
	done := shareFetchLater(server, 1, request)
	expectStillWaiting(t, done)

	result := <-done
	if result.took < 300*time.Millisecond || result.took > 5*time.Second {
		t.Errorf("the answer came after %v, want 300ms", result.took)
	}
	if answer := decodeShareFetch(t, result.response); answer.errorCode != errorKafkaStorage {
		t.Errorf("error %d, want %d", answer.errorCode, errorKafkaStorage)
	}

	// A consumer that does not want to wait does not have to.
	request.epoch, request.maxWaitMs = 1, 0
	if answer := shareFetch(t, server, 1, request); answer.errorCode != errorKafkaStorage {
		t.Errorf("error %d, want %d", answer.errorCode, errorKafkaStorage)
	}
}

// ---- a broker that is stopped and started again ----

func TestAShareGroupCarriesOnOnANewBroker(t *testing.T) {
	dataDir := t.TempDir()
	server := startServerIn(t, dataDir)
	server.topics.create("orders", 1, false)
	orders, _ := server.topics.get("orders")
	produceTo(t, server, "orders", 0, 6)

	// Ana is handed four messages. One is processed, one she gives back, one
	// cannot be processed, and about one she says nothing.
	ana := connect(t, server.Addr())
	request := shareFetchFor("workers", "ana", 0, of(orders, 0))
	request.maxRecords = 4
	send(t, ana, request.bytes())
	expectLocked(t, receiveShareFetch(t, ana), orders, 0, lockedRange{first: 0, last: 3, deliveries: 1})
	send(t, ana, shareAcknowledgeBytes("workers", "ana", 1, of(orders, 0, one(0, 0, ackAccept), one(1, 1, ackRelease), one(2, 2, ackReject))))
	if _, err := readFrame(ana); err != nil {
		t.Fatalf("reading Ana's answer: %v", err)
	}
	if err := server.Close(); err != nil {
		t.Fatalf("stopping the broker: %v", err)
	}

	server = startServerIn(t, dataDir)
	orders, _ = server.topics.get("orders")

	// Ana's session is gone, and she is told so.
	ana = connect(t, server.Addr())
	send(t, ana, shareFetchFor("workers", "ana", 2).bytes())
	if answer := receiveShareFetch(t, ana); answer.errorCode != errorShareSessionNotFound {
		t.Errorf("Ana goes on with her old session: error %d, want %d", answer.errorCode, errorShareSessionNotFound)
	}

	// Bo gets what is left, and can tell which messages were out before.
	bo := connect(t, server.Addr())
	send(t, bo, shareFetchFor("workers", "bo", 0, of(orders, 0)).bytes())
	expectLocked(t, receiveShareFetch(t, bo), orders, 0, lockedRange{first: 1, last: 1, deliveries: 2})
	send(t, bo, shareFetchFor("workers", "bo", 1, of(orders, 0, one(1, 1, ackAccept))).bytes())
	expectLocked(t, receiveShareFetch(t, bo), orders, 0,
		lockedRange{first: 3, last: 3, deliveries: 2}, lockedRange{first: 4, last: 5, deliveries: 1})
}

// ---- crashes ----

// What a consumer knows about a message, in the test below.
type messageBook struct {
	handedOut int16  // how many times it was handed to a consumer
	finished  bool   // a consumer was told that its accept or reject was taken in
	maybe     bool   // a consumer said so, and the broker crashed before the answer
	safeCount int16  // handedOut, when the disk last had everything for sure
	lockedFor string // the consumer that has it now
}

// Three consumers work through two partitions, and the broker keeps crashing.
// Sometimes it has just written down everything. Sometimes the power goes at a
// bad moment, and then a part of what no consumer was told about yet is
// missing. The test keeps its own books, and holds the broker to its promises:
//
//   - a message that a consumer was told is finished never comes back;
//   - a message that is not finished is not forgotten;
//   - the count that comes with a message is never too high, and it is right
//     if the broker had the time to write it down;
//   - if it always has, no message is handed out more than five times.
func TestAShareGroupKeepsItsPromisesThroughCrashes(t *testing.T) {
	captureLog(t)
	totals := make(map[string]int)
	for seed := int64(1); seed <= 12; seed++ {
		playThroughCrashes(t, seed, totals)
		if t.Failed() {
			t.Fatalf("this was game %d", seed)
		}
	}
	for _, what := range []string{"crash", "power cut", "power cut that lost something", "finished", "given up", "checkpoint"} {
		if totals[what] < 10 {
			t.Errorf("%q came up %d times, too few for this test to mean much", what, totals[what])
		}
	}
	t.Logf("in all games together: %v", totals)
}

func playThroughCrashes(t *testing.T, seed int64, totals map[string]int) {
	const messagesEach = 120
	random := rand.New(rand.NewSource(seed))
	var ts *testShares
	var partitions []topicPartition
	var books [2][messagesEach]messageBook
	members := []string{"a", "b", "c"}

	// Which part of the journal the disk has for sure, and the consumers were
	// told about: everything up to this place.
	var safeFile string
	var safeSize int64
	everythingIsSafe := func() {
		safeFile, safeSize, _ = endOfJournal(t, ts.storage)
		for i := range books {
			for k := range books[i] {
				books[i][k].safeCount = books[i][k].handedOut
			}
		}
	}

	// begin makes a broker out of what is in a folder.
	begin := func(dir string) {
		st := openTestStorage(t, dir, true)
		st.journal.files.waitForDisk = func(*os.File) error { return nil } // the disk is pretended here
		st.journal.setSize(3000)
		ts = &testShares{shareStore: st.shares, t: t, storage: st, clock: after(0)}
		ts.now = func() time.Time { return ts.clock }
		partitions = []topicPartition{ts.partition("orders", 0), ts.partition("orders", 1)}
		for i, member := range members {
			ts.open(connectionID(1+i), "g", member, partitions...)
		}
	}
	begin(t.TempDir())
	for _, at := range partitions {
		for left := messagesEach; left > 0; {
			size := min(left, 1+random.Intn(10))
			ts.fill(at, size)
			left -= size
		}
	}
	everythingIsSafe()

	crash := func(powerCut bool) {
		dir := copyOf(t, ts.storage)
		if files := journalFileNames(t, dir); files != "1" {
			totals["checkpoint"]++
		}
		if powerCut {
			totals["power cut"]++
			last := lastJournalFile(t, dir)
			size, keep := fileSize(t, last), int64(0)
			if filepath.Base(last) == safeFile {
				keep = safeSize
			}
			keep += random.Int63n(size - keep + 1)
			if keep < size {
				totals["power cut that lost something"]++
			}
			if err := os.Truncate(last, keep); err != nil {
				t.Fatal(err)
			}
		} else {
			totals["crash"]++
		}
		ts.storage.close()
		begin(dir)

		// Compare the new broker's books with ours.
		for i, at := range partitions {
			p := ts.partitionFor("g", at)
			for k := range books[i] {
				book := &books[i][k]
				book.lockedFor = ""
				state := sharedMessage{state: messageDone}
				if place := int64(k) - p.start; place >= int64(len(p.messages)) {
					state = sharedMessage{}
				} else if place >= 0 {
					state = p.messages[place]
				}
				where := fmt.Sprintf("partition %d offset %d, handed out %d times (%d for sure)", i, k, book.handedOut, book.safeCount)

				switch {
				case state.state == messageLocked:
					t.Errorf("%s: locked after a restart", where)
				case book.finished && state.state != messageDone:
					t.Errorf("%s: it was finished, and is not after a restart", where)
				case state.state == messageDone && !book.finished && !book.maybe && book.handedOut < maxDeliveries:
					t.Errorf("%s: nobody finished it, and it is done after a restart", where)
				case state.state == messageFree && !powerCut && state.deliveries != book.handedOut:
					t.Errorf("%s: the count is %d after a crash", where, state.deliveries)
				case state.state == messageFree && (state.deliveries > book.handedOut || state.deliveries < book.safeCount):
					t.Errorf("%s: the count is %d after a power cut", where, state.deliveries)
				}
				if state.state == messageFree {
					book.handedOut = state.deliveries
					book.maybe = false // it was not: the message is still to be done
				}
			}
		}
		everythingIsSafe()
	}

	take := func(member string, limit int) (count int) {
		pieces, _ := ts.handOut("g", member, partitions, limit, maxFetchBytes)
		for _, piece := range pieces {
			for _, r := range piece.ranges {
				for offset := r.first; offset <= r.last; offset++ {
					book := &books[piece.at.index][offset]
					if book.finished {
						t.Errorf("partition %d offset %d was handed out again after it was finished", piece.at.index, offset)
					}
					book.handedOut++
					book.lockedFor = member
					count++
					if r.deliveries != book.handedOut || r.deliveries > maxDeliveries {
						t.Errorf("partition %d offset %d came with the count %d, and it is hand-out %d", piece.at.index, offset, r.deliveries, book.handedOut)
					}
				}
			}
		}
		return count
	}

	// say makes a member tell the broker about some of its messages.
	// With crashFirst the broker crashes before it can answer.
	say := func(member string, what func() int8, howMany int, crashFirst bool) {
		for i, at := range partitions {
			var acks []acknowledgement
			for k := range books[i] {
				if books[i][k].lockedFor == member && len(acks) < howMany {
					acks = append(acks, one(int64(k), int64(k), what()))
				}
			}
			if len(acks) == 0 {
				continue
			}
			ts.mustAcknowledge("g", member, at, acks...)
			for _, ack := range acks {
				book := &books[i][ack.first]
				book.lockedFor = ""
				if ack.types[0] != ackRelease {
					book.finished = !crashFirst
					book.maybe = crashFirst
				}
			}
			if !crashFirst {
				everythingIsSafe()
			}
		}
	}

	// unlock is for locks that end by themselves: those of one member, or all.
	unlock := func(member string) {
		for i := range books {
			for k := range books[i] {
				if member == "all" || books[i][k].lockedFor == member {
					books[i][k].lockedFor = ""
				}
			}
		}
	}
	anything := func() int8 { return []int8{ackAccept, ackAccept, ackRelease, ackReject}[random.Intn(4)] }

	for round := 0; round < 400; round++ {
		member := members[random.Intn(len(members))]
		switch dice := random.Intn(100); {
		case dice < 50:
			take(member, 1+random.Intn(12))
		case dice < 80:
			say(member, anything, 1+random.Intn(6), false)
		case dice < 85:
			say(member, anything, 1+random.Intn(6), true)
			crash(random.Intn(2) == 0)
		case dice < 92:
			crash(false)
		case dice < 95:
			crash(true)
		case dice < 97:
			ts.advance(shareLockTime)
			unlock("all")
		default:
			ts.leave("g", member)
			unlock(member)
			ts.open(1, "g", member, partitions...)
		}
		if t.Failed() {
			return
		}
	}

	// Finish the rest. What nobody has finished must turn up now.
	ts.advance(shareLockTime)
	unlock("all")
	for take("a", 50) > 0 {
		say("a", func() int8 { return ackAccept }, messagesEach, false)
	}
	for i := range books {
		for k, book := range books[i] {
			switch {
			case book.finished:
				totals["finished"]++
			case book.handedOut >= maxDeliveries:
				totals["given up"]++
			case book.maybe:
				// The broker took it in, and the consumer never heard.
			default:
				t.Errorf("partition %d offset %d was forgotten: handed out %d times and never finished", i, k, book.handedOut)
			}
		}
	}
}
