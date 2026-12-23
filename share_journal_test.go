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

// ---- the file ----

// The layout of an entry, byte by byte. The files of an older broker have to
// stay readable, so this may not change.
func TestSharedPartitionEntryBytes(t *testing.T) {
	key := sharedPartitionKey{group: "jobs", topic: topicID{0xaa, 0xbb, 15: 0xcc}, index: 2}
	p := &sharedPartition{start: 258}
	p.lock("ana", 258, 262, after(30))
	p.acknowledge("ana", []acknowledgement{one(260, 260, ackAccept), one(261, 262, ackRelease)})
	expectPicture(t, p, "258|aax..")

	want := encodeEntry([]byte{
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
	})
	got := encodeSharedPartition(key, p)
	if !bytes.Equal(got, want) {
		t.Fatalf("entry bytes\n got: %v\nwant: %v", got, want)
	}

	// Read back, a locked message is locked for nobody in particular.
	fields, _ := decodeEntry(got)
	gotKey, back := readSharedPartition(fields)
	if fields.err != nil || gotKey != key || back.start != 258 {
		t.Errorf("read back: %+v from offset %d (error: %v), want %+v from offset 258", gotKey, back.start, fields.err, key)
	}
	locked := sharedMessage{state: messageLocked, deliveries: 1}
	free := sharedMessage{state: messageFree, deliveries: 1}
	if want := []sharedMessage{locked, locked, {state: messageDone}, free, free}; !reflect.DeepEqual(back.messages, want) {
		t.Errorf("read back: %+v, want %+v", back.messages, want)
	}
}

// Whatever state a partition is in, it comes back from its entry the same.
func TestEveryStateOfAPartitionFitsInAnEntry(t *testing.T) {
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

		fields, _ := decodeEntry(encodeSharedPartition(key, p))
		gotKey, back := readSharedPartition(fields)
		if fields.err != nil || len(fields.buf) != 0 || gotKey != key || !reflect.DeepEqual(back, p) {
			t.Fatalf("partition %d came back different: %+v %+v (error: %v)", i, gotKey, back, fields.err)
		}
	}
}

// An entry can be whole and still have too few fields. Nothing of it may be
// taken in.
func TestAShareEntryWithTooFewFieldsIsNotTakenIn(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 10)

	good := &sharedPartition{start: 3}
	good.lock("a", 3, 4, after(30))
	var fields writer
	fields.bytes([]byte("g"))
	fields.uuid(p0.topic.id)
	fields.int32(0)
	fields.int64(7)
	fields.arrayLength(1) // and then the run is missing
	contents := append(encodeSharedPartition(keyFor("g", p0), good), encodeEntry(append(fields.buf, 2))...)
	if err := os.WriteFile(filepath.Join(ts.dataDir, sharesFileName), contents, 0o644); err != nil {
		t.Fatal(err)
	}
	ts = ts.restarted()
	ts.expectPicture("g", ts.partition("orders", 0), "3|..")
}

// Old brokers have left data folders without this file. Their share groups
// were forgotten in every restart anyway, so they start from the beginning.
func TestADataFolderWithoutAShareJournal(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 3)
	if err := os.Remove(filepath.Join(ts.dataDir, sharesFileName)); err != nil {
		t.Fatal(err)
	}
	again := ts.restarted()
	again.expectHandedOut("g", "a", again.partition("orders", 0), 10, lockedRange{first: 0, last: 2, deliveries: 1})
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
		if lines.Len() > 0 {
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

// ---- topics that are gone, and logs that have become shorter ----

// The folder of a topic is not there when the broker starts, and it is back
// the next time. The share groups have not forgotten what they did, and the
// other topics have not noticed anything.
func TestATopicThatIsAwayForAWhile(t *testing.T) {
	ts := newTestShares(t)
	orders := []topicPartition{ts.partition("orders", 0), ts.partition("orders", 1), ts.partition("orders", 2)}
	others := func() (list []topicPartition) {
		for _, name := range []string{"payments", "refunds", "returns"} {
			for index := int32(0); index < 3; index++ {
				list = append(list, ts.partition(name, index))
			}
		}
		return list
	}
	for _, at := range append(others(), orders...) {
		ts.fill(at, 5)
		ts.handOut("g", "a", []topicPartition{at}, 5, maxFetchBytes)
	}
	for _, at := range orders {
		ts.mustAcknowledge("g", "a", at, one(0, 2, ackAccept))
	}
	ts.topics.close()

	folder, elsewhere := filepath.Join(ts.dataDir, "orders"), filepath.Join(t.TempDir(), "orders")
	if err := os.Rename(folder, elsewhere); err != nil {
		t.Fatal(err)
	}
	ts = ts.restarted()
	for _, at := range others() {
		ts.expectPicture("g", at, "0|.....")
	}
	// The broker works, and starts its journal again in the meantime.
	ts.journal.tidyAbove = 1
	for offset := int64(0); offset < 5; offset++ {
		for _, at := range others() {
			ts.expectHandedOut("g", "a", at, 1, lockedRange{first: offset, last: offset, deliveries: 2})
			ts.mustAcknowledge("g", "a", at, one(offset, offset, ackAccept))
		}
	}
	ts.topics.close()

	if err := os.Rename(elsewhere, folder); err != nil {
		t.Fatal(err)
	}
	ts = ts.restarted()
	for index := int32(0); index < 3; index++ {
		at := ts.partition("orders", index)
		ts.expectPicture("g", at, "3|..")
		ts.expectHandedOut("g", "a", at, 10, lockedRange{first: 3, last: 4, deliveries: 2})
	}
	for _, at := range others() {
		ts.expectPicture("g", at, "5|")
	}
}

// The same for a topic that has lost one of its partitions.
func TestAPartitionThatIsAwayForAWhile(t *testing.T) {
	ts := newTestShares(t)
	p2 := ts.partition("orders", 2)
	ts.fill(p2, 5)
	ts.handOut("g", "a", []topicPartition{p2}, 10, maxFetchBytes)
	ts.mustAcknowledge("g", "a", p2, one(0, 1, ackAccept))
	ts.topics.close()

	file, elsewhere := filepath.Join(ts.dataDir, "orders", "2.log"), filepath.Join(t.TempDir(), "2.log")
	if err := os.Rename(file, elsewhere); err != nil {
		t.Fatal(err)
	}
	ts = ts.restarted()
	ts.topics.close()
	if err := os.Rename(elsewhere, file); err != nil {
		t.Fatal(err)
	}
	ts = ts.restarted()
	ts.expectPicture("g", ts.partition("orders", 2), "2|...")
}

// A new topic with the name of an old one is another topic. Its messages are
// all new to the group.
func TestANewTopicWithAnOldName(t *testing.T) {
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 5)
	ts.handOut("g", "a", []topicPartition{p0}, 10, maxFetchBytes)
	ts.mustAcknowledge("g", "a", p0, one(0, 4, ackAccept))
	ts.topics.close()
	if err := os.RemoveAll(filepath.Join(ts.dataDir, "orders")); err != nil {
		t.Fatal(err)
	}

	ts = ts.restarted()
	p0 = ts.partition("orders", 0)
	ts.fill(p0, 3)
	ts.expectHandedOut("g", "a", p0, 10, lockedRange{first: 0, last: 2, deliveries: 1})
}

// After a power cut the log can be shorter than it was (with -fsync=false, or
// if the disk damaged the end of it). New messages then get offsets that the
// group has seen before. The group must be handed them all the same, and also
// if the broker is restarted once more before anyone asks for them.
func TestTheLogHasLostItsEnd(t *testing.T) {
	cases := []struct {
		what string
		keep int    // how many of the 10 messages are still there
		want string // what the group knows after the restart
	}{
		{"nothing is lost", 10, "2|......"},
		{"only new messages are lost", 8, "2|......"},
		{"messages in play are lost", 5, "2|..."},
		{"all messages in play are lost", 2, "2|"},
		{"done messages are lost too", 1, "1|"},
		{"everything is lost", 0, "0|"},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			lines := captureLog(t)
			ts := newTestShares(t)
			p0 := ts.partition("orders", 0)
			sizes := ts.fill(p0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1)
			ts.handOut("g", "a", []topicPartition{p0}, 8, maxFetchBytes)
			ts.mustAcknowledge("g", "a", p0, one(0, 1, ackAccept))
			ts.expectPicture("g", p0, "2|aaaaaa")
			ts.topics.close()

			left := int64(0)
			for _, size := range sizes[:c.keep] {
				left += size
			}
			if err := os.Truncate(filepath.Join(ts.dataDir, "orders", "0.log"), left); err != nil {
				t.Fatal(err)
			}

			ts = ts.restarted()
			p0 = ts.partition("orders", 0)
			ts.expectPicture("g", p0, c.want)

			// The broker says so if the group had been handed what is lost.
			line := fmt.Sprintf(`share group "g", topic "orders" partition 0: the group has been handed messages from offset %d on that are not in the log any more`, c.keep)
			if said := strings.Contains(lines.String(), line); said != (c.keep < 8) {
				t.Errorf("the broker logged %q", lines)
			}
			lines.Reset()

			// The log grows past its old end, and the broker restarts again.
			ts.fill(p0, 20)
			ts = ts.restarted()
			p0 = ts.partition("orders", 0)
			ts.expectPicture("g", p0, c.want)
			if lines.Len() > 0 {
				t.Errorf("at the second restart the broker logged %q, want nothing", lines)
			}

			// Every message that is not done comes, and the new ones are new.
			known := min(int64(c.keep), 8)
			next := min(int64(c.keep), 2)
			for next < known {
				pieces, _ := ts.handOut("g", "a", []topicPartition{p0}, int(known-next), maxFetchBytes)
				if got := pieces[0].ranges; !reflect.DeepEqual(got, []lockedRange{{first: next, last: known - 1, deliveries: 2}}) {
					t.Errorf("the messages from before came as %v, want %d to %d for the second time", got, next, known-1)
				}
				next = known
			}
			ts.expectHandedOut("g", "a", p0, 100, lockedRange{first: known, last: int64(c.keep) + 19, deliveries: 1})
		})
	}
}

// What was cut off has to be on the disk before the first message is handed
// out, like everything else that a consumer relies on.
func TestWhatIsCutOffAtTheStartIsMadeSafe(t *testing.T) {
	captureLog(t)
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0) // it has no messages
	path := filepath.Join(t.TempDir(), sharesFileName)
	if err := os.WriteFile(path, encodeSharedPartition(keyFor("g", p0), &sharedPartition{start: 5}), 0o644); err != nil {
		t.Fatal(err)
	}
	store, err := openShareStore(path, ts.topics, true)
	if err != nil {
		t.Fatalf("opening the share store: %v", err)
	}
	defer store.close()
	if j := store.journal; j.written == 0 || j.safe != j.written {
		t.Errorf("after the start %d writes were made and %d are safe, want at least one, and all of them safe", j.written, j.safe)
	}
}

// ---- what is written when ----

func TestWhatIsWrittenIntoTheShareJournalAndWhen(t *testing.T) {
	ts := newTestShares(t)
	ts.journal.syncWrites = true
	syncs := 0
	ts.journal.waitForDisk = func(*os.File) error {
		syncs++
		return nil
	}
	written := ts.journal.written
	expect := func(what string, writes int64) {
		t.Helper()
		if got := ts.journal.written - written; got != writes {
			t.Errorf("%s: %d writes, want %d", what, got, writes)
		}
		if syncs != 0 {
			t.Errorf("%s: the store waited for the disk while everyone else has to wait for the store", what)
		}
		written, syncs = ts.journal.written, 0
	}

	p0, p1, p2 := ts.partition("orders", 0), ts.partition("orders", 1), ts.partition("orders", 2)
	all := []topicPartition{p0, p1, p2}
	ts.open(1, "g", "a", all...)
	expect("opening a session", 0)
	ts.handOut("g", "a", all, 100, maxFetchBytes)
	expect("asking when there is nothing", 0)

	for _, at := range all {
		ts.fill(at, 10)
	}
	ts.handOut("g", "a", all, 25, maxFetchBytes)
	expect("handing out messages from three partitions", 1)
	ts.expectPicture("g", p2, "0|aaaaa")

	if code := ts.acknowledge("g", "a", p0, []acknowledgement{one(0, 3, ackAccept), one(50, 50, ackAccept)}); code != errorInvalidRecordState {
		t.Errorf("acknowledging a message that was not handed out: error %d", code)
	}
	expect("acknowledgements that are refused", 0)
	ts.mustAcknowledge("g", "a", p0, one(0, 3, ackAccept), one(4, 5, ackRelease))
	expect("acknowledgements that are taken in", 1)

	// Locks that end by themselves. A restart right after comes to the same.
	ts.leave("g", "a")
	ts.expectPicture("g", p0, "4|......")
	expect("a session that ends", 0)
	for _, at := range all {
		ts.ifRestarted().expectPicture("g", at, ts.picture("g", at))
	}

	ts.open(2, "g", "b", all...)
	ts.handOut("g", "b", all, 100, maxFetchBytes)
	expect("handing out again", 1)
	ts.connectionClosed(2)
	expect("a connection that ends", 0)
	ts.handOut("g", "c", all, 100, maxFetchBytes)
	written = ts.journal.written
	ts.advance(shareLockTime)
	if code := ts.acknowledge("g", "c", p0, []acknowledgement{one(4, 4, ackAccept)}); code != errorInvalidRecordState {
		t.Errorf("acknowledging too late: error %d", code)
	}
	expect("a lock that runs out", 0)
	again := ts.ifRestarted()
	again.expectPicture("g", p0, ts.picture("g", p0))
	again.expectHandedOut("g", "d", p0, 1, lockedRange{first: 4, last: 4, deliveries: 4})
}

// The journal is started again when it has grown long. That may not change
// what the next broker finds in it.
func TestTheShareJournalIsStartedAgainWhileItIsUsed(t *testing.T) {
	ts := newTestShares(t)
	ts.journal.tidyAbove = 500
	p0, p1 := ts.partition("orders", 0), ts.partition("orders", 1)
	ts.fill(p0, 300)
	ts.fill(p1, 300)
	ts.handOut("g", "looks only", []topicPartition{ts.partition("orders", 2)}, 1, maxFetchBytes)
	path := filepath.Join(ts.dataDir, sharesFileName)

	startedAgain := 0
	for offset := int64(0); offset < 300; offset++ {
		before := fileSize(t, path)
		ts.handOut("g", "a", []topicPartition{p0, p1}, 1, maxFetchBytes)
		ts.handOut("g", "a", []topicPartition{p1, p0}, 1, maxFetchBytes)
		ts.mustAcknowledge("g", "a", p0, one(offset, offset, ackAccept))
		if fileSize(t, path) < before {
			startedAgain++
		}
		if offset%10 != 0 {
			continue
		}
		again := ts.ifRestarted()
		if len(again.partitions) != 2 {
			t.Fatalf("the journal has %d partitions, want the 2 that messages were handed out from", len(again.partitions))
		}
		again.expectPicture("g", p0, strings.ReplaceAll(ts.picture("g", p0), "a", "."))
		again.expectPicture("g", p1, strings.ReplaceAll(ts.picture("g", p1), "a", "."))
	}
	if startedAgain < 10 {
		t.Errorf("the journal was started again %d times, too few for this test to mean much", startedAgain)
	}
}

// ---- telling the consumer ----

// blockTheDisk makes every sync of the share journal wait for the test. It
// says on the first channel that a sync has begun, and ends when something
// comes in on the second.
func blockTheDisk(server *Server) (begins, mayFinish chan bool) {
	begins, mayFinish = make(chan bool), make(chan bool)
	server.shares.journal.syncWrites = true
	server.shares.journal.waitForDisk = func(*os.File) error {
		begins <- true
		<-mayFinish
		return nil
	}
	return begins, mayFinish
}

// The promise to a consumer: once it hears that its acknowledgements were
// taken in, they are on the disk. This goes for both requests.
func TestAConsumerIsToldOnlyWhenTheDiskHasIt(t *testing.T) {
	server, orders := serverWithOrders(t, 6)
	begins, mayFinish := blockTheDisk(server)

	// Handing out waits for no disk. If it did, this would never return.
	request := shareFetchFor("workers", "ana", 0, of(orders, 0))
	request.maxRecords = 4
	shareFetch(t, server, 1, request)

	answers := make(chan []byte, 1)
	ask := func(request []byte) {
		go func() {
			response, err := server.handleRequestOn(1, request)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			answers <- response
		}()
	}
	expectNoAnswerYet := func(what string) {
		t.Helper()
		select {
		case <-answers:
			t.Errorf("%s was answered before the disk had it", what)
		case <-time.After(50 * time.Millisecond):
		}
	}

	ask(shareAcknowledgeBytes("workers", "ana", 1, of(orders, 0, one(0, 1, ackAccept))))
	<-begins
	expectNoAnswerYet("ShareAcknowledge")
	mayFinish <- true
	if answer := decodeShareAcknowledge(t, <-answers); answer.errorOf(t, orders, 0) != errorNone {
		t.Errorf("ShareAcknowledge: %+v", answer)
	}

	ask(shareFetchFor("workers", "ana", 2, of(orders, 0, one(2, 2, ackAccept))).bytes())
	<-begins
	expectNoAnswerYet("ShareFetch")
	// While Ana waits for the disk, nobody else has to wait for her.
	expectLocked(t, shareFetch(t, server, 2, shareFetchFor("workers", "bo", 0, of(orders, 0))), orders, 0, lockedRange{first: 4, last: 5, deliveries: 1})
	mayFinish <- true
	if p := decodeShareFetch(t, <-answers).partition(orders, 0); p == nil || p.ackErrorCode != errorNone {
		t.Errorf("ShareFetch: %+v", p)
	}

	// And closing a session is no different.
	ask(shareAcknowledgeBytes("workers", "ana", closeSessionEpoch, of(orders, 0, one(3, 3, ackAccept))))
	<-begins
	expectNoAnswerYet("the closing request")
	mayFinish <- true
	<-answers

	// A request with nothing in it that was taken in has nothing to wait for,
	// even though the disk does not have Cy's hand-out yet.
	produceTo(t, server, "orders", 0, 1)
	expectLocked(t, shareFetch(t, server, 3, shareFetchFor("workers", "cy", 0, of(orders, 0))), orders, 0, lockedRange{first: 6, last: 6, deliveries: 1})
	if code := shareAcknowledge(t, server, "workers", "cy", 1, of(orders, 0, one(4, 4, ackAccept))).errorOf(t, orders, 0); code != errorInvalidRecordState {
		t.Errorf("acknowledging a message of somebody else: error %d", code)
	}
}

func TestAllPartitionsOfARequestShareOneSync(t *testing.T) {
	server, orders := serverWithOrders(t, 3)
	produceTo(t, server, "orders", 1, 3)
	produceTo(t, server, "orders", 2, 3)
	syncs := 0
	server.shares.journal.syncWrites = true
	server.shares.journal.waitForDisk = func(*os.File) error {
		syncs++
		return nil
	}

	shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0), of(orders, 1), of(orders, 2)))
	if syncs != 0 {
		t.Errorf("handing out messages needed %d syncs, want none", syncs)
	}
	shareAcknowledge(t, server, "workers", "ana", 1,
		of(orders, 0, one(0, 2, ackAccept)), of(orders, 1, one(0, 2, ackAccept)), of(orders, 2, one(0, 0, ackAccept)))
	if syncs != 1 {
		t.Errorf("acknowledging in three partitions needed %d syncs, want 1", syncs)
	}
}

// Thirty consumers each finish a message at the same moment, on a disk that
// needs 20 ms per sync. Taking turns would take 600 ms.
func TestConsumersShareSyncs(t *testing.T) {
	const consumers = 30
	server, orders := serverWithOrders(t, consumers)
	var syncs atomic.Int64
	server.shares.journal.syncWrites = true
	server.shares.journal.waitForDisk = func(*os.File) error {
		time.Sleep(20 * time.Millisecond)
		syncs.Add(1)
		return nil
	}
	for i := range consumers {
		request := shareFetchFor("workers", fmt.Sprint("consumer ", i), 0, of(orders, 0))
		request.maxRecords = 1
		expectLocked(t, shareFetch(t, server, connectionID(1+i), request), orders, 0, lockedRange{first: int64(i), last: int64(i), deliveries: 1})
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
		"a write fails": func(j *journal) { j.file.Close() },
		"a sync fails": func(j *journal) {
			j.syncWrites = true
			j.waitForDisk = func(*os.File) error { return errors.New("the disk is on fire") }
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

			breakJournal(server.shares.journal)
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
				if answer.errorCode != errorKafkaStorage || answer.errorMessage == "" || len(answer.partitions) != 0 {
					t.Fatalf("ShareFetch %d: error %d (%q) and %d partitions; want error %d, a message and no partitions",
						epoch, answer.errorCode, answer.errorMessage, len(answer.partitions), errorKafkaStorage)
				}
			}
			if answer := shareFetch(t, server, 2, shareFetchFor("workers", "bo", 0, of(orders, 1))); answer.errorCode != errorKafkaStorage {
				t.Errorf("another consumer: error %d, want %d", answer.errorCode, errorKafkaStorage)
			}
			if got := stateOf(server, "workers", orders, 1); got != "0|" {
				t.Errorf("partition 1 is %q, want it untouched", got)
			}
			if logged := lines.String(); strings.Count(logged, "writing failed") != 1 || strings.Contains(logged, "giving up") {
				t.Errorf("the broker logged %q, want one line about the failure", logged)
			}

			// The broker is started again, on a disk that works.
			server = openTestServer(t, server.topics.dir)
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

	server.shares.journal.syncWrites = true
	server.shares.journal.waitForDisk = func(*os.File) error { return errors.New("the disk is on fire") }
	answer := shareAcknowledge(t, server, "workers", "ana", 1,
		of(orders, 0, one(0, 2, ackAccept)), of(orders, 1, one(7, 7, ackAccept)), of(orders, 2, one(0, 0, ackRelease)))
	for index, want := range []int16{errorKafkaStorage, errorInvalidRecordState, errorKafkaStorage} {
		if code := answer.errorOf(t, orders, int32(index)); code != want {
			t.Errorf("partition %d: error %d, want %d", index, code, want)
		}
	}
}

// The store itself says so too when it could not write something down.
func TestTheShareStoreReportsAFailedWrite(t *testing.T) {
	captureLog(t)
	ts := newTestShares(t)
	p0 := ts.partition("orders", 0)
	ts.fill(p0, 3)
	ts.handOut("g", "a", []topicPartition{p0}, 3, maxFetchBytes)
	ts.journal.file.Close()
	for range 2 {
		if code := ts.acknowledge("g", "a", p0, []acknowledgement{one(0, 0, ackAccept)}); code != errorKafkaStorage {
			t.Errorf("acknowledging: error %d, want %d", code, errorKafkaStorage)
		}
	}
	if _, _, err := ts.shareStore.handOut("g", "a", []topicPartition{p0}, 3, maxFetchBytes); err == nil {
		t.Error("handing out: no error")
	}
}

// The hand-out itself can be the first write that fails. The consumer gets
// nothing then, so after a restart these messages count as never handed out.
func TestAHandOutThatCannotBeWrittenDown(t *testing.T) {
	captureLog(t)
	server, orders := serverWithOrders(t, 3)
	server.shares.journal.file.Close()

	answer := shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0)))
	if answer.errorCode != errorKafkaStorage || answer.errorMessage == "" || len(answer.partitions) != 0 {
		t.Errorf("error %d (%q) and %d partitions; want error %d, a message and no partitions",
			answer.errorCode, answer.errorMessage, len(answer.partitions), errorKafkaStorage)
	}

	server = openTestServer(t, server.topics.dir)
	orders, _ = server.topics.get("orders")
	expectLocked(t, shareFetch(t, server, 1, shareFetchFor("workers", "ana", 0, of(orders, 0))), orders, 0, lockedRange{first: 0, last: 2, deliveries: 1})
}

// A real client asks again as soon as it has an answer, also if the answer
// was an error. So a consumer that is willing to wait is told after that
// time, and not thousands of times a second.
func TestAConsumerWaitsForTheNewsThatTheJournalIsBroken(t *testing.T) {
	captureLog(t)
	server, orders := serverWithOrders(t, 3)
	server.shares.journal.file.Close()

	request := shareFetchFor("workers", "ana", 0, of(orders, 0))
	request.maxWaitMs = 300
	done := shareFetchLater(server, 1, request)
	expectStillWaiting(t, done)
	produceTo(t, server, "orders", 0, 1) // new messages change nothing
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
	appendMessages(t, orders.partitions[0], "a", "b", "c", "d", "e", "f")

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
	if fileSize(t, filepath.Join(dataDir, "~shares")) == 0 {
		t.Error("the file ~shares in the data folder is empty")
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
// Sometimes the power goes too, and then the end of the journal that the disk
// had not confirmed yet may be gone, or a part of it. The test keeps its own
// books, and holds the broker to its promises:
//
//   - a message that a consumer was told is finished never comes back;
//   - a message that is not finished is not forgotten;
//   - the count that comes with a message is right after a crash, and after a
//     power cut it is never too high;
//   - without a power cut, no message is handed out more than five times.
func TestAShareGroupKeepsItsPromisesThroughCrashes(t *testing.T) {
	captureLog(t)
	totals := make(map[string]int)
	for seed := int64(1); seed <= 12; seed++ {
		playThroughCrashes(t, seed, totals)
		if t.Failed() {
			t.Fatalf("this was game %d", seed)
		}
	}
	for _, what := range []string{"crash", "power cut", "power cut that lost something", "finished", "given up", "journal started again"} {
		if totals[what] < 10 {
			t.Errorf("%q came up %d times, too few for this test to mean much", what, totals[what])
		}
	}
	t.Logf("in all games together: %v", totals)
}

func playThroughCrashes(t *testing.T, seed int64, totals map[string]int) {
	const messagesEach = 120
	random := rand.New(rand.NewSource(seed))
	ts := newTestShares(t)
	partitions := []topicPartition{ts.partition("orders", 0), ts.partition("orders", 1)}
	var books [2][messagesEach]messageBook
	for _, at := range partitions {
		for left := messagesEach; left > 0; {
			size := min(left, 1+random.Intn(10))
			ts.fill(at, size)
			left -= size
		}
	}
	members := []string{"a", "b", "c"}

	// Which part of the journal the disk has for sure.
	var safeSize, lastSize int64
	look := func() {
		j := ts.journal
		startedAgain := j.size < lastSize
		if startedAgain {
			totals["journal started again"]++
			safeSize = j.tidySize // the new file was synced, and then an entry was added
		}
		if j.safe == j.written {
			safeSize = j.size
		}
		if startedAgain || j.safe == j.written {
			for i := range books {
				for k := range books[i] {
					books[i][k].safeCount = books[i][k].handedOut
				}
			}
		}
		lastSize = j.size
	}

	// begin makes a broker out of what the disk has.
	path := filepath.Join(t.TempDir(), sharesFileName)
	begin := func(contents []byte) {
		ts.shareStore.close()
		if err := os.WriteFile(path, contents, 0o644); err != nil {
			t.Fatal(err)
		}
		store, err := openShareStore(path, ts.topics, true)
		if err != nil {
			t.Fatalf("starting the broker again: %v", err)
		}
		t.Cleanup(store.close)
		ts.shareStore = store
		ts.now = func() time.Time { return ts.clock }
		ts.journal.waitForDisk = func(*os.File) error { return nil }
		ts.journal.tidyAbove = 1500
		for i, member := range members {
			ts.open(connectionID(1+i), "g", member, partitions...)
		}
		safeSize, lastSize = ts.journal.size, ts.journal.size
	}
	begin(nil)

	crash := func(powerCut bool) {
		contents, err := os.ReadFile(ts.journal.path)
		if err != nil {
			t.Fatal(err)
		}
		if powerCut {
			totals["power cut"]++
			keep := safeSize + random.Int63n(int64(len(contents))-safeSize+1)
			if keep < int64(len(contents)) {
				totals["power cut that lost something"]++
			}
			contents = contents[:keep]
		} else {
			totals["crash"]++
		}
		begin(contents)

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
				book.safeCount = book.handedOut
			}
		}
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
		look()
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
			if !crashFirst {
				if err := ts.journal.makeSafe(); err != nil {
					t.Fatal(err)
				}
			}
			for _, ack := range acks {
				book := &books[i][ack.first]
				book.lockedFor = ""
				if ack.types[0] != ackRelease {
					book.finished = !crashFirst
					book.maybe = crashFirst
				}
			}
			look()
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
