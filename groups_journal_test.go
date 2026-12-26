package main

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- what is there after a restart ----

// After a restart everybody is still in the group and has its share. The next
// rebalance goes on from there: with the same leader, and with what every
// member had told the group about itself.
func TestTheMembersOfAGroupSurviveARestart(t *testing.T) {
	for _, withCheckpoint := range []bool{false, true} {
		tg := newTestGroups(t)
		mustCreate(t, tg.storage.topics, "orders", 1)
		ids := tg.stableGroup(3)
		if withCheckpoint {
			checkpointNow(t, tg.storage)
		}
		tg.restart()

		tg.expectGroup(groupStable, 1, 3)
		for _, id := range ids {
			if code := tg.heartbeat("billing", id, 1); code != errorNone {
				t.Errorf("%s says that it is there, and gets error code %d", id, code)
			}
			if code := tg.tryCommit("billing", id, 1); code != errorNone {
				t.Errorf("%s commits, and gets error code %d", id, code)
			}
			if got := tg.syncAnswer(tg.syncLater(id, 1)); got.errorCode != errorNone || got.assignment != "share of "+id {
				t.Errorf("the share of %s after the restart: %+v", id, got)
			}
		}

		tg.leave("billing", ids[1])
		answers := []<-chan joinAnswer{tg.joinLater(joinRequestFor(ids[0])), tg.joinLater(joinRequestFor(ids[2]))}
		answer := tg.answerTo(answers[0])
		want := []joinedMember{{ids[0], []byte("range data")}, {ids[2], []byte("range data")}}
		if answer.generation != 2 || answer.leader != ids[0] || answer.protocol != "range" || !slices.EqualFunc(answer.members, want, sameJoinedMember) {
			t.Errorf("the leader joins again and hears %+v", answer)
		}
		tg.answerTo(answers[1])

		// If the leader goes as well, it is the turn of the one that has been there longest.
		tg.syncEveryone([]string{ids[0], ids[2]}, 2)
		tg.restart()
		tg.leave("billing", ids[0])
		if answer := tg.answerTo(tg.joinLater(joinRequestFor(ids[2]))); answer.generation != 3 || answer.leader != ids[2] {
			t.Errorf("the last one hears %+v", answer)
		}
	}
}

func sameJoinedMember(a, b joinedMember) bool {
	return a.id == b.id && bytes.Equal(a.metadata, b.metadata)
}

// When the leader of a group joins again, it wants to share out everything anew, for
// example because a topic has got more partitions. When somebody else does, nothing has
// changed. After a restart the broker still knows who is who.
func TestTheLeaderOfAGroupAfterARestart(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(2)
	tg.restart()
	if answer := tg.answerTo(tg.joinLater(joinRequestFor(ids[1]))); answer.errorCode != errorNone || answer.generation != 1 || answer.leader != ids[0] {
		t.Errorf("a member joins again and hears %+v, want that %s leads in generation 1", answer, ids[0])
	}
	tg.expectGroup(groupStable, 1, 2)
	tg.joinLater(joinRequestFor(ids[0]))
	tg.waitUntilHeld(1)
	tg.expectGroup(groupJoining, 1, 2)
}

// If the leader of the group goes, it is the turn of the one that has been there longest.
// After a restart it is still known who that is.
func TestWhoHasBeenThereLongestAfterARestart(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(6)
	for generation := int32(2); len(ids) > 1; generation++ {
		tg.restart()
		tg.leave("billing", ids[0])
		ids = ids[1:]
		var answers []<-chan joinAnswer
		for _, id := range ids {
			answers = append(answers, tg.joinLater(joinRequestFor(id)))
		}
		for i := range ids {
			if answer := tg.answerTo(answers[i]); answer.errorCode != errorNone || answer.leader != ids[0] {
				t.Fatalf("%s hears %+v, want that %s leads", ids[i], answer, ids[0])
			}
		}
		tg.syncEveryone(ids, generation)
	}
}

// The journal only has groups in which everybody has a share. If the broker goes
// down in the middle of a rebalance, the last such moment is what is left. Whoever
// was new has to ask once more.
func TestARebalanceDoesNotSurviveARestart(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(1)
	newcomer := tg.getIDAndJoinLater()
	tg.answerTo(tg.joinLater(joinRequestFor(ids[0])))
	tg.expectGroup(groupSyncing, 2, 2)
	tg.restart()

	tg.expectGroup(groupStable, 1, 1)
	if got := tg.syncAnswer(tg.syncLater(ids[0], 2)); got.errorCode != errorIllegalGeneration {
		t.Errorf("a share from the rebalance that was cut short: %+v, want error code %d", got, errorIllegalGeneration)
	}
	if answer := tg.answerTo(tg.joinLater(joinRequestFor(newcomer))); answer.errorCode != errorUnknownMemberID {
		t.Errorf("the newcomer asks once more and hears %+v, want error code %d", answer, errorUnknownMemberID)
	}
	if got := tg.syncAnswer(tg.syncLater(ids[0], 1)); got.errorCode != errorNone || got.assignment != "share of "+ids[0] {
		t.Errorf("the member that was there before: %+v", got)
	}
}

// When everybody has left, nobody has to wait for them after a restart. And the
// generations go on.
func TestAnEmptyGroupSurvivesARestart(t *testing.T) {
	tg := newTestGroups(t)
	for _, id := range tg.stableGroup(2) {
		tg.leave("billing", id)
	}
	tg.expectGroup(groupEmpty, 2, 0)
	tg.restart()

	tg.expectGroup(groupEmpty, 2, 0)
	if code := tg.tryCommit("billing", "", -1); code != errorNone {
		t.Errorf("nobody is in the group, and a program that does not join cannot commit: error code %d", code)
	}
	if answer := tg.answerTo(tg.joinLater(joinRequestFor(tg.getID()))); answer.errorCode != errorNone || answer.generation != 3 || len(answer.members) != 1 {
		t.Errorf("somebody new joins and hears %+v", answer)
	}
}

// Nobody knows when a member was heard of last. So after a restart all of them get
// a full session timeout, which is 10 seconds here. Whoever does not come back is out.
func TestAMemberThatDoesNotComeBackAfterARestart(t *testing.T) {
	tg := newTestGroups(t)
	ids := tg.stableGroup(2)
	tg.advance(9 * time.Second)
	tg.restart()

	tg.advance(9 * time.Second)
	tg.expectGroup(groupStable, 1, 2)
	tg.heartbeat("billing", ids[0], 1)
	tg.advance(2 * time.Second)
	tg.expectGroup(groupJoining, 1, 1)
	if code := tg.heartbeat("billing", ids[1], 1); code != errorUnknownMemberID {
		t.Errorf("the one that did not come back in time gets error code %d, want %d", code, errorUnknownMemberID)
	}
}

// ---- when the members hear of it ----

// slowTestGroups returns a group of two that waits for its shares, and a disk that
// waits for the test.
func slowTestGroups(t *testing.T) (tg *testGroups, ids []string, begins chan bool, finish chan error) {
	t.Helper()
	tg = newTestGroups(t)
	tg.open(openTestStorage(t, t.TempDir(), true))
	ids = []string{tg.getID(), tg.getID()}
	first := tg.joinLater(joinRequestFor(ids[0]))
	tg.waitUntilHeld(1)
	tg.answerTo(tg.joinLater(joinRequestFor(ids[1])))
	tg.answerTo(first)
	begins, finish = blockDisk(tg.journal)
	return tg, ids, begins, finish
}

// If the members heard of their shares any earlier, the next leader would not know who
// has what. And if the leader of the group sends the shares again, because it had to wait
// for so long, it may have worked out something else. By then it is too late for that.
func TestNobodyHasAShareBeforeTheDiskHasIt(t *testing.T) {
	tg, ids, begins, finish := slowTestGroups(t)
	shares := func(what string) []memberAssignment {
		return []memberAssignment{{ids[0], []byte(what + " of the first")}, {ids[1], []byte(what + " of the second")}}
	}
	second := tg.syncLater(ids[1], 1)
	tg.waitUntilHeld(1)
	first := tg.syncLater(ids[0], 1, shares("share")...)
	<-begins
	again := tg.syncLater(ids[0], 1, shares("another share")...)
	tg.waitUntilHeld(3)
	time.Sleep(20 * time.Millisecond)
	if len(first)+len(second)+len(again) > 0 {
		t.Errorf("somebody has got a share before the disk had it")
	}
	finish <- nil

	for who, got := range map[string]syncResult{"first": tg.syncAnswer(first), "second": tg.syncAnswer(second), "first ": tg.syncAnswer(again)} {
		if want := "share of the " + strings.TrimSpace(who); got.errorCode != errorNone || got.assignment != want {
			t.Errorf("the %s one got %+v, want %q", who, got, want)
		}
	}
	select {
	case <-begins:
		t.Errorf("the shares were written twice")
		finish <- nil
	case <-time.After(20 * time.Millisecond):
	}
}

// Somebody joins while the disk is busy with the shares. So they are out of date
// before anybody has heard of them.
func TestSomebodyJoinsWhileTheSharesAreStored(t *testing.T) {
	tg, ids, begins, finish := slowTestGroups(t)
	first, second := tg.syncLater(ids[0], 1), tg.syncLater(ids[1], 1)
	<-begins
	tg.waitUntilHeld(2)
	tg.joinLater(joinRequestFor(tg.getID()))
	if got := tg.syncAnswer(second); got.errorCode != errorRebalanceInProgress {
		t.Errorf("the one that waits for its share gets %+v, want error code %d", got, errorRebalanceInProgress)
	}
	finish <- nil
	if got := tg.syncAnswer(first); got.errorCode != errorRebalanceInProgress {
		t.Errorf("the one that has sent the shares gets %+v, want error code %d", got, errorRebalanceInProgress)
	}
	tg.expectGroup(groupJoining, 1, 3)
}

// The leader of the group hears it when its shares could not be stored. If that was
// because there was too much in them, it can try again with less.
func TestSharesThatCannotBeStored(t *testing.T) {
	captureLog(t)
	tg, ids, begins, finish := slowTestGroups(t)
	tooMuch := memberAssignment{ids[0], make([]byte, tg.journal.maxChange)}
	if got := tg.syncAnswer(tg.syncLater(ids[0], 1, tooMuch)); got.errorCode != errorKafkaStorage {
		t.Errorf("too much for the journal: %+.0v, want error code %d", got.errorCode, errorKafkaStorage)
	}
	tg.expectGroup(groupSyncing, 1, 2)
	again := tg.syncLater(ids[0], 1, memberAssignment{ids[0], []byte("less")})
	<-begins
	finish <- nil
	if got := tg.syncAnswer(again); got.errorCode != errorNone || got.assignment != "less" {
		t.Errorf("then it tries again: %+v", got)
	}

	tg, ids, begins, finish = slowTestGroups(t)
	share := tg.syncLater(ids[0], 1, memberAssignment{ids[0], []byte("everything")})
	<-begins
	finish <- errors.New("the disk is broken")
	if got := tg.syncAnswer(share); got.errorCode != errorKafkaStorage {
		t.Errorf("the disk is broken: %+v, want error code %d", got, errorKafkaStorage)
	}
}

// ---- committing ----

// What a member commits has to be in the journal in front of the next rebalance. Or it
// could undo what the next owner of the partition has committed already. So here a member
// commits again and again, and leaves in the middle of that. Nothing may come after it.
func TestACommitIsInFrontOfTheNextRebalance(t *testing.T) {
	tg := newTestGroups(t)
	mustCreate(t, tg.storage.topics, "orders", 1)
	offset := []offsetCommit{{topic: "orders", committedOffset: committedOffset{offset: 1}}}
	for range 200 {
		id := tg.getID()
		generation := tg.answerTo(tg.joinLater(joinRequestFor(id))).generation
		tg.syncAnswer(tg.syncLater(id, generation, memberAssignment{id, []byte("everything")}))
		var added atomic.Int64
		commit := func(term int64) {
			tg.storage.offsets.add(term, "billing", offset)
			added.Add(1)
		}
		var done sync.WaitGroup
		for range 3 {
			done.Add(1)
			go func() {
				defer done.Done()
				for i := 0; i < 300 && tg.commit("billing", id, generation, commit) == errorNone; i++ {
				}
			}()
		}
		for enough := rand.Int64N(50); added.Load() < enough; {
			runtime.Gosched()
		}
		tg.leave("billing", id)
		done.Wait()
	}

	settle(t, tg.storage)
	members, commits, late := 0, 0, 0
	for _, change := range changesIn(t, tg.storage.dir) {
		switch fields := (&reader{buf: change}); fields.int8() {
		case changeGroup:
			members = len(readGroup(fields.string(), fields).members)
		case changeOffsets:
			commits++
			if members == 0 {
				late++
			}
		}
	}
	if late > 0 || commits < 200 {
		t.Errorf("there are %d commits in the journal, and %d of them come after the member has left", commits, late)
	}
}

// ---- the files ----

// A later version of the broker has to read this, so it has to stay as it is.
func TestTheBytesOfAGroupInTheJournal(t *testing.T) {
	tg := newTestGroups(t)
	mustCreate(t, tg.storage.topics, "orders", 1)
	id := tg.getID("range", "other")
	tg.answerTo(tg.joinLater(joinRequestFor(id, "range", "other")))
	tg.syncAnswer(tg.syncLater(id, 1, memberAssignment{id, []byte("all")}))
	tg.leave("billing", id)

	member := []byte("\x00\x08member-1")
	want := [][]byte{
		slices.Concat([]byte{6, 0, 7}, []byte("billing"), []byte{0, 0, 0, 1}, // the kind, the group, and the generation
			[]byte("\x00\x08consumer\x00\x05range"), member, // what the group is for, the protocol, and the leader
			[]byte{0, 0, 0, 1}, member, []byte{0, 0, 0x27, 0x10, 0, 0, 0x75, 0x30}, // one member, with 10 and 30 seconds
			[]byte("\x00\x00\x00\x02\x00\x05range\x00\x00\x00\x0arange data\x00\x05other\x00\x00\x00\x0aother data"), // its two protocols
			[]byte("\x00\x00\x00\x03all")), // and its share
		slices.Concat([]byte{6, 0, 7}, []byte("billing"), []byte{0, 0, 0, 2}, // nobody is in the group any more
			[]byte("\x00\x08consumer\x00\x05range\x00\x00"), []byte{0, 0, 0, 0}),
	}
	settle(t, tg.storage)
	got := changesIn(t, tg.storage.dir)[1:] // without the new topic
	if len(got) < len(want) {
		t.Fatalf("there are %d changes in the journal, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Errorf("change %d\n got: %q\nwant: %q", i+1, got[i], want[i])
		}
	}
}

// The versions before this one did not know who is in a group, so their checkpoints end
// before that. They can still be read.
func TestACheckpointWithoutGroups(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	mustCreate(t, st.topics, "orders", 1)
	commitOffset(t, st.offsets, "billing", 0, 3)
	checkpointNow(t, st)
	want := contentsOf(t, st)
	st.close()

	path := filepath.Join(st.dir, checkpointFileName)
	checkpoint, err := readOnlyEntry(path)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint.change = bytes.TrimSuffix(checkpoint.change, []byte{0, 0, 0, 0}) // no groups
	if err := os.WriteFile(path, appendEntry(nil, checkpoint), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := contentsOf(t, openTestStorage(t, st.dir, false)); got != want {
		t.Errorf("there is\n%s\nwant\n%s", got, want)
	}
}
