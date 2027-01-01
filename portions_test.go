package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- helpers ----

// usePortions sets how big a portion is, until the test ends. It has to come before the
// storage is opened.
func usePortions(t *testing.T, size int64) {
	before := portionSize
	portionSize = size
	t.Cleanup(func() { portionSize = before })
}

// blockPortions makes the disk wait for the test whenever it gets the file of a partition. It
// says on the first channel which partition that is, and it ends when something comes in on the
// second: the error that the sync is to return. After unblock, or after the test, the disk does
// not wait any more.
func blockPortions(t *testing.T, topic *topic) (begins chan int, finish chan error, unblock func()) {
	begins, finish = make(chan int), make(chan error)
	isOver := make(chan bool)
	unblock = sync.OnceFunc(func() { close(isOver) })
	t.Cleanup(unblock)
	for i, l := range topic.partitions {
		l.waitForDisk = func(*os.File) error {
			select {
			case begins <- i:
			case <-isOver:
				return nil
			}
			select {
			case err := <-finish:
				return err
			case <-isOver:
				return nil
			}
		}
	}
	return begins, finish, unblock
}

// aMoment is how long the tests wait for something that must not happen.
const aMoment = 20 * time.Millisecond

// ---- while messages come in ----

// Whenever enough has come together in a file, the disk gets it. Nobody waits for that,
// and it is one file at a time.
func TestTheDiskGetsPortions(t *testing.T) {
	usePortions(t, 2*int64(len(makeBatch("a")))) // two batches
	st := openTestStorage(t, t.TempDir(), false)
	mustCreate(t, st.topics, "orders", 2)
	orders, _ := st.topics.get("orders")
	begins, finish, _ := blockPortions(t, orders)

	add := func(partition int32, value string) {
		t.Helper()
		select {
		case <-st.topics.addBatch(orders, partition, makeBatch(value)).finished:
		case <-time.After(5 * time.Second):
			t.Fatalf("the batch %q waits until the disk has a portion", value)
		}
	}
	const nothing = -1
	expect := func(when string, want int) {
		t.Helper()
		patience := aMoment
		if want != nothing {
			patience = 5 * time.Second
		}
		got := nothing
		select {
		case got = <-begins:
		case <-time.After(patience):
		}
		if got != want {
			t.Fatalf("%s the disk gets a portion of partition %d, want %d", when, got, want)
		}
	}
	diskIsDone := func() {
		finish <- nil
		st.topics.syncing.Lock() // it is unlocked when the broker knows
		st.topics.syncing.Unlock()
	}

	add(0, "a")
	expect("after one batch", nothing)
	add(0, "b")
	expect("after two batches", 0)
	for partition := range int32(2) {
		add(partition, "c")
		add(partition, "d")
	}
	expect("while the disk is busy", nothing)
	diskIsDone()
	expect("before there is another batch", nothing)
	add(1, "e")
	expect("after the next batch for partition 1", 1)
	diskIsDone()
	add(0, "e")
	expect("after the next batch for partition 0", 0)
	diskIsDone()
	add(0, "f")
	expect("after only one more batch", nothing)
}

// A checkpoint relies on what the disk has. So it waits for a portion that is on its way. If
// the disk fails, there is no checkpoint, and nobody asks the disk again: the next time it
// may say that all is well.
func TestACheckpointWaitsForThePortion(t *testing.T) {
	lines := captureLog(t)
	usePortions(t, 1)
	for _, diskFails := range []error{nil, errors.New("the disk is on fire")} {
		st := openTestStorage(t, t.TempDir(), true)
		mustCreate(t, st.topics, "orders", 1)
		orders, _ := st.topics.get("orders")
		begins, finish, unblock := blockPortions(t, orders)
		store(t, st.topics, "orders", 0, "a")
		<-begins

		before := contentsOf(t, st)
		st.journal.setSize(1)
		settle(t, st)
		eventually(t, "a checkpoint is made", func() bool {
			st.journal.mu.Lock()
			defer st.journal.mu.Unlock()
			return st.journal.checkpointing
		})
		time.Sleep(aMoment)
		if exists(st.checkpointPath()) {
			t.Errorf("there is a checkpoint, and the disk does not have the messages yet")
		}
		finish <- diskFails
		done := make(chan bool)
		go func() {
			st.journal.atWork.Lock() // so that the next one does not begin
			defer st.journal.atWork.Unlock()
			st.journal.checkpoints.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-begins:
			t.Errorf("the disk was asked again after it said %v", diskFails)
			finish <- nil
			<-done
		}

		if got, want := exists(st.checkpointPath()), diskFails == nil; got != want {
			t.Errorf("the disk said %v, and then there is a checkpoint: %t", diskFails, got)
		}
		if _, err := st.topics.addBatch(orders, 0, makeBatch("b")).wait(); (err != nil) != (diskFails != nil) {
			t.Errorf("the disk said %v, and the next batch got the error %v", diskFails, err)
		}
		if diskFails != nil {
			if !strings.Contains(lines.String(), diskFails.Error()) {
				t.Errorf("nobody has logged that the disk said %v", diskFails)
			}
			unblock()
			if after := contentsOf(t, restartedStorage(t, st)); after != before {
				t.Errorf("after a restart there is\n%s\nwant\n%s", after, before)
			}
		}
	}
}

func TestClosingWaitsForThePortion(t *testing.T) {
	usePortions(t, 1)
	st := openTestStorage(t, t.TempDir(), true)
	mustCreate(t, st.topics, "orders", 1)
	orders, _ := st.topics.get("orders")
	begins, finish, _ := blockPortions(t, orders)
	store(t, st.topics, "orders", 0, "a")
	<-begins

	closed := make(chan bool)
	go func() {
		st.close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Errorf("the files are closed, and the disk is still busy with one of them")
	case <-time.After(aMoment):
	}
	finish <- nil
	<-closed
}

// ---- power cuts ----

// The power can go out at any moment. What was answered before that is there when the broker
// starts again. And what it has then is never a mixture: it is what it had after one of the
// changes. Without waiting for the disk, the second promise is still true.
//
// The disk here has only what it was told to keep. So this test notices if the broker relies on a
// file, or on its name, before the disk has it.
func TestThePowerGoesOutAtAnyMoment(t *testing.T) {
	captureLog(t)
	usePortions(t, 200) // two or three batches
	for _, syncWrites := range []bool{true, false} {
		powerCuts(t, syncWrites)
	}
}

func powerCuts(t *testing.T, syncWrites bool) {
	dir := t.TempDir()
	disk := newWeakDisk(t, dir)
	disk.takes = 5 * time.Millisecond
	realFile, realDir := syncFile, syncDir
	syncFile, syncDir = disk.syncFile, disk.syncDir
	defer func() { syncFile, syncDir = realFile, realDir }()

	type powerCut struct {
		left     string // what is left of the folder
		answered int    // the last change that was answered before
	}
	var cuts []powerCut
	var answered atomic.Int64
	disk.moment = func() {
		for _, fast := range []bool{false, true} {
			cut := powerCut{left: t.TempDir(), answered: int(answered.Load())}
			disk.powerCut(dir, cut.left, fast)
			cuts = append(cuts, cut)
		}
	}

	st := openTestStorage(t, dir, syncWrites)
	st.journal.setSize(1000)
	had := []string{contentsOf(t, st)} // what there was after each change
	note := func() {
		had = append(had, contentsOf(t, st))
		if syncWrites {
			answered.Add(1)
		}
	}
	for i := range 120 {
		topic := fmt.Sprint("topic ", i/20)
		if i%20 == 0 {
			mustCreate(t, st.topics, topic, 3)
			note()
		}
		store(t, st.topics, topic, int32(i*i%3), fmt.Sprint("message ", i))
		note()
		if !syncWrites {
			time.Sleep(disk.takes) // or it would all be over before the first checkpoint
		}
	}
	st.close()

	syncFile, syncDir = func(*os.File) error { return nil }, func(string) error { return nil } // this is only to save time
	withCheckpoint := 0
	for i, cut := range cuts {
		if exists(filepath.Join(cut.left, checkpointFileName)) {
			withCheckpoint++
		}
		st := openTestStorage(t, cut.left, syncWrites)
		if got := contentsOf(t, st); !slices.Contains(had[cut.answered:], got) {
			t.Errorf("waiting for the disk: %t; power cut %d of %d came after change %d was answered, and then there is\n%s\nafter that change there was\n%s",
				syncWrites, i, len(cuts), cut.answered, got, had[cut.answered])
		}
		st.close()
		if t.Failed() {
			break
		}
	}
	if withCheckpoint < len(cuts)/2 {
		t.Errorf("waiting for the disk: %t; there was a checkpoint at only %d of %d power cuts, too few for this test to mean much", syncWrites, withCheckpoint, len(cuts))
	}
	t.Logf("waiting for the disk: %t; %d power cuts, %d of them with a checkpoint", syncWrites, len(cuts), withCheckpoint)
}

// ---- copies ----

// The messages of a copy come in portions as well. And when the disk has failed, the
// broker does not go on with the copy.
func TestACopyComesInPortions(t *testing.T) {
	captureLog(t)
	usePortions(t, 1000)
	notes := make(chan string, 1000)
	syncFile = func(file *os.File) error {
		if strings.HasSuffix(file.Name(), "0.log") {
			stat, err := file.Stat()
			if err != nil {
				return err
			}
			notes <- fmt.Sprintln(file.Name(), stat.Size())
		}
		return nil
	}
	t.Cleanup(func() { syncFile = (*os.File).Sync })

	c := newTestCluster(t, 3)
	c.journalSize = 1000
	c.startAll()
	leader := c.waitForLeader()
	mustCreate(t, c.storage(leader).topics, "orders", 1)
	away := leader%3 + 1
	c.stop(away)
	storeMany(t, c.storage(leader), "orders", 0, 300)
	c.letItForget(leader, lastChange(t, c.dirs[away-1]))
	for len(notes) > 0 {
		<-notes
	}
	c.start(away)
	c.expectCopies(leader)
	c.stop(away)

	before, portions, batch := int64(0), 0, int64(len(makeBatch("message 100 of many")))
	for len(notes) > 0 {
		var path string
		var size int64
		fmt.Sscan(<-notes, &path, &size)
		if !strings.HasPrefix(path, c.dirs[away-1]) {
			continue
		}
		if size > before+portionSize+batch {
			t.Errorf("the disk had %d bytes of the copy, and then it had to take everything up to byte %d at once", before, size)
		}
		before = size
		portions++
	}
	if portions < 20 {
		t.Errorf("the copy came in %d portions, want more than 20", portions)
	}
}

// ---- deleting ----

func TestDeletingInPortions(t *testing.T) {
	usePortions(t, 1000)
	var sizes []int64
	var diskFails error
	syncFile = func(file *os.File) error {
		sizes = append(sizes, fileSize(t, file.Name()))
		return diskFails
	}
	t.Cleanup(func() { syncFile = (*os.File).Sync })

	path := filepath.Join(t.TempDir(), "old")
	for _, c := range []struct {
		size int
		want []int64
	}{
		{0, nil},
		{1000, nil},
		{1001, []int64{1}},
		{3500, []int64{2500, 1500, 500}},
	} {
		if err := os.WriteFile(path, make([]byte, c.size), 0o644); err != nil {
			t.Fatal(err)
		}
		sizes = nil
		if err := deleteInPortions(path); err != nil || !slices.Equal(sizes, c.want) {
			t.Errorf("a file with %d bytes was deleted by making it shorter: %v (error %v), want %v", c.size, sizes, err, c.want)
		}
		if exists(path) {
			t.Errorf("a file with %d bytes is still there", c.size)
		}
	}

	if err := deleteInPortions(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("deleting a file that is not there gives the error %v", err)
	}
	if err := os.WriteFile(path, make([]byte, 3500), 0o644); err != nil {
		t.Fatal(err)
	}
	diskFails = errors.New("the disk is on fire")
	if err := deleteInPortions(path); err != diskFails {
		t.Errorf("the disk has failed, and deleting a file gives the error %v", err)
	}
}
