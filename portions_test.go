package main

import (
	"errors"
	"os"
	"strings"
	"sync"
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
