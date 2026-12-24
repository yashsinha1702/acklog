package main

import (
	"errors"
	"os"
	"sync"
	"testing"
)

func takeID(t *testing.T, ids *producerIDs) int64 {
	t.Helper()
	id, err := ids.take()
	if err != nil {
		t.Fatalf("taking a producer ID: %v", err)
	}
	return id
}

func TestProducerIDsCountUpFromZero(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	for want := int64(0); want < 3; want++ {
		if got := takeID(t, st.producerIDs); got != want {
			t.Errorf("got producer ID %d, want %d", got, want)
		}
	}
}

// One change reserves a thousand IDs. The next one comes when they are used up,
// and not before.
func TestProducerIDsReserveMoreWhenTheyRunOut(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	ids := st.producerIDs
	for want := int64(0); want < 2*reservedAtOnce+1; want++ {
		if got := takeID(t, ids); got != want {
			t.Fatalf("got producer ID %d, want %d", got, want)
		}
		// The first change is the empty one that every leader begins with.
		if changes, wantChanges := lastChange(t, st.dir)-1, 1+want/reservedAtOnce; changes != wantChanges {
			t.Fatalf("after producer ID %d there are %d changes in the journal, want %d", want, changes, wantChanges)
		}
	}
}

// After a restart the broker does not know how many of the reserved IDs it
// handed out. So it must skip all of them.
func TestProducerIDsAreNotHandedOutAgainAfterARestart(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	takeID(t, st.producerIDs)
	takeID(t, st.producerIDs)

	st = restartedStorage(t, st)
	if got := takeID(t, st.producerIDs); got != 1000 {
		t.Errorf("the first ID after a restart is %d, want 1000", got)
	}
	if got := takeID(t, st.producerIDs); got != 1001 {
		t.Errorf("the second ID after a restart is %d, want 1001", got)
	}

	// A restart during which no ID is handed out skips nothing.
	st = restartedStorage(t, restartedStorage(t, st))
	if got := takeID(t, st.producerIDs); got != 2000 {
		t.Errorf("the first ID after two more restarts is %d, want 2000", got)
	}
}

func TestProducerIDsCanBeTakenFromManyGoroutines(t *testing.T) {
	ids := openTestStorage(t, t.TempDir(), false).producerIDs

	const goroutines, each = 8, 400
	taken := make(chan int64, goroutines*each)
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < each; j++ {
				id, err := ids.take()
				if err != nil {
					t.Errorf("taking a producer ID: %v", err)
					return
				}
				taken <- id
			}
		}()
	}
	wg.Wait()
	close(taken)

	seen := make(map[int64]bool)
	for id := range taken {
		if seen[id] {
			t.Errorf("producer ID %d was handed out twice", id)
		}
		seen[id] = true
	}
	for id := int64(0); id < goroutines*each; id++ {
		if !seen[id] {
			t.Errorf("producer ID %d was never handed out", id)
		}
	}
}

// If the reservation cannot be stored, no ID may be handed out: after a restart
// the broker would hand out the same one again.
func TestNoProducerIDIsHandedOutWhenTheDiskFails(t *testing.T) {
	captureLog(t)
	st := openTestStorage(t, t.TempDir(), true)
	st.journal.files.waitForDisk = func(*os.File) error { return errors.New("the disk is on fire") }
	for range 2 {
		if id, err := st.producerIDs.take(); err == nil {
			t.Fatalf("got producer ID %d although the disk failed", id)
		}
	}
}
