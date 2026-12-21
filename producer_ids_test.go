package main

import (
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
)

// ---- helpers ----

func openIDs(t *testing.T, path string) *producerIDs {
	t.Helper()
	ids, err := openProducerIDs(path)
	if err != nil {
		t.Fatalf("opening the producer IDs: %v", err)
	}
	return ids
}

func takeID(t *testing.T, ids *producerIDs) int64 {
	t.Helper()
	id, err := ids.take()
	if err != nil {
		t.Fatalf("taking a producer ID: %v", err)
	}
	return id
}

// expectFile checks what the file of the producer IDs holds.
func expectFile(t *testing.T, path, want string) {
	t.Helper()
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the file: %v", err)
	}
	if string(contents) != want {
		t.Errorf("the file holds %q, want %q", contents, want)
	}
}

// ---- handing out IDs ----

func TestProducerIDsCountUpFromZero(t *testing.T) {
	path := filepath.Join(t.TempDir(), producerIDsFileName)
	ids := openIDs(t, path)

	if _, err := os.Stat(path); err == nil {
		t.Errorf("the file exists before any ID was handed out")
	}
	for want := int64(0); want < 3; want++ {
		if got := takeID(t, ids); got != want {
			t.Errorf("got producer ID %d, want %d", got, want)
		}
	}

	// One write reserved the first thousand.
	expectFile(t, path, "1000\n")
	if _, err := os.Stat(path + unfinishedSuffix); err == nil {
		t.Errorf("the unfinished file was left behind")
	}
}

func TestProducerIDsReserveMoreWhenTheyRunOut(t *testing.T) {
	path := filepath.Join(t.TempDir(), producerIDsFileName)
	ids := openIDs(t, path)

	for want := int64(0); want < reservedAtOnce; want++ {
		if got := takeID(t, ids); got != want {
			t.Fatalf("got producer ID %d, want %d", got, want)
		}
	}
	expectFile(t, path, "1000\n") // the last reserved ID is handed out, and nothing more is reserved yet

	if got := takeID(t, ids); got != reservedAtOnce {
		t.Errorf("got producer ID %d, want %d", got, reservedAtOnce)
	}
	expectFile(t, path, "2000\n")
}

// After a restart the broker does not know how many of the reserved IDs it
// handed out. So it must skip all of them.
func TestProducerIDsAreNotHandedOutAgainAfterARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), producerIDsFileName)
	ids := openIDs(t, path)
	takeID(t, ids)
	takeID(t, ids)

	afterRestart := openIDs(t, path)
	if got := takeID(t, afterRestart); got != 1000 {
		t.Errorf("the first ID after a restart is %d, want 1000", got)
	}
	if got := takeID(t, afterRestart); got != 1001 {
		t.Errorf("the second ID after a restart is %d, want 1001", got)
	}
	expectFile(t, path, "2000\n")

	// A restart during which no ID is handed out skips nothing.
	openIDs(t, path)
	if got := takeID(t, openIDs(t, path)); got != 2000 {
		t.Errorf("the first ID after two more restarts is %d, want 2000", got)
	}
}

func TestProducerIDsCanBeTakenFromManyGoroutines(t *testing.T) {
	ids := openIDs(t, filepath.Join(t.TempDir(), producerIDsFileName))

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

// ---- when something is wrong ----

func TestADamagedProducerIDFileIsNotGuessedAt(t *testing.T) {
	for _, contents := range []string{"", "\n", "many", "12 13", "-5", "1.5", "99999999999999999999"} {
		path := filepath.Join(t.TempDir(), producerIDsFileName)
		if err := os.WriteFile(path, []byte(contents), 0o644); err != nil {
			t.Fatalf("writing the file: %v", err)
		}
		if ids, err := openProducerIDs(path); err == nil {
			t.Errorf("a file holding %q was accepted, and the next ID would be %d", contents, ids.next)
		}
	}
}

// If the file cannot be written, no ID may be handed out: after a restart
// the broker would hand out the same one again.
func TestNoProducerIDIsHandedOutWhenTheFileCannotBeWritten(t *testing.T) {
	folder := filepath.Join(t.TempDir(), "missing")
	path := filepath.Join(folder, producerIDsFileName)
	ids := openIDs(t, path)

	for i := 0; i < 2; i++ {
		if id, err := ids.take(); err == nil {
			t.Fatalf("got producer ID %d although the file could not be written", id)
		}
	}

	// Once the disk works again, so does handing out IDs.
	if err := os.Mkdir(folder, 0o755); err != nil {
		t.Fatalf("creating the folder: %v", err)
	}
	if got := takeID(t, ids); got != 0 {
		t.Errorf("got producer ID %d, want 0: no ID was handed out before", got)
	}
	expectFile(t, path, "1000\n")
}

// Writing the number takes two steps: write it to a new file, then put that
// file in the place of the old one. Whichever step fails, no ID may be handed
// out. To make a step fail, the test puts a folder where the file should go.
func TestNoProducerIDIsHandedOutWhenAStepOfWritingFails(t *testing.T) {
	for _, step := range []string{"writing the new file", "putting it in place"} {
		path := filepath.Join(t.TempDir(), producerIDsFileName)
		ids := openIDs(t, path)

		inTheWay := path + unfinishedSuffix
		if step == "putting it in place" {
			inTheWay = path
		}
		if err := os.MkdirAll(filepath.Join(inTheWay, "x"), 0o755); err != nil {
			t.Fatalf("creating a folder: %v", err)
		}

		if id, err := ids.take(); err == nil {
			t.Errorf("%s failed, but producer ID %d was handed out", step, id)
		}

		// With the folder gone, IDs are handed out, and from the start.
		if err := os.RemoveAll(inTheWay); err != nil {
			t.Fatalf("removing the folder: %v", err)
		}
		if got := takeID(t, ids); got != 0 {
			t.Errorf("after %s had failed once, the first producer ID is %d, want 0", step, got)
		}
		expectFile(t, path, "1000\n")
	}
}

func TestProducerIDsNeverGoPastTheLargestNumber(t *testing.T) {
	path := filepath.Join(t.TempDir(), producerIDsFileName)
	almostAll := strconv.FormatInt(math.MaxInt64-5, 10)
	if err := os.WriteFile(path, []byte(almostAll+"\n"), 0o644); err != nil {
		t.Fatalf("writing the file: %v", err)
	}

	ids := openIDs(t, path)
	if id, err := ids.take(); err == nil {
		t.Errorf("got producer ID %d, want an error: there are not a thousand IDs left to reserve", id)
	}
	expectFile(t, path, almostAll+"\n")
}
