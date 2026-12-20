package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// openStore opens a topic store in the given folder and closes it again when
// the test ends.
func openStore(t *testing.T, dir string) *topicStore {
	t.Helper()
	store, err := openTopicStore(dir, false)
	if err != nil {
		t.Fatalf("opening the topic store: %v", err)
	}
	t.Cleanup(store.close)
	return store
}

// mustCreate creates a topic and fails the test if that does not work.
func mustCreate(t *testing.T, store *topicStore, name string, partitions int) {
	t.Helper()
	if code, message := store.create(name, partitions, false); code != errorNone {
		t.Fatalf("creating %q: error %d (%s)", name, code, message)
	}
}

// ---- creating and finding ----

func TestCreateAndFindTopics(t *testing.T) {
	store := openStore(t, t.TempDir())
	mustCreate(t, store, "payments", 1)
	mustCreate(t, store, "orders", 3)

	found, ok := store.get("orders")
	if !ok || len(found.partitions) != 3 {
		t.Errorf("get(orders) did not return a topic with 3 partitions")
	}
	if _, ok := store.get("missing"); ok {
		t.Errorf("get(missing) found a topic that was never created")
	}

	all := store.all()
	if len(all) != 2 || all[0].name != "orders" || all[1].name != "payments" {
		t.Errorf("all() returned %d topics; want orders, then payments", len(all))
	}
}

func TestCreateTopicTwice(t *testing.T) {
	store := openStore(t, t.TempDir())
	mustCreate(t, store, "orders", 1)

	code, _ := store.create("orders", 1, false)

	if code != errorTopicAlreadyExists {
		t.Errorf("got error %d, want %d (topic already exists)", code, errorTopicAlreadyExists)
	}
}

func TestCheckOnlyDoesNotCreate(t *testing.T) {
	dir := t.TempDir()
	store := openStore(t, dir)

	code, _ := store.create("orders", 1, true)

	if code != errorNone {
		t.Errorf("got error %d, want none", code)
	}
	if _, found := store.get("orders"); found {
		t.Errorf("the topic was created even though we only asked for a check")
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Errorf("a check left %d entries in the data folder", len(entries))
	}
}

// Fifty clients ask for the same topic at the same moment. Exactly one of them
// may be told it created the topic. Run with "go test -race" to also catch
// unsafe access to the map.
func TestManyClientsCreateTheSameTopic(t *testing.T) {
	store := openStore(t, t.TempDir())
	results := make(chan int16)

	const clients = 50
	for i := 0; i < clients; i++ {
		go func() {
			code, _ := store.create("orders", 1, false)
			results <- code
		}()
	}

	succeeded := 0
	for i := 0; i < clients; i++ {
		if <-results == errorNone {
			succeeded++
		}
	}
	if succeeded != 1 {
		t.Errorf("%d clients were told they created the topic, want exactly 1", succeeded)
	}
}

// ---- on disk ----

func TestATopicIsAFolderWithOneFilePerPartition(t *testing.T) {
	dir := t.TempDir()
	store := openStore(t, dir)
	mustCreate(t, store, "orders", 2)

	for _, file := range []string{"0.log", "1.log"} {
		if _, err := os.Stat(filepath.Join(dir, "orders", file)); err != nil {
			t.Errorf("expected the file orders/%s: %v", file, err)
		}
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Errorf("the data folder holds %d entries, want only the topic's folder", len(entries))
	}
}

func TestTopicsAndMessagesSurviveARestart(t *testing.T) {
	dir := t.TempDir()
	store := openStore(t, dir)
	mustCreate(t, store, "orders", 3)
	mustCreate(t, store, "payments", 1)
	orders, _ := store.get("orders")
	appendMessages(t, orders.partitions[2], "a", "b")
	store.close()

	reopened := openStore(t, dir)

	all := reopened.all()
	if len(all) != 2 || all[0].name != "orders" || len(all[0].partitions) != 3 ||
		all[1].name != "payments" || len(all[1].partitions) != 1 {
		t.Fatalf("after the restart there are %d topics; want orders with 3 partitions and payments with 1", len(all))
	}
	if next := all[0].partitions[2].safeOffset; next != 2 {
		t.Errorf("partition 2 of orders would give the next message offset %d, want 2", next)
	}
	if next := all[0].partitions[0].safeOffset; next != 0 {
		t.Errorf("partition 0 of orders would give the next message offset %d, want 0", next)
	}
}

// Every other test skips the wait for the disk, to stay fast. This one keeps
// it on, the way the broker runs by default.
func TestStoringWhileWaitingForTheDisk(t *testing.T) {
	dir := t.TempDir()
	store, err := openTopicStore(dir, true)
	if err != nil {
		t.Fatalf("opening the topic store: %v", err)
	}
	mustCreate(t, store, "orders", 2)
	orders, _ := store.get("orders")
	if offset := appendMessages(t, orders.partitions[1], "a", "b"); offset != 0 {
		t.Errorf("the first batch got offset %d, want 0", offset)
	}
	store.close()

	reopened, err := openTopicStore(dir, true)
	if err != nil {
		t.Fatalf("opening the topic store again: %v", err)
	}
	defer reopened.close()
	orders, found := reopened.get("orders")
	if !found || orders.partitions[1].safeOffset != 2 {
		t.Errorf("after reopening, the topic or its 2 messages are missing")
	}
}

// The broker was stopped in the middle of creating a topic. Nobody was told
// that the topic exists, so after a restart it must not exist.
func TestAHalfCreatedTopicIsRemovedAtStartup(t *testing.T) {
	dir := t.TempDir()
	unfinished := filepath.Join(dir, "orders"+unfinishedSuffix)
	os.Mkdir(unfinished, 0o755)
	os.WriteFile(filepath.Join(unfinished, "0.log"), nil, 0o644)

	store := openStore(t, dir)

	if len(store.all()) != 0 {
		t.Errorf("the half-created topic was loaded as a topic")
	}
	if _, err := os.Stat(unfinished); !os.IsNotExist(err) {
		t.Errorf("the half-created topic's folder is still there")
	}
	mustCreate(t, store, "orders", 1) // and the name is free to use
}

// Files and folders that the broker did not create are left alone.
func TestOtherThingsInTheDataFolderAreIgnored(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("hello"), 0o644)
	os.Mkdir(filepath.Join(dir, "not a topic!"), 0o755)

	store := openStore(t, dir)

	if len(store.all()) != 0 {
		t.Errorf("got %d topics, want none", len(store.all()))
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 2 {
		t.Errorf("the data folder holds %d entries, want the same 2 as before", len(entries))
	}
}

// ---- names ----

func TestCheckTopicName(t *testing.T) {
	good := []string{"orders", "Orders.v2", "a_b-c", "0", strings.Repeat("a", 249)}
	for _, name := range good {
		if problem := checkTopicName(name); problem != "" {
			t.Errorf("%q should be allowed, but: %s", name, problem)
		}
	}

	bad := []string{"", ".", "..", "has space", "naïve", "a/b", "orders~creating", strings.Repeat("a", 250)}
	for _, name := range bad {
		if problem := checkTopicName(name); problem == "" {
			t.Errorf("%q should be refused", name)
		}
	}
}
