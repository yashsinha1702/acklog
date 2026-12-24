package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// openStore opens the topic store of a data folder, together with everything
// else that is stored there.
func openStore(t *testing.T, dir string) *topicStore {
	t.Helper()
	return openTestStorage(t, dir, false).topics
}

// store adds a batch with the given messages to a partition, and returns the
// offset of the first one.
func store(t testing.TB, topics *topicStore, name string, partition int32, values ...string) int64 {
	t.Helper()
	found, ok := topics.get(name)
	if !ok {
		t.Fatalf("there is no topic %q", name)
	}
	offset, err := topics.addBatch(found, partition, makeBatch(values...)).wait()
	if err != nil {
		t.Fatalf("storing messages: %v", err)
	}
	return offset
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

	size := store.journal.files.size
	for _, checkOnly := range []bool{false, true} {
		if code, _ := store.create("orders", 1, checkOnly); code != errorTopicAlreadyExists {
			t.Errorf("checkOnly %v: got error %d, want %d (topic already exists)", checkOnly, code, errorTopicAlreadyExists)
		}
	}
	// Many programs ask for their topics every time they start. That leaves
	// nothing in the journal.
	if store.journal.files.size != size {
		t.Errorf("asking for a topic that exists added %d bytes to the journal", store.journal.files.size-size)
	}
}

func TestCheckOnlyDoesNotCreate(t *testing.T) {
	store := openStore(t, t.TempDir())
	before := store.journal.files.size

	code, _ := store.create("orders", 1, true)

	if code != errorNone {
		t.Errorf("got error %d, want none", code)
	}
	if _, found := store.get("orders"); found {
		t.Errorf("the topic was created even though we only asked for a check")
	}
	if size := store.journal.files.size; size != before {
		t.Errorf("a check left %d bytes in the journal", size-before)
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

// A topic is a folder, and the folder is made for the first message. Its name
// has the topic's ID in it.
func TestATopicIsAFolderWithAFileForEveryPartitionThatIsUsed(t *testing.T) {
	dir := t.TempDir()
	topics := openStore(t, dir)
	mustCreate(t, topics, "orders", 1000)
	orders, _ := topics.get("orders")

	folders := func() (names []string) {
		found, err := filepath.Glob(filepath.Join(dir, "orders*"))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range found {
			names = append(names, filepath.Base(path))
		}
		return names
	}
	if got := folders(); len(got) != 0 {
		t.Errorf("before the first message there is %v", got)
	}

	store(t, topics, "orders", 7, "a")
	store(t, topics, "orders", 999, "b")
	if got, want := folders(), "orders-"+orders.id.String(); len(got) != 1 || got[0] != want {
		t.Fatalf("the topic has the folders %v, want %s", got, want)
	}
	files, _ := os.ReadDir(filepath.Join(dir, orders.folder()))
	var names []string
	for _, file := range files {
		names = append(names, file.Name())
	}
	if got := strings.Join(names, " "); got != "7.log 999.log" {
		t.Errorf("the topic's folder holds %q, want 7.log and 999.log", got)
	}
}

// Kafka allows names of up to 249 characters. A file name can have 255, and
// the ID has to fit in as well.
func TestTopicsWithVeryLongNames(t *testing.T) {
	st := openTestStorage(t, t.TempDir(), false)
	one, other := strings.Repeat("a", 249), strings.Repeat("a", 248)+"b"
	mustCreate(t, st.topics, one, 1)
	mustCreate(t, st.topics, other, 1)
	store(t, st.topics, one, 0, "one")
	store(t, st.topics, other, 0, "of", "the", "other")
	if a, _ := st.topics.get(one); len(a.folder()) > 255 {
		t.Errorf("the name of the folder has %d characters", len(a.folder()))
	}

	st = restartedStorage(t, st)
	for name, want := range map[string]int64{one: 1, other: 3} {
		if found, ok := st.topics.get(name); !ok || found.partitions[0].end() != want {
			t.Errorf("after a restart the topic %s... is not there with its %d messages", name[240:], want)
		}
	}
}

// Files and folders that the broker did not create are left alone, even one
// with the name of a topic.
func TestOtherThingsInTheDataFolderAreIgnored(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("hello"), 0o644)
	os.WriteFile(filepath.Join(dir, "~journal-old"), []byte("hello"), 0o644)
	os.Mkdir(filepath.Join(dir, "orders"), 0o755)
	os.WriteFile(filepath.Join(dir, "orders", "my.log"), []byte("hello"), 0o644)

	lines := captureLog(t)
	topics := openStore(t, dir)
	if lines.String() != "" {
		t.Errorf("the broker logged %q, want nothing", lines)
	}
	if len(topics.all()) != 0 {
		t.Errorf("got %d topics, want none", len(topics.all()))
	}
	mustCreate(t, topics, "orders", 1)
	store(t, topics, "orders", 0, "a")

	for _, path := range []string{"notes.txt", "~journal-old", filepath.Join("orders", "my.log")} {
		if contents, err := os.ReadFile(filepath.Join(dir, path)); err != nil || string(contents) != "hello" {
			t.Errorf("%s holds %q now (error %v)", path, contents, err)
		}
	}
	if entries, _ := os.ReadDir(filepath.Join(dir, "orders")); len(entries) != 1 {
		t.Errorf("the broker put something into a folder that is not its own")
	}
}

// ---- IDs ----

func TestEveryTopicHasItsOwnID(t *testing.T) {
	topics := openStore(t, t.TempDir())
	mustCreate(t, topics, "orders", 2)
	mustCreate(t, topics, "payments", 1)
	orders, _ := topics.get("orders")
	payments, _ := topics.get("payments")

	if orders.id == noTopicID || payments.id == noTopicID || orders.id == payments.id {
		t.Fatalf("the topics have the IDs %s and %s, want two different IDs", orders.id, payments.id)
	}

	// A topic can be found by its ID.
	if found, ok := topics.getByID(payments.id); !ok || found != payments {
		t.Errorf("looking up the ID of payments did not return payments")
	}
	if _, ok := topics.getByID(newTopicID()); ok {
		t.Errorf("an ID that no topic has was found")
	}
	if _, ok := topics.getByID(noTopicID); ok {
		t.Errorf("the ID that means \"no ID\" was found")
	}

	// A topic that was only checked, not created, has no ID to find.
	topics.create("refunds", 1, true)
	if len(topics.byID) != 2 {
		t.Errorf("%d topics can be found by ID, want 2", len(topics.byID))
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

	bad := []string{"", ".", "..", "has space", "naïve", "a/b", "~orders", strings.Repeat("a", 250)}
	for _, name := range bad {
		if problem := checkTopicName(name); problem == "" {
			t.Errorf("%q should be refused", name)
		}
	}
}
