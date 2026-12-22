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

func TestATopicIsAFolderWithItsIDAndOneFilePerPartition(t *testing.T) {
	dir := t.TempDir()
	store := openStore(t, dir)
	mustCreate(t, store, "orders", 2)

	files, _ := os.ReadDir(filepath.Join(dir, "orders"))
	var names []string
	for _, file := range files {
		names = append(names, file.Name())
	}
	if got := strings.Join(names, " "); got != "0.log 1.log id" {
		t.Errorf("the topic's folder holds %q, want 0.log, 1.log and id", got)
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

// ---- IDs ----

// idInFile returns what the ID file of a topic holds.
func idInFile(t *testing.T, dir, topic string) string {
	t.Helper()
	contents, err := os.ReadFile(filepath.Join(dir, topic, topicIDFile))
	if err != nil {
		t.Fatalf("reading the ID file: %v", err)
	}
	return string(contents)
}

func TestEveryTopicHasItsOwnID(t *testing.T) {
	dir := t.TempDir()
	store := openStore(t, dir)
	mustCreate(t, store, "orders", 2)
	mustCreate(t, store, "payments", 1)
	orders, _ := store.get("orders")
	payments, _ := store.get("payments")

	if orders.id == noTopicID || payments.id == noTopicID || orders.id == payments.id {
		t.Fatalf("the topics have the IDs %s and %s, want two different IDs", orders.id, payments.id)
	}
	if got, want := idInFile(t, dir, "orders"), orders.id.String()+"\n"; got != want {
		t.Errorf("the ID file of orders holds %q, want %q", got, want)
	}

	// A topic can be found by its ID.
	if found, ok := store.getByID(payments.id); !ok || found != payments {
		t.Errorf("looking up the ID of payments did not return payments")
	}
	if _, ok := store.getByID(newTopicID()); ok {
		t.Errorf("an ID that no topic has was found")
	}
	if _, ok := store.getByID(noTopicID); ok {
		t.Errorf("the ID that means \"no ID\" was found")
	}

	// A topic that was only checked, not created, has no ID to find.
	store.create("refunds", 1, true)
	if len(store.byID) != 2 {
		t.Errorf("%d topics can be found by ID, want 2", len(store.byID))
	}
}

func TestATopicKeepsItsIDAcrossRestarts(t *testing.T) {
	for _, syncWrites := range []bool{false, true} {
		dir := t.TempDir()
		store, err := openTopicStore(dir, syncWrites)
		if err != nil {
			t.Fatalf("opening the topic store: %v", err)
		}
		mustCreate(t, store, "orders", 1)
		orders, _ := store.get("orders")
		id := orders.id
		store.close()

		for restart := 1; restart <= 2; restart++ {
			reopened, err := openTopicStore(dir, syncWrites)
			if err != nil {
				t.Fatalf("opening the topic store again: %v", err)
			}
			orders, _ := reopened.get("orders")
			if orders.id != id {
				t.Errorf("after restart %d the topic has the ID %s, want %s as before", restart, orders.id, id)
			}
			if found, ok := reopened.getByID(id); !ok || found != orders {
				t.Errorf("after restart %d the topic cannot be found by its ID", restart)
			}
			reopened.close()
		}
		if _, err := os.Stat(filepath.Join(dir, "orders", topicIDFile+unfinishedSuffix)); err == nil {
			t.Errorf("the unfinished ID file was left behind")
		}
	}
}

// A topic that was created before topics had IDs has no ID file. It gets an ID
// the first time the broker starts, and keeps that one.
func TestATopicFromBeforeIDsIsGivenOne(t *testing.T) {
	for _, syncWrites := range []bool{false, true} {
		dir := t.TempDir()
		os.Mkdir(filepath.Join(dir, "orders"), 0o755)
		os.WriteFile(filepath.Join(dir, "orders", "0.log"), nil, 0o644)

		store, err := openTopicStore(dir, syncWrites)
		if err != nil {
			t.Fatalf("opening the topic store: %v", err)
		}
		orders, found := store.get("orders")
		if !found || orders.id == noTopicID {
			t.Fatalf("the old topic was not loaded, or has no ID")
		}
		id := orders.id
		if got := idInFile(t, dir, "orders"); got != id.String()+"\n" {
			t.Errorf("the ID file holds %q, want %q", got, id.String()+"\n")
		}
		if found, ok := store.getByID(id); !ok || found != orders {
			t.Errorf("the old topic cannot be found by its new ID")
		}
		store.close()

		reopened, err := openTopicStore(dir, syncWrites)
		if err != nil {
			t.Fatalf("opening the topic store again: %v", err)
		}
		if orders, _ := reopened.get("orders"); orders.id != id {
			t.Errorf("after a restart the topic has the ID %s, want %s as before", orders.id, id)
		}
		reopened.close()
	}
}

// The broker stopped while it was writing an old topic's first ID file. The
// unfinished file must not count as the ID.
func TestAnUnfinishedIDFileIsNotUsed(t *testing.T) {
	dir := t.TempDir()
	os.Mkdir(filepath.Join(dir, "orders"), 0o755)
	os.WriteFile(filepath.Join(dir, "orders", "0.log"), nil, 0o644)
	os.WriteFile(filepath.Join(dir, "orders", topicIDFile+unfinishedSuffix), []byte("AAECAwQF"), 0o644)

	store := openStore(t, dir)

	orders, found := store.get("orders")
	if !found || len(orders.partitions) != 1 {
		t.Fatalf("the topic was not loaded with its 1 partition")
	}
	if got := idInFile(t, dir, "orders"); got != orders.id.String()+"\n" {
		t.Errorf("the ID file holds %q, want the topic's ID %q", got, orders.id)
	}
}

// If the ID of an old topic cannot be written to its folder, the broker must
// not go on with an ID that it will have forgotten after the next restart.
func TestAnIDThatCannotBeStoredStopsTheBroker(t *testing.T) {
	for _, syncWrites := range []bool{false, true} {
		dir := t.TempDir()
		os.Mkdir(filepath.Join(dir, "orders"), 0o755)
		os.WriteFile(filepath.Join(dir, "orders", "0.log"), nil, 0o644)

		// Something is in the way: a folder has the name of the file that
		// the ID is written to first.
		os.Mkdir(filepath.Join(dir, "orders", topicIDFile+unfinishedSuffix), 0o755)

		store, err := openTopicStore(dir, syncWrites)
		if err == nil {
			store.close()
			t.Errorf("syncWrites %v: the broker started with an ID that it could not store", syncWrites)
			continue
		}
		if !strings.Contains(err.Error(), "orders") {
			t.Errorf("syncWrites %v: the error %q does not name the topic", syncWrites, err)
		}
	}
}

// The same goes for the last step, giving the file its final name. Here a
// folder that is not empty already has that name.
func TestStoringAnIDReportsThatItFailed(t *testing.T) {
	for _, syncWrites := range []bool{false, true} {
		dir := t.TempDir()
		store, err := openTopicStore(dir, syncWrites)
		if err != nil {
			t.Fatalf("opening the topic store: %v", err)
		}
		defer store.close()
		os.MkdirAll(filepath.Join(dir, topicIDFile, "in the way"), 0o755)

		if err := store.storeID(dir, newTopicID()); err == nil {
			t.Errorf("syncWrites %v: storing the ID failed, and nothing was reported", syncWrites)
		}
	}
}

// An ID file that is there but cannot be read is not the same as no ID file.
// The topic has an ID, and giving it a new one would turn it into another
// topic. Here the file cannot be read because it is a link to itself.
func TestAnIDFileThatCannotBeReadStopsTheBroker(t *testing.T) {
	dir := t.TempDir()
	os.Mkdir(filepath.Join(dir, "orders"), 0o755)
	os.WriteFile(filepath.Join(dir, "orders", "0.log"), nil, 0o644)
	path := filepath.Join(dir, "orders", topicIDFile)
	if err := os.Symlink(topicIDFile, path); err != nil {
		t.Skipf("this system does not let the test make a link: %v", err)
	}

	store, err := openTopicStore(dir, false)
	if err == nil {
		store.close()
		t.Fatalf("the broker started, though the ID file could not be read")
	}
	if strings.Contains(err.Error(), "delete the file") {
		t.Errorf("the error %q advises deleting a file that may well hold the topic's ID", err)
	}
	if target, err := os.Readlink(path); err != nil || target != topicIDFile {
		t.Errorf("the ID file that could not be read was replaced")
	}
}

// A person may have put the ID file there by hand. Spaces around the ID and
// the line ends of another system do not matter.
func TestAnIDFileWrittenByHandIsRead(t *testing.T) {
	dir := t.TempDir()
	store := openStore(t, dir)
	mustCreate(t, store, "orders", 1)
	store.close()
	os.WriteFile(filepath.Join(dir, "orders", topicIDFile), []byte("  AAECAwQFBgcICQoLDA0ODw \r\n"), 0o644)

	reopened := openStore(t, dir)
	orders, _ := reopened.get("orders")
	if want := (topicID{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}); orders.id != want {
		t.Errorf("the topic has the ID %s, want %s from the file", orders.id, want)
	}
}

// An ID file that does not hold an ID is not replaced by a new ID: for every
// client that knows the old ID, that would be a different topic.
func TestADamagedIDFileStopsTheBroker(t *testing.T) {
	for _, contents := range []string{"", "\n", "orders", "AAECAwQFBgcICQoLDA0ODw extra", "AAAAAAAAAAAAAAAAAAAAAA\n"} {
		dir := t.TempDir()
		store := openStore(t, dir)
		mustCreate(t, store, "orders", 1)
		store.close()
		path := filepath.Join(dir, "orders", topicIDFile)
		os.WriteFile(path, []byte(contents), 0o644)

		reopened, err := openTopicStore(dir, false)
		if err == nil {
			reopened.close()
			t.Errorf("an ID file holding %q was accepted", contents)
			continue
		}
		if !strings.Contains(err.Error(), path) {
			t.Errorf("the error %q does not name the file %s", err, path)
		}
		if got := idInFile(t, dir, "orders"); got != contents {
			t.Errorf("the damaged file was changed to %q", got)
		}
	}
}

// Somebody copied a topic's folder, ID file and all.
func TestTwoTopicsWithOneIDStopTheBroker(t *testing.T) {
	dir := t.TempDir()
	store := openStore(t, dir)
	mustCreate(t, store, "orders", 1)
	mustCreate(t, store, "payments", 1)
	orders, _ := store.get("orders")
	store.close()
	os.WriteFile(filepath.Join(dir, "payments", topicIDFile), []byte(orders.id.String()+"\n"), 0o644)

	reopened, err := openTopicStore(dir, false)
	if err == nil {
		reopened.close()
		t.Fatalf("two topics with the same ID were accepted")
	}
	if !strings.Contains(err.Error(), "orders") || !strings.Contains(err.Error(), "payments") {
		t.Errorf("the error %q does not name both topics", err)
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
