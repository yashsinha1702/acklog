package main

import (
	"strings"
	"testing"
)

func TestCreateAndFindTopics(t *testing.T) {
	store := newTopicStore()

	for _, name := range []string{"payments", "orders"} {
		if code, message := store.create(topic{name: name, partitions: 3}, false); code != errorNone {
			t.Fatalf("creating %q: error %d (%s)", name, code, message)
		}
	}

	found, ok := store.get("orders")
	if !ok || found.partitions != 3 {
		t.Errorf("get(orders) = %+v, %v; want a topic with 3 partitions", found, ok)
	}
	if _, ok := store.get("missing"); ok {
		t.Errorf("get(missing) found a topic that was never created")
	}

	all := store.all()
	if len(all) != 2 || all[0].name != "orders" || all[1].name != "payments" {
		t.Errorf("all() = %+v; want orders then payments", all)
	}
}

func TestCreateTopicTwice(t *testing.T) {
	store := newTopicStore()
	store.create(topic{name: "orders", partitions: 1}, false)

	code, _ := store.create(topic{name: "orders", partitions: 1}, false)

	if code != errorTopicAlreadyExists {
		t.Errorf("got error %d, want %d (topic already exists)", code, errorTopicAlreadyExists)
	}
}

func TestCheckOnlyDoesNotCreate(t *testing.T) {
	store := newTopicStore()

	code, _ := store.create(topic{name: "orders", partitions: 1}, true)

	if code != errorNone {
		t.Errorf("got error %d, want none", code)
	}
	if _, found := store.get("orders"); found {
		t.Errorf("the topic was created even though we only asked for a check")
	}
}

// Fifty clients ask for the same topic at the same moment. Exactly one of them
// may be told it created the topic. Run with "go test -race" to also catch
// unsafe access to the map.
func TestManyClientsCreateTheSameTopic(t *testing.T) {
	store := newTopicStore()
	results := make(chan int16)

	const clients = 50
	for i := 0; i < clients; i++ {
		go func() {
			code, _ := store.create(topic{name: "orders", partitions: 1}, false)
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

func TestCheckTopicName(t *testing.T) {
	good := []string{"orders", "Orders.v2", "a_b-c", "0", strings.Repeat("a", 249)}
	for _, name := range good {
		if problem := checkTopicName(name); problem != "" {
			t.Errorf("%q should be allowed, but: %s", name, problem)
		}
	}

	bad := []string{"", ".", "..", "has space", "naïve", "a/b", strings.Repeat("a", 250)}
	for _, name := range bad {
		if problem := checkTopicName(name); problem == "" {
			t.Errorf("%q should be refused", name)
		}
	}
}
