package main

import (
	"fmt"
	"sort"
	"sync"
)

const (
	maxTopicNameLength = 249  // Kafka's own limit
	defaultPartitions  = 1    // used when a client leaves the choice to us
	maxPartitions      = 1000 // our limit, so that one request cannot create millions
)

// topic is a named stream of messages. It is split into partitions, numbered
// from 0, so that several consumers can work through it side by side.
type topic struct {
	name       string
	partitions int32
}

// topicStore remembers which topics exist.
//
// Every connection runs in its own goroutine, so two clients can try to create
// the same topic at the same moment. The mutex makes them take turns: only the
// goroutine holding it may read or change the map.
//
// Topics are kept in memory for now, so they are gone when the broker stops.
type topicStore struct {
	mu     sync.Mutex
	topics map[string]topic
}

func newTopicStore() *topicStore {
	return &topicStore{topics: make(map[string]topic)}
}

// create adds a topic, unless one with that name already exists. With
// checkOnly set it does everything except add the topic.
//
// It returns a Kafka error code and a message for the client. The code is
// errorNone when all went well.
func (s *topicStore) create(t topic, checkOnly bool) (int16, string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.topics[t.name]; exists {
		return errorTopicAlreadyExists, fmt.Sprintf("topic %q already exists", t.name)
	}
	if !checkOnly {
		s.topics[t.name] = t
	}
	return errorNone, ""
}

// get looks a topic up by name.
func (s *topicStore) get(name string) (topic, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, found := s.topics[name]
	return t, found
}

// all returns every topic, sorted by name.
func (s *topicStore) all() []topic {
	s.mu.Lock()
	defer s.mu.Unlock()

	var list []topic
	for _, t := range s.topics {
		list = append(list, t)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].name < list[j].name })
	return list
}

// checkTopicName returns what is wrong with a topic name, or "" if it is fine.
// The rules are Kafka's.
func checkTopicName(name string) string {
	if name == "" {
		return "the topic name is empty"
	}
	if name == "." || name == ".." {
		return `the topic name cannot be "." or ".."`
	}
	if len(name) > maxTopicNameLength {
		return fmt.Sprintf("the topic name is longer than %d characters", maxTopicNameLength)
	}
	for _, c := range name {
		allowed := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-'
		if !allowed {
			return "the topic name may only contain letters, digits, '.', '_' and '-'"
		}
	}
	return ""
}
