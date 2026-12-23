package main

import "sync"

// signal lets any number of goroutines wait for something to happen, and lets
// another goroutine tell all of them at once that it has.
//
// It is used in four places. Consumers that have read everything wait until
// a producer announces new messages. Whoever has written something to a file
// waits until a disk sync has finished, see makeSafe in log.go and in
// state_file.go. Members of a consumer group wait until a rebalance is decided,
// see groups.go. And consumers of a share group that found nothing to take
// wait until a locked message comes free, see share_sessions.go.
//
// The trick is a channel that is never sent on, only closed. Closing a channel
// wakes up everyone who is waiting on it, all at the same moment. A closed
// channel cannot be used again, so each announcement puts a fresh one in its
// place for the next round of waiting.
type signal struct {
	mu      sync.Mutex
	waiting chan struct{}
}

func newSignal() *signal {
	return &signal{waiting: make(chan struct{})}
}

// wait returns a channel that is closed at the next announcement.
func (s *signal) wait() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waiting
}

// announce wakes up everyone who is waiting.
func (s *signal) announce() {
	s.mu.Lock()
	defer s.mu.Unlock()
	close(s.waiting)
	s.waiting = make(chan struct{})
}
