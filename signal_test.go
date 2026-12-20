package main

import (
	"testing"
	"time"
)

func TestAnnounceWakesEveryoneWhoIsWaiting(t *testing.T) {
	s := newSignal()
	woken := make(chan bool)

	const waiters = 5
	for i := 0; i < waiters; i++ {
		waitingOn := s.wait()
		go func() {
			<-waitingOn
			woken <- true
		}()
	}

	s.announce()

	for i := 0; i < waiters; i++ {
		select {
		case <-woken:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of %d waiters woke up", i, waiters)
		}
	}
}

// Someone who starts waiting after an announcement waits for the next one.
func TestWaitingStartsAfreshAfterAnAnnouncement(t *testing.T) {
	s := newSignal()
	s.announce()

	select {
	case <-s.wait():
		t.Errorf("a wait that began after the announcement ended at once")
	case <-time.After(20 * time.Millisecond):
	}
}
