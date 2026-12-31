package main

import "time"

// sender is a client that sends messages. It is known before the run when each of them is
// due, and then the client sends it. But if it is still waiting for an answer at that time,
// the message has to wait, too. When the answer is there, everything that is due by then goes
// with one request. (Real clients do nearly the same. They can have several requests under way
// before they begin to gather messages.)
type sender struct {
	*client
	l          *load
	first      int64 // the number of its first message; after that every l.clients-th is its own
	producerID int64
}

func (s *sender) run() {
	l := s.l
	sent := int32(0)          // how many messages
	awake := time.Duration(0) // when it has woken up for the last time
	for next := s.first; ; {
		last := l.messages.Load() // that gets less if somebody stops the program
		if next >= last {
			return
		}
		if due := l.due(next); due > l.clock() {
			time.Sleep(due - l.clock())
			awake = l.clock()
			l.wokeUp(awake - due)
			continue
		}

		b, now := &batch{}, l.clock()
		for ; next < last && l.due(next) <= now && !b.isFull(); next += int64(l.clients) {
			// The clock of a message begins to run when it is due. There is one exception.
			// A program that sleeps wakes up too late, by up to a millisecond. That is more
			// than a broker needs for a message, and it is not the broker's fault. So what
			// was due while the client slept counts from when it was awake.
			b.add(message{number: next, begin: max(l.due(next), awake)}, l.rest)
		}
		if !s.sendUntilStored(b, sent) {
			return
		}
		sent += int32(len(b.messages))
	}
}

// sendUntilStored sends a batch until a broker says that it is stored. It may have to send it
// several times, but the broker recognizes it, and stores it once. sendUntilStored returns
// false when it has to give up.
func (s *sender) sendUntilStored(b *batch, sentBefore int32) bool {
	l, sent := s.l, s.l.clock()
	bytes := b.complete(s.producerID, sentBefore)
	for l.clock() < l.giveUp {
		err := s.store(bytes)
		if err == nil {
			l.isStored(b, sent)
			return true
		}
		l.goesWrong(s.client, err)
	}
	return false
}

// store sends a batch once.
func (s *sender) store(batch []byte) error {
	r := newRequest(0, 7, false) // Produce
	r.noString()                 // no transaction
	r.int16(-1)                  // answer when enough brokers have it
	r.int32(30_000)              // how long that may take, in milliseconds
	r.count(1)
	r.string(s.topic)
	r.count(1)
	r.int32(s.partition)
	r.count(len(batch))
	r.raw(batch)
	a, err := s.ask(r)
	if err != nil {
		return err
	}
	a.count()
	a.string()
	a.count()
	a.int32()
	return a.check(a.int16())
}

// askForProducerID gets the number by which the brokers recognize this client.
func (s *sender) askForProducerID() error {
	r := newRequest(22, 1, false) // InitProducerId
	r.noString()                  // no transactions
	r.int32(0)
	a, err := s.ask(r)
	if err != nil {
		return err
	}
	a.int32() // held back
	code := a.int16()
	s.producerID = a.int64()
	return a.check(code)
}
