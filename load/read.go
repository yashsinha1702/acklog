package main

import "time"

// read is a consumer that reads one partition, from the first message on.
func (l *load) read(c *client) {
	defer c.hangUp()
	next := int64(0) // the offset of the next message
	for !isClosed(l.over) {
		messages, err := c.read(next)
		if err != nil {
			l.goesWrong(c, err)
			continue
		}
		if len(messages) > 0 {
			next = messages[len(messages)-1].offset + 1
		}
		l.arrived(messages)
	}
}

const (
	longestWait = 500 * time.Millisecond // how long a broker waits if there is no message
	mostBytes   = 4_000_000              // how much it may send at once
)

// read asks for the messages from an offset on. The client never asks for one in the middle of
// a batch, so it does not get any that it has already.
func (c *client) read(offset int64) ([]message, error) {
	r := newRequest(1, 4, false) // Fetch
	r.int32(-1)                  // we are no broker
	r.int32(int32(longestWait.Milliseconds()))
	r.int32(1) // answer as soon as there is something
	r.int32(mostBytes)
	r.int8(0) // no transactions
	r.count(1)
	r.string(c.topic)
	r.count(1)
	r.int32(c.partition)
	r.int64(offset)
	r.int32(mostBytes)
	a, err := c.ask(r)
	if err != nil {
		return nil, err
	}
	a.int32() // held back
	a.count()
	a.string()
	a.count()
	a.int32()
	code := a.int16()
	a.int64()             // where the partition ends
	a.int64()             // and where the first transaction begins that is not over
	a.raw(16 * a.count()) // transactions that were called off
	batches := a.raw(a.count())
	if err := a.check(code); err != nil {
		return nil, err
	}
	return messagesIn(batches)
}
