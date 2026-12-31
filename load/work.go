package main

import "time"

// worker is a consumer that belongs to a share group. The group is a queue: every worker takes
// the next messages that nobody else has, and says when it is done with them.
type worker struct {
	*client
	group, name string
	partitions  int
}

// taken is a row of messages that a worker has got, and that nobody else gets in the meantime.
type taken struct {
	partition   int32
	first, last int64 // offsets
}

// These numbers have a meaning of their own. All others only count how many requests there were.
const (
	joining = 0  // with this one a worker comes into the group
	leaving = -1 // and with this one it goes
	opening = 0  // its first request for messages
	closing = -1 // and the last one
)

// work is what a worker does. If a broker lets it down, it begins anew with the one that leads
// then.
func (l *load) work(w *worker) {
	defer w.hangUp()
	for !isClosed(l.over) {
		if err := l.workUntilLetDown(w); err != nil {
			l.goesWrong(w.client, err)
		}
	}
}

func (l *load) workUntilLetDown(w *worker) error {
	member, err := w.heartbeat(joining)
	if err != nil {
		return err
	}
	lastHeartbeat := time.Now()
	var has []taken
	for number := int32(opening); ; number++ {
		if isClosed(l.over) && number != opening {
			if _, _, err := w.take(closing, has); err != nil {
				return err
			}
			_, err := w.heartbeat(leaving)
			return err
		}
		if time.Since(lastHeartbeat) > 3*time.Second {
			if member, err = w.heartbeat(member); err != nil {
				return err
			}
			lastHeartbeat = time.Now()
		}
		// The worker needs no time for its work. So it can say at once that it is done
		// with the messages that it has, and ask for the next ones.
		var messages []message
		if messages, has, err = w.take(number, has); err != nil {
			return err
		}
		l.arrived(messages)
	}
}

// heartbeat says that the worker is there. The answer has the number for the next time.
func (w *worker) heartbeat(number int32) (int32, error) {
	r := newRequest(76, 1, true) // ShareGroupHeartbeat
	r.string(w.group)
	r.string(w.name)
	r.int32(number)
	r.noString() // where it stands
	if number == joining {
		r.count(1)
		r.string(w.topic)
	} else {
		r.count(-1) // the topics are the same as before
	}
	r.noExtras()
	a, err := w.ask(r)
	if err != nil {
		return 0, err
	}
	a.int32() // held back
	code := a.int16()
	a.string() // the same in words
	a.string() // the name of the worker
	return a.int32(), a.check(code)
}

// take asks for messages, and says that the worker is done with those that it has. It returns
// the new messages, and where they are.
func (w *worker) take(number int32, done []taken) (messages []message, has []taken, err error) {
	r := newRequest(78, 1, true) // ShareFetch
	r.string(w.group)
	r.string(w.name)
	r.int32(number)
	r.int32(int32(longestWait.Milliseconds()))
	r.int32(1) // answer as soon as there is something
	r.int32(mostBytes)
	r.int32(500) // at most this many messages, as in Kafka's own client
	r.int32(500)
	r.count(1)
	r.raw(w.topicID[:])
	r.count(w.partitions)
	for partition := range int32(w.partitions) {
		r.int32(partition)
		here := ofPartition(done, partition)
		r.count(len(here))
		for _, row := range here {
			r.int64(row.first)
			r.int64(row.last)
			r.count(1)
			r.int8(1) // "done"
			r.noExtras()
		}
		r.noExtras()
	}
	r.noExtras()
	r.count(0) // no partitions to forget
	r.noExtras()
	a, err := w.ask(r)
	if err != nil {
		return nil, nil, err
	}

	a.int32() // held back
	code := a.int16()
	a.string()
	a.int32() // how long nobody else gets the messages
	if err := a.check(code); err != nil {
		return nil, nil, err
	}
	for topics := a.count(); topics > 0; topics-- {
		a.raw(16)
		for count := a.count(); count > 0; count-- {
			partition, code := a.int32(), a.int16()
			a.string()
			a.int16() // whether it believes what the worker has done; if not, they come again
			a.string()
			a.raw(8) // who leads instead
			a.extras()
			batches := a.raw(a.count())
			var rows []taken
			for left := a.count(); left > 0; left-- {
				rows = append(rows, taken{partition, a.int64(), a.int64()})
				a.int16() // how many workers have had them
				a.extras()
			}
			a.extras()
			if err := a.check(code); err != nil {
				return nil, nil, err
			}
			found, err := messagesIn(batches)
			if err != nil {
				return nil, nil, err
			}
			messages, has = append(messages, inRows(found, rows)...), append(has, rows...)
		}
		a.extras()
	}
	return messages, has, a.err
}

func ofPartition(all []taken, partition int32) (here []taken) {
	for _, row := range all {
		if row.partition == partition {
			here = append(here, row)
		}
	}
	return here
}

// inRows returns the messages that are in one of the rows. The brokers only send whole
// batches, so there can be messages in them that are for another worker.
func inRows(messages []message, rows []taken) (ours []message) {
	for _, m := range messages {
		for _, row := range rows {
			if row.first <= m.offset && m.offset <= row.last {
				ours = append(ours, m)
			}
		}
	}
	return ours
}
