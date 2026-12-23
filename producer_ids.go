package main

// A producer that numbers its batches needs a producer ID that no other
// producer has or ever had. The partitions remember what each ID has sent,
// and they still know it after a restart (see producers.go). If an ID were
// handed out a second time, the first batch of its new owner could look like
// a batch that the old owner already stored, and it would be thrown away.
//
// The IDs are counted up from 0. The one thing to get right is that the count
// must not start from 0 again when the broker restarts. So it goes through the
// journal, like everything that has to be remembered (journal.go).
//
// A change for every new producer would be slow. Instead the broker reserves a
// thousand IDs at a time, and only that is a change. After a restart it
// reserves the next thousand. The IDs that it had reserved and not handed out
// yet are skipped. There are enough of them: with a thousand new producers
// every second they would last for nearly 300 million years.

import "sync"

// reservedAtOnce is how many producer IDs one change reserves.
const reservedAtOnce = 1000

// producerIDs hands out producer IDs.
type producerIDs struct {
	journal *journal

	mu   sync.Mutex
	next int64 // the ID that the next producer gets
	left int   // how many IDs are left of those that were reserved last

	// Every ID below this one is reserved. This is changed when a reservation
	// is carried out, and only the journal's goroutine uses it.
	reserved int64
}

// take returns a producer ID that was never handed out before.
func (ids *producerIDs) take() (int64, error) {
	ids.mu.Lock()
	defer ids.mu.Unlock()

	if ids.left == 0 {
		first, err := ids.journal.add([]byte{byte(changeProducerIDs)}).wait()
		if err != nil {
			return 0, err
		}
		ids.next, ids.left = first, reservedAtOnce
	}
	id := ids.next
	ids.next++
	ids.left--
	return id, nil
}

// carryOut reserves more IDs. What comes of it is the first of them.
func (ids *producerIDs) carryOut() outcome {
	first := ids.reserved
	ids.reserved += reservedAtOnce
	return outcome{number: first}
}

// writeTo writes the count into a checkpoint: 8 bytes.
func (ids *producerIDs) writeTo(fields *writer) {
	fields.int64(ids.reserved)
}

// readFrom reads the count back from a checkpoint.
func (ids *producerIDs) readFrom(fields *reader) {
	ids.reserved = fields.int64()
}
