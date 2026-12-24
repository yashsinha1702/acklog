package main

import (
	"errors"
	"log"
	"time"
)

// Fetch is how messages get out of the broker. A consumer names partitions
// and, for each, the offset it wants to read from. The response carries the
// record batches from that offset on, exactly as they are in the log file.
//
// A consumer that has read everything does not get an empty answer straight
// away. The broker holds the request until new messages arrive or a time limit
// set by the consumer runs out. Without that, a consumer with nothing to read
// would ask again and again as fast as it can.

const apiKeyFetch = 1

// The most bytes of messages one response carries, however many the consumer
// asks for. A consumer that wants more asks again.
const maxFetchBytes = 4 * 1024 * 1024

// fetchedTopic is the part of a Fetch request that is for one topic.
type fetchedTopic struct {
	name       string
	partitions []fetchedPartition
}

// fetchedPartition is one partition in a Fetch request and, once it has been
// looked at, what was found there.
type fetchedPartition struct {
	partition int32
	offset    int64 // the first offset the consumer wants
	maxBytes  int   // the most bytes it wants from this partition

	errorCode     int16
	highWatermark int64 // the offset that the next message to arrive will get
	batches       []byte
}

func (s *Server) handleFetch(header requestHeader, r *reader) ([]byte, error) {
	r.int32() // replica ID: only set by brokers that copy from each other
	maxWait := time.Duration(r.int32()) * time.Millisecond
	minBytes := int(r.int32())
	maxBytes := int(r.int32())
	r.int8() // isolation level: only matters when there are transactions

	var topics []fetchedTopic
	topicCount := r.arrayLength()
	for i := 0; i < topicCount && r.err == nil; i++ {
		t := fetchedTopic{name: r.string()}
		partitionCount := r.arrayLength()
		for j := 0; j < partitionCount && r.err == nil; j++ {
			p := fetchedPartition{partition: r.int32(), offset: r.int64()}
			if header.apiVersion >= 5 {
				r.int64() // log start offset: only set by brokers that copy from each other
			}
			p.maxBytes = int(r.int32())
			t.partitions = append(t.partitions, p)
		}
		topics = append(topics, t)
	}
	if r.err != nil {
		return nil, r.err
	}

	if err := s.readOrWait(topics, minBytes, maxBytes, maxWait); err != nil {
		return nil, err
	}

	w := newResponse(header)
	w.int32(0) // throttle time
	w.arrayLength(len(topics))
	for _, t := range topics {
		w.string(t.name)
		w.arrayLength(len(t.partitions))
		for _, p := range t.partitions {
			w.int32(p.partition)
			w.int16(p.errorCode)
			w.int64(p.highWatermark)

			// The last stable offset: how far a consumer may read if it only
			// wants messages from finished transactions. Without
			// transactions that is the same as the high watermark.
			w.int64(p.highWatermark)

			// Version 5 added the oldest offset the partition still holds.
			// Nothing is ever deleted yet, so that is 0.
			if header.apiVersion >= 5 {
				if p.errorCode == errorUnknownTopicOrPartition || p.errorCode == errorNotLeader {
					w.int64(-1)
				} else {
					w.int64(0)
				}
			}

			w.arrayLength(-1) // transactions that were called off: no list
			w.bytes(p.batches)
		}
	}
	return w.buf, nil
}

// readOrWait fills in the partitions of a Fetch request. If they hold fewer
// than minBytes of messages between them, it waits for more to arrive, but no
// longer than maxWait.
func (s *Server) readOrWait(topics []fetchedTopic, minBytes, maxBytes int, maxWait time.Duration) error {
	if maxWait > s.maxFetchWait {
		maxWait = s.maxFetchWait
	}
	timeIsUp := time.NewTimer(maxWait)
	defer timeIsUp.Stop()

	waitedLongEnough := false
	for {
		// Ask for the wake-ups before looking. If messages arrive between the
		// look and the wait, the wake-up has already happened and the wait
		// ends at once. The other way round, they could be missed.
		newMessages := s.newMessages.wait()
		_, leaderChanged := s.storage.journal.leads()

		found, somethingFailed := s.readPartitions(topics, maxBytes)
		if found >= minBytes || somethingFailed || waitedLongEnough {
			return nil
		}

		select {
		case <-newMessages:
			// look again
		case <-leaderChanged:
			// look again, and find that this is not the leader any more
		case <-timeIsUp.C:
			waitedLongEnough = true // look one last time, then answer
		case <-s.closing:
			return errors.New("the server is closing")
		}
	}
}

// readPartitions reads what every partition in a Fetch request holds from the
// offset the consumer asked for. It returns how many bytes of messages it
// found in total, and whether any partition had an error.
func (s *Server) readPartitions(topics []fetchedTopic, maxBytes int) (found int, somethingFailed bool) {
	// How many more bytes of messages this response may carry.
	room := min(maxBytes, maxFetchBytes)
	leads := s.leads()

	for i := range topics {
		t, topicExists := s.topics.get(topics[i].name)
		for j := range topics[i].partitions {
			p := &topics[i].partitions[j]
			p.errorCode, p.highWatermark, p.batches = errorNone, -1, nil

			if !leads {
				p.errorCode = errorNotLeader
				somethingFailed = true
				continue
			}
			if !topicExists || p.partition < 0 || int(p.partition) >= len(t.partitions) {
				p.errorCode = errorUnknownTopicOrPartition
				somethingFailed = true
				continue
			}
			partition := t.partitions[p.partition]

			if room <= 0 {
				// The response is full. This partition gets its turn when the
				// consumer asks again.
				p.highWatermark = partition.end()
				continue
			}

			// The first batch in a response is sent even if it is over the
			// limit. After that the limits are strict.
			batches, nextOffset, err := partition.read(p.offset, min(p.maxBytes, room), found == 0)
			p.highWatermark = nextOffset
			switch {
			case err == errOffsetOutOfRange:
				p.errorCode = errorOffsetOutOfRange
				somethingFailed = true
			case err != nil:
				log.Printf("reading %s partition %d: %v", topics[i].name, p.partition, err)
				p.errorCode = errorKafkaStorage
				somethingFailed = true
			default:
				p.batches = batches
				found += len(batches)
				room -= len(batches)
			}
		}
	}
	return found, somethingFailed
}
