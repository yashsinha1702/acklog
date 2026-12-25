package main

// ListOffsets answers a consumer's question "where does this partition start,
// and where does it end?". A consumer asks when it does not know which offset
// to read from: when it starts for the first time, or when the offset it had
// turns out not to exist.

const apiKeyListOffsets = 2

// A client asks for an offset by time. These two values are not times: they
// ask for the two ends of the partition.
const (
	latestOffset   int64 = -1 // the offset that the next message will get
	earliestOffset int64 = -2 // the oldest offset the partition still holds
)

func (s *Server) handleListOffsets(header requestHeader, r *reader) ([]byte, error) {
	r.int32() // replica ID: only set by brokers that copy from each other
	r.int8()  // isolation level: only matters when there are transactions

	type askedPartition struct {
		partition int32
		time      int64
	}
	type askedTopic struct {
		name       string
		partitions []askedPartition
	}
	var topics []askedTopic

	topicCount := r.arrayLength()
	for i := 0; i < topicCount && r.err == nil; i++ {
		t := askedTopic{name: r.string()}
		partitionCount := r.arrayLength()
		for j := 0; j < partitionCount && r.err == nil; j++ {
			t.partitions = append(t.partitions, askedPartition{partition: r.int32(), time: r.int64()})
		}
		topics = append(topics, t)
	}
	if r.err != nil {
		return nil, r.err
	}

	leads := s.stillLeads()
	w := newResponse(header)
	w.int32(0) // throttle time
	w.arrayLength(len(topics))
	for _, t := range topics {
		w.string(t.name)
		w.arrayLength(len(t.partitions))
		for _, p := range t.partitions {
			errorCode, offset := errorNotLeader, int64(-1)
			if leads {
				errorCode, offset = s.offsetFor(t.name, p.partition, p.time)
			}
			w.int32(p.partition)
			w.int16(errorCode)
			w.int64(-1) // the time of the message at that offset: not known
			w.int64(offset)
		}
	}
	return w.buf, nil
}

// offsetFor returns the offset a client asked for, with a Kafka error code.
func (s *Server) offsetFor(topicName string, partition int32, time int64) (int16, int64) {
	t, found := s.topics.get(topicName)
	if !found || partition < 0 || int(partition) >= len(t.partitions) {
		return errorUnknownTopicOrPartition, -1
	}

	switch time {
	case latestOffset:
		return errorNone, t.partitions[partition].end()
	case earliestOffset:
		return errorNone, 0 // nothing is ever deleted yet, so every partition starts at 0
	default:
		// A real time: "the first message written at or after this moment".
		// Answering that means looking inside the batches, which the broker
		// does not do. Kafka has this error for logs that cannot be searched
		// by time.
		return errorUnsupportedForMessageFormat, -1
	}
}
