package main

import "log"

// InitProducerId is the first thing a producer sends if it wants the broker
// to store each of its batches once, however often it has to send them. The
// broker answers with a producer ID, and the producer puts that ID and a
// sequence number in every batch. See producers.go for what the broker does
// with them.

const apiKeyInitProducerId = 22

func (s *Server) handleInitProducerId(header requestHeader, r *reader) ([]byte, error) {
	// A producer that wants transactions gives itself a name here, its
	// "transactional ID". A producer that only wants its batches numbered
	// leaves the name out, which shows as a length of -1.
	nameLength := r.int16()
	if nameLength > 0 {
		r.take(int(nameLength))
	}
	r.int32() // how long a transaction may stay open
	if r.err != nil {
		return nil, r.err
	}

	// Without an ID to give, the response carries -1 for the ID and the epoch.
	errorCode, producerID, epoch := errorNone, int64(-1), int16(-1)
	if nameLength >= 0 {
		errorCode = errorInvalidRequest // transactions are not supported
	} else if id, err := s.producerIDs.take(); err == errNotLeader {
		// It has led until a moment ago. This error makes clients try again
		// after a while.
		errorCode = errorCoordinatorLoadInProgress
	} else if err != nil {
		log.Printf("handing out a producer ID: %v", err)
		errorCode = errorKafkaStorage
	} else {
		// A new producer starts in epoch 0.
		producerID, epoch = id, 0
	}

	w := newResponse(header)
	w.int32(0) // throttle time
	w.int16(errorCode)
	w.int64(producerID)
	w.int16(epoch)
	return w.buf, nil
}
