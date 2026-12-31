package main

// What the brokers say to each other (the messages of raft.go), as bytes.
//
// A broker that has something to say to another one opens a connection to it,
// on the same port that clients use. The first thing that it sends looks like
// the request of a client. It is the hello:
//
//	bytes  what
//	2      the api key 10000, which Kafka does not use
//	2      the version of all this, now 3
//	4      a number that nobody looks at (Kafka's correlation ID)
//	...    a name, for whoever watches the network (a 2-byte length, then the text)
//	4      the ID of the broker that says hello
//	4      the ID of the broker that it wants to talk to
//	4      how many brokers there are
//
// After that the connection carries messages in this direction only, each with
// its length in front like everything else. When messages arrive, the other
// broker sends a single byte back, 1, but not more often than once per tick (see
// link in cluster.go). A message has:
//
//	4      checksum (CRC-32C) of the rest
//	1      which of the six kinds it is
//	8      the term of the broker that sends it
//	...    the fields of that kind, in the order in which they are in raft.go
//
// The changes in an append request are a list. Each has its term (8 bytes), and
// then the change itself (a 4-byte length, then the bytes). Their numbers are
// not sent: they follow from the change that the list comes after.

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	apiKeyHello  int16 = 10000
	helloVersion int16 = 3

	// maxBrokerFrameSize is how long a message can be. The changes in it have
	// maxAppend bytes in all at most, and then one more change (see nextAppend).
	maxBrokerFrameSize = maxAppend + maxCopiedBatch + 2*maxOtherFields
)

// The kinds of messages.
const (
	kindVoteRequest   int8 = 1
	kindVoteAnswer    int8 = 2
	kindAppendRequest int8 = 3
	kindAppendAnswer  int8 = 4
	kindDiskList      int8 = 5
	kindAreYouThere   int8 = 6
)

// areYouThere is the one message that is not in raft.go, because it has nothing to do with
// those rules. A link sends it now and then, to see whether something comes back (see link in
// cluster.go).
type areYouThere struct{}

var errDamagedMessage = errors.New("a message from another broker was damaged on the way")

// hello is how a broker begins to talk to another one.
type hello struct {
	from, to int32
	brokers  int32 // how many there are, as far as the one who says hello knows
}

func (h hello) bytes() []byte {
	var w writer
	w.int16(apiKeyHello)
	w.int16(helloVersion)
	w.int32(0)
	w.string(fmt.Sprintf("acklog broker %d", h.from))
	w.int32(h.from)
	w.int32(h.to)
	w.int32(h.brokers)
	return w.buf
}

// isHello says whether a request is not from a client, but from another broker.
func isHello(request []byte) bool {
	return len(request) >= 2 && int16(binary.BigEndian.Uint16(request)) == apiKeyHello
}

func readHello(r *reader) (hello, error) {
	r.int16() // the api key
	if version := r.int16(); version != helloVersion && r.err == nil {
		return hello{}, fmt.Errorf("another broker talks version %d, and this one talks version %d: all brokers need the same version of acklog", version, helloVersion)
	}
	r.int32()
	r.string()
	h := hello{from: r.int32(), to: r.int32(), brokers: r.int32()}
	return h, r.err
}

// messageFrame returns a message the way it is sent, with its length in front.
func messageFrame(m message) []byte {
	size := 64 // enough for everything but the changes
	if request, ok := m.body.(appendRequest); ok {
		for _, e := range request.entries {
			size += 12 + len(e.change)
		}
	}
	w := &writer{buf: make([]byte, 8, size)} // the length and the checksum are filled in below

	switch body := m.body.(type) {
	case voteRequest:
		w.int8(kindVoteRequest)
		w.int64(m.term)
		w.bool(body.trial)
		w.int64(body.lastNumber)
		w.int64(body.lastTerm)
	case voteAnswer:
		w.int8(kindVoteAnswer)
		w.int64(m.term)
		w.bool(body.trial)
		w.bool(body.yes)
	case appendRequest:
		w.int8(kindAppendRequest)
		w.int64(m.term)
		w.int64(body.after)
		w.int64(body.afterTerm)
		w.arrayLength(len(body.entries))
		for _, e := range body.entries {
			w.int64(e.term)
			w.bytes(e.change)
		}
		w.int64(body.committed)
		w.bool(body.tooFarBehind)
		w.int64(body.newcomer)
		w.int64(body.enough)
	case appendAnswer:
		w.int8(kindAppendAnswer)
		w.int64(m.term)
		w.bool(body.fits)
		w.int64(body.has)
		w.int64(body.newcomer)
	case diskList:
		w.int8(kindDiskList)
		w.int64(m.term)
		w.arrayLength(len(body.disks))
		for _, disk := range body.disks {
			w.int64(disk)
		}
	case areYouThere:
		w.int8(kindAreYouThere)
		w.int64(m.term)
	default:
		panic(fmt.Sprintf("there is no way to send a %T", m.body))
	}

	binary.BigEndian.PutUint32(w.buf[0:4], uint32(len(w.buf)-4))
	binary.BigEndian.PutUint32(w.buf[4:8], crc32.Checksum(w.buf[8:], crc32c))
	return w.buf
}

// readMessage reads a message, without its length. Who it is from and for is
// known from the hello.
func readMessage(frame []byte) (message, error) {
	r := &reader{buf: frame}
	if checksum := r.int32(); r.err != nil || uint32(checksum) != crc32.Checksum(r.buf, crc32c) {
		return message{}, errDamagedMessage
	}

	kind := r.int8()
	m := message{term: r.int64()}
	switch kind {
	case kindVoteRequest:
		m.body = voteRequest{trial: r.bool(), lastNumber: r.int64(), lastTerm: r.int64()}
	case kindVoteAnswer:
		m.body = voteAnswer{trial: r.bool(), yes: r.bool()}
	case kindAppendRequest:
		body := appendRequest{after: r.int64(), afterTerm: r.int64()}
		count := r.arrayLength()
		for i := 0; i < count && r.err == nil; i++ {
			e := entry{number: body.after + int64(i) + 1, term: r.int64(), change: r.bytes()}
			if len(e.change) == 0 {
				e.change = nil
			}
			body.entries = append(body.entries, e)
		}
		body.committed = r.int64()
		body.tooFarBehind = r.bool()
		body.newcomer = r.int64()
		body.enough = r.int64()
		m.body = body
	case kindAppendAnswer:
		m.body = appendAnswer{fits: r.bool(), has: r.int64(), newcomer: r.int64()}
	case kindDiskList:
		var body diskList
		count := r.arrayLength()
		for i := 0; i < count && r.err == nil; i++ {
			body.disks = append(body.disks, r.int64())
		}
		m.body = body
	case kindAreYouThere:
		m.body = areYouThere{}
	default:
		return message{}, fmt.Errorf("another broker sent a message of kind %d, which this version of acklog does not know", kind)
	}
	return m, r.err
}
