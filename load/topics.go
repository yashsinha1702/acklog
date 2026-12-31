package main

import (
	"net"
	"strconv"
)

// The formats of all requests in this program are described at https://kafka.apache.org/protocol.
// They are in versions that both acklog and Kafka 4 have.

const alreadyThere = 36 // an error code

// createTopic asks a broker to create a topic.
func createTopic(broker, name string, partitions int) error {
	r := newRequest(19, 4, false) // CreateTopics
	r.count(1)
	r.string(name)
	r.int32(int32(partitions))
	r.int16(-1)     // how many brokers have a copy: as many as usual
	r.count(0)      // which ones: we do not care
	r.count(0)      // no special settings
	r.int32(10_000) // how long it may take, in milliseconds
	r.int8(0)       // do it, and do not only say whether it would work
	a, err := askOnce(broker, r)
	if err != nil {
		return err
	}
	a.int32() // how long the broker has held us back, because we ask too much
	a.count()
	a.string()
	code := a.int16()
	if code == alreadyThere {
		return nil // nobody else takes this name, so we have asked before and got no answer
	}
	return a.check(code)
}

// topicInfo is what clients have to know about a topic.
type topicInfo struct {
	id      [16]byte
	leaders map[int32]string // for each partition the address of the broker that leads
}

// askAbout asks a broker about a topic.
func askAbout(broker, topic string) (topicInfo, error) {
	r := newRequest(3, 12, true) // Metadata
	r.count(1)
	r.raw(make([]byte, 16)) // no ID, we ask by name
	r.string(topic)
	r.noExtras()
	r.int8(0) // if it is not there, do not create it
	r.int8(0) // we do not want to know what we may do with it
	r.noExtras()
	a, err := askOnce(broker, r)
	if err != nil {
		return topicInfo{}, err
	}

	a.int32() // held back
	addresses := make(map[int32]string)
	for count := a.count(); count > 0; count-- {
		id, host, port := a.int32(), a.string(), a.int32()
		addresses[id] = net.JoinHostPort(host, strconv.Itoa(int(port)))
		a.string() // where the broker stands
		a.extras()
	}
	a.string() // the name of the cluster
	a.int32()  // the broker that creates topics

	about := topicInfo{leaders: make(map[int32]string)}
	a.count() // topics, but we have asked for one only
	code := a.int16()
	a.string()
	copy(about.id[:], a.raw(16))
	a.int8() // it is not one of Kafka's own
	for count := a.count(); count > 0; count-- {
		a.int16()
		partition, leader := a.int32(), a.int32()
		about.leaders[partition] = addresses[leader]
		a.int32() // how many leaders it has had
		for range 3 {
			a.raw(4 * a.count()) // the brokers that have a copy, whose copy is good, and that are down
		}
		a.extras()
	}
	return about, a.check(code)
}
