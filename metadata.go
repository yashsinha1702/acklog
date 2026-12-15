package main

// Metadata is how a client learns the shape of the cluster: which brokers
// there are, which topics exist, and which broker to talk to for each
// partition of a topic. A client asks when it starts, and again whenever it
// suspects that its picture is out of date.

const apiKeyMetadata = 3

// With a single broker there is not much shape to describe: we are the only
// broker, and we are in charge of everything.
const (
	nodeID    int32 = 1        // our number in the cluster
	clusterID       = "acklog" // the name of the cluster
)

func (s *Server) handleMetadata(header requestHeader, r *reader) ([]byte, error) {
	// Which topics does the client want to know about?
	//
	//   no array at all  -> all of them
	//   an empty array   -> none: it only wants the list of brokers
	//   an array of names -> just those
	count := r.arrayLength()
	wantsAllTopics := count == -1
	var names []string
	for i := 0; i < count && r.err == nil; i++ {
		names = append(names, r.string())
	}
	r.bool() // "create these topics if they are missing": we never do that
	if r.err != nil {
		return nil, r.err
	}

	var w writer
	w.int32(header.correlationID)
	w.int32(0) // throttle time: we never slow clients down

	// The brokers in the cluster. There is one: us.
	w.arrayLength(1)
	w.int32(nodeID)
	w.string(s.host)
	w.int32(s.port)
	w.nullableString("") // rack (where in the data centre the broker sits): not set

	w.nullableString(clusterID)
	w.int32(nodeID) // the controller, the broker that creates and deletes topics: us again

	if wantsAllTopics {
		topics := s.topics.all()
		w.arrayLength(len(topics))
		for _, t := range topics {
			writeTopicMetadata(&w, header.apiVersion, t)
		}
	} else {
		w.arrayLength(len(names))
		for _, name := range names {
			t, found := s.topics.get(name)
			if !found {
				w.int16(errorUnknownTopicOrPartition)
				w.string(name)
				w.bool(false)    // not an internal topic
				w.arrayLength(0) // no partitions
				continue
			}
			writeTopicMetadata(&w, header.apiVersion, t)
		}
	}

	return w.buf, nil
}

// writeTopicMetadata describes one topic and each of its partitions.
func writeTopicMetadata(w *writer, version int16, t topic) {
	w.int16(errorNone)
	w.string(t.name)
	w.bool(false) // not an internal topic (one that Kafka creates for its own use)

	w.arrayLength(int(t.partitions))
	for partition := int32(0); partition < t.partitions; partition++ {
		w.int16(errorNone)
		w.int32(partition)

		// The leader is the broker that clients must send this partition's
		// messages to and read them from.
		w.int32(nodeID)

		// The replicas are all brokers that hold a copy of the partition.
		w.arrayLength(1)
		w.int32(nodeID)

		// The in-sync replicas are those whose copy is up to date.
		w.arrayLength(1)
		w.int32(nodeID)

		// Version 5 added the replicas that are currently down. None.
		if version >= 5 {
			w.arrayLength(0)
		}
	}
}
