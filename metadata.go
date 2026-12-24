package main

import "math"

// Metadata is how a client learns the shape of the cluster: which brokers
// there are, which topics exist, and which broker to talk to for each
// partition of a topic. A client asks when it starts, and again whenever it
// suspects that its picture is out of date.
//
// The request has grown over the years, and we answer versions 4 to 13:
//
//	version 5   adds, for each partition, the replicas that are down
//	version 7   adds the leader epoch of each partition
//	version 8   adds what the client is allowed to do with a topic
//	version 9   is the first in the flexible format (see wire.go)
//	version 10  adds the ID of each topic (see topic_id.go)
//	version 12  lets a client ask for a topic by its ID
//	version 13  adds an error code for the request as a whole
//
// One function handles all of them, with an "if version >= ..." around each
// field that came later.

const apiKeyMetadata = 3

// With a single broker there is not much shape to describe: we are the only
// broker, and we are in charge of everything.
const (
	nodeID    int32 = 1        // our number in the cluster
	clusterID       = "acklog" // the name of the cluster

	// noLeaderEpoch goes where a response has room for a partition's leader
	// epoch. The leader epoch counts how often the leader of a partition has
	// changed, and clients use it to notice a change they missed. With one
	// broker the leader never changes, and we keep no such count: -1 means
	// "not known".
	noLeaderEpoch int32 = -1

	// operationsNotReported goes where a response could list what the client
	// is allowed to do with a topic or with the cluster. We have no such
	// rules, and this number is Kafka's way of saying that none are reported.
	operationsNotReported int32 = math.MinInt32
)

// wantedTopic is a topic that a Metadata request asks about: by name or, from
// version 12 on, by ID.
type wantedTopic struct {
	id   topicID
	name string
}

// topicAnswer is what a Metadata response says about one topic.
type topicAnswer struct {
	errorCode int16
	name      string
	id        topicID
	topic     *topic // nil when there is an error and so nothing more to say
}

func (s *Server) handleMetadata(header requestHeader, r *reader) ([]byte, error) {
	version := header.apiVersion

	// Which topics does the client want to know about?
	//
	//   no array at all    -> all of them
	//   an empty array     -> none: it only wants the list of brokers
	//   an array of topics -> just those
	count := r.arrayLength()
	wantsAllTopics := count == -1
	var wanted []wantedTopic
	for i := 0; i < count && r.err == nil; i++ {
		var want wantedTopic
		if version >= 10 {
			want.id = r.uuid()
		}
		want.name = r.string()
		r.skipTaggedFields()
		wanted = append(wanted, want)
	}
	r.bool() // "create these topics if they are missing": we never do that
	if version >= 8 && version <= 10 {
		r.bool() // "tell me what I may do with the cluster": see operationsNotReported
	}
	if version >= 8 {
		r.bool() // "tell me what I may do with each topic": the same
	}
	r.skipTaggedFields()
	if r.err != nil {
		return nil, r.err
	}

	var answers []topicAnswer
	if wantsAllTopics {
		for _, t := range s.topics.all() {
			answers = append(answers, topicAnswer{name: t.name, id: t.id, topic: t})
		}
	} else {
		answers = s.findTopics(version, wanted)
	}

	w := newResponse(header)
	w.int32(0) // throttle time: we never slow clients down

	// The brokers in the cluster. There is one: us.
	w.arrayLength(1)
	us := s.addresses[s.cluster.id-1]
	w.int32(nodeID)
	w.string(us.host)
	w.int32(us.port)
	w.nullableString("") // rack (where in the data centre the broker sits): not set
	w.noTaggedFields()

	w.nullableString(clusterID)
	w.int32(nodeID) // the controller, the broker that creates and deletes topics: us again

	w.arrayLength(len(answers))
	for _, answer := range answers {
		writeTopicMetadata(w, version, answer)
	}

	if version >= 8 && version <= 10 {
		w.int32(operationsNotReported) // what the client may do with the cluster
	}
	if version >= 13 {
		w.int16(errorNone) // an error for the request as a whole: none
	}
	w.noTaggedFields()
	return w.buf, nil
}

// findTopics looks up the topics that a client asked for, and says for each
// one what the response will tell about it.
func (s *Server) findTopics(version int16, wanted []wantedTopic) []topicAnswer {
	// Kafka's rule: as soon as a request names one topic by ID, only the IDs
	// count, and a topic that is named without one is left out of the answer.
	// Asking by ID is possible from version 12 on.
	askedByID := false
	for _, want := range wanted {
		if want.id != noTopicID && version >= 12 {
			askedByID = true
		}
	}

	var answers []topicAnswer
	for _, want := range wanted {
		hasID, hasName := want.id != noTopicID, want.name != ""
		switch {
		case hasID && version < 12, !hasID && !hasName && version >= 10:
			// Versions 10 and 11 have room for an ID but may not use it yet.
			// And from version 10 on the name can be left out, which only
			// makes sense together with an ID. Kafka turns down the whole
			// request for such a topic. We turn down the topic and answer
			// the others.
			answers = append(answers, topicAnswer{errorCode: errorInvalidRequest, name: want.name, id: want.id})

		case hasID:
			if t, found := s.topics.getByID(want.id); found {
				answers = append(answers, topicAnswer{name: t.name, id: t.id, topic: t})
			} else {
				answers = append(answers, topicAnswer{errorCode: errorUnknownTopicID, id: want.id})
			}

		case !askedByID:
			if t, found := s.topics.get(want.name); found {
				answers = append(answers, topicAnswer{name: t.name, id: t.id, topic: t})
			} else {
				answers = append(answers, topicAnswer{errorCode: errorUnknownTopicOrPartition, name: want.name})
			}
		}
	}
	return answers
}

// writeTopicMetadata describes one topic and each of its partitions.
func writeTopicMetadata(w *writer, version int16, answer topicAnswer) {
	w.int16(answer.errorCode)
	if version >= 12 {
		w.nullableString(answer.name) // there is no name for an ID that no topic has
	} else {
		w.string(answer.name)
	}
	if version >= 10 {
		w.uuid(answer.id)
	}
	w.bool(false) // not an internal topic (one that Kafka creates for its own use)

	var partitions []*partitionLog
	if answer.topic != nil {
		partitions = answer.topic.partitions
	}
	w.arrayLength(len(partitions))
	for partition := range partitions {
		w.int16(errorNone)
		w.int32(int32(partition))

		// The leader is the broker that clients must send this partition's
		// messages to and read them from.
		w.int32(nodeID)
		if version >= 7 {
			w.int32(noLeaderEpoch)
		}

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
		w.noTaggedFields()
	}

	if version >= 8 {
		w.int32(operationsNotReported) // what the client may do with the topic
	}
	w.noTaggedFields()
}
