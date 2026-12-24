package main

import (
	"math"
	"slices"
)

// Metadata is how a client learns the shape of the cluster: which brokers
// there are, which topics exist, and which broker to talk to for each
// partition of a topic. A client asks when it starts, and again whenever it
// suspects that its picture is out of date.
//
// A broker that does not lead passes this question on (leader.go). So whoever
// answers it is the leader.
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

const (
	clusterID = "acklog" // the name of the cluster

	// noLeaderEpoch goes where a response has room for a partition's leader
	// epoch. The leader epoch counts how often the leader of a partition has
	// changed, and clients can use it to notice a change that they missed. We
	// do not tell them: -1 means "not known".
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

// whoLeads is what a Metadata response says about the brokers behind a
// partition. Here that is the same for every partition of every topic, because
// one broker leads for all of them, and all brokers have a copy of everything.
type whoLeads struct {
	leader   int32   // the broker that clients send messages to and read them from
	replicas []int32 // the brokers that have a copy
	inSync   []int32 // those whose copy is up to date, or nearly so
	offline  []int32 // those that are down
}

// whoLeads returns what to say about the brokers. This broker leads, or it
// would have passed the question on.
func (s *Server) whoLeads() whoLeads {
	up, inSync := s.storage.journal.brokers()
	offline := slices.DeleteFunc(s.cluster.everyone(), func(id int32) bool {
		return slices.Contains(up, id)
	})
	return whoLeads{leader: s.cluster.id, replicas: s.cluster.everyone(), inSync: inSync, offline: offline}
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

	about := s.whoLeads()

	w := newResponse(header)
	w.int32(0) // throttle time: we never slow clients down

	// All brokers, also those that are down. When the leader is gone, a client
	// has to know where else it can ask. And the old leader has to stay in the
	// list. Without it librdkafka puts away what it still had for that broker,
	// and sometimes overlooks for a second who leads now.
	w.arrayLength(len(s.addresses))
	for i, address := range s.addresses {
		w.int32(int32(i + 1))
		w.string(address.host)
		w.int32(address.port)
		w.nullableString("") // rack (where in the data centre the broker sits): not set
		w.noTaggedFields()
	}

	w.nullableString(clusterID)
	w.int32(about.leader) // the controller, which is the broker that creates topics

	w.arrayLength(len(answers))
	for _, answer := range answers {
		writeTopicMetadata(w, version, answer, about)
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
func writeTopicMetadata(w *writer, version int16, answer topicAnswer, about whoLeads) {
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
		w.int32(about.leader)
		if version >= 7 {
			w.int32(noLeaderEpoch)
		}
		writeBrokers(w, about.replicas)
		writeBrokers(w, about.inSync)
		if version >= 5 {
			writeBrokers(w, about.offline)
		}
		w.noTaggedFields()
	}

	if version >= 8 {
		w.int32(operationsNotReported) // what the client may do with the topic
	}
	w.noTaggedFields()
}

func writeBrokers(w *writer, ids []int32) {
	w.arrayLength(len(ids))
	for _, id := range ids {
		w.int32(id)
	}
}
