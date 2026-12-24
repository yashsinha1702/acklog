package main

import "fmt"

// CreateTopics makes new topics. One request can ask for several, and the
// response says for each of them whether it worked.

const apiKeyCreateTopics = 19

// newTopic is one topic that a CreateTopics request asks for.
type newTopic struct {
	name              string
	partitions        int32 // -1 means "you choose"
	replicationFactor int16 // how many brokers keep a copy; -1 means "you choose"
	hasAssignments    bool  // the client listed which brokers get each partition
	hasConfigs        bool  // the client sent settings for the topic
}

func (s *Server) handleCreateTopics(header requestHeader, r *reader) ([]byte, error) {
	var requested []newTopic

	count := r.arrayLength()
	for i := 0; i < count && r.err == nil; i++ {
		var t newTopic
		t.name = r.string()
		t.partitions = r.int32()
		t.replicationFactor = r.int16()

		// A client may say exactly which brokers hold each partition...
		assignments := r.arrayLength()
		for j := 0; j < assignments && r.err == nil; j++ {
			r.int32() // partition number
			brokers := r.arrayLength()
			for k := 0; k < brokers; k++ {
				r.int32() // broker ID
			}
		}
		t.hasAssignments = assignments > 0

		// ...and may send settings ("configs") for the topic, such as how long
		// to keep its messages, as pairs of name and value.
		configs := r.arrayLength()
		for j := 0; j < configs && r.err == nil; j++ {
			r.string() // name
			r.string() // value
		}
		t.hasConfigs = configs > 0

		requested = append(requested, t)
	}
	r.int32()             // how long the client will wait: we always answer at once
	checkOnly := r.bool() // "tell me whether this would work, but create nothing"
	if r.err != nil {
		return nil, r.err
	}

	w := newResponse(header)
	w.int32(0) // throttle time
	w.arrayLength(len(requested))
	for _, t := range requested {
		errorCode, message := s.createTopic(t, checkOnly)
		w.string(t.name)
		w.int16(errorCode)
		w.nullableString(message)
	}
	return w.buf, nil
}

// createTopic decides whether one requested topic can be created, and creates
// it unless checkOnly is set. It returns a Kafka error code and a message for
// the client.
func (s *Server) createTopic(t newTopic, checkOnly bool) (int16, string) {
	if problem := checkTopicName(t.name); problem != "" {
		return errorInvalidTopic, problem
	}
	if t.hasAssignments {
		return errorInvalidReplicaAssignment, "choosing the brokers for each partition is not supported"
	}
	if t.hasConfigs {
		return errorInvalidConfig, "topic configs are not supported yet"
	}

	partitions := t.partitions
	if partitions == -1 {
		partitions = defaultPartitions
	}
	if partitions < 1 || partitions > maxPartitions {
		return errorInvalidPartitions, fmt.Sprintf("the number of partitions must be between 1 and %d", maxPartitions)
	}

	// Every broker has a copy of everything. A client can ask for fewer copies,
	// and gets more than it asked for. It cannot get more copies than there are
	// brokers.
	brokers := s.cluster.size()
	if t.replicationFactor != -1 && (t.replicationFactor < 1 || int32(t.replicationFactor) > brokers) {
		return errorInvalidReplicationFactor, fmt.Sprintf("the replication factor must be between 1 and the number of brokers, which is %d", brokers)
	}

	return s.topics.create(t.name, int(partitions), checkOnly)
}
