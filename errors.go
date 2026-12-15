package main

// Kafka reports problems as numbers. A response has an "error code" field for
// each thing that can go wrong, and 0 means nothing did. These are the codes
// we use, under the names Kafka gives them.
const (
	errorNone                     int16 = 0
	errorUnknownTopicOrPartition  int16 = 3  // the topic does not exist
	errorInvalidTopic             int16 = 17 // the topic name is not allowed
	errorUnsupportedVersion       int16 = 35 // we do not speak that version of the operation
	errorTopicAlreadyExists       int16 = 36
	errorInvalidPartitions        int16 = 37 // a bad number of partitions
	errorInvalidReplicationFactor int16 = 38 // more copies asked for than there are brokers
	errorInvalidReplicaAssignment int16 = 39
	errorInvalidConfig            int16 = 40
	errorKafkaStorage             int16 = 56 // the broker could not read or write its disk
)
