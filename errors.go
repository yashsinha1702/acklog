package main

// Kafka reports problems as numbers. A response has an "error code" field for
// each thing that can go wrong, and 0 means nothing did. These are the codes
// we use, under the names Kafka gives them.
const (
	errorNone                        int16 = 0
	errorOffsetOutOfRange            int16 = 1  // a consumer asked for an offset the partition does not hold
	errorCorruptMessage              int16 = 2  // a batch of messages is damaged or malformed
	errorUnknownTopicOrPartition     int16 = 3  // the topic does not exist
	errorInvalidTopic                int16 = 17 // the topic name is not allowed
	errorInvalidRequiredAcks         int16 = 21 // "acks" in a produce request is not 0, 1 or -1
	errorUnsupportedVersion          int16 = 35 // we do not speak that version of the operation
	errorTopicAlreadyExists          int16 = 36
	errorInvalidPartitions           int16 = 37 // a bad number of partitions
	errorInvalidReplicationFactor    int16 = 38 // more copies asked for than there are brokers
	errorInvalidReplicaAssignment    int16 = 39
	errorInvalidConfig               int16 = 40
	errorUnsupportedForMessageFormat int16 = 43 // the messages are in a format the broker does not store
	errorKafkaStorage                int16 = 56 // the broker could not read or write its disk
)
