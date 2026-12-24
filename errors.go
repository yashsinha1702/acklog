package main

// Kafka reports problems as numbers. A response has an "error code" field for
// each thing that can go wrong, and 0 means nothing did. These are the codes
// we use, under the names Kafka gives them.
const (
	errorNone                        int16 = 0
	errorOffsetOutOfRange            int16 = 1  // a consumer asked for an offset the partition does not hold
	errorCorruptMessage              int16 = 2  // a batch of messages is damaged or malformed
	errorUnknownTopicOrPartition     int16 = 3  // the topic does not exist
	errorNotLeader                   int16 = 6  // another broker leads this partition
	errorMessageTooLarge             int16 = 10 // the batch is longer than the broker allows
	errorOffsetMetadataTooLarge      int16 = 12 // the note attached to a committed offset is too long
	errorCoordinatorLoadInProgress   int16 = 14 // the broker that can help is not ready yet; try again
	errorNotCoordinator              int16 = 16 // another broker looks after this group
	errorInvalidTopic                int16 = 17 // the topic name is not allowed
	errorInvalidRequiredAcks         int16 = 21 // "acks" in a produce request is not 0, 1 or -1
	errorIllegalGeneration           int16 = 22 // the group has rebalanced since this member last joined
	errorInconsistentGroupProtocol   int16 = 23 // the member cannot work with the others in its group
	errorInvalidGroupID              int16 = 24 // the group name is empty
	errorUnknownMemberID             int16 = 25 // the group has no member with that ID
	errorInvalidSessionTimeout       int16 = 26
	errorRebalanceInProgress         int16 = 27 // the group is sharing out its partitions again; join again
	errorUnsupportedVersion          int16 = 35 // we do not speak that version of the operation
	errorTopicAlreadyExists          int16 = 36
	errorInvalidPartitions           int16 = 37 // a bad number of partitions
	errorInvalidReplicationFactor    int16 = 38 // more copies asked for than there are brokers
	errorInvalidReplicaAssignment    int16 = 39
	errorInvalidConfig               int16 = 40
	errorNotController               int16 = 41  // another broker creates the topics
	errorInvalidRequest              int16 = 42  // the request asks for something the broker cannot do
	errorUnsupportedForMessageFormat int16 = 43  // the messages are in a format the broker does not store
	errorOutOfOrderSequenceNumber    int16 = 45  // a numbered batch does not follow the last one from its producer
	errorInvalidProducerEpoch        int16 = 47  // a numbered batch is from an epoch its producer has left
	errorKafkaStorage                int16 = 56  // the broker could not read or write its disk
	errorGroupIDNotFound             int16 = 69  // there is no group of that name and kind
	errorMemberIDRequired            int16 = 79  // not a failure: "here is your member ID, now join with it"
	errorGroupMaxSizeReached         int16 = 81  // the group has as many members as it can have
	errorUnknownTopicID              int16 = 100 // no topic has this ID
	errorFencedMemberEpoch           int16 = 110 // the member of a share group missed a change; it has to join again
	errorInvalidRecordState          int16 = 121 // a message was acknowledged that is not locked for that member
	errorShareSessionNotFound        int16 = 122 // the member has no share session
	errorInvalidShareSessionEpoch    int16 = 123 // a request is not the one that the share session expects next
)

// notStored returns the error code for a change that the journal did not take.
//
// If that is because this broker does not lead, the client has to go to the one
// that does. Here that is the same broker for everything, but in Kafka it is
// not, so there are three codes for it: errorNotLeader, errorNotCoordinator
// and errorNotController. notLeader is the one that fits to the request.
func notStored(err error, notLeader int16) int16 {
	if err == errNotLeader {
		return notLeader
	}
	return errorKafkaStorage
}
