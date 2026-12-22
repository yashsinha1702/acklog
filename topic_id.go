package main

// A name is not enough to tell topics apart for good. In Kafka a topic can be
// deleted and another one created under the same name, and a client that
// still remembers the first would mix the two up. So every topic is given an
// ID when it is created: 16 random bytes that no other topic gets. Kafka's
// newer requests say which topic they mean by its ID instead of its name.
// Among them are the requests that hand out and acknowledge the messages of
// a share group.
//
// acklog cannot delete topics yet. It needs the IDs for those requests.
//
// A topic keeps its ID for good, so the ID is stored in the topic's folder,
// in a file named "id":
//
//	data/
//	  orders/
//	    id       holds a line like U0y8XYjNSeSI0zgHnZabaA
//	    0.log
//
// That text is how Kafka and its clients print topic IDs: the 16 bytes in
// base64, with "-" and "_" as the two characters beyond letters and digits,
// which comes to 22 characters.

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"
)

// topicID is the permanent ID of a topic.
type topicID [16]byte

// noTopicID is the ID that is all zeroes. It means "no ID" wherever a request
// or a response has room for one.
var noTopicID topicID

// topicIDFile is the name of the file in a topic's folder that holds its ID.
const topicIDFile = "id"

// String returns the ID as text, the way Kafka prints it.
func (id topicID) String() string {
	return base64.RawURLEncoding.EncodeToString(id[:])
}

// parseTopicID turns the text form of an ID back into the ID.
func parseTopicID(text string) (topicID, error) {
	var id topicID
	decoded, err := base64.RawURLEncoding.DecodeString(text)
	if err != nil || len(decoded) != len(id) {
		return noTopicID, errors.New("a topic ID is 22 characters of base64")
	}
	copy(id[:], decoded)
	if id == noTopicID {
		return noTopicID, errors.New("a topic ID cannot be all zeroes")
	}
	return id, nil
}

// newTopicID makes up the ID of a new topic.
func newTopicID() topicID {
	for {
		var id topicID
		rand.Read(id[:])

		// Six of the bits are not random. They say "this ID was picked at
		// random", in the way the UUID standard defines, and Kafka sets them
		// too.
		id[6] = id[6]&0x0f | 0x40
		id[8] = id[8]&0x3f | 0x80

		// Kafka never uses an ID whose text contains a "-", and neither do
		// we. About three IDs in ten are thrown away for that.
		if !strings.Contains(id.String(), "-") {
			return id
		}
	}
}
