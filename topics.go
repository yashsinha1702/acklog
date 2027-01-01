package main

import (
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
)

const (
	maxTopicNameLength = 249  // Kafka's own limit
	defaultPartitions  = 1    // used when a client leaves the choice to us
	maxPartitions      = 1000 // our limit, so that one request cannot create millions
)

// errTopicExists is why a second topic with the same name is refused.
var errTopicExists = errors.New("the topic already exists")

// topic is a named stream of messages. It is split into partitions, numbered
// from 0, so that several consumers can work through it side by side.
type topic struct {
	name       string
	id         topicID // see topic_id.go
	partitions []*partitionLog
}

// folder returns the name of the topic's folder.
//
// The ID in it makes sure that no two topics ever have the same folder. A new
// topic cannot run into what is left of an old one with its name. And "Orders"
// and "orders" stay apart on a computer that does not tell upper and lower case
// apart in file names.
//
// A file name can have 255 characters at most. Of a very long topic name only
// the beginning is used, and the ID still makes the folder's name unique.
func (t *topic) folder() string {
	return t.name[:min(len(t.name), 200)] + "-" + t.id.String()
}

// topicStore keeps the topics. On disk a topic is a folder in the data folder,
// with a log file for every partition that has messages:
//
//	data/
//	  orders-U0y8XYjNSeSI0zgHnZabaA/
//	    0.log
//	    1.log
//	  payments-gbTG7JsPRpmTtGdvWQs1jw/
//	    0.log
//
// The folders only hold the messages. Which topics there are, what their IDs
// are and how many partitions they have is in the journal and in the
// checkpoint, like everything else that the broker has to remember.
//
// Every connection runs in its own goroutine, and all of them look topics up.
// The mutex makes them take turns: only the goroutine holding it may read or
// change the maps.
type topicStore struct {
	dir     string
	journal *journal

	mu     sync.Mutex
	topics map[string]*topic
	byID   map[topicID]*topic // the same topics, to look one up by its ID

	// The batch that carryOutBatch is working on. It is kept so that the next
	// one can use the memory again. Only the journal's goroutine uses it.
	batch []byte

	// Held while the disk takes what is in the file of a partition.
	syncing sync.Mutex
}

func newTopicStore(dir string, j *journal) *topicStore {
	return &topicStore{
		dir:     dir,
		journal: j,
		topics:  make(map[string]*topic),
		byID:    make(map[topicID]*topic),
	}
}

// partitionPath returns where the log file of a partition is.
func (s *topicStore) partitionPath(t *topic, partition int) string {
	return filepath.Join(s.dir, t.folder(), partitionFile(partition))
}

func partitionFile(partition int) string {
	return strconv.Itoa(partition) + ".log"
}

// ---- creating topics ----

// create adds a topic, unless one with that name already exists. With
// checkOnly set it does everything except add the topic.
//
// It returns a Kafka error code and a message for the client. The code is
// errorNone when all went well.
func (s *topicStore) create(name string, partitions int, checkOnly bool) (int16, string) {
	var err error
	if _, exists := s.get(name); exists {
		err = errTopicExists
	} else if !checkOnly {
		var change writer
		change.int8(changeNewTopic)
		change.string(name)
		change.uuid(newTopicID())
		change.int32(int32(partitions))
		_, err = s.journal.add(change.buf).wait()
	}

	switch {
	case err == errTopicExists:
		return errorTopicAlreadyExists, fmt.Sprintf("topic %q already exists", name)
	case err == errNotLeader:
		return errorNotController, "this broker does not lead, and only the one that does can create topics"
	case err != nil:
		log.Printf("creating topic %q: %v", name, err)
		return errorKafkaStorage, "the broker could not store the topic on its disk"
	}
	return errorNone, ""
}

// carryOutNewTopic creates a topic. There is nothing to do on the disk: a
// partition gets its file when its first messages arrive.
func (s *topicStore) carryOutNewTopic(fields *reader) outcome {
	name, id, partitions := fields.string(), topicID(fields.uuid()), int(fields.int32())
	if _, exists := s.get(name); exists {
		// Two clients asked for the topic at the same moment, and this is
		// the second one.
		return outcome{refused: errTopicExists}
	}

	t := &topic{name: name, id: id}
	for i := 0; i < partitions; i++ {
		t.partitions = append(t.partitions, newPartitionLog(s.partitionPath(t, i)))
	}
	s.put(t)
	return outcome{}
}

// put adds a topic to the maps.
func (s *topicStore) put(t *topic) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.topics[t.name] = t
	s.byID[t.id] = t
}

// ---- adding messages ----

// addBatch hands a batch of messages for a partition to the journal. The batch
// must have passed checkBatch. What comes back from the journal is the offset
// that the first message got.
func (s *topicStore) addBatch(t *topic, partition int32, batch []byte) *pendingChange {
	change := writer{buf: make([]byte, 0, 1+len(t.id)+4+len(batch))}
	change.int8(changeBatch)
	change.uuid(t.id)
	change.int32(partition)
	change.buf = append(change.buf, batch...)
	return s.journal.add(change.buf)
}

// carryOutBatch adds a batch to the log of its partition.
//
// The log fills in some fields of the batch, and the journal may still have to
// send the change to another broker as it is. So the log gets a copy.
func (s *topicStore) carryOutBatch(fields *reader) (outcome, error) {
	id, partition := topicID(fields.uuid()), int(fields.int32())
	s.batch = append(s.batch[:0], fields.buf...) // the rest of the change
	batch := s.batch

	t, found := s.getByID(id)
	if !found || partition < 0 || partition >= len(t.partitions) {
		return outcome{}, fmt.Errorf("there is a batch for partition %d of the topic with the ID %s, and no such partition", partition, id)
	}
	info, err := checkBatch(batch)
	if err != nil {
		return outcome{}, err
	}

	offset, err := t.partitions[partition].append(batch, info)
	if err == errOutOfOrderSequence || err == errOldProducerEpoch {
		return outcome{refused: err}, nil
	}
	return outcome{number: offset}, err
}

// ---- checkpoints ----

// writeTo writes the topics into a checkpoint, with the length of every
// partition's file.
func (s *topicStore) writeTo(fields *writer) {
	topics := s.all()
	fields.arrayLength(len(topics))
	for _, t := range topics {
		fields.string(t.name)
		fields.uuid(t.id)
		fields.arrayLength(len(t.partitions))
		for _, partition := range t.partitions {
			fields.int64(partition.length())
		}
	}
}

// topicNote is what a checkpoint says about a topic.
type topicNote struct {
	name    string
	id      topicID
	lengths []int64 // how long the file of each partition is
}

// readTopicNotes reads the topics in a checkpoint.
func readTopicNotes(fields *reader) (topics []topicNote) {
	topicCount := fields.arrayLength()
	for i := 0; i < topicCount && fields.err == nil; i++ {
		t := topicNote{name: fields.string(), id: fields.uuid()}
		partitionCount := fields.arrayLength()
		for j := 0; j < partitionCount && fields.err == nil; j++ {
			t.lengths = append(t.lengths, fields.int64())
		}
		topics = append(topics, t)
	}
	return topics
}

// readFrom reads the topics back from a checkpoint, and opens their files.
func (s *topicStore) readFrom(fields *reader) error {
	for _, note := range readTopicNotes(fields) {
		t := &topic{name: note.name, id: note.id}
		s.put(t)
		for i, length := range note.lengths {
			partition, err := openPartitionLog(s.partitionPath(t, i), length)
			if err != nil {
				return err
			}
			t.partitions = append(t.partitions, partition)
		}
	}
	return nil
}

// cutOff removes whatever is in the files of the partitions behind their last
// batches.
func (s *topicStore) cutOff() error {
	for _, t := range s.all() {
		for _, partition := range t.partitions {
			if err := partition.cutOff(); err != nil {
				return err
			}
		}
	}
	return nil
}

// makeSafe waits until the disk has everything that is in the file of a partition.
func (s *topicStore) makeSafe(l *partitionLog) error {
	s.syncing.Lock()
	defer s.syncing.Unlock()
	return s.sync(l)
}

// makeAllSafe waits until the disk has all messages that are in the files of the partitions.
// This is for checkpoints.
func (s *topicStore) makeAllSafe() error {
	for _, t := range s.all() {
		for _, partition := range t.partitions {
			if err := s.makeSafe(partition); err != nil {
				return err
			}
		}
	}
	// The folder of a topic may be new. So is the next file of the journal, and with
	// -fsync=false nobody has waited for that one yet.
	return syncDir(s.dir)
}

// sync does the work for the others. The caller holds the lock.
//
// If the disk fails once, that is the end, because nobody knows what it has then. It would be
// wrong to ask again: the operating system reports such a failure only once, and the next time
// it says that all is well.
func (s *topicStore) sync(l *partitionLog) error {
	if err := s.journal.failure(); err != nil {
		return err
	}
	if err := l.makeSafe(); err != nil {
		return s.journal.fail(err)
	}
	return nil
}

// ---- finding topics ----

// get looks a topic up by name.
func (s *topicStore) get(name string) (*topic, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, found := s.topics[name]
	return t, found
}

// getByID looks a topic up by its ID.
func (s *topicStore) getByID(id topicID) (*topic, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, found := s.byID[id]
	return t, found
}

// all returns every topic, sorted by name.
func (s *topicStore) all() []*topic {
	s.mu.Lock()
	defer s.mu.Unlock()

	var list []*topic
	for _, t := range s.topics {
		list = append(list, t)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].name < list[j].name })
	return list
}

// close closes the files of every topic.
func (s *topicStore) close() {
	for _, t := range s.all() {
		for _, partition := range t.partitions {
			partition.close()
		}
	}
}

// checkTopicName returns what is wrong with a topic name, or "" if it is fine.
// The rules are Kafka's.
func checkTopicName(name string) string {
	if name == "" {
		return "the topic name is empty"
	}
	if name == "." || name == ".." {
		return `the topic name cannot be "." or ".."`
	}
	if len(name) > maxTopicNameLength {
		return fmt.Sprintf("the topic name is longer than %d characters", maxTopicNameLength)
	}
	for _, c := range name {
		allowed := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-'
		if !allowed {
			return "the topic name may only contain letters, digits, '.', '_' and '-'"
		}
	}
	return ""
}
