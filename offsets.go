package main

import (
	"sort"
	"sync"
)

// A consumer group remembers how far it has read by "committing" offsets: for
// each partition it tells the broker the offset of the next message it wants.
// When a consumer restarts, or another consumer takes over its partitions,
// reading carries on from there.
//
// The broker keeps the committed offsets in memory, and in a file so that they
// survive a restart. The file sits next to the topic folders:
//
//	data/
//	  orders/
//	    0.log
//	  ~offsets
//
// A topic name cannot contain "~", so the file cannot be taken for a topic.
//
// The file is a state file (see state_file.go). A commit adds one entry for every
// partition. The fields of an entry:
//
//	bytes  what
//	...    group name (a 2-byte length, then the text)
//	...    topic name (a 2-byte length, then the text)
//	4      partition
//	8      offset
//	...    a note from the consumer (a 2-byte length, then the text)

const (
	offsetsFileName = "~offsets"

	// A consumer may attach a note to a committed offset. Kafka limits it to
	// this many bytes, and so do we.
	maxOffsetMetadataSize = 4096
)

// committedPartition names one partition as one group sees it.
type committedPartition struct {
	group     string
	topic     string
	partition int32
}

// committedOffset is what a group stored for a partition.
type committedOffset struct {
	offset   int64
	metadata string // the consumer's note; the broker only keeps it
}

// offsetCommit is one offset that a group wants stored.
type offsetCommit struct {
	topic     string
	partition int32
	committedOffset
}

// offsetStore keeps the committed offsets of every group.
type offsetStore struct {
	mu      sync.Mutex
	offsets map[committedPartition]committedOffset
	state   *stateFile // the same offsets, on disk
}

// openOffsetStore loads the committed offsets from the file at path. The file
// is created if it does not exist yet.
func openOffsetStore(path string, syncWrites bool) (*offsetStore, error) {
	s := &offsetStore{offsets: make(map[committedPartition]committedOffset)}

	f, err := openStateFile(path, syncWrites, s.load, s.everything)
	if err != nil {
		return nil, err
	}
	s.state = f
	return s, nil
}

// load takes in one entry of the state file.
func (s *offsetStore) load(fields *reader) {
	key, value := readOffset(fields)
	if fields.err == nil {
		s.offsets[key] = value
	}
}

// everything returns a state file entry for every offset there is.
func (s *offsetStore) everything() []byte {
	var entries []byte
	for key, value := range s.offsets {
		entries = append(entries, encodeOffset(key, value)...)
	}
	return entries
}

// commit stores offsets for a group. When it returns without an error they
// are in the file, and with syncWrites on the disk has confirmed them.
//
// The lock is held while it waits for the disk, so that nobody is told an
// offset that could still get lost. The price is that commits take turns.
func (s *offsetStore) commit(group string, commits []offsetCommit) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(commits) == 0 {
		return nil
	}

	// All the offsets of one request go into the file with one write, so that
	// they share one wait for the disk.
	var entries []byte
	for _, c := range commits {
		key := committedPartition{group: group, topic: c.topic, partition: c.partition}
		entries = append(entries, encodeOffset(key, c.committedOffset)...)
	}
	if err := s.state.add(entries); err != nil {
		return err
	}
	if err := s.state.makeSafe(); err != nil {
		return err
	}

	for _, c := range commits {
		key := committedPartition{group: group, topic: c.topic, partition: c.partition}
		s.offsets[key] = c.committedOffset
	}
	return nil
}

// get returns the offset a group committed for a partition, if there is one.
func (s *offsetStore) get(group, topic string, partition int32) (committedOffset, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	value, found := s.offsets[committedPartition{group: group, topic: topic, partition: partition}]
	return value, found
}

// all returns every offset a group has committed, sorted by topic and
// partition.
func (s *offsetStore) all(group string) []offsetCommit {
	s.mu.Lock()
	defer s.mu.Unlock()

	var list []offsetCommit
	for key, value := range s.offsets {
		if key.group == group {
			list = append(list, offsetCommit{topic: key.topic, partition: key.partition, committedOffset: value})
		}
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].topic != list[j].topic {
			return list[i].topic < list[j].topic
		}
		return list[i].partition < list[j].partition
	})
	return list
}

func (s *offsetStore) close() {
	s.state.close()
}

// encodeOffset builds the state file entry for a committed offset.
func encodeOffset(key committedPartition, value committedOffset) []byte {
	var fields writer
	fields.string(key.group)
	fields.string(key.topic)
	fields.int32(key.partition)
	fields.int64(value.offset)
	fields.string(value.metadata)
	return encodeEntry(fields.buf)
}

// readOffset reads the fields of a state file entry.
func readOffset(fields *reader) (committedPartition, committedOffset) {
	key := committedPartition{group: fields.string(), topic: fields.string(), partition: fields.int32()}
	value := committedOffset{offset: fields.int64(), metadata: fields.string()}
	return key, value
}
