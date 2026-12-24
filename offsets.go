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
// The broker keeps the committed offsets in memory. A commit is a change like
// any other: it goes through the journal, so it is still there after a restart
// (journal.go). The fields of the change, and of what a checkpoint says about
// one group:
//
//	bytes  what
//	...    group name (a 2-byte length, then the text)
//	4      how many offsets follow, and for each:
//	...      topic name (a 2-byte length, then the text)
//	4        partition
//	8        offset
//	...      a note from the consumer (a 2-byte length, then the text)

// A consumer may attach a note to a committed offset. Kafka limits it to this
// many bytes, and so do we.
const maxOffsetMetadataSize = 4096

// committedPartition names the partition that an offset is for.
type committedPartition struct {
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

// groupOffsets is everything that one group has committed.
type groupOffsets map[committedPartition]committedOffset

// offsetStore keeps the committed offsets of every group.
type offsetStore struct {
	journal *journal

	mu     sync.Mutex
	groups map[string]groupOffsets
}

func newOffsetStore(j *journal) *offsetStore {
	return &offsetStore{journal: j, groups: make(map[string]groupOffsets)}
}

// commit stores offsets for a group. When it returns without an error they
// are in the journal, and with syncWrites on the disk has confirmed them.
func (s *offsetStore) commit(group string, commits []offsetCommit) error {
	if len(commits) == 0 {
		return nil
	}
	var change writer
	change.int8(changeOffsets)
	writeCommits(&change, group, commits)
	_, err := s.journal.add(change.buf).wait()
	return err
}

// carryOut takes in the offsets of a commit.
func (s *offsetStore) carryOut(fields *reader) {
	group, commits := readCommits(fields)
	s.mu.Lock()
	defer s.mu.Unlock()

	offsets := s.groups[group]
	if offsets == nil {
		offsets = make(groupOffsets)
		s.groups[group] = offsets
	}
	for _, c := range commits {
		offsets[committedPartition{c.topic, c.partition}] = c.committedOffset
	}
}

func writeCommits(fields *writer, group string, commits []offsetCommit) {
	fields.string(group)
	fields.arrayLength(len(commits))
	for _, c := range commits {
		fields.string(c.topic)
		fields.int32(c.partition)
		fields.int64(c.offset)
		fields.string(c.metadata)
	}
}

func readCommits(fields *reader) (group string, commits []offsetCommit) {
	group = fields.string()
	count := fields.arrayLength()
	for i := 0; i < count && fields.err == nil; i++ {
		commits = append(commits, offsetCommit{
			topic:           fields.string(),
			partition:       fields.int32(),
			committedOffset: committedOffset{offset: fields.int64(), metadata: fields.string()},
		})
	}
	return group, commits
}

// writeTo writes all offsets into a checkpoint.
func (s *offsetStore) writeTo(fields *writer) {
	s.mu.Lock()
	defer s.mu.Unlock()

	fields.arrayLength(len(s.groups))
	for group, offsets := range s.groups {
		writeCommits(fields, group, offsets.list())
	}
}

// readFrom reads the offsets back from a checkpoint. If there are some already,
// they are older, and these take their place.
func (s *offsetStore) readFrom(fields *reader) {
	count := fields.arrayLength()
	for i := 0; i < count && fields.err == nil; i++ {
		s.carryOut(fields)
	}
}

// get returns the offset a group committed for a partition, if there is one.
func (s *offsetStore) get(group, topic string, partition int32) (committedOffset, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	value, found := s.groups[group][committedPartition{topic, partition}]
	return value, found
}

// all returns every offset a group has committed, sorted by topic and
// partition.
func (s *offsetStore) all(group string) []offsetCommit {
	s.mu.Lock()
	defer s.mu.Unlock()

	list := s.groups[group].list()
	sort.Slice(list, func(i, j int) bool {
		if list[i].topic != list[j].topic {
			return list[i].topic < list[j].topic
		}
		return list[i].partition < list[j].partition
	})
	return list
}

// list returns the offsets as a list, in any order.
func (offsets groupOffsets) list() []offsetCommit {
	var list []offsetCommit
	for at, value := range offsets {
		list = append(list, offsetCommit{topic: at.topic, partition: at.partition, committedOffset: value})
	}
	return list
}
