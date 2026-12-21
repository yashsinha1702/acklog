package main

import (
	"hash/crc32"
	"log"
	"os"
	"path/filepath"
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
// The file is a list of entries. A commit adds entries at the end and never
// changes what is already there. When the broker starts it reads the file from
// the start, and for each group and partition the last entry wins.
//
// One entry:
//
//	bytes  what
//	4      how many bytes follow
//	4      checksum (CRC-32C) of the fields below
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
	path       string
	syncWrites bool // wait for the disk to confirm each commit before reporting it done

	// Old entries pile up in the file, because a commit only adds. Once the
	// file holds more than this many entries, and most of them are old, it is
	// rewritten with only the newest ones. See rewrite.
	tidyAbove int

	mu      sync.Mutex
	file    *os.File
	size    int64 // how many bytes the file holds
	entries int   // how many entries the file holds, old ones included
	offsets map[committedPartition]committedOffset
	broken  error // set when a write failed, see fail
}

// openOffsetStore loads the committed offsets from the file at path. The file
// is created if it does not exist yet.
func openOffsetStore(path string, syncWrites bool) (*offsetStore, error) {
	os.Remove(path + unfinishedSuffix) // left over if the broker stopped during a rewrite

	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	s := &offsetStore{
		path:       path,
		syncWrites: syncWrites,
		tidyAbove:  1000,
		file:       file,
		offsets:    make(map[committedPartition]committedOffset),
	}
	if err := s.load(); err != nil {
		file.Close()
		return nil, err
	}
	return s, nil
}

// load reads the file from the start, entry by entry.
//
// If the broker stopped in the middle of writing, the file ends with a piece
// of an entry. That piece is cut off: the consumer was never told that its
// commit was stored. An entry with a wrong checksum is cut off too, together
// with everything after it.
func (s *offsetStore) load() error {
	contents, err := os.ReadFile(s.path)
	if err != nil {
		return err
	}

	for {
		key, value, used := decodeOffsetEntry(contents[s.size:])
		if used == 0 {
			break
		}
		s.offsets[key] = value
		s.size += int64(used)
		s.entries++
	}

	if s.size < int64(len(contents)) {
		log.Printf("%s: the bytes after position %d are not a valid entry, removing the last %d bytes",
			s.path, s.size, int64(len(contents))-s.size)
		if err := s.file.Truncate(s.size); err != nil {
			return err
		}
	}
	if s.entries > len(s.offsets) {
		// The file holds entries that newer ones have replaced. Now is a good
		// moment to drop them. If that fails the old file is still whole, and
		// only longer than it needs to be.
		if err := s.rewrite(); err != nil {
			if s.broken != nil {
				return err
			}
			log.Printf("%s: could not drop old entries: %v", s.path, err)
		}
	}
	// As with the message logs: make sure the disk has everything we found
	// before anyone is told about it.
	return s.file.Sync()
}

// commit stores offsets for a group. When it returns without an error they
// are in the file, and with syncWrites on the disk has confirmed them.
func (s *offsetStore) commit(group string, commits []offsetCommit) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.broken != nil {
		return s.broken
	}
	if len(commits) == 0 {
		return nil
	}

	// All the offsets of one request go into the file with one write, so that
	// they share one wait for the disk.
	var entries []byte
	for _, c := range commits {
		key := committedPartition{group: group, topic: c.topic, partition: c.partition}
		entries = append(entries, encodeOffsetEntry(key, c.committedOffset)...)
	}
	if _, err := s.file.WriteAt(entries, s.size); err != nil {
		return s.fail(err)
	}
	if s.syncWrites {
		if err := s.file.Sync(); err != nil {
			return s.fail(err)
		}
	}

	s.size += int64(len(entries))
	s.entries += len(commits)
	for _, c := range commits {
		key := committedPartition{group: group, topic: c.topic, partition: c.partition}
		s.offsets[key] = c.committedOffset
	}

	if s.entries > s.tidyAbove && s.entries > 4*len(s.offsets) {
		if err := s.rewrite(); err != nil {
			// The commit itself is stored. The file only stays longer than
			// it needs to be.
			log.Printf("%s: could not drop old entries: %v", s.path, err)
		}
	}
	return nil
}

// fail records that writing went wrong. We no longer know what the end of the
// file looks like, so the store stops taking commits. When the broker
// restarts, load checks the file and cuts off anything that is not a whole
// entry.
func (s *offsetStore) fail(err error) error {
	if s.broken == nil {
		s.broken = err
		log.Printf("%s: writing failed, no more offsets are stored until the broker restarts: %v", s.path, err)
	}
	return s.broken
}

// rewrite replaces the file with one that holds only the newest entry for
// each group and partition.
//
// The new file is built under another name and then renamed over the old one.
// A rename happens in one step, so whenever the broker stops there is one
// whole file: the old one or the new one.
func (s *offsetStore) rewrite() error {
	var contents []byte
	for key, value := range s.offsets {
		contents = append(contents, encodeOffsetEntry(key, value)...)
	}

	unfinished := s.path + unfinishedSuffix
	if err := writeAndSync(unfinished, contents); err != nil {
		os.Remove(unfinished)
		return err // the old file has not been touched
	}

	// A file that is open cannot be replaced on every operating system, so
	// the old one is closed first and the new one opened afterwards.
	s.file.Close()
	renameErr := os.Rename(unfinished, s.path)
	file, err := os.OpenFile(s.path, os.O_RDWR, 0o644)
	if err != nil {
		return s.fail(err)
	}
	s.file = file
	if renameErr != nil {
		os.Remove(unfinished)
		return renameErr // we are back on the old file, which is whole
	}

	s.size, s.entries = int64(len(contents)), len(s.offsets)
	if s.syncWrites {
		return syncDir(filepath.Dir(s.path))
	}
	return nil
}

// writeAndSync creates a file with the given contents and waits for the disk
// to confirm them.
func writeAndSync(path string, contents []byte) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	_, err = file.Write(contents)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	return err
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
	s.mu.Lock()
	defer s.mu.Unlock()
	s.file.Close()
}

// encodeOffsetEntry builds the bytes of one entry of the file.
func encodeOffsetEntry(key committedPartition, value committedOffset) []byte {
	var fields writer
	fields.string(key.group)
	fields.string(key.topic)
	fields.int32(key.partition)
	fields.int64(value.offset)
	fields.string(value.metadata)

	var entry writer
	entry.int32(int32(4 + len(fields.buf))) // the checksum and the fields
	entry.int32(int32(crc32.Checksum(fields.buf, crc32c)))
	entry.buf = append(entry.buf, fields.buf...)
	return entry.buf
}

// decodeOffsetEntry reads the entry at the start of data. It also returns how
// many bytes the entry takes. That is 0 if the bytes are not a whole,
// undamaged entry.
func decodeOffsetEntry(data []byte) (key committedPartition, value committedOffset, used int) {
	r := &reader{buf: data}
	length := int(r.int32())
	if r.err != nil || length < 4 || length > len(r.buf) {
		return key, value, 0
	}

	fields := &reader{buf: r.buf[:length]}
	checksum := uint32(fields.int32())
	if crc32.Checksum(fields.buf, crc32c) != checksum {
		return key, value, 0
	}
	key.group = fields.string()
	key.topic = fields.string()
	key.partition = fields.int32()
	value.offset = fields.int64()
	value.metadata = fields.string()
	if fields.err != nil {
		return key, value, 0
	}
	// Bytes after the note are ignored, so that a later version of the broker
	// can add fields without this one taking its entries for damage.
	return key, value, 4 + length
}
