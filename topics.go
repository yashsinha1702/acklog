package main

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	maxTopicNameLength = 249  // Kafka's own limit
	defaultPartitions  = 1    // used when a client leaves the choice to us
	maxPartitions      = 1000 // our limit, so that one request cannot create millions

	// A topic's folder has this ending while the topic is being created. A
	// topic name cannot contain "~", so the folder cannot be taken for a topic.
	unfinishedSuffix = "~creating"
)

// topic is a named stream of messages. It is split into partitions, numbered
// from 0, so that several consumers can work through it side by side.
type topic struct {
	name       string
	id         topicID // see topic_id.go
	partitions []*partitionLog
}

func (t *topic) close() {
	for _, partition := range t.partitions {
		partition.close()
	}
}

// topicStore keeps the topics, in memory and on disk. On disk a topic is a
// folder with a file for its ID and one log file per partition:
//
//	data/
//	  orders/
//	    id
//	    0.log
//	    1.log
//	  payments/
//	    id
//	    0.log
//
// Every connection runs in its own goroutine, so two clients can try to create
// the same topic at the same moment. The mutex makes them take turns: only the
// goroutine holding it may read or change the map.
type topicStore struct {
	dir        string
	syncWrites bool // wait for the disk to confirm each change

	mu     sync.Mutex
	topics map[string]*topic
	byID   map[topicID]*topic // the same topics, to look one up by its ID
}

// openTopicStore loads the topics stored in dir. The folder is created if it
// does not exist yet.
func openTopicStore(dir string, syncWrites bool) (*topicStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	s := &topicStore{
		dir:        dir,
		syncWrites: syncWrites,
		topics:     make(map[string]*topic),
		byID:       make(map[topicID]*topic),
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasSuffix(name, unfinishedSuffix) {
			// The broker stopped while it was creating this topic. No client
			// was told that the topic exists, so it is removed.
			if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
				s.close()
				return nil, err
			}
			continue
		}
		if !entry.IsDir() || checkTopicName(name) != "" {
			continue // not something the broker put there
		}

		t, err := s.load(name)
		if err != nil {
			s.close()
			return nil, err
		}
		if other, taken := s.byID[t.id]; taken {
			// Somebody copied a topic's folder. Two topics with one ID would
			// make every request that names a topic by ID ambiguous.
			t.close()
			s.close()
			return nil, fmt.Errorf("the topics %q and %q have the same ID; delete the file %q in one of the two folders to give that topic a new one",
				other.name, name, topicIDFile)
		}
		s.topics[name] = t
		s.byID[t.id] = t
	}
	return s, nil
}

// load opens a topic that is already on disk. The number of log files in its
// folder is its number of partitions.
func (s *topicStore) load(name string) (*topic, error) {
	files, err := os.ReadDir(filepath.Join(s.dir, name))
	if err != nil {
		return nil, err
	}
	partitions := 0
	for _, file := range files {
		if strings.HasSuffix(file.Name(), ".log") {
			partitions++
		}
	}
	if partitions == 0 {
		return nil, fmt.Errorf("the folder of topic %q holds no partition files", name)
	}

	id, err := s.loadID(name)
	if err != nil {
		return nil, err
	}
	return s.openPartitions(name, id, partitions)
}

// loadID reads the ID of a topic from the file in its folder.
//
// A topic that was created before topics had IDs has no such file. It is
// given an ID now, and keeps it from then on.
func (s *topicStore) loadID(name string) (topicID, error) {
	folder := filepath.Join(s.dir, name)
	path := filepath.Join(folder, topicIDFile)

	contents, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		id := newTopicID()
		if err := s.storeID(folder, id); err != nil {
			return noTopicID, fmt.Errorf("giving topic %q an ID: %w", name, err)
		}
		log.Printf("topic %q had no ID yet and was given %s", name, id)
		return id, nil
	}
	if err != nil {
		return noTopicID, err
	}

	id, err := parseTopicID(strings.TrimSpace(string(contents)))
	if err != nil {
		// Making up a new ID here would quietly turn the topic into a
		// different one for every client that knows the old ID. That is for
		// a person to decide.
		return noTopicID, fmt.Errorf("%s should hold the ID of topic %q, but it holds %q (%v); delete the file to give the topic a new ID",
			path, name, contents, err)
	}
	return id, nil
}

// storeID writes a topic's ID into the topic's folder. The ID goes into a new
// file first, which is then renamed, so the file is never half written.
func (s *topicStore) storeID(folder string, id topicID) error {
	path := filepath.Join(folder, topicIDFile)
	unfinished := path + unfinishedSuffix
	contents := []byte(id.String() + "\n")

	if !s.syncWrites {
		if err := os.WriteFile(unfinished, contents, 0o644); err != nil {
			return err
		}
		return os.Rename(unfinished, path)
	}
	if err := writeAndSync(unfinished, contents); err != nil {
		return err
	}
	if err := os.Rename(unfinished, path); err != nil {
		return err
	}
	return syncDir(folder)
}

// openPartitions opens the log files 0.log, 1.log and so on of a topic.
func (s *topicStore) openPartitions(name string, id topicID, partitions int) (*topic, error) {
	t := &topic{name: name, id: id}
	for i := 0; i < partitions; i++ {
		partition, err := openPartitionLog(filepath.Join(s.dir, name, partitionFile(i)), s.syncWrites)
		if err != nil {
			t.close()
			return nil, err
		}
		t.partitions = append(t.partitions, partition)
	}
	return t, nil
}

func partitionFile(partition int) string {
	return strconv.Itoa(partition) + ".log"
}

// create adds a topic, unless one with that name already exists. With
// checkOnly set it does everything except add the topic.
//
// It returns a Kafka error code and a message for the client. The code is
// errorNone when all went well.
func (s *topicStore) create(name string, partitions int, checkOnly bool) (int16, string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.topics[name]; exists {
		return errorTopicAlreadyExists, fmt.Sprintf("topic %q already exists", name)
	}
	if checkOnly {
		return errorNone, ""
	}

	t, err := s.createOnDisk(name, partitions)
	if err != nil {
		log.Printf("creating topic %q: %v", name, err)
		return errorKafkaStorage, "the broker could not store the topic on its disk"
	}
	s.topics[name] = t
	s.byID[t.id] = t
	return errorNone, ""
}

// createOnDisk makes the folder of a new topic, with its ID and an empty log
// file for each partition.
//
// The folder is built under a temporary name and renamed at the end. A rename
// happens in one step, so the topic is either there and complete or not there
// at all. A crash on the way leaves only a folder with the temporary name,
// which openTopicStore removes.
func (s *topicStore) createOnDisk(name string, partitions int) (*topic, error) {
	folder := filepath.Join(s.dir, name)
	unfinished := folder + unfinishedSuffix
	id := newTopicID()

	err := s.buildFolder(unfinished, id, partitions)
	if err == nil {
		err = os.Rename(unfinished, folder)
	}
	if err == nil && s.syncWrites {
		err = syncDir(s.dir)
	}
	if err != nil {
		os.RemoveAll(unfinished)
		return nil, err
	}

	t, err := s.openPartitions(name, id, partitions)
	if err != nil {
		os.RemoveAll(folder)
		return nil, err
	}
	return t, nil
}

// buildFolder creates a folder holding a topic's ID and one empty log file per
// partition.
func (s *topicStore) buildFolder(folder string, id topicID, partitions int) error {
	if err := os.RemoveAll(folder); err != nil { // left over from an earlier failure
		return err
	}
	if err := os.Mkdir(folder, 0o755); err != nil {
		return err
	}
	for i := 0; i < partitions; i++ {
		if err := os.WriteFile(filepath.Join(folder, partitionFile(i)), nil, 0o644); err != nil {
			return err
		}
	}
	return s.storeID(folder, id) // with syncWrites, this also syncs the folder
}

// syncDir waits until the disk has recorded which files a folder holds.
//
// Saving a file's contents is not enough to survive a power cut. A new or
// renamed file also has to be in the folder's own list of files, and that list
// is written to the disk separately.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil // Windows does not offer this for folders
	}
	folder, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer folder.Close()
	return folder.Sync()
}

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
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, t := range s.topics {
		t.close()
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
