package main

import "os"

// When a batch counts, it is written to the file of its partition. Nobody waits until the
// disk has it there, because the disk has it in the journal already (journal.go). Only a
// checkpoint needs these files to be safe: after it, the journal forgets the messages.
//
// But if the disk got all of that at the checkpoint, it would be up to 64 MB at once. While
// it writes them, it does not get to anything else. Not even to the few bytes at the end of
// the journal, and everybody waits for those. The file system makes it worse: ext4, the usual
// one on Linux, can put both into the same step, and that is only done when everything in it
// is. With three busy brokers on one disk, clients had to wait for about 0.15 seconds, every
// time.
//
// So the disk gets it in portions. Whenever a megabyte has come together in a file, the
// broker has it synced on the side, and nobody waits for that. This is done for one file
// at a time, so there is never much on its way to the disk. When it is time for a checkpoint,
// there is not much left to do.
//
// Deleting is work for the disk, too. After a checkpoint an old file of the journal is not
// needed any more, and that one goes in portions as well, from its end to its beginning.

// portionSize is how big a portion is, in bytes. If it is much bigger, clients notice it. If it
// is much smaller, the disk is busier than it needs to be. Tests have their own.
var portionSize int64 = 1024 * 1024

// syncPortion is called when a batch was written to the file of a partition. If enough has
// come together there, the disk gets it now. If the disk is still busy with the last portion,
// the next batch asks again.
func (s *topicStore) syncPortion(l *partitionLog) {
	if !l.hasPortion() || !s.syncing.TryLock() {
		return
	}
	go func() {
		defer s.syncing.Unlock()
		s.sync(l)
	}()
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

// deleteInPortions deletes an old file of the journal. If the broker is stopped in the middle
// of that, a piece of the file is left. It does no harm, and it is deleted at the next start.
func deleteInPortions(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	err = shrink(file)
	file.Close()
	if err != nil {
		return err
	}
	return os.Remove(path)
}

// shrink cuts one portion after the other off the end of a file, until there is only one left.
func shrink(file *os.File) error {
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	for size := stat.Size() - portionSize; size > 0; size -= portionSize {
		if err := file.Truncate(size); err != nil {
			return err
		}
		if err := syncFile(file); err != nil {
			return err
		}
	}
	return nil
}
