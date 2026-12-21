package main

// A producer that numbers its batches needs a producer ID that no other
// producer has or ever had. The partitions remember what each ID has sent,
// and they still know it after a restart (see producers.go). If an ID were
// handed out a second time, the first batch of its new owner could look like
// a batch that the old owner already stored, and it would be thrown away.
//
// The IDs are counted up from 0. The one thing to get right is that the count
// must not start from 0 again when the broker restarts. So it is kept in a
// small file.
//
// Writing that file for every new producer would be slow. Instead the broker
// reserves a thousand IDs at a time: the file holds the first ID that is not
// reserved yet. After a restart the broker carries on from the number in the
// file. The reserved IDs that it had not handed out yet are skipped. There
// are enough of them: with a thousand new producers every second they would
// last for nearly 300 million years.

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

const (
	// The name starts with a character that topic names cannot contain, so
	// the file can never be taken for a topic's folder.
	producerIDsFileName = "~producer-ids"

	// reservedAtOnce is how many producer IDs one write to the file reserves.
	reservedAtOnce = 1000
)

// producerIDs hands out producer IDs.
type producerIDs struct {
	path string

	mu       sync.Mutex
	next     int64 // the ID that the next producer gets
	reserved int64 // every ID below this one is reserved in the file
}

// openProducerIDs reads from the file how far the IDs are used up. If there is
// no file, no ID has been handed out yet.
func openProducerIDs(path string) (*producerIDs, error) {
	ids := &producerIDs{path: path}

	contents, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return ids, nil
	}
	if err != nil {
		return nil, err
	}

	reserved, err := strconv.ParseInt(strings.TrimSpace(string(contents)), 10, 64)
	if err != nil || reserved < 0 {
		return nil, fmt.Errorf("%s should hold one number, the first producer ID that is not reserved, but it holds %q", path, contents)
	}
	ids.next, ids.reserved = reserved, reserved
	return ids, nil
}

// take returns a producer ID that was never handed out before.
func (ids *producerIDs) take() (int64, error) {
	ids.mu.Lock()
	defer ids.mu.Unlock()

	if ids.next == ids.reserved {
		if ids.reserved > math.MaxInt64-reservedAtOnce {
			return 0, errors.New("every producer ID has been handed out")
		}
		if err := ids.reserve(ids.reserved + reservedAtOnce); err != nil {
			return 0, err
		}
	}

	id := ids.next
	ids.next++
	return id, nil
}

// reserve records in the file that every ID below upTo is taken.
//
// The number is written to a new file, which is then renamed over the old one.
// A rename happens in one step, so the file never holds half a number.
//
// This waits for the disk even when the broker was told not to (-fsync=false).
// It happens once in a thousand producers, and an ID that is handed out twice
// can cost a message.
func (ids *producerIDs) reserve(upTo int64) error {
	unfinished := ids.path + unfinishedSuffix
	if err := writeAndSync(unfinished, []byte(strconv.FormatInt(upTo, 10)+"\n")); err != nil {
		return err
	}
	if err := os.Rename(unfinished, ids.path); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(ids.path)); err != nil {
		return err
	}

	ids.reserved = upTo
	return nil
}
