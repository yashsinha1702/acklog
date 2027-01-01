package main

// A broker can be too far behind: it needs changes that the others have
// forgotten (raft.go). It was away for too long, or its disk is lost. Then it gets
// a copy of everything from the leader.
//
//	this broker                             the leader
//	    | -- "I need a copy" ----------------> |
//	    | <-- a checkpoint ------------------- |   "the file of orders 0 has 900 bytes"
//	    | -- "of orders 0 I have 700" -------> |
//	    | <-- the last 200 bytes of orders 0 - |
//
// The leader makes a checkpoint (checkpoint.go), as it does for itself now and
// then. It says how everything stands at this moment, only the messages are not in
// it. Of those this broker gets what is missing. That is enough, because the file
// of a partition is the same on all brokers, up to the end of the shorter one. So a
// broker that was away for a week gets the messages of a week, and one that has
// lost its disk gets everything.
//
// # In the meantime
//
// The leader goes on with its work. Its files only ever get longer, so it can send
// them up to the length in the checkpoint, however long that takes. The changes
// after the checkpoint come from the journal afterwards, as usual.
//
// If the copy took so long that the leader has forgotten those as well, this
// broker is still too far behind, and gets another copy. But by then it has most
// of it. So that one takes less time than the first one, and the next one less
// than that, until it has caught up.
//
// This broker goes on with its work, too. It has to, see "Old changes" in raft.go.
// So the copy is put together on the side, in clones of the logs (log.go). If the
// connection breaks, the next try goes on where this one has stopped, whoever
// leads by then.
//
// # When everything is there
//
// The broker makes sure that the disk has all of the messages. After that it needs
// a moment in which the journal does nothing, and puts the copy in the place of
// what it had. On the disk that happens in one step, when the checkpoint of the
// copy takes the place of the old one. If the broker is stopped before that, it
// goes on with what it had. If it is stopped after that, it goes on with the copy.
//
// # The format
//
// The request looks like a hello (broker_messages.go), but it has the api key
// 10001. The answer is the checkpoint, in the same bytes that are in the file on
// the disk. Then this broker sends 8 bytes for every partition in the checkpoint,
// in the same order: how much of its file it has. And then come the rest of the
// first file, the rest of the second one, and so on, with nothing in between.

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"time"
)

const (
	apiKeyCopy int16 = 10001

	// copyPiece is how much of a file the leader reads at once.
	copyPiece = 1024 * 1024
)

// copyRequest returns the request for a copy.
func copyRequest(h hello) []byte {
	request := h.bytes()
	binary.BigEndian.PutUint16(request, uint16(apiKeyCopy))
	return request
}

// isCopyRequest says whether a request is from another broker that needs a copy.
func isCopyRequest(request []byte) bool {
	return len(request) >= 2 && int16(binary.BigEndian.Uint16(request)) == apiKeyCopy
}

// ---- giving a copy ----

// giveCopy sends another broker everything that it does not have.
func (s *Server) giveCopy(conn net.Conn, request *reader) error {
	h, err := readHello(request)
	if err != nil {
		return err
	}
	if err := s.cluster.welcome(h); err != nil {
		return err
	}
	checkpoint := s.storage.checkpointNow()
	if _, err := conn.Write(appendEntry(nil, checkpoint)); err != nil {
		return nil // the other broker has gone away; it is going to ask again
	}
	var files []growingLog
	for _, note := range topicsIn(checkpoint) {
		t, _ := s.topics.getByID(note.id)
		for i, length := range note.lengths {
			files = append(files, growingLog{t.partitions[i], length})
		}
	}
	lengths := make([]byte, 8*len(files))
	if _, err := io.ReadFull(conn, lengths); err != nil {
		return nil
	}

	has := &reader{buf: lengths}
	for _, file := range files {
		for at := has.int64(); at < file.upTo; at += copyPiece {
			piece, err := file.readBytes(at, min(at+copyPiece, file.upTo))
			if err != nil {
				return fmt.Errorf("reading for a copy: %w", err)
			}
			if _, err := conn.Write(piece); err != nil {
				return nil
			}
		}
	}
	return nil
}

// growingLog is the log of a partition, and how long it is in a checkpoint. It may
// have grown since.
type growingLog struct {
	*partitionLog
	upTo int64
}

// topicsIn returns the topics in a checkpoint.
func topicsIn(checkpoint entry) []topicNote {
	fields := &reader{buf: checkpoint.change}
	new(producerIDs).readFrom(fields) // these come first
	return readTopicNotes(fields)
}

// checkpointNow returns a checkpoint of how everything stands now.
func (st *storage) checkpointNow() entry {
	j := st.journal
	j.atWork.Lock()
	defer j.atWork.Unlock()
	return st.noteEverything(j.raft.carriedOut, j.raft.termOf(j.raft.carriedOut))
}

// ---- getting a copy ----

// incomingCopy is a copy on its way to this broker, as far as it has come.
type incomingCopy struct {
	// Every log that this broker has gets a clone, and that one takes in the new
	// batches.
	clones map[*partitionLog]*partitionLog

	// The topics that this broker has never heard of.
	topics map[topicID]*topic

	// What the log says about this copy. One line is enough, until something
	// changes.
	missing int64 // how many bytes of messages were missing
	problem string
}

func newIncomingCopy() *incomingCopy {
	return &incomingCopy{clones: make(map[*partitionLog]*partitionLog), topics: make(map[topicID]*topic), missing: -1}
}

// catchUp gets a copy from the leader whenever this broker is too far behind.
func (s *Server) catchUp() {
	clock := time.NewTicker(s.cluster.tickTime)
	defer clock.Stop()

	c := newIncomingCopy()
	wait := 0 // for how many ticks it waits before it tries again
	for {
		select {
		case <-clock.C:
		case <-s.closing:
			return
		}
		needsCopy, leader := s.storage.journal.isTooFarBehind()
		if !needsCopy {
			c = newIncomingCopy()
			continue
		}
		l := s.cluster.link(leader)
		if wait--; wait > 0 || l == nil {
			continue // l is nil when nobody leads at the moment
		}
		if err := s.getCopy(l, c); err != nil {
			if err.Error() != c.problem && !isClosed(s.closing) {
				log.Printf("this broker is too far behind, and did not get a copy from broker %d: %v", leader, err)
			}
			c.problem, wait = err.Error(), retryTicks
		}
	}
}

// getCopy gets a copy from the leader. A part of it may be there already, from an
// earlier try.
func (s *Server) getCopy(from *link, c *incomingCopy) error {
	conn, err := from.dial(context.Background(), from.address)
	if err != nil {
		return err
	}
	if !s.track(conn) {
		conn.Close()
		return net.ErrClosed
	}
	defer s.serving.Done()
	defer s.forget(conn)
	defer conn.Close()

	if err := writeFrame(conn, copyRequest(from.hello)); err != nil {
		return err
	}
	// Whatever takes long between two pieces is the disk. The page with the numbers says so.
	defer s.storage.journal.noteCopy(false)
	answer := bufio.NewReaderSize(patientReader{conn, quietTicks * s.cluster.tickTime, s.storage.journal.noteCopy}, 256*1024)
	checkpoint, found, err := readEntry(answer, math.MaxInt64)
	if err != nil {
		return err
	}
	if !found {
		return errDamagedMessage
	}

	files, err := c.filesFor(checkpoint, s.topics, s.closing)
	if err != nil {
		return err
	}
	var has writer
	missing := int64(0)
	for _, file := range files {
		has.int64(file.length())
		missing += file.upTo - file.length()
	}
	if _, err := conn.Write(has.buf); err != nil {
		return err
	}
	if missing != c.missing {
		log.Printf("this broker is too far behind, and gets a copy from broker %d: everything up to change %d, with %d bytes of messages that are missing here",
			from.hello.to, checkpoint.number, missing)
		c.missing = missing
	}

	started := time.Now()
	for _, file := range files {
		if err := s.takeRest(file, answer); err != nil {
			return fmt.Errorf("%s: %w", file.path, err)
		}
	}
	used, err := s.storage.switchTo(checkpoint, c)
	if used {
		log.Printf("the copy was complete after %v, and the journal goes on after change %d", time.Since(started).Round(time.Millisecond), checkpoint.number)
	}
	return err
}

// takeRest reads the batches that are missing in a file, and writes them there.
//
// The disk gets them in portions, like those from clients (portions.go). But here it is
// better to wait for each portion. Messages from another broker can come faster than the
// disk takes them.
func (s *Server) takeRest(file growingLog, batches io.Reader) error {
	for file.length() < file.upTo {
		if err := file.takeNext(batches, file.upTo, true); err != nil {
			return err
		}
		if !file.hasPortion() {
			continue
		}
		if err := s.topics.makeSafe(file.partitionLog); err != nil {
			return err
		}
	}
	return nil
}

// filesFor returns the logs that the batches of a copy go into: one for every
// partition in the checkpoint, in its order.
func (c *incomingCopy) filesFor(checkpoint entry, topics *topicStore, closing <-chan struct{}) (files []growingLog, err error) {
	for _, note := range topicsIn(checkpoint) {
		t, known := topics.getByID(note.id)
		if known {
			delete(c.topics, note.id) // since the last try it has come with the journal
		} else if t, err = c.newTopic(note, topics, closing); err != nil {
			return nil, err
		}
		for i, length := range note.lengths {
			l := t.partitions[i]
			if known {
				l = c.cloneOf(l, length)
			}
			files = append(files, growingLog{l, length})
		}
	}
	return files, nil
}

// cloneOf returns the clone of a log that is going to be this long.
func (c *incomingCopy) cloneOf(l *partitionLog, length int64) *partitionLog {
	clone := c.clones[l]
	if clone == nil || clone.length() < l.length() || clone.length() > length {
		// This is the first try. Or since the last one, this broker has got on by
		// itself. Or there is another leader now, which has not carried out as much
		// as the last one.
		clone = l.clone()
		c.clones[l] = clone
	}
	return clone
}

// newTopic returns a topic that this broker has never heard of.
func (c *incomingCopy) newTopic(note topicNote, topics *topicStore, closing <-chan struct{}) (*topic, error) {
	t := c.topics[note.id]
	if t == nil {
		t = &topic{name: note.name, id: note.id}
		for i := range note.lengths {
			l := newPartitionLog(topics.partitionPath(t, i))
			if err := l.salvage(closing); err != nil {
				return nil, err
			}
			t.partitions = append(t.partitions, l)
		}
		c.topics[note.id] = t
	}
	for i, length := range note.lengths {
		if t.partitions[i].length() > length {
			t.partitions[i] = newPartitionLog(t.partitions[i].path) // see cloneOf
		}
	}
	return t, nil
}

// logs returns all logs that the messages of the copy are in.
func (c *incomingCopy) logs() (all []*partitionLog) {
	for _, clone := range c.clones {
		all = append(all, clone)
	}
	for _, t := range c.topics {
		all = append(all, t.partitions...)
	}
	return all
}

// switchTo puts a copy in the place of what this broker has, now that it is
// complete. It returns whether it did that.
func (st *storage) switchTo(checkpoint entry, c *incomingCopy) (used bool, err error) {
	j := st.journal
	for _, l := range c.logs() { // the disk has most of it already, but not the end
		if err := st.topics.makeSafe(l); err != nil {
			return false, err
		}
	}

	j.atWork.Lock()
	defer j.atWork.Unlock()
	j.checkpoints.Wait() // or one of its own could take the place of this one
	if err := j.failure(); err != nil {
		return false, err
	}
	if !j.raft.canUse(checkpoint) {
		return false, nil
	}
	if err := j.startFrom(checkpoint, func() error { return st.storeCheckpoint(checkpoint) }); err != nil {
		return false, j.fail(err)
	}

	for l, clone := range c.clones {
		l.become(clone)
	}
	for _, t := range c.topics {
		st.topics.put(t)
		for _, l := range t.partitions {
			if err := l.cutOff(); err != nil { // see salvage
				return false, j.fail(err)
			}
		}
	}
	fields := &reader{buf: checkpoint.change}
	st.producerIDs.readFrom(fields)
	readTopicNotes(fields)
	st.offsets.readFrom(fields)
	st.shares.readFrom(fields)
	st.groups.readFrom(fields)
	if fields.err != nil {
		return false, j.fail(fields.err)
	}
	j.noteProgress()
	*c = *newIncomingCopy() // what was in it belongs to the broker now
	return true, nil
}

// patientReader reads from a connection, and gives up when nothing has come for a
// while.
type patientReader struct {
	conn     net.Conn
	patience time.Duration
	use      func(bool) // told true when something has come and is used, and false when more is needed
}

func (r patientReader) Read(p []byte) (int, error) {
	r.use(false)
	defer r.use(true)
	r.conn.SetReadDeadline(time.Now().Add(r.patience))
	return r.conn.Read(p)
}
