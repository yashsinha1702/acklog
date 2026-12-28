package main

import (
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"
)

// In the game of kill_test.go, a share group works through the messages, too. This file
// has its consumers, and the list on which they write down what happens.
//
// They behave like all kinds of real ones. Mostly a consumer finishes a message soon. But
// it can also give it back, or say that nobody can process it. It can forget it, or take so
// long that its time is up. And now and then a consumer is gone, with messages in its hands.
//
// The list has every message, every time that it was handed out, and what became of it. So
// it shows whether the broker keeps its promises: one at a time, done is done, too late, and
// nobody forgotten (see report_test.go).
//
// There is a second group with a topic of its own. It finishes its few messages right away,
// and no new ones are coming. But its consumer goes on asking. If a broker has forgotten what
// the first group has done, nobody may ever notice, because that group always does something
// new, and that reminds the broker. Nothing reminds it of what the second group has done.

const killLockTime = 400 * time.Millisecond // how long a message is locked for a consumer

// jobList is what the consumers of a share group write down. To them a message is a job.
type jobList struct {
	report     *report
	group      string
	topic      string // the one that the group works through
	id         topicID
	partitions int32

	mu   sync.Mutex
	jobs map[jobPlace]*job
}

// newJobList creates the topic for a share group, and a list with nothing on it.
func (g *killGame) newJobList(group, topic string, partitions int32) *jobList {
	id := g.createTopic(topic, partitions)
	return &jobList{report: g.report, group: group, topic: topic, id: id, partitions: partitions, jobs: make(map[jobPlace]*job)}
}

type jobPlace struct {
	partition int32
	offset    int64
}

// job is a message, as far as the consumers know.
type job struct {
	times    []delivery
	finished int16 // the number of the time in which it was finished, and the broker has said so; or 0
	maybe    bool  // somebody has finished it, and never heard whether the broker took that in
}

// delivery is one time that a message was handed to a consumer.
type delivery struct {
	jobPlace
	number     int16 // the broker counts: the first time, the second time, and so on
	consumer   string
	asked, got time.Time // when the consumer asked for messages, and when it had this one
}

// news is what a consumer says about a message that it was handed.
type news struct {
	delivery
	what int8 // for example ackAccept
}

// ---- the consumers ----

// takeJobs is one consumer of a share group. When a broker lets it down, it goes to
// another one and starts anew. noMore is closed when no new messages are coming any more.
func (c *client) takeJobs(list *jobList, noMore chan struct{}) {
	for nothingLeft := false; !nothingLeft && !c.g.t.Failed(); {
		time.Sleep(rand.N(10 * time.Millisecond))
		var err error
		if nothingLeft, err = c.takeJobsFrom(c.choose(c.g.theLeader()), list, noMore); err != nil {
			c.findLeader()
		}
	}
}

// takeJobsFrom connects to a broker, joins the group, and works there until something goes
// wrong. When the connection ends, the messages that this consumer still has are free again.
//
// When no new messages are coming any more, the consumers finish what is left. A consumer
// only stops when the broker has said for a while, without a break, that there is nothing.
// By then all locks have run out. takeJobsFrom returns true in that case.
func (c *client) takeJobsFrom(i int, list *jobList, noMore chan struct{}) (nothingLeft bool, err error) {
	conn, err := c.connect(i)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	r, err := c.askOn(conn, i, shareHeartbeatRequest(list.group, c.name, joinEpoch, true, list.topic))
	if err != nil {
		return false, err
	}
	if decodeShareHeartbeat(c.g.t, r.buf).errorCode != errorNone {
		return false, errDoesNotLead
	}

	var toSay []news
	lastJob := time.Now()
	for epoch := openSessionEpoch; !c.g.t.Failed(); epoch = nextSessionEpoch(epoch) {
		if dice := rand.IntN(16); len(toSay) > 0 && dice < 4 {
			// Say it without asking for more. And now and then that is all.
			if dice == 0 {
				epoch = closeSessionEpoch
			}
			if err := c.sayOnly(conn, i, list, epoch, toSay); err != nil || dice == 0 {
				return false, err
			}
			toSay = nil
			continue
		}
		hurry := isClosed(noMore)
		if toSay, err = c.askForMore(conn, i, list, epoch, toSay, hurry); err != nil {
			return false, err
		}
		c.done.Add(1)
		if !hurry || len(toSay) > 0 {
			lastJob = time.Now()
		}
		if time.Since(lastJob) > 2*killLockTime {
			return true, nil
		}
		if gone := c.work(len(toSay), hurry); gone {
			return false, nil
		}
	}
	return false, nil
}

// askForMore says what became of messages, and asks for more. It returns what the consumer
// is going to say about the new ones. If it is in a hurry, it finishes all of them.
func (c *client) askForMore(conn net.Conn, i int, list *jobList, epoch int32, said []news, hurry bool) (toSay []news, err error) {
	g := c.g
	request := shareFetchFor(list.group, c.name, epoch, list.about(said)...)
	request.maxWaitMs, request.maxRecords = 30, 1+rand.Int32N(10)
	if hurry {
		request.maxRecords = 500
	}
	asked := time.Now()
	r, err := c.askOn(conn, i, request.bytes())
	got := time.Now()
	if err != nil {
		list.heard(said, asked, got, nobodyKnows)
		return nil, err
	}
	answer := decodeShareFetch(g.t, r.buf)
	if answer.errorCode != errorNone {
		list.heard(said, asked, got, answer.errorCode)
		return nil, fmt.Errorf("error %d: %s", answer.errorCode, answer.errorMessage)
	}
	for _, p := range answer.partitions {
		list.heard(only(said, p.index), asked, got, p.ackErrorCode)
		if p.errorCode != errorNone {
			err = errDoesNotLead
			continue
		}
		batches, problem := splitBatches(p.batches)
		if problem != nil {
			return nil, problem
		}
		if list == g.jobs { // other clients read these messages, too
			g.report.check("same for all", asked, got, g.compareWithOthers(i, p.index, batches))
		}
		for _, locked := range p.ranges {
			for offset := locked.first; offset <= locked.last; offset++ {
				d := delivery{jobPlace{p.index, offset}, locked.deliveries, c.name, asked, got}
				list.wasHandedOut(d)
				if what, says := decideAbout(d, hurry); says {
					toSay = append(toSay, news{d, what})
				}
			}
		}
	}
	return toSay, err
}

// sayOnly says what became of messages, without asking for more.
func (c *client) sayOnly(conn net.Conn, i int, list *jobList, epoch int32, said []news) error {
	sent := time.Now()
	r, err := c.askOn(conn, i, shareAcknowledgeBytes(list.group, c.name, epoch, list.about(said)...))
	if err != nil {
		list.heard(said, sent, time.Now(), nobodyKnows)
		return err
	}
	answer := decodeShareAcknowledge(c.g.t, r.buf)
	if answer.errorCode != errorNone {
		list.heard(said, sent, time.Now(), answer.errorCode)
		return fmt.Errorf("error %d: %s", answer.errorCode, answer.errorMessage)
	}
	for _, p := range answer.partitions {
		list.heard(only(said, p.index), sent, time.Now(), p.errorCode)
	}
	return nil
}

// about names all partitions for a request, with what there is to say about each.
func (list *jobList) about(said []news) []testSharePartition {
	all := make([]testSharePartition, list.partitions)
	for i := range all {
		all[i] = testSharePartition{topic: list.id, index: int32(i)}
	}
	for _, n := range said {
		all[n.partition].acks = append(all[n.partition].acks, one(n.offset, n.offset, n.what))
	}
	return all
}

// only returns the news about one partition.
func only(all []news, partition int32) []news {
	return slices.DeleteFunc(slices.Clone(all), func(n news) bool { return n.partition != partition })
}

// work is the time that a consumer needs for the messages it has. Sometimes that is longer
// than it has, and sometimes the consumer crashes in the middle of it, and is gone.
func (c *client) work(messages int, hurry bool) (gone bool) {
	switch dice := rand.IntN(40); {
	case hurry || messages == 0:
	case dice == 0:
		c.g.report.count("a consumer was gone, with messages in its hands", 1)
		return true
	case dice < 4:
		time.Sleep(rand.N(2 * killLockTime))
	default:
		time.Sleep(rand.N(20 * time.Millisecond))
	}
	return false
}

// decideAbout decides what a consumer does with a message. If says is false, it forgets the
// message, and the lock has to run out.
func decideAbout(d delivery, hurry bool) (what int8, says bool) {
	isBad := d.offset%40 == 39 // nobody can finish this one
	switch dice := rand.IntN(100); {
	case hurry:
		return ackAccept, true
	case isBad && dice < 50:
		return ackRelease, true
	case isBad:
		return 0, false
	case dice < 8:
		return ackRelease, true
	case dice < 12:
		return 0, false
	case dice < 15:
		return ackReject, true
	}
	return ackAccept, true
}

// looksForOldJobs is the second group. It has one consumer, and nothing to do for most of
// the time.
func (c *client) looksForOldJobs(stop chan struct{}) {
	list, nothingNew := c.g.oldJobs, make(chan struct{})
	close(nothingNew)
	batch := makeBatch("a few", "messages", "from", "the", "very", "beginning")
	_, err := c.askUntilDone(c.g.theLeader, produceRequest(7, -1, list.topic, 0, batch), func(r *reader) int16 {
		return decodeProduce(c.g.t, 7, r.buf)[0].errorCode
	})
	if err != nil {
		list.report.wentWrong("the old messages could not be stored: %v", err)
		return
	}
	for !isClosed(stop) && !c.g.t.Failed() {
		c.takeJobs(list, nothingNew)
		list.report.count("a share group was done with everything, and asked again", 1)
	}
}

// ---- the list ----

// find returns what the list has about a message. The caller holds the mutex.
func (list *jobList) find(at jobPlace) *job {
	if list.jobs[at] == nil {
		list.jobs[at] = &job{}
	}
	return list.jobs[at]
}

// wasHandedOut notes that a consumer was handed a message, and checks whether that is all
// right.
func (list *jobList) wasHandedOut(d delivery) {
	list.mu.Lock()
	defer list.mu.Unlock()
	j := list.find(d.jobPlace)

	// Every time has a number of its own, and the numbers go up. If two consumers were handed
	// a message as the first time, somebody did not know about the other one.
	problem := ""
	for _, other := range j.times {
		if other.number == d.number {
			problem = fmt.Sprintf("%v was handed to %s and to %s, and both times that was number %d", d.jobPlace, other.consumer, d.consumer, d.number)
		}
		if other.number > d.number && other.got.Before(d.asked) {
			problem = fmt.Sprintf("%v was handed out for time number %d, and after that for number %d", d.jobPlace, other.number, d.number)
		}
	}
	list.report.check("one at a time", d.asked, d.got, problem)

	if j.finished != 0 && d.number > j.finished {
		list.report.check("done is done", d.asked, d.got, fmt.Sprintf("%v was finished, and %s was handed it again", d.jobPlace, d.consumer))
	}
	if d.number > maxDeliveries {
		list.report.check("nobody forgotten", d.asked, d.got, fmt.Sprintf("%v was handed out %d times", d.jobPlace, d.number))
	}
	if d.number == maxDeliveries {
		list.report.count("a message was handed out for the fifth time", 1)
	}
	j.times = append(j.times, d)
}

// nobodyKnows is for news that have got no answer.
const nobodyKnows int16 = -1

// heard notes what a consumer was told about its news from one partition, and checks whether
// that is right. A broker takes all of the news, or none.
func (list *jobList) heard(said []news, sent, answered time.Time, code int16) {
	list.mu.Lock()
	defer list.mu.Unlock()

	hadAll := true // whether the consumer still had all of these messages when it was answered
	for _, n := range said {
		hadAll = hadAll && answered.Before(n.asked.Add(killLockTime))
	}
	for _, n := range said {
		j := list.find(n.jobPlace)
		again := false                              // whether somebody was handed the message after this consumer
		late := sent.After(n.got.Add(killLockTime)) // whether this consumer had lost it already
		for _, other := range j.times {
			if other.number > n.number {
				again = true
				late = late || other.got.Before(sent)
			}
		}
		isOver := n.what != ackRelease

		switch {
		case code == errorNone:
			if late {
				list.report.check("too late", sent, answered, fmt.Sprintf("%s did not have %v any more, and the broker has taken what it said about it", n.consumer, n.jobPlace))
			}
			if isOver {
				j.finished = n.number
				list.report.check("done is done", sent, answered, unless(!again, fmt.Sprintf("%v was finished, and somebody was handed it again", n.jobPlace)))
			}
		case code == errorInvalidRecordState && hadAll:
			list.report.check("one at a time", n.asked, answered, fmt.Sprintf("%s had %v, and the broker says that it does not", n.consumer, n.jobPlace))
		case code == errorInvalidRecordState && late:
			list.report.check("too late", sent, answered, "")
			list.report.count("a consumer was too late, and nobody listened to it any more", 1)
		case code == errorInvalidRecordState, code == errorShareSessionNotFound, code == errorInvalidShareSessionEpoch:
			// The broker has not taken any of it.
		default:
			// The broker does not lead any more, or there was no answer. The change may be in
			// the journal all the same.
			j.maybe = j.maybe || isOver
		}
	}
}

var givenUpLine = regexp.MustCompile(fmt.Sprintf(`share group "workers", topic "orders" partition (\d+): giving up on the message at offset (\d+): it was handed out %d times`, maxDeliveries))

// checkJobs checks, at the end of the game, that the share group has not forgotten any
// message. ends says how many there are in each partition.
func (g *killGame) checkJobs(ends [killPartitions]int64) {
	givenUp := make(map[jobPlace]bool)
	for i := range g.brokers {
		lines, _ := os.ReadFile(g.logFile(i))
		for _, found := range givenUpLine.FindAllSubmatch(lines, -1) {
			partition, _ := strconv.Atoi(string(found[1]))
			offset, _ := strconv.ParseInt(string(found[2]), 10, 64)
			givenUp[jobPlace{int32(partition), offset}] = true
		}
	}

	fifth := 0 // how many of these are in the list for the fifth time
	g.jobs.mu.Lock()
	defer g.jobs.mu.Unlock()
	for partition, end := range ends {
		for offset := range end {
			at := jobPlace{int32(partition), offset}
			j := g.jobs.find(at)
			if len(j.times) == 0 {
				g.report.check("nobody forgotten", time.Now(), time.Now(), fmt.Sprintf("nobody was ever handed %v", at))
				return
			}
			first, last := j.times[0], j.times[len(j.times)-1]
			isOver := j.finished != 0 || j.maybe || givenUp[at]
			g.report.check("nobody forgotten", first.asked, last.got, unless(isOver, fmt.Sprintf("%v was handed out for the last time %.1f seconds ago, for time number %d. Nobody has finished it, and nobody gets it any more", at, time.Since(last.got).Seconds(), last.number)))
			if !isOver {
				return // there may be thousands of them
			}
			if j.finished == 0 && givenUp[at] {
				g.report.count("a message was given up on after five times", 1)
			}
			if givenUp[at] && last.number == maxDeliveries {
				fifth++
			}
		}
	}

	// Now and then a consumer is handed a message and never hears of it, because the answer
	// gets lost. Then that time is not in the list. But mostly it is.
	if len(givenUp) >= 10 && fifth < len(givenUp)/2 {
		g.report.check("nobody forgotten", time.Now(), time.Now(), fmt.Sprintf("the broker gave up on %d messages after five times, it says, and only %d of them were handed out for the fifth time", len(givenUp), fifth))
	}
}

func (at jobPlace) String() string {
	return fmt.Sprintf("the message at offset %d of partition %d", at.offset, at.partition)
}
