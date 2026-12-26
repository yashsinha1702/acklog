package main

import (
	"context"
	"errors"
	"math"
	"time"
)

// With several brokers, clients have to talk to the one that leads. This is how
// they find it, and how they find the next one when it is gone.
//
// A client is given the address of one broker or more to begin with. It
// connects to any of them, and asks with Metadata which brokers there are and
// who leads. Then it goes to the leader:
//
//	client                  broker 1                broker 2 (leads)
//	   | -- "who leads?" ----> | -- "who leads?" ----> |
//	   | <--- "broker 2" ----- | <--- "broker 2" ----- |
//	   | -- messages --------------------------------> |
//
// There are three kinds of requests:
//
//   - Some can go to any broker, because a client sends them when it does not
//     know yet who leads, or because Kafka's own brokers all take them. A broker
//     that does not lead passes them on to the one that does, and gives the
//     client that one's answer. So a client hears who leads from the leader
//     itself, and not from somebody who may have missed something.
//   - All others are for the leader, and any other broker refuses them. The
//     error says that this is the wrong broker. Clients know that error from
//     Kafka: they ask again who leads, and go there.
//   - ApiVersions has the same answer everywhere.
//
// # When the leader is gone
//
// If the leader dies, its clients lose their connections, and ask another
// broker who leads. For a second or two nobody does, until the brokers have
// chosen the next one. The broker could say so. But then every client would
// decide for itself when to ask again, and most of them wait longer than they
// have to. So the broker keeps the question until it has an answer.
//
// If there is still no leader after 3 seconds, it hangs up. Maybe this broker is
// cut off from the others, and they have a leader that it knows nothing about.
// A client whose connection ends tries another broker. A client that is told
// "nobody leads" tends to ask the same broker again, and that could go on for
// ever.
//
// If it is the leader that is cut off, it stops leading on its own (raft.go), and
// everyone who is waiting for something there is woken up. It does not know who
// leads now, so it hangs up on them, too. To its clients it looks as if it had
// died, and they know what to do then.
//
// Some of them come back at once, and ask who leads. This broker does not keep their
// question. It would be the last one to know, and there is another reason: clients
// that think that it still leads send it messages, right behind the question, and
// those would have to wait as well. A client that hears of the new leader from
// somebody else in the meantime has some of its messages here, and some there.
// librdkafka can lose the order then. It notices, and begins to number its messages
// anew (producers.go), and then some can be stored twice.
//
// # A leader that does not know that it is over
//
// A leader that is cut off, or whose program stands still for a moment, finds out late
// that the others have another leader. For up to a second it goes on. What it wants to
// store does not count any more, so that does no harm. But it can also tell a client
// something that is not true any more.
//
// Mostly that does not matter either. A client that reads messages gets fewer of them for a
// moment, but no wrong ones. Some answers are different, though:
//
//   - How far a group has got, and where a partition ends. If a consumer takes over from
//     another one and gets an old answer, it does some of the work again.
//   - Whether a member of a consumer group still has its partitions, and which ones. The next
//     leader may have given them to somebody else by now.
//
// So before the leader answers one of these, it makes sure that it still leads (see
// stillLeads).

// leaderTicks is how long a client's request waits for a leader, in ticks. Most
// elections are over after 10 to 20.
const leaderTicks = 30

// errNoLeader is why a broker hangs up on a client that it cannot help.
var errNoLeader = errors.New("this broker does not know who leads")

// isForAnyBroker says whether clients may send this request to any broker.
func isForAnyBroker(apiKey int16) bool {
	switch apiKey {
	case apiKeyMetadata, apiKeyFindCoordinator, apiKeyCreateTopics, apiKeyInitProducerId:
		return true
	}
	return false
}

// leads says whether this broker leads.
func (s *Server) leads() bool {
	term, _ := s.storage.journal.leads()
	return term != 0
}

// stillLeads makes sure that this broker leads. If it says yes, this broker knows about
// everything that a client was told before stillLeads was called.
//
// It puts an empty change into the journal, and waits until that one counts. That only
// happens if most of the brokers still follow this one, and everything before it has been
// carried out by then. A broker that is alone does not need all that. And a broker that
// knows that it does not lead should say so right away: if its disk hangs, the journal
// could take a long time.
func (s *Server) stillLeads() bool {
	if !s.leads() || len(s.cluster.links) == 0 {
		return s.leads()
	}
	_, err := s.storage.journal.add(nil).wait()
	return err == nil
}

// knowsLeader says whether this broker leads, or knows who does.
func (s *Server) knowsLeader() bool {
	leader, _ := s.storage.journal.currentLeader()
	return leader != nobody
}

// askLeader passes a client's request on to the leader, and returns the answer.
// If nobody leads at the moment, it waits a little for the next leader.
//
// If this broker leads itself, there is nobody to ask, and askLeader returns nil.
func (s *Server) askLeader(request []byte) (answer []byte, err error) {
	timeIsUp := time.After(s.maxLeaderWait)
	for !s.leads() {
		if s.storage.journal.hasJustLed(s.maxLeaderWait) {
			return nil, errNoLeader
		}
		leader, changed := s.storage.journal.currentLeader()
		var tryAgain <-chan time.Time // never, unless there is somebody to ask
		if l := s.cluster.link(leader); l != nil {
			if answer := l.ask(request, changed); answer != nil {
				return answer, nil
			}
			// Maybe it has just stopped leading, and is going to win the next election as
			// well. Then nothing changes for this broker.
			tryAgain = time.After(retryTicks * s.cluster.tickTime)
		}
		select {
		case <-changed:
		case <-tryAgain:
		case <-timeIsUp:
			return nil, errNoLeader
		case <-s.closing:
			return nil, errNoLeader
		}
	}
	return nil, nil
}

// ask sends a client's request to another broker, on a connection of its own,
// and returns the answer. It returns nil if there is none. It does not wait any
// longer when that broker does not lead any more: maybe it is the one that has
// been cut off.
//
// The other broker takes this one for a client. If it does not lead any more
// either, it passes the request on again. That cannot go round in circles: a
// broker that has led knows that before anyone else does, so it only passes
// the request on to somebody who has led after it.
func (l *link) ask(request []byte, leaderChanged <-chan struct{}) []byte {
	ctx, giveUp := context.WithTimeout(context.Background(), quietTicks*l.tickTime)
	defer giveUp()
	go func() {
		select {
		case <-leaderChanged:
			giveUp()
		case <-ctx.Done():
		}
	}()

	conn, err := l.dial(ctx, l.address)
	if err != nil {
		return nil
	}
	context.AfterFunc(ctx, func() { conn.Close() })
	if err := writeFrame(conn, request); err != nil {
		return nil
	}
	answer, err := readFrameUpTo(conn, math.MaxInt32)
	if err != nil {
		return nil
	}
	return answer
}
