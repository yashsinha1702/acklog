package main

import (
	"log"
	"time"
)

// A disk can fail in two ways. It can say so, and then the broker stops (see fail
// in journal.go). Or it says nothing, and whoever waits for it waits. Disks in the
// cloud do that now and then, for seconds or for minutes, and so does a disk that
// is about to die.
//
// The goroutine that does the work of the journal waits then, too. So this broker
// gives no sign of life any more, and after a second or two the others choose a
// new leader. That is how it should be. It is why the signs of life do not come
// from a goroutine of their own: a broker that gets nothing done would go on
// saying that all is well.
//
// But if it was the leader whose disk hangs, its clients would not hear of that.
// They are still connected, and wait for answers that do not come. And if somebody
// asks this broker who leads, it would say: I do. The goroutine that should know
// better hangs.
//
// So a second goroutine watches the first one. It never touches the disk. When a
// round of the journal takes so long that the others may be choosing a new leader
// already, this broker does not lead any more:
//
//   - It hangs up on everyone. It would not be enough to answer those who wait for
//     the journal. Others may be waiting for a lock, and whoever holds that waits
//     for the disk.
//   - Clients that come back are sent to the next leader. While the disk hangs,
//     nobody takes in what the other brokers send, so it is thrown away. But it
//     shows who leads now.
//   - When the disk works again, this broker follows, even if nobody else leads yet.
//     Then there is an election, like after any other leader.
//
// A single broker does none of this. Its clients have nowhere else to go.

// watch looks after the goroutine in run, until that has come to its end.
//
// There is a round at every tick at least. So if it is still the same one after
// a few ticks, it hangs. That is counted in ticks of this goroutine, and not in
// seconds, so that nothing happens if the whole program was stopped for a while.
func (j *journal) watch() {
	clock := time.NewTicker(j.tickTime)
	defer clock.Stop()

	round, since, ticks := int64(0), time.Now(), 0
	for {
		select {
		case <-clock.C:
		case <-j.stopped:
			return
		}
		if now := j.currentRound(); now != round {
			if ticks >= electionTicks {
				log.Printf("the disk has answered after %v", time.Since(since).Round(time.Millisecond))
			}
			round, since, ticks = now, time.Now(), 0
			continue
		}
		ticks++
		if ticks == electionTicks {
			j.giveUp()
			log.Printf("the disk has not answered for %v. This broker cannot do anything until it does, and does not lead", time.Since(since).Round(time.Millisecond))
		}
	}
}

func (j *journal) currentRound() int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.rounds
}

// giveUp is called when the disk hangs. If this broker leads, it does not from now
// on, and the server is told to hang up on everyone.
func (j *journal) giveUp() {
	j.mu.Lock()
	defer j.mu.Unlock()

	j.hangs = true
	if j.leader != j.vote.id {
		return
	}
	j.leading = 0
	j.changeLeader(nobody, j.term)
	select {
	case j.gaveUp <- struct{}{}:
	default: // it has been told already, and did not get to it yet
	}
}

// hasHung says whether the disk has hung since the round before this one.
func (j *journal) hasHung() bool {
	j.mu.Lock()
	defer j.mu.Unlock()

	hung := j.hangs
	j.hangs = false
	return hung
}

// watchDisk looks after the clients when something is wrong with the disk of this
// broker. It is only for a broker that has others.
//
// If the disk fails, the server stops. Clients would stay connected to it, although
// it cannot do anything for them any more. When their connections end, they go and
// look for the new leader.
func (s *Server) watchDisk() {
	for {
		select {
		case <-s.storage.journal.failed:
			s.Close()
			return
		case <-s.storage.journal.gaveUp:
			s.hangUp()
		case <-s.closing:
			return
		}
	}
}

// hangUp ends all connections. The goroutines that serve them may still be waiting
// for the disk, but nobody waits for them any more.
//
// This is also the end of the connections on which the other brokers send their
// messages. They connect again as soon as they have something to say.
func (s *Server) hangUp() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for conn := range s.connections {
		conn.Close()
	}
}
