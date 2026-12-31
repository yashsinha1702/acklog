package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

// client has a connection to the broker that leads. If that one lets it down, it asks who leads
// now. It has one request under way at a time.
//
// All Kafka clients do that. But this one takes only a short break before it tries again, and
// it asks all brokers at once who leads. So it shows how long the brokers keep people waiting,
// and not how much time a client loses by itself.
type client struct {
	brokers   []string
	topic     string
	partition int32         // it needs the broker that leads this partition of the topic
	timeout   time.Duration // how long it waits for an answer

	conn    net.Conn // nil if there is none
	topicID [16]byte // known as soon as there was a connection
}

const (
	shortBreak    = 10 * time.Millisecond // before somebody tries again
	findingTakes  = 5 * time.Second       // the longest that a broker may take to say who leads
	longestAnswer = 100_000_000           // in bytes; if it is longer, that is no Kafka broker
)

// ask sends a request to the broker that leads, and returns the answer. If there is an error,
// nobody knows whether the broker has got the request.
func (c *client) ask(r *request) (*answer, error) {
	if c.conn == nil {
		if err := c.findLeader(); err != nil {
			return nil, err
		}
	}
	return ask(c.conn, r, c.timeout)
}

// hangUp makes the client look for the leader before its next question.
func (c *client) hangUp() {
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}

// findLeader connects to the broker that leads. It goes by the first good answer. A broker that
// stands still does not give any, and nobody has to wait for that.
func (c *client) findLeader() error {
	type answered struct {
		topicInfo
		err error
	}
	answers := make(chan answered, len(c.brokers))
	for _, broker := range c.brokers {
		go func() {
			about, err := askAbout(broker, c.topic)
			answers <- answered{about, err}
		}()
	}
	var problem error
	for range c.brokers {
		about := <-answers
		if about.err != nil {
			problem = about.err
			continue
		}
		leader := about.leaders[c.partition]
		if leader == "" {
			problem = fmt.Errorf("nobody leads partition %d", c.partition)
			continue
		}
		conn, err := net.DialTimeout("tcp", leader, findingTakes)
		if err != nil {
			problem = err
			continue
		}
		c.conn, c.topicID = conn, about.id
		return nil
	}
	return problem
}

// askOnce asks any broker, on a connection that is only for this question.
func askOnce(broker string, r *request) (*answer, error) {
	conn, err := net.DialTimeout("tcp", broker, findingTakes)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return ask(conn, r, findingTakes)
}

// ask sends a request and waits for the answer. Both begin with their length.
func ask(conn net.Conn, r *request, timeout time.Duration) (*answer, error) {
	conn.SetDeadline(time.Now().Add(timeout))
	binary.BigEndian.PutUint32(r.bytes, uint32(len(r.bytes)-4))
	if _, err := conn.Write(r.bytes); err != nil {
		return nil, err
	}
	var start [4]byte
	if _, err := io.ReadFull(conn, start[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(start[:])
	if length > longestAnswer {
		return nil, fmt.Errorf("%s does not speak like a Kafka broker", conn.RemoteAddr())
	}
	a := &answer{bytes: make([]byte, length), flexible: r.flexible}
	if _, err := io.ReadFull(conn, a.bytes); err != nil {
		return nil, err
	}
	a.int32() // the number from the request
	a.extras()
	return a, nil
}

// check returns what is wrong with an answer: it ended too soon, or the broker has sent an
// error code. Kafka has a list of these codes at
// https://kafka.apache.org/protocol#protocol_error_codes
func (a *answer) check(code int16) error {
	if a.err != nil {
		return a.err
	}
	if code != 0 {
		return fmt.Errorf("a broker answered with error %d", code)
	}
	return nil
}

// tryFor tries something again and again until it works, or until the time is up.
func tryFor(patience time.Duration, try func() error) error {
	for began := time.Now(); ; time.Sleep(shortBreak) {
		if err := try(); err == nil || time.Since(began) > patience {
			return err
		}
	}
}
