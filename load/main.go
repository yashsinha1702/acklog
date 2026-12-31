// Load sends messages to a broker at a fixed speed, and measures from outside how long
// clients have to wait. It is a program of its own, and knows no more about the brokers than
// any Kafka client does.
//
//	go run ./load                                1,000 messages a second for 30 seconds, to 127.0.0.1:9092
//	go run ./load -rate 50000 -clients 100       more messages, from more clients
//	go run ./load -workers 10                    a share group takes the messages
//	go run ./load -brokers localhost:9092,localhost:9093,localhost:9094
//
// # Why at a fixed speed
//
// The simplest way to measure a broker is a loop: send a message, wait for the answer, write
// down how long that took, send the next one. But when the broker stands still for a second,
// the loop does, too. It writes down one message that took a second. In real life nobody
// stops because a broker does. At 1,000 messages a second there would be a thousand that had
// to wait, and the loop has never sent 999 of them. The more a broker keeps people waiting,
// the fewer messages it is measured with. (This mistake is known as "coordinated omission".)
//
// So here it is known before the run when each message is due. Its clock begins to run then,
// even if it cannot be sent yet because the client is still waiting for an answer:
//
//	the broker         works |      stands still      | works
//	a loop sends     x  x  x  x----------------------->x  x  x         one had to wait
//	this one sends   x  x  x  x----------------------->x  x  x
//	                             x-------------------->
//	                                x----------------->                everyone who came
//	                                   x-------------->                had to wait
//	                                      x----------->
//
// The table in the end also has the time that the requests alone took. That is what one gets
// if the clock begins to run only when a message is sent.
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"
)

func main() {
	log.SetFlags(0)
	var s settings
	brokers := flag.String("brokers", "127.0.0.1:9092", "the addresses of the brokers; one of them is enough, but if that one is down when the run begins, nobody finds the others")
	flag.Float64Var(&s.rate, "rate", 1000, "how many messages a second, from all clients together")
	flag.DurationVar(&s.lasts, "time", 30*time.Second, "how long to go on like that")
	flag.IntVar(&s.size, "size", 100, "how many bytes a message has")
	flag.IntVar(&s.clients, "clients", 10, "how many clients send, in turns")
	flag.IntVar(&s.partitions, "partitions", 1, "how many partitions the topic has; every run creates a topic of its own")
	flag.IntVar(&s.workers, "workers", 0, "how many workers of a share group take the messages; without it, there is an ordinary consumer for every partition")
	flag.DurationVar(&s.timeout, "timeout", 30*time.Second, "how long a client waits for an answer until it asks somebody else; the default is that of Kafka's own client")
	flag.DurationVar(&s.every, "every", time.Second, "how often there is a line that says how it goes")
	flag.Parse()
	s.brokers = strings.Split(*brokers, ",")
	if s.rate <= 0 || s.lasts <= 0 || s.clients < 1 || s.partitions < 1 || s.workers < 0 || s.timeout <= 0 || s.every <= 0 {
		log.Fatal("one of the numbers is too small")
	}
	if s.size < leastSize {
		log.Fatalf("a message needs at least %d bytes, to say which one it is and since when it waits", leastSize)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	l, err := run(s, os.Stdout, stop)
	if err != nil {
		log.Fatal(err)
	}
	if !l.allIsWell() {
		os.Exit(1)
	}
}
