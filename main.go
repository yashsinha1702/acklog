package main

import (
	"flag"
	"fmt"
	"log"
	"strings"
	"time"
)

func main() {
	address := flag.String("addr", "", "address to listen on (default 127.0.0.1:9092, or the one in -brokers)")
	dataDir := flag.String("data", "", "folder where topics and messages are stored (default data, and with -id 1 it is data1)")
	brokers := flag.String("brokers", "", "to have copies of everything on several brokers: the addresses of all of them, like localhost:9092,localhost:9093,localhost:9094; every broker needs the same list")
	id := flag.Int("id", 0, "which one of the -brokers this is; the first in the list is 1")
	syncWrites := flag.Bool("fsync", true, "wait for the disk to confirm each write before answering; slower, but survives a power cut")
	groupDelay := flag.Duration("group-delay", 3*time.Second, "how long a new consumer group waits for more consumers to join before it shares out the partitions")
	advertised := flag.String("advertise", "", "address that clients are told to connect to, when it is not the one in -addr: for a broker in a container or behind a proxy; with -brokers it is a list, with an address for each of them")
	journalMegabytes := flag.Int64("journal-size", journalSize, "how long the journal gets, in megabytes, before the broker makes a checkpoint and starts a new one; a shorter one makes the next start faster")
	metrics := flag.String("metrics", "", "address where the broker shows how it is doing, for a browser or for Prometheus, like localhost:9101; without it there is no such page")
	lockTime := flag.Duration("lock-time", shareLockTime, "how long a consumer in a share group has to acknowledge a message before it is handed to another consumer")
	flag.Parse()
	if *lockTime <= 0 {
		log.Fatalf("-lock-time has to be more than no time at all, and it is %v", *lockTime)
	}
	if *journalMegabytes <= 0 {
		log.Fatalf("-journal-size has to be at least 1, and it is %d", *journalMegabytes)
	}

	all := alone()
	defaultAddress, defaultDir := "127.0.0.1:9092", "data"
	if (*brokers == "") != (*id == 0) {
		log.Fatal("-brokers and -id belong together: the list of all brokers, and which of them this one is")
	}
	if *brokers != "" {
		list := splitList(*brokers)
		var err error
		if all, err = newCluster(*id, list, tickTime); err != nil {
			log.Fatalf("could not use -brokers and -id: %v", err)
		}
		defaultAddress, defaultDir = list[*id-1], fmt.Sprint("data", *id)
	}
	if *address == "" {
		*address = defaultAddress
	}
	if *dataDir == "" {
		*dataDir = defaultDir
	}

	server, err := Listen(*address, *dataDir, *syncWrites, *groupDelay, all)
	if err != nil {
		log.Fatalf("could not start: %v", err)
	}
	if *advertised != "" {
		if err := server.Advertise(splitList(*advertised)); err != nil {
			log.Fatalf("could not use -advertise: %v", err)
		}
		log.Printf("telling clients to connect to %s", *advertised)
	}
	server.shares.lockTime = *lockTime
	server.storage.journal.setSize(*journalMegabytes * 1024 * 1024)
	if *metrics != "" {
		if err := server.ShowMetrics(*metrics); err != nil {
			log.Fatalf("could not use -metrics: %v", err)
		}
	}
	log.Printf("listening on %s, with %d topics loaded from the folder %q", server.Addr(), len(server.topics.all()), *dataDir)

	if err := server.Serve(); err != nil {
		log.Fatalf("server stopped: %v", err)
	}
}

// splitList takes a list like "a:1, b:2" apart.
func splitList(text string) []string {
	return strings.Split(strings.ReplaceAll(text, " ", ""), ",")
}
