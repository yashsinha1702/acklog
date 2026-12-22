package main

import (
	"flag"
	"log"
	"time"
)

func main() {
	address := flag.String("addr", "127.0.0.1:9092", "address to listen on")
	dataDir := flag.String("data", "data", "folder where topics and messages are stored")
	syncWrites := flag.Bool("fsync", true, "wait for the disk to confirm each write before answering; slower, but survives a power cut")
	groupDelay := flag.Duration("group-delay", 3*time.Second, "how long a new consumer group waits for more consumers to join before it shares out the partitions")
	advertised := flag.String("advertise", "", "address that clients are told to connect to, when it is not the one in -addr: for a broker in a container or behind a proxy")
	lockTime := flag.Duration("lock-time", shareLockTime, "how long a consumer in a share group has to acknowledge a message before it is handed to another consumer")
	flag.Parse()
	if *lockTime <= 0 {
		log.Fatalf("-lock-time has to be more than no time at all, and it is %v", *lockTime)
	}

	server, err := Listen(*address, *dataDir, *syncWrites, *groupDelay)
	if err != nil {
		log.Fatalf("could not start: %v", err)
	}
	if *advertised != "" {
		if err := server.Advertise(*advertised); err != nil {
			log.Fatalf("could not use -advertise: %v", err)
		}
		log.Printf("telling clients to connect to %s", *advertised)
	}
	server.shares.lockTime = *lockTime
	log.Printf("listening on %s, with %d topics loaded from the folder %q", server.Addr(), len(server.topics.all()), *dataDir)

	if err := server.Serve(); err != nil {
		log.Fatalf("server stopped: %v", err)
	}
}
