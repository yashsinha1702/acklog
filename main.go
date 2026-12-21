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
	flag.Parse()

	server, err := Listen(*address, *dataDir, *syncWrites, *groupDelay)
	if err != nil {
		log.Fatalf("could not start: %v", err)
	}
	log.Printf("listening on %s, with %d topics loaded from the folder %q", server.Addr(), len(server.topics.all()), *dataDir)

	if err := server.Serve(); err != nil {
		log.Fatalf("server stopped: %v", err)
	}
}
