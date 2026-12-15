package main

import (
	"flag"
	"log"
)

func main() {
	address := flag.String("addr", "127.0.0.1:9092", "address to listen on")
	flag.Parse()

	server, err := Listen(*address)
	if err != nil {
		log.Fatalf("could not start: %v", err)
	}
	log.Printf("listening on %s", server.Addr())

	if err := server.Serve(); err != nil {
		log.Fatalf("server stopped: %v", err)
	}
}
