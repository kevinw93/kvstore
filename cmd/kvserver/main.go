// kvserver runs one storage node.
//
//	kvserver -addr 127.0.0.1:7001
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"

	"kvstore/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "address to listen on")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	srv := server.Start(ln)
	log.Printf("serving on %s", *addr)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop
	srv.Close()
}
