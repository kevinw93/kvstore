// kvserver runs one storage node.
//
//	kvserver -addr 127.0.0.1:7001 -nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"slices"
	"strings"
	"time"

	"kvstore/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "address to listen on, which must appear in -nodes")
	nodes := flag.String("nodes", "", "comma-separated addresses of every node")
	replicas := flag.Int("replicas", 3, "copies of each key")
	vnodes := flag.Int("vnodes", 64, "virtual nodes per server")
	flag.Parse()

	all := strings.Split(*nodes, ",")
	if !slices.Contains(all, *addr) {
		log.Fatalf("-addr %s is not in -nodes %q", *addr, *nodes)
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	srv := server.Start(ln, server.Config{
		Self: *addr, Nodes: all, Replicas: *replicas, VNodes: *vnodes, Timeout: time.Second,
	})
	log.Printf("serving on %s", *addr)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop
	srv.Close()
}
