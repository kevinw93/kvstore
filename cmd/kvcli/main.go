// kvcli reads and writes keys.
//
//	kvcli -nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 put greeting hello
//	kvcli -nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 get greeting
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"kvstore/client"
)

func main() {
	nodes := flag.String("nodes", "", "comma-separated addresses of every node")
	replicas := flag.Int("replicas", 3, "copies of each key, matching the servers")
	vnodes := flag.Int("vnodes", 64, "virtual nodes per server, matching the servers")
	flag.Parse()

	c := client.New(strings.Split(*nodes, ","), *replicas, *vnodes, time.Second)
	defer c.Close()
	args := flag.Args()
	switch {
	case len(args) == 3 && args[0] == "put":
		if err := c.Put(args[1], args[2]); err != nil {
			fail(err)
		}
		fmt.Println("OK")
	case len(args) == 2 && args[0] == "get":
		value, found, err := c.Get(args[1])
		if err != nil {
			fail(err)
		}
		if !found {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(value)
	default:
		fmt.Fprintln(os.Stderr, "usage: kvcli -nodes a,b,c put <key> <value> | get <key>")
		os.Exit(2)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
