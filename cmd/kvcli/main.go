// kvcli reads and writes keys and changes cluster membership.
//
//	kvcli -nodes 127.0.0.1:7001 put greeting hello
//	kvcli -nodes 127.0.0.1:7001 get greeting
//	kvcli -nodes 127.0.0.1:7001 join 127.0.0.1:7006
//	kvcli -nodes 127.0.0.1:7001 leave 127.0.0.1:7006
//
// -nodes only needs one live node. The client learns the rest from it.
package main

import (
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"kvstore/client"
)

func main() {
	nodes := flag.String("nodes", "", "comma-separated addresses of one or more nodes")
	replicas := flag.Int("replicas", 3, "copies of each key, matching the servers")
	vnodes := flag.Int("vnodes", 64, "virtual nodes per server, matching the servers")
	flag.Parse()

	seed := strings.Split(*nodes, ",")[0]
	current, err := client.Members(seed, time.Second)
	if err != nil {
		fail(err)
	}
	args := flag.Args()
	if len(args) == 2 && (args[0] == "join" || args[0] == "leave") {
		changeMembers(current, args[0], args[1], *replicas)
		return
	}

	c := client.New(current, *replicas, *vnodes, time.Second)
	defer c.Close()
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
	case len(args) == 1 && args[0] == "members":
		fmt.Println(strings.Join(current, "\n"))
	default:
		fmt.Fprintln(os.Stderr, "usage: kvcli -nodes addr put <key> <value> | get <key> | members | join <addr> | leave <addr>")
		os.Exit(2)
	}
}

func changeMembers(current []string, op, addr string, replicas int) {
	var next []string
	switch {
	case op == "join" && !slices.Contains(current, addr):
		next = append(slices.Clone(current), addr)
	case op == "leave" && slices.Contains(current, addr):
		next = slices.DeleteFunc(slices.Clone(current), func(n string) bool { return n == addr })
	default:
		fail(fmt.Errorf("can't %s %s: members are %v", op, addr, current))
	}

	start := time.Now()
	st, err := client.ChangeMembers(current, next, 2*time.Minute)
	if err != nil {
		fail(err)
	}
	fmt.Printf("%s %s in %v: %d of %d keys gained an owner (%.1f%%), %d of %d copies sent (%.1f%%), %d deleted\n",
		op, addr, time.Since(start).Round(time.Millisecond),
		st.Reowned, st.Keys, pct(st.Reowned, st.Keys),
		st.NewCopies, replicas*st.Keys, pct(st.NewCopies, replicas*st.Keys), st.Dropped)
}

func pct(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return 100 * float64(a) / float64(b)
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
