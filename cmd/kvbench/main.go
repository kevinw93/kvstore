// kvbench measures throughput and latency against a running cluster.
//
//	kvbench -nodes 127.0.0.1:7001 -clients 32 -keys 10000 -duration 10s -reads 0.5
//
// It first writes every key once, then runs a mix of reads and writes on
// random keys for the given duration.
package main

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"kvstore/client"
)

type sample struct {
	read    bool
	latency time.Duration
	err     error
}

func main() {
	nodes := flag.String("nodes", "127.0.0.1:7001", "one or more node addresses")
	clients := flag.Int("clients", 32, "concurrent clients")
	keys := flag.Int("keys", 10000, "distinct keys")
	duration := flag.Duration("duration", 10*time.Second, "length of the mixed phase")
	reads := flag.Float64("reads", 0.5, "fraction of operations that are reads")
	size := flag.Int("size", 100, "value size in bytes")
	replicas := flag.Int("replicas", 3, "copies of each key, matching the servers")
	vnodes := flag.Int("vnodes", 64, "virtual nodes per server, matching the servers")
	flag.Parse()

	members, err := client.Members(strings.Split(*nodes, ",")[0], time.Second)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	value := strings.Repeat("x", *size)
	newClient := func() *client.Client { return client.New(members, *replicas, *vnodes, 2*time.Second) }

	// Preload, so reads in the mixed phase find their keys.
	work := make(chan int)
	go func() {
		for i := 0; i < *keys; i++ {
			work <- i
		}
		close(work)
	}()
	start := time.Now()
	loaded := run(*clients, newClient, func(c *client.Client, out *[]sample) bool {
		i, ok := <-work
		if !ok {
			return false
		}
		t := time.Now()
		err := c.Put(key(i), value)
		*out = append(*out, sample{latency: time.Since(t), err: err})
		return true
	})
	report(fmt.Sprintf("preload: %d keys, %d clients", *keys, *clients), loaded, time.Since(start))

	deadline := time.Now().Add(*duration)
	start = time.Now()
	mixed := run(*clients, newClient, func(c *client.Client, out *[]sample) bool {
		if time.Now().After(deadline) {
			return false
		}
		k := key(rand.IntN(*keys))
		read := rand.Float64() < *reads
		t := time.Now()
		var err error
		if read {
			_, _, err = c.Get(k)
		} else {
			err = c.Put(k, value)
		}
		*out = append(*out, sample{read: read, latency: time.Since(t), err: err})
		return true
	})
	report(fmt.Sprintf("mixed: %.0f%% reads, %d clients, %v", 100**reads, *clients, *duration), mixed, time.Since(start))
}

func key(i int) string { return fmt.Sprintf("key-%d", i) }

// run starts n clients that call op until it returns false, and collects
// every sample. Each client records into its own slice, so the hot path
// takes no locks.
func run(n int, newClient func() *client.Client, op func(*client.Client, *[]sample) bool) []sample {
	results := make([][]sample, n)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := newClient()
			defer c.Close()
			for op(c, &results[i]) {
			}
		}(i)
	}
	wg.Wait()
	return slices.Concat(results...)
}

func report(title string, samples []sample, elapsed time.Duration) {
	fmt.Println(title)
	fmt.Printf("  %d ops in %v: %.0f ops/s\n", len(samples), elapsed.Round(time.Millisecond), float64(len(samples))/elapsed.Seconds())
	var reads, writes []time.Duration
	failures := map[string]int{}
	for _, s := range samples {
		if s.err != nil {
			failures[s.err.Error()]++
			continue
		}
		if s.read {
			reads = append(reads, s.latency)
		} else {
			writes = append(writes, s.latency)
		}
	}
	latencies("reads", reads)
	latencies("writes", writes)
	for msg, n := range failures {
		fmt.Printf("  %d failed: %s\n", n, msg)
	}
}

func latencies(name string, d []time.Duration) {
	if len(d) == 0 {
		return
	}
	slices.Sort(d)
	at := func(p float64) time.Duration { return d[min(len(d)-1, int(p*float64(len(d))))] }
	fmt.Printf("  %-6s n=%-7d p50=%-9v p95=%-9v p99=%-9v max=%v\n",
		name, len(d), at(0.50).Round(time.Microsecond), at(0.95).Round(time.Microsecond),
		at(0.99).Round(time.Microsecond), d[len(d)-1].Round(time.Microsecond))
}
