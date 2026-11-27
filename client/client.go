// Package client talks to the cluster. It finds a key's owners on the same
// ring the servers use, sends writes to the primary, and reads from all
// owners so it can pick the newest value and repair stale copies.
package client

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"kvstore/protocol"
	"kvstore/ring"
)

type Client struct {
	replicas int
	vnodes   int
	conns    *protocol.Pool
	repairs  sync.WaitGroup

	mu   sync.Mutex
	ring *ring.Ring
}

// New starts from nodes as the membership. It is refreshed from the cluster
// whenever a node says the client's view is out of date.
func New(nodes []string, replicas, vnodes int, timeout time.Duration) *Client {
	return &Client{ring: ring.New(vnodes, nodes...), replicas: replicas, vnodes: vnodes, conns: protocol.NewPool(timeout)}
}

func (c *Client) owners(key string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ring.Owners(key, c.replicas)
}

// Refresh fetches the current membership from addr.
func (c *Client) Refresh(addr string) error {
	resp, err := c.conns.Call(addr, protocol.Request{Op: protocol.OpMembers})
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.ring = ring.New(c.vnodes, resp.Nodes...)
	c.mu.Unlock()
	return nil
}

// Members asks addr for the current node list.
func Members(addr string, timeout time.Duration) ([]string, error) {
	pool := protocol.NewPool(timeout)
	defer pool.Close()
	resp, err := pool.Call(addr, protocol.Request{Op: protocol.OpMembers})
	return resp.Nodes, err
}

func (c *Client) Put(key, value string) error {
	primary := c.owners(key)[0]
	_, err := c.conns.Call(primary, protocol.Request{Op: protocol.OpPut, Key: key, Value: value})
	if errors.Is(err, protocol.ErrWrongNode) && c.Refresh(primary) == nil {
		_, err = c.conns.Call(c.owners(key)[0], protocol.Request{Op: protocol.OpPut, Key: key, Value: value})
	}
	return err
}

type reply struct {
	addr string
	resp protocol.Response
	err  error
}

// Get asks every owner and needs a majority to answer. Writes also need a
// majority, so any read majority overlaps the last successful write and
// sees it.
func (c *Client) Get(key string) (value string, found bool, err error) {
	value, found, stale, err := c.get(key)
	if stale != "" && c.Refresh(stale) == nil {
		value, found, _, err = c.get(key)
	}
	return value, found, err
}

// get also returns the address of a node that reported our view as stale.
func (c *Client) get(key string) (value string, found bool, stale string, err error) {
	owners := c.owners(key)
	replies := make(chan reply, len(owners))
	for _, addr := range owners {
		go func(addr string) {
			resp, err := c.conns.Call(addr, protocol.Request{Op: protocol.OpGet, Key: key})
			replies <- reply{addr, resp, err}
		}(addr)
	}

	var answered []reply
	for range owners {
		r := <-replies
		switch {
		case r.err == nil:
			answered = append(answered, r)
		case errors.Is(r.err, protocol.ErrWrongNode):
			stale = r.addr
		}
	}
	if need := len(owners)/2 + 1; len(answered) < need {
		return "", false, stale, fmt.Errorf("read quorum not reached: %d answered, need %d", len(answered), need)
	}

	latest := answered[0].resp
	for _, r := range answered[1:] {
		if r.resp.Found && (!latest.Found || r.resp.Version.Newer(latest.Version)) {
			latest = r.resp
		}
	}
	if !latest.Found {
		return "", false, stale, nil
	}
	for _, r := range answered {
		if !r.resp.Found || latest.Version.Newer(r.resp.Version) {
			c.repairs.Add(1)
			go c.repair(r.addr, key, latest)
		}
	}
	return latest.Value, true, stale, nil
}

// repair pushes the newest version to a stale owner. It runs in the
// background, so the read isn't slowed down, and failures are ignored
// because the next read will try again.
func (c *Client) repair(addr, key string, latest protocol.Response) {
	defer c.repairs.Done()
	req := protocol.Request{Op: protocol.OpReplicate, Key: key, Value: latest.Value, Version: latest.Version}
	c.conns.Call(addr, req)
}

// Close waits for background repairs, so a short-lived process doesn't
// exit before they land.
func (c *Client) Close() {
	c.repairs.Wait()
	c.conns.Close()
}

// ChangeMembers moves the cluster from its current node list to next. Phase 1
// tells every node, old and new, about next. Only after all of them have it
// does phase 2 start the transfers, so no node receives a key it doesn't yet
// know it owns. Keys still in transit can briefly read as missing.
func ChangeMembers(current, next []string, timeout time.Duration) (protocol.TransferStats, error) {
	pool := protocol.NewPool(timeout)
	defer pool.Close()
	all := union(current, next)

	for _, addr := range all {
		if _, err := pool.Call(addr, protocol.Request{Op: protocol.OpSetMembers, Nodes: next}); err != nil {
			return protocol.TransferStats{}, fmt.Errorf("set members on %s: %w", addr, err)
		}
	}

	type result struct {
		stats protocol.TransferStats
		err   error
	}
	results := make(chan result, len(all))
	for _, addr := range all {
		go func(addr string) {
			resp, err := pool.Call(addr, protocol.Request{Op: protocol.OpTransfer})
			results <- result{resp.Transfer, err}
		}(addr)
	}
	var total protocol.TransferStats
	var errs []error
	for range all {
		r := <-results
		errs = append(errs, r.err)
		total.Keys += r.stats.Keys
		total.Reowned += r.stats.Reowned
		total.NewCopies += r.stats.NewCopies
		total.Dropped += r.stats.Dropped
	}
	return total, errors.Join(errs...)
}

func union(a, b []string) []string {
	out := append([]string(nil), a...)
	for _, x := range b {
		if !slices.Contains(out, x) {
			out = append(out, x)
		}
	}
	return out
}
