// Package client talks to the cluster. It finds a key's owners on the same
// ring the servers use, sends writes to the primary, and reads from all
// owners so it can pick the newest value and repair stale copies.
package client

import (
	"fmt"
	"sync"
	"time"

	"kvstore/protocol"
	"kvstore/ring"
)

type Client struct {
	ring     *ring.Ring
	replicas int
	timeout  time.Duration
	repairs  sync.WaitGroup
}

func New(nodes []string, replicas, vnodes int, timeout time.Duration) *Client {
	return &Client{ring: ring.New(vnodes, nodes...), replicas: replicas, timeout: timeout}
}

func (c *Client) Put(key, value string) error {
	primary := c.ring.Owners(key, c.replicas)[0]
	_, err := protocol.Call(primary, protocol.Request{Op: protocol.OpPut, Key: key, Value: value}, c.timeout)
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
	owners := c.ring.Owners(key, c.replicas)
	replies := make(chan reply, len(owners))
	for _, addr := range owners {
		go func(addr string) {
			resp, err := protocol.Call(addr, protocol.Request{Op: protocol.OpGet, Key: key}, c.timeout)
			replies <- reply{addr, resp, err}
		}(addr)
	}

	var answered []reply
	for range owners {
		if r := <-replies; r.err == nil {
			answered = append(answered, r)
		}
	}
	if need := len(owners)/2 + 1; len(answered) < need {
		return "", false, fmt.Errorf("read quorum not reached: %d answered, need %d", len(answered), need)
	}

	latest := answered[0].resp
	for _, r := range answered[1:] {
		if r.resp.Found && (!latest.Found || r.resp.Version.Newer(latest.Version)) {
			latest = r.resp
		}
	}
	if !latest.Found {
		return "", false, nil
	}
	for _, r := range answered {
		if !r.resp.Found || latest.Version.Newer(r.resp.Version) {
			c.repairs.Add(1)
			go c.repair(r.addr, key, latest)
		}
	}
	return latest.Value, true, nil
}

// repair pushes the newest version to a stale owner. It runs in the
// background, so the read isn't slowed down, and failures are ignored
// because the next read will try again.
func (c *Client) repair(addr, key string, latest protocol.Response) {
	defer c.repairs.Done()
	req := protocol.Request{Op: protocol.OpReplicate, Key: key, Value: latest.Value, Version: latest.Version}
	protocol.Call(addr, req, c.timeout)
}

// Close waits for background repairs, so a short-lived process doesn't
// exit before they land.
func (c *Client) Close() {
	c.repairs.Wait()
}
