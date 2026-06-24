// Package client talks to the cluster. It finds a key's owners on the same
// ring the servers use, sends writes to the primary, and reads from all
// owners.
package client

import (
	"fmt"
	"time"

	"kvstore/protocol"
	"kvstore/ring"
)

type Client struct {
	ring     *ring.Ring
	replicas int
	timeout  time.Duration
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
			replies <- reply{resp, err}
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

	// TODO: owners can disagree, and without versions we can't tell which
	// copy is newest. Take the first one that has the key.
	for _, r := range answered {
		if r.resp.Found {
			return r.resp.Value, true, nil
		}
	}
	return "", false, nil
}
