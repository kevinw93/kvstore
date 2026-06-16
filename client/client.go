// Package client talks to the cluster. It finds each key's primary on the
// same ring the servers use.
package client

import (
	"time"

	"kvstore/protocol"
	"kvstore/ring"
)

type Client struct {
	ring    *ring.Ring
	timeout time.Duration
}

func New(nodes []string, vnodes int, timeout time.Duration) *Client {
	return &Client{ring: ring.New(vnodes, nodes...), timeout: timeout}
}

func (c *Client) Put(key, value string) error {
	primary := c.ring.Owners(key, 1)[0]
	_, err := protocol.Call(primary, protocol.Request{Op: protocol.OpPut, Key: key, Value: value}, c.timeout)
	return err
}

func (c *Client) Get(key string) (value string, found bool, err error) {
	primary := c.ring.Owners(key, 1)[0]
	resp, err := protocol.Call(primary, protocol.Request{Op: protocol.OpGet, Key: key}, c.timeout)
	return resp.Value, resp.Found, err
}
