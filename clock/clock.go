// Package clock is a Lamport logical clock. If event a happened before
// event b, a's timestamp is lower. The reverse doesn't hold: a lower
// timestamp doesn't prove a happened first.
package clock

import "sync"

type Lamport struct {
	mu sync.Mutex
	t  uint64
}

// Tick advances the clock for a local event and returns its timestamp.
func (c *Lamport) Tick() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t++
	return c.t
}

// Observe merges a timestamp from another node, so our next Tick is later
// than anything we've seen.
func (c *Lamport) Observe(remote uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = max(c.t, remote) + 1
}
