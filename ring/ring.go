// Package ring is a consistent-hash ring with virtual nodes.
//
// Each node is hashed onto the ring at many points. A key belongs to the
// first point clockwise from its hash. More points per node even out how
// many keys each node gets.
package ring

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
)

// Ring is read-only after New, so it is safe for concurrent use.
type Ring struct {
	points []uint64          // sorted
	owner  map[uint64]string // point -> physical node
	nodes  map[string]bool
}

func New(vnodes int, nodes ...string) *Ring {
	r := &Ring{owner: map[uint64]string{}, nodes: map[string]bool{}}
	for _, node := range nodes {
		r.nodes[node] = true
		for i := 0; i < vnodes; i++ {
			p := hash(fmt.Sprintf("%s#%d", node, i))
			r.owner[p] = node
			r.points = append(r.points, p)
		}
	}
	sort.Slice(r.points, func(i, j int) bool { return r.points[i] < r.points[j] })
	return r
}

// A cryptographic hash spreads near-identical names like "n1#7" and "n1#8"
// evenly around the ring.
func hash(s string) uint64 {
	sum := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}

// Owners returns up to n distinct physical nodes for key, walking clockwise
// from the key's hash. The first one is the key's primary.
func (r *Ring) Owners(key string, n int) []string {
	n = min(n, len(r.nodes))
	h := hash(key)
	start := sort.Search(len(r.points), func(i int) bool { return r.points[i] >= h })

	owners := make([]string, 0, n)
	seen := map[string]bool{}
	for i := 0; len(owners) < n; i++ {
		node := r.owner[r.points[(start+i)%len(r.points)]]
		if !seen[node] {
			seen[node] = true
			owners = append(owners, node)
		}
	}
	return owners
}
