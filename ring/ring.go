// Package ring is a consistent-hash ring. A key belongs to the first node
// clockwise from its hash.
package ring

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
)

// Ring is read-only after New, so it is safe for concurrent use.
type Ring struct {
	points []uint64          // sorted
	owner  map[uint64]string // point -> node
}

func New(nodes ...string) *Ring {
	r := &Ring{owner: map[uint64]string{}}
	for _, node := range nodes {
		p := hash(node)
		r.owner[p] = node
		r.points = append(r.points, p)
	}
	sort.Slice(r.points, func(i, j int) bool { return r.points[i] < r.points[j] })
	return r
}

func hash(s string) uint64 {
	sum := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}

// Owners returns up to n nodes for key, walking clockwise from the key's
// hash. The first one is the key's primary.
func (r *Ring) Owners(key string, n int) []string {
	n = min(n, len(r.points))
	h := hash(key)
	start := sort.Search(len(r.points), func(i int) bool { return r.points[i] >= h })

	owners := make([]string, 0, n)
	for i := 0; i < n; i++ {
		owners = append(owners, r.owner[r.points[(start+i)%len(r.points)]])
	}
	return owners
}
