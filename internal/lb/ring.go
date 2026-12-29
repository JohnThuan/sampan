package lb

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
)

const vnodes = 100

// Ring is a consistent hash ring. Each backend owns many small slices of
// it, so when one leaves, its clients spread over all the others.
type Ring struct {
	points []point
	size   int
}

type point struct {
	hash uint64
	addr string
}

func NewRing(addrs []string) *Ring {
	r := &Ring{size: len(addrs)}
	for _, addr := range addrs {
		for i := 0; i < vnodes; i++ {
			r.points = append(r.points, point{hash(fmt.Sprintf("%s#%d", addr, i)), addr})
		}
	}
	sort.Slice(r.points, func(i, j int) bool { return r.points[i].hash < r.points[j].hash })
	return r
}

// Pick returns up to n different backends for key, in the order to try them.
func (r *Ring) Pick(key string, n int) []string {
	n = min(n, r.size)
	h := hash(key)
	start := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })

	var out []string
	seen := map[string]bool{}
	for i := 0; len(out) < n; i++ {
		addr := r.points[(start+i)%len(r.points)].addr
		if !seen[addr] {
			seen[addr] = true
			out = append(out, addr)
		}
	}
	return out
}

func hash(s string) uint64 {
	sum := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}
