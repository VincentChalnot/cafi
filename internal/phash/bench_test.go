package phash

import (
	"fmt"
	"math/bits"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"
)

// bkTree is the alternative to the multi-index: a BK-tree on the Hamming
// metric. It only exists here, to justify the choice (docs/specs/08-duplicates.md §3).
type bkTree struct {
	hash  []uint64
	child [][]bkEdge // per node: children by distance to it
}

type bkEdge struct {
	d    uint8
	node int32
}

func newBKTree(hashes []uint64) *bkTree {
	t := &bkTree{hash: hashes, child: make([][]bkEdge, len(hashes))}
	for i := 1; i < len(hashes); i++ {
		cur := int32(0)
		for {
			d := uint8(bits.OnesCount64(hashes[i] ^ hashes[cur]))
			next := int32(-1)
			for _, e := range t.child[cur] {
				if e.d == d {
					next = e.node
					break
				}
			}
			if next < 0 {
				t.child[cur] = append(t.child[cur], bkEdge{d, int32(i)})
				break
			}
			cur = next
		}
	}
	return t
}

func (t *bkTree) near(h uint64, radius int, fn func(id int)) (visited int) {
	stack := []int32{0}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		visited++
		d := bits.OnesCount64(h ^ t.hash[n])
		if d <= radius {
			fn(int(n))
		}
		for _, e := range t.child[n] {
			if int(e.d) >= d-radius && int(e.d) <= d+radius {
				stack = append(stack, e.node)
			}
		}
	}
	return
}

func uniform(n int, seed uint64) []uint64 {
	r := rand.New(rand.NewPCG(seed, 1))
	out := make([]uint64, n)
	for i := range out {
		out[i] = r.Uint64()
	}
	return out
}

func TestBKTreeAgrees(t *testing.T) {
	hashes := clustered(2000, 100, 8, 5)
	tree := newBKTree(hashes)
	for _, radius := range []int{0, 3, 6} {
		for q := 0; q < 30; q++ {
			h := hashes[q*53%len(hashes)]
			n := 0
			tree.near(h, radius, func(int) { n++ })
			if want := len(brute(hashes, h, radius)); n != want {
				t.Fatalf("radius %d: bk-tree %d, brute force %d", radius, n, want)
			}
		}
	}
}

// BenchmarkIndex compares the multi-index and the BK-tree, per query, on one
// million hashes, for uniform random hashes and for a library-like mixture.
// Run: go test ./internal/phash -run '^$' -bench Index -benchtime 2000x
// (CAFI_BENCH_N overrides the 1,000,000 hashes; CAFI_BENCH_BK=0 skips the BK-tree,
// whose construction is slow on that many hashes).
func BenchmarkIndex(b *testing.B) {
	n := 1_000_000
	if v, err := strconv.Atoi(os.Getenv("CAFI_BENCH_N")); err == nil {
		n = v
	}
	sets := map[string][]uint64{
		"uniform":   uniform(n, 7),
		"clustered": clustered(n, n/20, 8, 7), // ~20 variants per picture
	}
	for _, name := range []string{"uniform", "clustered"} {
		hashes := sets[name]
		start := time.Now()
		ix := NewIndex(hashes)
		b.Logf("%s: multi-index built in %v", name, time.Since(start).Round(time.Millisecond))
		var tree *bkTree
		if os.Getenv("CAFI_BENCH_BK") != "0" {
			start = time.Now()
			tree = newBKTree(hashes)
			b.Logf("%s: bk-tree built in %v", name, time.Since(start).Round(time.Millisecond))
		}
		for _, radius := range []int{3, 6, 10} {
			b.Run(fmt.Sprintf("%s/multi-index/r%d", name, radius), func(b *testing.B) {
				s := ix.NewSearcher()
				found := 0
				for i := 0; i < b.N; i++ {
					s.Near(hashes[(i*7919)%len(hashes)], radius, func(int, int) { found++ })
				}
				b.ReportMetric(float64(found)/float64(b.N), "found/query")
			})
			if tree == nil {
				continue
			}
			b.Run(fmt.Sprintf("%s/bk-tree/r%d", name, radius), func(b *testing.B) {
				visited, found := 0, 0
				for i := 0; i < b.N; i++ {
					visited += tree.near(hashes[(i*7919)%len(hashes)], radius, func(int) { found++ })
				}
				b.ReportMetric(float64(found)/float64(b.N), "found/query")
				b.ReportMetric(float64(visited)/float64(b.N), "nodes/query")
			})
		}
	}
}

// BenchmarkCluster is the whole job: all hashes against all hashes.
func BenchmarkCluster(b *testing.B) {
	n := 1_000_000
	if v, err := strconv.Atoi(os.Getenv("CAFI_BENCH_N")); err == nil {
		n = v
	}
	hashes := clustered(n, n/20, 8, 11)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := Cluster(hashes, 6)
		b.ReportMetric(float64(len(c)), "clusters")
	}
}
