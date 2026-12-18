package phash

import (
	"math/bits"
	"runtime"
	"sync"
)

// Index finds, among a fixed set of hashes, those within a Hamming distance
// of a query hash: multi-index hashing (Norouzi, Punjani, Fleet 2012) on four
// 16-bit bands.
//
// Pigeonhole: two hashes at distance <= T differ by at most floor(T/4) bits in
// at least one of four disjoint bands (if every band differed by >= floor(T/4)+1
// bits the total would exceed T). So the candidates of a query are the hashes
// whose band equals the query's band, or differs from it by <= floor(T/4) bits,
// for at least one band; each candidate is then verified on its full 64 bits.
// The result is exact: no hash within T is missed, none beyond T is returned.
//
// Cost: 4 x (number of 16-bit values within floor(T/4) bits: 1 for T<4, 17 for T<8,
// 137 for T<12) bucket probes, each holding N/65536 hashes on average. See the
// benchmark (docs/specs/08-duplicates.md §3).
type Index struct {
	hashes []uint64
	// For each band, ids sorted by band value: ids[b][off[b][k]:off[b][k+1]]
	// are the hashes whose band b equals k.
	off [4][]int32
	ids [4][]int32
}

// NewIndex builds the index over hashes (kept by reference, not copied).
func NewIndex(hashes []uint64) *Index {
	ix := &Index{hashes: hashes}
	for b := 0; b < 4; b++ {
		off := make([]int32, 1<<16+1)
		for _, h := range hashes {
			off[int(band(h, b))+1]++
		}
		for k := 1; k < len(off); k++ {
			off[k] += off[k-1]
		}
		ids := make([]int32, len(hashes))
		next := append([]int32(nil), off[:1<<16]...)
		for i, h := range hashes {
			k := band(h, b)
			ids[next[k]] = int32(i)
			next[k]++
		}
		ix.off[b], ix.ids[b] = off, ids
	}
	return ix
}

func band(h uint64, b int) uint16 { return uint16(h >> (16 * uint(b))) }

// flipMasks[r] lists the 16-bit masks with at most r bits set.
var flipMasks = func() (m [4][]uint16) {
	for r := 0; r < 4; r++ {
		for v := 0; v < 1<<16; v++ {
			if bits.OnesCount16(uint16(v)) <= r {
				m[r] = append(m[r], uint16(v))
			}
		}
	}
	return
}()

// MaxRadius is the largest supported radius (floor(T/4) <= 3 flips per band).
const MaxRadius = 15

// Searcher holds the scratch space of queries; use one per goroutine.
type Searcher struct {
	ix    *Index
	stamp []uint32
	gen   uint32
}

// NewSearcher returns a searcher on the index.
func (ix *Index) NewSearcher() *Searcher {
	return &Searcher{ix: ix, stamp: make([]uint32, len(ix.hashes))}
}

// Near calls fn with the position of every indexed hash within distance t of
// h (h itself included if indexed), once each. t must be in [0, MaxRadius].
func (s *Searcher) Near(h uint64, t int, fn func(id int, dist int)) {
	if t < 0 || t > MaxRadius {
		panic("phash: radius out of range")
	}
	s.gen++
	if s.gen == 0 { // wrapped: reset the stamps
		for i := range s.stamp {
			s.stamp[i] = 0
		}
		s.gen = 1
	}
	masks := flipMasks[t/4]
	ix := s.ix
	for b := 0; b < 4; b++ {
		q := band(h, b)
		for _, m := range masks {
			k := q ^ m
			for _, id := range ix.ids[b][ix.off[b][k]:ix.off[b][int(k)+1]] {
				if s.stamp[id] == s.gen {
					continue
				}
				s.stamp[id] = s.gen
				if d := bits.OnesCount64(h ^ ix.hashes[id]); d <= t {
					fn(int(id), d)
				}
			}
		}
	}
}

// Cluster groups hashes into connected components of the "within t bits"
// relation (single linkage), using all CPUs. It returns, for every component
// of two or more hashes, the positions of its members in ascending order,
// components ordered by their first member. Because linkage is transitive a
// component can contain hashes more than t apart; MaxDistance measures it.
func Cluster(hashes []uint64, t int) [][]int {
	n := len(hashes)
	ix := NewIndex(hashes)
	workers := runtime.GOMAXPROCS(0)
	pairs := make([][][2]int32, workers)
	var wg sync.WaitGroup
	chunk := (n + workers - 1) / workers
	for w := 0; w < workers; w++ {
		lo, hi := w*chunk, min((w+1)*chunk, n)
		if lo >= hi {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := ix.NewSearcher()
			for i := lo; i < hi; i++ {
				s.Near(hashes[i], t, func(j, _ int) {
					if j > i {
						pairs[w] = append(pairs[w], [2]int32{int32(i), int32(j)})
					}
				})
			}
		}()
	}
	wg.Wait()

	parent := make([]int32, n)
	for i := range parent {
		parent[i] = int32(i)
	}
	find := func(x int32) int32 {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}
	for _, ps := range pairs {
		for _, p := range ps {
			a, b := find(p[0]), find(p[1])
			if a != b {
				if a < b {
					parent[b] = a
				} else {
					parent[a] = b
				}
			}
		}
	}
	groups := map[int32][]int{}
	for i := 0; i < n; i++ {
		r := find(int32(i))
		groups[r] = append(groups[r], i)
	}
	var out [][]int
	for i := 0; i < n; i++ {
		if g, ok := groups[int32(i)]; ok && len(g) > 1 {
			out = append(out, g)
		}
	}
	return out
}

// MaxDistance is the largest pairwise distance within a set of hashes.
func MaxDistance(hashes []uint64, members []int) int {
	d := 0
	for i := range members {
		for j := i + 1; j < len(members); j++ {
			d = max(d, Distance(hashes[members[i]], hashes[members[j]]))
		}
	}
	return d
}

// BandNeighbours lists the 16-bit values within radius bits of v, v included,
// as int32 (the type of the band columns of blob_phash): the values of a band
// that a pair within 4*radius+3 bits can have (see Index).
func BandNeighbours(v uint16, radius int) []int32 {
	masks := flipMasks[min(radius, 3)]
	out := make([]int32, len(masks))
	for i, m := range masks {
		out[i] = int32(v ^ m)
	}
	return out
}
