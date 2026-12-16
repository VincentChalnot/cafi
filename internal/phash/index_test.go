package phash

import (
	"math/rand/v2"
	"sort"
	"testing"
)

func brute(hashes []uint64, h uint64, t int) []int {
	var out []int
	for i, x := range hashes {
		if Distance(h, x) <= t {
			out = append(out, i)
		}
	}
	return out
}

// clustered returns n hashes around `protos` prototypes with up to `noise` flipped bits: a
// stand-in for a photo library, where many pictures are variants of each other.
func clustered(n, protos, noise int, seed uint64) []uint64 {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	p := make([]uint64, protos)
	for i := range p {
		p[i] = r.Uint64()
	}
	out := make([]uint64, n)
	for i := range out {
		h := p[r.IntN(protos)]
		for k := r.IntN(noise + 1); k > 0; k-- {
			h ^= 1 << r.IntN(64)
		}
		out[i] = h
	}
	return out
}

// The index is exact: for every radius it returns what brute force returns.
func TestIndexMatchesBruteForce(t *testing.T) {
	hashes := clustered(3000, 150, 10, 1)
	// Band values at the edges of the 16-bit range.
	hashes = append(hashes, ^uint64(0), 0, 0xffff, 0xffff<<48, 0xffff0000ffff0000)
	ix := NewIndex(hashes)
	s := ix.NewSearcher()
	for _, radius := range []int{0, 1, 3, 4, 6, 7, 8, 11, 12, 15} {
		for q := 0; q < 40; q++ {
			h := hashes[q*37%len(hashes)]
			var got []int
			s.Near(h, radius, func(id, d int) {
				if d != Distance(h, hashes[id]) || d > radius {
					t.Fatalf("radius %d: reported distance %d for a pair at %d", radius, d, Distance(h, hashes[id]))
				}
				got = append(got, id)
			})
			sort.Ints(got)
			want := brute(hashes, h, radius)
			if len(got) != len(want) {
				t.Fatalf("radius %d: %d results, brute force %d", radius, len(got), len(want))
			}
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("radius %d: result %d is %d, want %d", radius, i, got[i], want[i])
				}
			}
		}
	}
}

func TestClusterComponents(t *testing.T) {
	// Two families of variants, one lone hash, one exact repeat, and a chain.
	a, b := uint64(0x0123456789abcdef), uint64(0xfedcba9876543210)
	hashes := []uint64{
		a, a ^ 1, a ^ 0b110, a, // family a (positions 0..3): all within 3 bits of a
		b, b ^ (1 << 40), // family b (4..5)
		0xaaaaaaaaaaaaaaaa, // alone (6)
		a ^ 0xff0000,       // 8 bits from a: not in the family at radius 4 (7)
	}
	got := Cluster(hashes, 4)
	want := [][]int{{0, 1, 2, 3}, {4, 5}}
	if len(got) != len(want) {
		t.Fatalf("clusters %v, want %v", got, want)
	}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("clusters %v, want %v", got, want)
		}
		for j := range want[i] {
			if got[i][j] != want[i][j] {
				t.Fatalf("clusters %v, want %v", got, want)
			}
		}
	}
	if d := MaxDistance(hashes, got[0]); d > 4 {
		t.Errorf("max distance %d", d)
	}
}

func TestClusterEmptyAndSingle(t *testing.T) {
	if got := Cluster(nil, 4); len(got) != 0 {
		t.Errorf("%v", got)
	}
	if got := Cluster([]uint64{1}, 4); len(got) != 0 {
		t.Errorf("%v", got)
	}
}
