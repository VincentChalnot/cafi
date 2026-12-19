package transfer

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zeebo/blake3"
	"lukechampine.com/blake3/bao"
)

func content(n int, seed uint64) []byte {
	b := make([]byte, n)
	r := rand.New(rand.NewPCG(seed, 1))
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func sum(b []byte) string { h := blake3.Sum256(b); return hex.EncodeToString(h[:]) }

func buildTree(t testing.TB, data []byte, log2 int) *Tree {
	t.Helper()
	tr, err := BuildTree(context.Background(), bytes.NewReader(data), int64(len(data)), log2, nil)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

// memOrigin serves slices of an in-memory file; hook may alter or fail an answer.
type memOrigin struct {
	tree *Tree
	data []byte
	hook func(off int64, slice []byte, call int) ([]byte, error)

	mu       sync.Mutex
	calls    map[int64]int
	asked    atomic.Int64 // bytes of slices handed out
	inflight atomic.Int64
	maxInfl  atomic.Int64
}

func newMemOrigin(t testing.TB, data []byte, log2 int) *memOrigin {
	return &memOrigin{tree: buildTree(t, data, log2), data: data, calls: map[int64]int{}}
}

func (m *memOrigin) Slice(ctx context.Context, off, n int64) ([]byte, error) {
	cur := m.inflight.Add(1)
	defer m.inflight.Add(-1)
	for {
		old := m.maxInfl.Load()
		if cur <= old || m.maxInfl.CompareAndSwap(old, cur) {
			break
		}
	}
	m.mu.Lock()
	m.calls[off]++
	call := m.calls[off]
	m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sl, err := m.tree.Slice(bytes.NewReader(m.data), off, n)
	if err != nil {
		return nil, err
	}
	if m.hook != nil {
		if sl, err = m.hook(off, sl, call); err != nil {
			return nil, err
		}
	}
	m.asked.Add(int64(len(sl)))
	return sl, nil
}

type memBacking struct {
	mu   sync.Mutex
	b    []byte
	have map[int64]bool
}

func newMemBacking(n int64) *memBacking {
	return &memBacking{b: make([]byte, n), have: map[int64]bool{}}
}
func (m *memBacking) ReadAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return copy(p, m.b[off:]), nil
}
func (m *memBacking) WriteAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return copy(m.b[off:], p), nil
}
func (m *memBacking) Close() error { return nil }
func (m *memBacking) Has(g int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.have[g]
}
func (m *memBacking) Mark(g int64) {
	m.mu.Lock()
	m.have[g] = true
	m.mu.Unlock()
}

func fast() Policy {
	return Policy{Window: 4, Attempts: 3, Backoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond}
}

// Our extractor is only a faster way to cut what bao.ExtractSlice cuts: the
// two agree byte for byte, the root is the BLAKE3 of the file, and a slice
// verifies with the vetted decoder.
func TestSliceIsTheReferenceBaoSlice(t *testing.T) {
	for _, log2 := range []int{0, 2, 10} {
		gs := 1024 << log2
		for _, size := range []int{0, 1, gs - 1, gs, gs + 1, 3*gs + 5, 8 * gs, 13*gs + gs/2} {
			data := content(size, uint64(size))
			tr := buildTree(t, data, log2)
			if hex.EncodeToString(tr.Root[:]) != sum(data) {
				t.Fatalf("log2=%d size=%d: root is not the BLAKE3 of the file", log2, size)
			}
			if size == 0 {
				continue
			}
			groups := (size + gs - 1) / gs
			for from := 0; from < groups; from++ {
				for to := from + 1; to <= groups && to <= from+4; to++ {
					off, end := from*gs, min(to*gs, size)
					got, err := tr.Slice(bytes.NewReader(data), int64(off), int64(end-off))
					if err != nil {
						t.Fatal(err)
					}
					var want bytes.Buffer
					if err := bao.ExtractSlice(&want, bytes.NewReader(data[off:end]), bytes.NewReader(tr.ob), log2, uint64(off), uint64(end-off)); err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(got, want.Bytes()) {
						t.Fatalf("log2=%d size=%d groups %d..%d: slice differs from the reference", log2, size, from, to)
					}
					dst := make([]byte, end-off)
					if err := VerifySlice(tr.Spec, int64(off), int64(end-off), got, dst); err != nil || !bytes.Equal(dst, data[off:end]) {
						t.Fatalf("log2=%d size=%d groups %d..%d: %v", log2, size, from, to, err)
					}
				}
			}
		}
	}
}

func TestEmptyFile(t *testing.T) {
	tr := buildTree(t, nil, 4)
	if err := VerifyEmpty(tr.Spec); err != nil {
		t.Fatal(err)
	}
	s := tr.Spec
	s.Root[0] ^= 1
	if !errors.Is(VerifyEmpty(s), ErrChanged) {
		t.Fatal("an empty file with another hash must be refused")
	}
	if st, err := Fill(context.Background(), tr.Spec, nil, newMemBacking(0), fast(), nil); err != nil || st.Groups != 0 {
		t.Fatalf("empty fill: %v %+v", err, st)
	}
}

func TestVerifyRefusesAnythingButTheFile(t *testing.T) {
	const log2 = 2
	gs := 1024 << log2
	data := content(9*gs+17, 1)
	tr := buildTree(t, data, log2)
	good, _ := tr.Slice(bytes.NewReader(data), int64(3*gs), int64(gs))
	dst := make([]byte, gs)
	if err := VerifySlice(tr.Spec, int64(3*gs), int64(gs), good, dst); err != nil {
		t.Fatal(err)
	}
	flip := func(i int) []byte { c := bytes.Clone(good); c[i] ^= 0x40; return c }
	other := content(9*gs+17, 2)
	otherTree := buildTree(t, other, log2)
	otherSlice, _ := otherTree.Slice(bytes.NewReader(other), int64(3*gs), int64(gs))
	wrongPlace, _ := tr.Slice(bytes.NewReader(data), int64(4*gs), int64(gs))
	short := tr.Spec
	short.Size--
	for name, sl := range map[string][]byte{
		"a flipped data byte":   flip(len(good) - 1),
		"a flipped first byte":  flip(len(good) - gs),
		"a flipped tree node":   flip(8 + 3),
		"a wrong length header": flip(0),
		"truncated":             good[:len(good)-1],
		"trailing junk":         append(bytes.Clone(good), 0),
		"another file":          otherSlice,
		"another group":         wrongPlace,
		"empty":                 nil,
	} {
		dst := bytes.Repeat([]byte{0xAA}, gs)
		if err := VerifySlice(tr.Spec, int64(3*gs), int64(gs), sl, dst); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v, want ErrCorrupt", name, err)
		}
	}
	if err := VerifySlice(short, int64(3*gs), int64(gs), good, dst); err == nil {
		t.Error("a slice of another length verified")
	}
}

func fillAll(t *testing.T, o Origin, spec Spec, sink *memBacking, p Policy) (Stats, error) {
	t.Helper()
	return Fill(context.Background(), spec, o, sink, p, nil)
}

func TestFillRefetchesACorruptGroupAlone(t *testing.T) {
	const log2 = 3
	gs := 1024 << log2
	data := content(16*gs+100, 3)
	o := newMemOrigin(t, data, log2)
	o.hook = func(off int64, sl []byte, call int) ([]byte, error) {
		if off == int64(5*gs) && call == 1 {
			sl = bytes.Clone(sl)
			sl[len(sl)-10] ^= 1
		}
		return sl, nil
	}
	sink := newMemBacking(int64(len(data)))
	st, err := fillAll(t, o, o.tree.Spec, sink, fast())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(sink.b, data) {
		t.Fatal("the file is not what was sent")
	}
	if st.Retries != 1 || st.Groups != 17 || st.Bytes != int64(len(data)) {
		t.Fatalf("stats %+v: want exactly one retry, 17 groups", st)
	}
	if o.calls[int64(5*gs)] != 2 {
		t.Fatalf("the corrupt group was asked for %d times, want 2", o.calls[int64(5*gs)])
	}
	for off, n := range o.calls {
		if off != int64(5*gs) && n != 1 {
			t.Fatalf("group at %d asked for %d times", off, n)
		}
	}
}

func TestFillGivesUpOnAHolderThatNeverVerifies(t *testing.T) {
	const log2 = 2
	data := content(6<<12, 4)
	o := newMemOrigin(t, data, log2)
	o.hook = func(off int64, sl []byte, call int) ([]byte, error) {
		sl = bytes.Clone(sl)
		sl[len(sl)-1] ^= 1
		return sl, nil
	}
	sink := newMemBacking(int64(len(data)))
	_, err := fillAll(t, o, o.tree.Spec, sink, Policy{Window: 1, Attempts: 3, Backoff: time.Millisecond})
	if !errors.Is(err, ErrChanged) {
		t.Fatalf("got %v, want ErrChanged", err)
	}
	if len(sink.have) != 0 {
		t.Fatal("a group that never verified was marked present")
	}
}

func TestFillResumesWithTheMissingGroupsOnly(t *testing.T) {
	const log2 = 2
	gs := 1024 << log2
	data := content(20*gs, 5)
	o := newMemOrigin(t, data, log2)
	sink := newMemBacking(int64(len(data)))
	cut := errors.New("link down")
	var served atomic.Int64
	o.hook = func(off int64, sl []byte, call int) ([]byte, error) {
		if served.Add(1) > 7 {
			return nil, cut
		}
		return sl, nil
	}
	st1, err := fillAll(t, o, o.tree.Spec, sink, Policy{Window: 1, Attempts: 1})
	if !errors.Is(err, cut) || st1.Groups != 7 || len(sink.have) != 7 {
		t.Fatalf("first run: %v %+v have=%d", err, st1, len(sink.have))
	}
	o.hook = nil
	before := o.asked.Load()
	st2, err := fillAll(t, o, o.tree.Spec, sink, fast())
	if err != nil {
		t.Fatal(err)
	}
	if st2.Groups != 13 || st2.Retries != 0 {
		t.Fatalf("second run %+v, want the 13 missing groups", st2)
	}
	if got := o.asked.Load() - before; got > int64(13*gs+13*1024) {
		t.Fatalf("the resume moved %d bytes for 13 groups of %d", got, gs)
	}
	if !bytes.Equal(sink.b, data) {
		t.Fatal("resumed file differs")
	}
}

func TestFillStopsWhenCancelled(t *testing.T) {
	const log2 = 0
	data := content(40<<10, 6)
	o := newMemOrigin(t, data, log2)
	ctx, cancel := context.WithCancel(context.Background())
	var n atomic.Int64
	o.hook = func(off int64, sl []byte, call int) ([]byte, error) {
		if n.Add(1) == 5 {
			cancel()
		}
		return sl, nil
	}
	sink := newMemBacking(int64(len(data)))
	_, err := Fill(ctx, o.tree.Spec, o, sink, Policy{Window: 2, Attempts: 1}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if len(sink.have) >= 40 {
		t.Fatal("the transfer went on after the cancellation")
	}
}

func TestFillKeepsTheWindow(t *testing.T) {
	data := content(64<<10, 7)
	o := newMemOrigin(t, data, 0)
	o.hook = func(off int64, sl []byte, call int) ([]byte, error) { time.Sleep(2 * time.Millisecond); return sl, nil }
	if _, err := fillAll(t, o, o.tree.Spec, newMemBacking(int64(len(data))), Policy{Window: 3}); err != nil {
		t.Fatal(err)
	}
	if got := o.maxInfl.Load(); got > 3 || got < 2 {
		t.Fatalf("%d slices in flight, want the window of 3", got)
	}
}

func newReader(t *testing.T, o *memOrigin, p Policy, opts ReaderOptions) *Reader {
	t.Helper()
	opts.Policy = p
	return NewReader(context.Background(), o.tree.Spec, o, newMemBacking(int64(p.Window)*o.tree.GroupSize()), opts)
}

func TestReaderStreamsTheVerifiedFile(t *testing.T) {
	const log2 = 1
	gs := 1024 << log2
	data := content(23*gs+9, 8)
	o := newMemOrigin(t, data, log2)
	r := newReader(t, o, fast(), ReaderOptions{})
	defer r.Close()
	if n, _ := r.Seek(0, io.SeekEnd); n != int64(len(data)) {
		t.Fatalf("size %d", n)
	}
	if len(o.calls) != 0 {
		t.Fatal("measuring the file fetched something")
	}
	_, _ = r.Seek(0, io.SeekStart)
	got, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("read %d bytes: %v", len(got), err)
	}
	if o.maxInfl.Load() > 4 {
		t.Fatalf("%d groups in flight, window is 4", o.maxInfl.Load())
	}
	// Ranges: the middle, the end, backwards.
	for _, rg := range [][2]int{{5*gs + 3, 4 * gs}, {len(data) - 100, 100}, {7, 50}, {12 * gs, 3}} {
		_, _ = r.Seek(int64(rg[0]), io.SeekStart)
		b := make([]byte, rg[1])
		if _, err := io.ReadFull(r, b); err != nil || !bytes.Equal(b, data[rg[0]:rg[0]+rg[1]]) {
			t.Fatalf("range %v: %v", rg, err)
		}
	}
}

func TestReaderNeverReleasesAnUnverifiedByte(t *testing.T) {
	const log2 = 0
	data := content(10<<10, 9)
	o := newMemOrigin(t, data, log2)
	o.hook = func(off int64, sl []byte, call int) ([]byte, error) {
		if off == 4<<10 { // this group is always wrong
			sl = bytes.Clone(sl)
			sl[len(sl)-5] ^= 0xFF
		}
		return sl, nil
	}
	r := newReader(t, o, Policy{Window: 2, Attempts: 2, Backoff: time.Millisecond}, ReaderOptions{})
	defer r.Close()
	got, err := io.ReadAll(r)
	if !errors.Is(err, ErrChanged) {
		t.Fatalf("got %v", err)
	}
	if !bytes.Equal(got, data[:len(got)]) || len(got) != 4<<10 {
		t.Fatalf("released %d bytes, want exactly the 4 verified groups before the bad one", len(got))
	}
	if _, err := r.Read(make([]byte, 1)); !errors.Is(err, ErrChanged) {
		t.Fatalf("the error is not sticky: %v", err)
	}
}

func TestReaderRecheckRightsAndStopsAfterClose(t *testing.T) {
	data := content(30<<10, 10)
	o := newMemOrigin(t, data, 0)
	revoked := errors.New("revoked")
	var checks atomic.Int64
	r := newReader(t, o, fast(), ReaderOptions{CheckEvery: time.Nanosecond, Check: func(context.Context) error {
		if checks.Add(1) > 3 {
			return revoked
		}
		return nil
	}})
	_, err := io.ReadAll(r)
	if !errors.Is(err, revoked) {
		t.Fatalf("got %v", err)
	}
	var closed atomic.Bool
	r.opts.OnClose = func() { closed.Store(true) }
	_ = r.Close()
	calls := fmt.Sprint(o.calls)
	time.Sleep(10 * time.Millisecond)
	if fmt.Sprint(o.calls) != calls || !closed.Load() {
		t.Fatal("the origin was used after Close, or OnClose did not run")
	}
}

func TestReaderFetchesOnlyWhatIsRead(t *testing.T) {
	const log2 = 0
	data := content(100<<10, 11)
	o := newMemOrigin(t, data, log2)
	r := newReader(t, o, Policy{Window: 4}, ReaderOptions{})
	_, _ = r.Seek(50<<10, io.SeekStart)
	b := make([]byte, 10)
	if _, err := io.ReadFull(r, b); err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	for off := range o.calls {
		if off < 50<<10 || off >= 54<<10 {
			t.Fatalf("group at %d fetched for a read at 50 KiB with a window of 4", off)
		}
	}
}

// A holder whose file is shorter than its tree says must not be able to pass
// a zero tail off as data: a short read is an error, whatever EOF says.
func TestSliceRefusesAFileShorterThanItsTree(t *testing.T) {
	const log2 = 1
	gs := 1024 << log2
	data := content(5*gs+100, 30)
	tr := buildTree(t, data, log2)
	for name, short := range map[string][]byte{
		"truncated mid last group": data[:5*gs+40],
		"truncated at a boundary":  data[:5*gs],
		"truncated mid file":       data[:2*gs+7],
	} {
		for _, g := range []int{5, 2} {
			off := int64(g * gs)
			n := int64(min(gs, len(data)-g*gs))
			sl, err := tr.Slice(bytes.NewReader(short), off, n)
			if int64(len(short)) >= off+n {
				if err != nil {
					t.Errorf("%s group %d: %v", name, g, err)
				}
				continue
			}
			if err == nil {
				t.Errorf("%s: a slice of group %d was built from a file that is too short (%d bytes)", name, g, len(sl))
			}
		}
	}
}

func TestRangesFromTheWireAreCheckedWithoutOverflow(t *testing.T) {
	s := Spec{Size: 10*1024*4 + 5, Log2: 2}
	gs := uint64(s.GroupSize())
	for name, r := range map[string][2]uint64{
		"zero length":        {0, 0},
		"beyond the file":    {1 << 62, gs},
		"offset overflow":    {gs, ^uint64(0)},
		"huge length":        {0, 1 << 63},
		"unaligned offset":   {1, gs},
		"unaligned length":   {0, gs - 1},
		"two groups":         {0, 2 * gs},
		"past the end":       {uint64(s.Size) - 2, 5},
		"negative as signed": {1 << 63, gs},
		"max offset":         {^uint64(0), 1},
	} {
		if _, _, err := s.ValidRange(r[0], r[1]); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if o, n, err := s.ValidRange(3*gs, gs); err != nil || o != int64(3*gs) || n != int64(gs) {
		t.Fatalf("a group: %v", err)
	}
	last := uint64(s.Size) - 10*gs
	if o, n, err := s.ValidRange(10*gs, last); err != nil || o != int64(10*gs) || n != int64(last) {
		t.Fatalf("the short last group: %v", err)
	}
	huge := Spec{Size: 1<<63 - 1, Log2: 0}
	if g := huge.Groups(); g <= 0 || g != (1<<63-1)/1024+1 {
		t.Fatalf("groups of the largest file: %d", g)
	}
	if _, err := BuildTree(context.Background(), bytes.NewReader(nil), huge.Size, 0, nil); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("a tree that cannot fit: %v", err)
	}
}

// A short Range request must not pay for a window of groups it never reads, and
// a sequential stream must still ramp up to the whole window.
func TestReaderReadAheadStartsAtOneGroupAndRampsUpWhileSequential(t *testing.T) {
	data := content(64<<10, 31)
	o := newMemOrigin(t, data, 0)
	r := newReader(t, o, Policy{Window: 8}, ReaderOptions{})
	defer r.Close()
	_, _ = r.Seek(20<<10, io.SeekStart)
	if _, err := io.ReadFull(r, make([]byte, 5)); err != nil {
		t.Fatal(err)
	}
	if len(o.calls) != 1 || o.calls[20<<10] != 1 {
		t.Fatalf("a 5-byte read fetched %v, want its one group", o.calls)
	}
	_, _ = r.Seek(0, io.SeekStart)
	clear(o.calls)
	if _, err := io.ReadFull(r, make([]byte, 5)); err != nil {
		t.Fatal(err)
	}
	if len(o.calls) != 1 || o.calls[0] != 1 {
		t.Fatalf("a 5-byte read of the first group fetched %v, want that one group", o.calls)
	}
	_, _ = r.Seek(0, io.SeekStart)
	o.hook = func(off int64, sl []byte, call int) ([]byte, error) { time.Sleep(3 * time.Millisecond); return sl, nil }
	if _, err := io.ReadAll(r); err != nil {
		t.Fatal(err)
	}
	if o.maxInfl.Load() < 4 {
		t.Fatalf("a sequential read never had more than %d groups in flight", o.maxInfl.Load())
	}
}
