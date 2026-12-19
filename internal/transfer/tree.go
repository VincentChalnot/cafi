package transfer

import (
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"math/bits"
	"slices"
	"sync"
	"syscall"

	"lukechampine.com/blake3/bao"
)

// MaxTreeBytes bounds the in-memory tree of one file: 64 bytes per group, so
// 256 MiB covers 4 TiB at 1 MiB groups.
const MaxTreeBytes = 256 << 20

// Tree is the outboard Bao encoding of a file: the 8-byte length and every
// parent node of the BLAKE3 tree down to the groups. A holder builds it with
// one pass over the file and then cuts slices out of it in O(log n) each.
type Tree struct {
	Spec
	ob []byte // header, then parents in pre-order
}

type memWriterAt []byte

func (m memWriterAt) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 || off+int64(len(p)) > int64(len(m)) {
		return 0, errors.New("transfer: tree buffer overflow")
	}
	return copy(m[off:], p), nil
}

type countReader struct {
	ctx      context.Context
	r        io.Reader
	n, sent  int64
	progress func(int64)
}

func (c *countReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := c.r.Read(p)
	c.n += int64(n)
	if c.progress != nil && c.n-c.sent >= 4<<20 {
		c.sent = c.n
		c.progress(c.n)
	}
	return n, err
}

// TreeBytes is what the tree of a file of this size takes in memory.
func TreeBytes(size int64, log2 int) int64 {
	groups := Spec{Size: size, Log2: log2}.Groups()
	if groups == 0 {
		return 8
	}
	if groups > MaxTreeBytes/64 {
		return MaxTreeBytes + 1 // far over the limit, without overflowing
	}
	return 8 + (2*groups-2)*32
}

// BuildTree reads exactly size bytes of r and returns the tree, whose Root is
// the BLAKE3 of those bytes. A reader that ends early yields ErrChanged. The
// progress callback sees the bytes read so far, every few MiB.
func BuildTree(ctx context.Context, r io.Reader, size int64, log2 int, progress func(read int64)) (*Tree, error) {
	if log2 < 0 || log2 > MaxLog2 || size < 0 {
		return nil, fmt.Errorf("transfer: invalid size %d or group size 2^%d KiB", size, log2)
	}
	nb := TreeBytes(size, log2)
	if nb > MaxTreeBytes {
		return nil, ErrTooLarge
	}
	buf := make([]byte, nb)
	root, err := bao.Encode(memWriterAt(buf), &countReader{ctx: ctx, r: r, progress: progress}, size, log2, true)
	if err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return nil, ErrChanged
		}
		return nil, err
	}
	return &Tree{Spec: Spec{Root: root, Size: size, Log2: log2}, ob: buf}, nil
}

// Slice returns the Bao slice encoding of [off, off+n), reading the groups
// from data. off must be group-aligned and n a whole number of groups, or reach the
// end of the file. The slice is built from whatever data holds: the receiver
// verifies it, and a holder that wants to know whether its file moved under it
// verifies it too (VerifySlice).
func (t *Tree) Slice(data io.ReaderAt, off, n int64) ([]byte, error) {
	gs := t.GroupSize()
	if off < 0 || n <= 0 {
		return nil, fmt.Errorf("transfer: negative range [%d,+%d)", off, n)
	}
	if _, _, err := t.checkRange(uint64(off), uint64(n), math.MaxUint64); err != nil {
		return nil, err
	}
	out := make([]byte, 8, 8+int(n)+64*(2*bits.Len64(uint64(t.Size))+int(n/gs)))
	binary.LittleEndian.PutUint64(out, uint64(t.Size))
	var rec func(pos, length, ob int64) error
	rec = func(pos, length, ob int64) error {
		if pos >= off+n || off >= pos+length {
			return nil
		}
		if length <= gs {
			start := len(out)
			out = slices.Grow(out, int(length))[:start+int(length)]
			// ReadAt may report io.EOF together with a full read; a short one is
			// a file that is shorter than its tree says, whatever the error.
			got, err := data.ReadAt(out[start:], pos)
			if got == int(length) {
				return nil
			}
			if err == nil || errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return err
		}
		out = append(out, t.ob[8+ob:8+ob+64]...)
		mid := int64(1) << (bits.Len64(uint64(length-1)) - 1)
		if err := rec(pos, mid, ob+64); err != nil {
			return err
		}
		return rec(pos+mid, length-mid, ob+64+64*(mid/gs-1))
	}
	if err := rec(0, t.Size, 0); err != nil {
		return nil, err
	}
	return out, nil
}

type sliceWriter struct {
	dst []byte
	n   int
}

func (w *sliceWriter) Write(p []byte) (int, error) {
	if w.n+len(p) > len(w.dst) {
		return 0, errors.New("transfer: slice carries more bytes than asked")
	}
	w.n += copy(w.dst[w.n:], p)
	return len(p), nil
}

// VerifySlice checks that slice is the Bao slice encoding of [off, off+n) of
// the file described by s and copies the verified n bytes into dst. Nothing
// is written to dst out of a slice that fails: ErrCorrupt.
func VerifySlice(s Spec, off, n int64, slice, dst []byte) error {
	if n <= 0 || off < 0 || int64(len(dst)) < n || off > s.Size || n > s.Size-off {
		return fmt.Errorf("transfer: bad range [%d,+%d)", off, n)
	}
	if len(slice) < 8 || int64(binary.LittleEndian.Uint64(slice)) != s.Size {
		return fmt.Errorf("%w (wrong length)", ErrCorrupt)
	}
	rd := bytes.NewReader(slice)
	w := &sliceWriter{dst: dst[:n]}
	ok, err := bao.DecodeSlice(w, rd, s.Log2, uint64(off), uint64(n), s.Root)
	if err != nil || !ok || rd.Len() > 0 || int64(w.n) != n {
		return ErrCorrupt
	}
	return nil
}

// TreeCache keeps recently built trees so a transfer that resumes does not
// read the whole file again. It is a convenience of the holder: a stale entry
// costs a failed verification, never a wrong byte.
type TreeCache struct {
	mu   sync.Mutex
	max  int64
	used int64
	lru  *list.List
	m    map[string]*list.Element
}

type cached struct {
	key  string
	tree *Tree
}

// NewTreeCache holds at most max bytes of trees.
func NewTreeCache(max int64) *TreeCache {
	return &TreeCache{max: max, lru: list.New(), m: map[string]*list.Element{}}
}

func (c *TreeCache) Get(key string) (*Tree, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.m[key]; ok {
		c.lru.MoveToFront(e)
		return e.Value.(*cached).tree, true
	}
	return nil, false
}

func (c *TreeCache) Put(key string, t *Tree) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if int64(len(t.ob)) > c.max {
		return
	}
	if e, ok := c.m[key]; ok {
		c.used -= int64(len(e.Value.(*cached).tree.ob))
		c.lru.Remove(e)
	}
	c.m[key] = c.lru.PushFront(&cached{key, t})
	c.used += int64(len(t.ob))
	for c.used > c.max {
		e := c.lru.Back()
		old := e.Value.(*cached)
		c.used -= int64(len(old.tree.ob))
		delete(c.m, old.key)
		c.lru.Remove(e)
	}
}

// FileKey identifies the state of an open file for a TreeCache: any change of
// size, modification time or inode gives another key.
func FileKey(fi fs.FileInfo, log2 int) string {
	var dev, ino uint64
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		dev, ino = uint64(st.Dev), uint64(st.Ino)
	}
	return fmt.Sprintf("%d:%d:%d:%d:%d", dev, ino, fi.Size(), fi.ModTime().UnixNano(), log2)
}
