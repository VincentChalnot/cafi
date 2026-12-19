package transfer

import (
	"encoding/hex"
	"errors"
	"fmt"
)

// MaxLog2 bounds the group size at 2 MiB: gRPC messages are limited to 4 MiB.
const MaxLog2 = 11

// DefaultLog2 is the default group: 1 MiB.
const DefaultLog2 = 10

// Spec describes what a transfer must produce: Size bytes whose BLAKE3 is
// Root, verified in groups of 1 KiB << Log2.
type Spec struct {
	Root [32]byte
	Size int64
	Log2 int
}

// NewSpec builds the spec of a file known by its hex BLAKE3 and size.
func NewSpec(blake3 string, size int64, log2 int) (Spec, error) {
	b, err := hex.DecodeString(blake3)
	if err != nil || len(b) != 32 {
		return Spec{}, errors.New("transfer: invalid BLAKE3")
	}
	if size < 0 || log2 < 0 || log2 > MaxLog2 {
		return Spec{}, fmt.Errorf("transfer: invalid size %d or group size 2^%d KiB", size, log2)
	}
	s := Spec{Size: size, Log2: log2}
	copy(s.Root[:], b)
	return s, nil
}

// GroupSize is the number of bytes of a full group.
func (s Spec) GroupSize() int64 { return int64(1024) << s.Log2 }

// Groups is the number of groups of the file (0 for an empty file).
func (s Spec) Groups() int64 {
	g := s.GroupSize()
	n := s.Size / g
	if s.Size%g != 0 {
		n++
	}
	return n
}

// Bounds returns the offset and length of group g (the last may be shorter).
func (s Spec) Bounds(g int64) (off, n int64) {
	off = g * s.GroupSize()
	return off, min(s.GroupSize(), s.Size-off)
}

// MaxSliceGroups bounds one ReadRange to a single group: with groups of at most
// 2 MiB (MaxLog2) an answer, tree nodes included, stays under gRPC's default
// message limit of 4 MiB. The window of a transfer is made of concurrent
// requests, not of larger ones.
const MaxSliceGroups = 1

// ValidRange checks a range received from the wire (unsigned, untrusted): it
// must start on a group boundary, hold between 1 and MaxSliceGroups groups
// and stay inside the file, where it may end short of a group only at the end
// of the file. No arithmetic can overflow.
func (s Spec) ValidRange(off, n uint64) (int64, int64, error) {
	return s.checkRange(off, n, MaxSliceGroups)
}

func (s Spec) checkRange(off, n, maxGroups uint64) (int64, int64, error) {
	gs := uint64(s.GroupSize())
	size := uint64(s.Size)
	switch {
	case n == 0, off >= size, n > size-off, off%gs != 0:
	case n%gs != 0 && n != size-off:
	case n/gs+min(1, n%gs) > maxGroups:
	default:
		return int64(off), int64(n), nil
	}
	return 0, 0, fmt.Errorf("transfer: range [%d,+%d) is not made of at most %d group(s) of %d bytes of a %d-byte file", off, n, maxGroups, gs, s.Size)
}

// Hex is the BLAKE3 of the file.
func (s Spec) Hex() string { return hex.EncodeToString(s.Root[:]) }

var (
	// ErrChanged: the holder cannot supply bytes that match the indexed file
	// (gone, replaced, modified, or persistently failing verification).
	ErrChanged = errors.New("the file no longer matches what was indexed")
	// ErrOffline: the holder is not reachable (the session ended).
	ErrOffline = errors.New("the holder is not reachable")
	// ErrBusy: the holder or the server has no capacity for the transfer.
	ErrBusy = errors.New("no capacity for the transfer")
	// ErrRefused: the holder's own refusal (switched off, over its limit, a path it will not read).
	ErrRefused = errors.New("the holder refused the transfer")
	// ErrStalled: nothing arrived for the stall timeout.
	ErrStalled = errors.New("the transfer stalled")
	// ErrCorrupt: a slice did not verify against the root.
	ErrCorrupt = errors.New("a received slice does not verify against the file's BLAKE3")
	// ErrTooLarge: the tree of the file would not fit the holder's limit.
	ErrTooLarge = errors.New("the file is too large to build its tree")
)
