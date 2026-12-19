package download

import (
	"context"
	"io"

	"github.com/VincentChalnot/cafi/internal/paths"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/VincentChalnot/cafi/internal/transfer"
)

// Local serves the originals of the sources the server reads from its own disk,
// with the same verification as a remote holder: the file is opened without
// following links, its BLAKE3 tree is built (and kept for the next request of
// the same file, a Range request for example) and every group is verified
// against the indexed BLAKE3 before a byte of it is released. Sources it does
// not read itself go to Fallback.
type Local struct {
	// Resolve returns the root directory of a source the server reads, ok=false
	// for any other.
	Resolve  func(ctx context.Context, sourceID int) (root string, ok bool, err error)
	Store    staging.Store
	Fallback Service
	// Group and Window are as in Options (1 MiB and 8 groups by default).
	Group  int64
	Window int

	trees *transfer.TreeCache
}

var _ Service = (*Local)(nil)
var _ Presence = (*Local)(nil)

// NewLocal returns a Local; fallback may be nil (every other source is then offline).
func NewLocal(resolve func(context.Context, int) (string, bool, error), store staging.Store, fallback Service, group int64, window int) *Local {
	if group <= 0 {
		group = 1 << 20
	}
	if window <= 0 {
		window = 8
	}
	return &Local{Resolve: resolve, Store: store, Fallback: fallback, Group: group, Window: window, trees: transfer.NewTreeCache(64 << 20)}
}

// Available says the file is reachable when its source is read locally.
func (l *Local) Available(ctx context.Context, t Target) (bool, error) {
	_, ok, err := l.Resolve(ctx, t.SourceID)
	if err != nil {
		return false, err
	}
	if ok {
		return true, nil
	}
	if l.Fallback == nil {
		return false, nil
	}
	return l.Fallback.Available(ctx, t)
}

// Online is the fallback's: it counts the clients attached for a source. A source
// the server reads itself has no client, and resolving it would be a database
// query per source: it is not looked at.
func (l *Local) Online(sourceID int) bool {
	p, ok := l.Fallback.(Presence)
	return ok && p.Online(sourceID)
}

// Open implements Service.
func (l *Local) Open(ctx context.Context, t Target) (io.ReadSeekCloser, error) {
	root, ok, err := l.Resolve(ctx, t.SourceID)
	if err != nil {
		return nil, err
	}
	if !ok {
		if l.Fallback == nil {
			return nil, ErrOffline
		}
		return l.Fallback.Open(ctx, t)
	}
	if t.Path == "" || t.Size < 0 || !validHash(t.Blake3) {
		return nil, ErrChanged
	}
	log2, err := groupLog2(l.Group)
	if err != nil {
		return nil, err
	}
	spec, err := transfer.NewSpec(t.Blake3, t.Size, log2)
	if err != nil {
		return nil, ErrChanged
	}
	folder, name := paths.SplitPath(t.Path)
	origin, err := transfer.OpenLocal(ctx, root, folder, name, t.Blake3, t.Size, log2, l.trees)
	if err != nil {
		return nil, err
	}
	rd, err := windowReader(ctx, l.Store, spec, origin, l.Window, func() { _ = origin.Close() })
	if err != nil {
		_ = origin.Close()
		return nil, err
	}
	return rd, nil
}
