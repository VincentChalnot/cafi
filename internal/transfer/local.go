package transfer

import (
	"context"
	"errors"
	"io/fs"
	"os"

	"github.com/VincentChalnot/cafi/internal/staging"
)

// LocalOrigin serves the groups of a file of the server's own disk, with the
// same slices a remote holder sends: the bytes are verified the same way, so a
// file modified after the scan can never leave under the indexed identity.
type LocalOrigin struct {
	f    *os.File
	tree *Tree
}

// OpenLocal opens root/folder/name without following links and builds (or
// takes from cache) its tree. The file must have the indexed size and its
// BLAKE3 must be the indexed one, else ErrChanged.
func OpenLocal(ctx context.Context, root, folder, name string, blake3 string, size int64, log2 int, cache *TreeCache) (*LocalOrigin, error) {
	spec, err := NewSpec(blake3, size, log2)
	if err != nil {
		return nil, ErrChanged
	}
	f, err := staging.OpenLocal(root, folder, name)
	switch {
	case errors.Is(err, staging.ErrSourceOffline):
		return nil, ErrOffline
	case errors.Is(err, staging.ErrUnsafePath), errors.Is(err, fs.ErrNotExist):
		return nil, ErrChanged
	case err != nil:
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
		}
	}()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() || fi.Size() != size {
		return nil, ErrChanged
	}
	key := FileKey(fi, log2)
	tree, hit := (*Tree)(nil), false
	if cache != nil {
		tree, hit = cache.Get(key)
	}
	if !hit {
		if tree, err = BuildTree(ctx, f, size, log2, nil); err != nil {
			return nil, err
		}
		if cache != nil {
			cache.Put(key, tree)
		}
	}
	if tree.Root != spec.Root {
		return nil, ErrChanged
	}
	ok = true
	return &LocalOrigin{f: f, tree: tree}, nil
}

// Slice implements Origin.
func (o *LocalOrigin) Slice(ctx context.Context, off, n int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return o.tree.Slice(o.f, off, n)
}

// Close releases the descriptor.
func (o *LocalOrigin) Close() error { return o.f.Close() }
