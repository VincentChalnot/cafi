package staging

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"

	"github.com/zeebo/blake3"
	"golang.org/x/sys/unix"
)

var (
	ErrSourceOffline = errors.New("source root not available")
	ErrUnsafePath    = errors.New("path contains a link or escapes the source root")
	ErrChanged       = errors.New("the file changed since it was indexed: its content no longer matches the hash")
)

// openLocal pins each component relative to the preceding directory; neither
// a link nor a later path replacement can redirect the descriptor being read.
func openLocal(root, folder, name string) (*os.File, error) {
	if !fs.ValidPath(name) || name == "." || strings.Contains(name, "/") || (folder != "" && (!fs.ValidPath(folder) || folder == ".")) {
		return nil, ErrUnsafePath
	}
	const flags = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	fd, err := unix.Open(root, flags|unix.O_DIRECTORY, 0)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSourceOffline, err)
	}
	if folder != "" {
		for part := range strings.SplitSeq(folder, "/") {
			next, err := unix.Openat(fd, part, flags|unix.O_DIRECTORY, 0)
			_ = unix.Close(fd)
			if err != nil {
				if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
					return nil, ErrUnsafePath
				}
				return nil, err
			}
			fd = next
		}
	}
	file, err := unix.Openat(fd, name, flags, 0)
	_ = unix.Close(fd)
	if errors.Is(err, unix.ELOOP) {
		return nil, ErrUnsafePath
	}
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(file), name), nil
}

type checkedReader struct {
	ctx context.Context
	f   *os.File
}

func (r checkedReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.f.Read(b)
}

// CopyLocal writes at most size bytes to a private destination. Callers must
// not publish any of them unless this returns nil. Metadata is never proof.
func CopyLocal(ctx context.Context, dst io.Writer, root, folder, filename string, size int64, hash string) error {
	f, err := openLocal(root, folder, filename)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Size() != size {
		return ErrChanged
	}
	h := blake3.New()
	n, err := io.Copy(io.MultiWriter(dst, h), io.LimitReader(checkedReader{ctx, f}, size))
	if err != nil {
		return err
	}
	if n != size || hex.EncodeToString(h.Sum(nil)) != hash {
		return ErrChanged
	}
	return nil
}

// Snapshot holds only a verified file. Close removes it and releases its quota.
type Snapshot struct {
	Path  string
	store *Transient
	size  int64
}

func (s *Snapshot) Close() error {
	err := os.Remove(s.Path)
	if err == nil && s.store != nil {
		s.store.release(s.size)
	}
	return err
}

// SnapshotLocal creates a read-only private input for path-based tools. The
// caller bounds concurrency and sets an explicit per-file byte limit.
func SnapshotLocal(ctx context.Context, dir, root, folder, filename string, size int64, hash string, limit int64) (*Snapshot, error) {
	if size < 0 || size > limit {
		return nil, ErrTooLarge
	}
	f, err := os.CreateTemp(dir, "cafi-local-*")
	if err != nil {
		return nil, err
	}
	err = CopyLocal(ctx, f, root, folder, filename, size, hash)
	if err == nil {
		err = f.Chmod(0400)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		_ = os.Remove(f.Name())
		return nil, err
	}
	return &Snapshot{Path: f.Name(), size: size}, nil
}

// Local reserves shared staging space without blocking workers that may need
// to drain a staged remote blob to free that space.
func (t *Transient) Local(ctx context.Context, root, folder, filename string, size int64, hash string, limit int64) (*Snapshot, error) {
	if size < 0 || size > limit {
		return nil, ErrTooLarge
	}
	ok, _, err := t.reserve(size, false)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrFull
	}
	snap, err := SnapshotLocal(ctx, t.dir, root, folder, filename, size, hash, limit)
	if err != nil {
		t.release(size)
		return nil, err
	}
	snap.store = t
	return snap, nil
}
