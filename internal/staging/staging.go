// Package staging is where pulled bytes land while they wait for the processors
// (spec 04 §4): transient, size-capped, on local disk, emptied at startup.
//
// It sits behind the Store interface so a persistent, LRU-bounded original
// cache can replace it later without touching the callers (spec 04 §7: the
// interface is cheap now, expensive later). Only the transient store exists.
package staging

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/zeebo/blake3"
)

var (
	// ErrFull: the staging area has no room right now (TryBegin).
	ErrFull = errors.New("staging area full")
	// ErrInUse: another transfer holds the partial copy of this blob.
	ErrInUse = errors.New("partial blob in use")
	// ErrTooLarge: the blob is larger than the whole staging area.
	ErrTooLarge = errors.New("blob larger than the staging area")
	// ErrHashMismatch: the bytes written do not hash to the expected value.
	ErrHashMismatch = errors.New("content does not match the expected hash")
)

// Store holds verified blobs by unique upload key, never shared across leases.
type Store interface {
	// TryBegin reserves size bytes and opens an upload for a transfer, or
	// returns ErrFull / ErrTooLarge without waiting.
	TryBegin(requestID string, size int64) (Upload, error)
	Local(ctx context.Context, root, folder, filename string, size int64, hash string, limit int64) (*Snapshot, error)
	// Begin is TryBegin that waits for room (until ctx is done).
	Begin(ctx context.Context, requestID string, size int64) (Upload, error)
	// Path returns the staged file of a blob, if present.
	Path(requestID string) (string, bool)
	// Discard deletes a staged blob and frees its space. Idempotent.
	Discard(requestID string)
	// Close releases the exclusive store lock after all users have stopped.
	Close() error
	// Used is the bytes staged or reserved.
	Used() int64
	// Partial is the blob being received group by group (see Partial).
	Partial(key string, size, groupSize int64) (*Partial, bool, error)
	// Window is the private scratch space of a download.
	Window(size int64) (*Window, error)
}

// Upload receives the bytes of one transfer.
type Upload interface {
	io.Writer
	// Written is the number of bytes received so far.
	Written() int64
	// Sum is the BLAKE3 (hex) of the bytes received so far.
	Sum() string
	// Commit makes the upload the staged copy of the blob with this hash. The
	// hash must equal Sum(): bytes are never staged under a hash they do not have.
	Commit(blake3 string) error
	// Abort drops the upload. Safe after Commit (no-op).
	Abort()
}

// Transient is the Store that deletes bytes after use.
type Transient struct {
	dir  string
	max  int64
	lock *os.File

	mu          sync.Mutex
	used        int64
	staged      map[string]int64 // upload key -> size
	released    chan struct{}    // closed and replaced when space is freed
	parked      map[string]*Partial
	ttl         time.Duration
	interactive int64 // quota kept free of pulls, for the windows of downloads
	closed      bool
}

// Close releases the root directory lock. Only the next server recovers abandoned bytes.
func (t *Transient) Close() error {
	t.mu.Lock()
	t.closed = true
	for _, p := range t.parked {
		t.dropLocked(p)
	}
	t.parked = map[string]*Partial{}
	t.mu.Unlock()
	return t.lock.Close()
}

// Dir holds transfers; WorkDir holds private processor workspaces.
func (t *Transient) Dir() string     { return t.dir }
func (t *Transient) WorkDir() string { return filepath.Join(filepath.Dir(t.dir), "work") }

func (t *Transient) wake() {
	close(t.released)
	t.released = make(chan struct{})
}

// Used implements Store.
func (t *Transient) Used() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.used
}

// reserve takes size bytes of the quota. A pull cannot use the part kept for
// interactive use; both give parked partials back when they need room.
func (t *Transient) reserve(size int64, interactive bool) (ok bool, wait <-chan struct{}, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	limit := t.max
	if t.max > 0 && !interactive {
		limit = max(0, t.max-t.interactive)
	}
	if t.max > 0 && size > limit {
		return false, nil, ErrTooLarge
	}
	if t.max > 0 {
		for t.used+size > limit && t.evictOldestLocked() {
		}
		if t.used+size > limit {
			return false, t.released, nil
		}
	}
	t.used += size
	return true, nil, nil
}

func (t *Transient) release(size int64) {
	t.mu.Lock()
	t.used -= size
	t.wake()
	t.mu.Unlock()
}

// TryBegin implements Store.
func (t *Transient) TryBegin(requestID string, size int64) (Upload, error) {
	ok, _, err := t.reserve(size, false)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrFull
	}
	return t.open(requestID, size)
}

// Begin implements Store.
func (t *Transient) Begin(ctx context.Context, requestID string, size int64) (Upload, error) {
	for {
		ok, wait, err := t.reserve(size, false)
		if err != nil {
			return nil, err
		}
		if ok {
			return t.open(requestID, size)
		}
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (t *Transient) open(requestID string, size int64) (Upload, error) {
	if strings.ContainsAny(requestID, `/\`) || requestID == "" || strings.HasPrefix(requestID, ".") {
		t.release(size)
		return nil, fmt.Errorf("invalid request id %q", requestID)
	}
	f, err := os.OpenFile(filepath.Join(t.dir, requestID+".part"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.release(size)
		return nil, err
	}
	return &upload{t: t, f: f, h: blake3.New(), reserved: size, id: requestID}, nil
}

// Path implements Store.
func (t *Transient) Path(hash string) (string, bool) {
	t.mu.Lock()
	_, ok := t.staged[hash]
	t.mu.Unlock()
	if !ok {
		return "", false
	}
	return t.file(hash), true
}

func (t *Transient) file(hash string) string { return filepath.Join(t.dir, hash+".blob") }

// Discard implements Store.
func (t *Transient) Discard(hash string) {
	t.mu.Lock()
	size, ok := t.staged[hash]
	if ok {
		delete(t.staged, hash)
		_ = os.Remove(t.file(hash))
	}
	t.mu.Unlock()
	if ok {
		t.release(size)
	}
}

type upload struct {
	t        *Transient
	f        *os.File
	h        *blake3.Hasher
	id       string
	n        int64
	reserved int64
	done     bool
}

func (u *upload) Write(p []byte) (int, error) {
	if u.n+int64(len(p)) > u.reserved {
		return 0, fmt.Errorf("transfer exceeds the %d bytes announced", u.reserved)
	}
	n, err := u.f.Write(p)
	_, _ = u.h.Write(p[:n])
	u.n += int64(n)
	return n, err
}

func (u *upload) Written() int64 { return u.n }

func (u *upload) Sum() string { return hex.EncodeToString(u.h.Sum(nil)) }

func (u *upload) Commit(hash string) error {
	if u.done {
		return errors.New("upload already finished")
	}
	u.done = true
	if err := u.f.Close(); err != nil {
		u.drop()
		return err
	}
	if u.Sum() != hash {
		u.drop()
		return ErrHashMismatch
	}
	if err := os.Rename(filepath.Join(u.t.dir, u.id+".part"), u.t.file(u.id)); err != nil {
		u.drop()
		return err
	}
	u.t.mu.Lock()
	if old, dup := u.t.staged[u.id]; dup { // the same blob twice: keep one copy's accounting
		u.t.used -= old
	}
	u.t.staged[u.id] = u.n
	u.t.used += u.n - u.reserved // the reservation becomes the real size
	u.t.wake()
	u.t.mu.Unlock()
	return nil
}

func (u *upload) drop() {
	_ = os.Remove(filepath.Join(u.t.dir, u.id+".part"))
	u.t.release(u.reserved)
}

func (u *upload) Abort() {
	if u.done {
		return
	}
	u.done = true
	_ = u.f.Close()
	u.drop()
}
