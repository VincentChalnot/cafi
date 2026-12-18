package staging

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// DefaultResumeTTL is how long a partly transferred blob is kept for the
// transfer to resume.
const DefaultResumeTTL = 30 * time.Minute

// maxParked bounds the descriptors kept by interrupted transfers.
const maxParked = 64

// SetResume sets how long interrupted transfers are kept (0: DefaultResumeTTL)
// and how many bytes of the quota are always kept free for interactive use
// (windows of downloads), which pulls for extraction cannot take.
func (t *Transient) SetResume(ttl time.Duration, interactiveReserve int64) {
	if ttl <= 0 {
		ttl = DefaultResumeTTL
	}
	t.mu.Lock()
	t.ttl, t.interactive = ttl, interactiveReserve
	t.mu.Unlock()
}

// The key names a claim on a blob, not a digest alone: callers build it from
// the owner's source and the blob, so a partial copy is never resumed on behalf
// of another owner who happens to own the same content.
//
// Partial is a blob received out of order, group by group: the file is
// created at its final size, each group is written where it belongs and
// marked once verified. An interrupted transfer parks it (Park) and the next
// one for the same blob takes it back (Partial) with the marks it had, so only
// the missing groups are fetched again. The space of a parked partial is
// part of the quota and is the first thing given back when room is needed.
type Partial struct {
	t         *Transient
	key       string
	size      int64
	groupSize int64
	f         *os.File

	mu       sync.Mutex
	have     []uint64
	count    int64
	timer    *time.Timer
	idleFrom time.Time
	parkGen  uint64 // changes at every Park: an old timer must not drop a partial parked again
}

// Partial returns the partial copy of the blob key with room for
// size bytes made of groups of groupSize bytes: the one a previous transfer
// parked (resumed = true), or a new one that reserves size bytes of the
// quota (ErrFull and ErrTooLarge as TryBegin). Parked partials are evicted,
// oldest first, to make room.
func (t *Transient) Partial(key string, size, groupSize int64) (p *Partial, resumed bool, err error) {
	if strings.ContainsAny(key, `/\`) || key == "" || strings.HasPrefix(key, ".") || groupSize <= 0 || size < 0 {
		return nil, false, fmt.Errorf("invalid partial %q", key)
	}
	t.mu.Lock()
	if old, ok := t.parked[key]; ok {
		delete(t.parked, key)
		old.stopTimer()
		if old.size == size && old.groupSize == groupSize {
			t.mu.Unlock()
			return old, true, nil
		}
		t.dropLocked(old) // another shape: start over
	}
	t.mu.Unlock()
	ok, _, err := t.reserve(size, false)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, ErrFull
	}
	f, err := os.OpenFile(filepath.Join(t.dir, key+".partial"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if errors.Is(err, os.ErrExist) {
		t.release(size)
		return nil, false, ErrInUse
	}
	if err != nil {
		t.release(size)
		return nil, false, err
	}
	groups := (size + groupSize - 1) / groupSize
	return &Partial{t: t, key: key, size: size, groupSize: groupSize, f: f, have: make([]uint64, (groups+63)/64)}, false, nil
}

// WriteAt implements io.WriterAt.
func (p *Partial) WriteAt(b []byte, off int64) (int, error) {
	if off < 0 || off+int64(len(b)) > p.size {
		return 0, errors.New("write beyond the announced size")
	}
	return p.f.WriteAt(b, off)
}

// Has reports whether group g was written and verified.
func (p *Partial) Has(g int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return g >= 0 && g/64 < int64(len(p.have)) && p.have[g/64]&(1<<(g%64)) != 0
}

// Mark records that group g is in the file, verified.
func (p *Partial) Mark(g int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if w := &p.have[g/64]; *w&(1<<(g%64)) == 0 {
		*w |= 1 << (g % 64)
		p.count++
	}
}

// Held is the number of groups marked.
func (p *Partial) Held() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.count
}

// Complete reports whether every group is held.
func (p *Partial) Complete() bool {
	return p.Held() == (p.size+p.groupSize-1)/p.groupSize
}

// Park keeps the partial for a later transfer of the same blob, for the
// resume TTL. A partial holding nothing is dropped instead. It must not be
// used afterwards.
func (p *Partial) Park() {
	t := p.t
	if p.Held() == 0 {
		p.Drop()
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		t.dropLocked(p)
		return
	}
	for len(t.parked) >= maxParked {
		t.evictOldestLocked()
	}
	p.idleFrom = time.Now()
	p.parkGen++
	gen := p.parkGen
	t.parked[p.key] = p
	p.timer = time.AfterFunc(t.ttl, func() { t.expire(p, gen) })
}

// expire drops a parked partial whose TTL ran out: the one parked at that
// generation, not one that was taken back and parked again since.
func (t *Transient) expire(p *Partial, gen uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.parked[p.key] == p && p.parkGen == gen {
		delete(t.parked, p.key)
		t.dropLocked(p)
		t.wake()
	}
}

func (p *Partial) stopTimer() {
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
}

// Drop deletes the partial and gives its space back.
func (p *Partial) Drop() {
	p.t.mu.Lock()
	defer p.t.mu.Unlock()
	p.t.dropLocked(p)
	p.t.wake()
}

// Commit turns a complete partial into the staged blob name (as Upload.Commit
// does): the transfer verified every group against the blob's BLAKE3, so the
// bytes are staged under no other hash. The partial is consumed.
func (p *Partial) Commit(name string) error {
	if !p.Complete() {
		return errors.New("committing a partial blob that is not complete")
	}
	if strings.ContainsAny(name, `/\`) || name == "" || strings.HasPrefix(name, ".") {
		return fmt.Errorf("invalid request id %q", name)
	}
	t := p.t
	if err := p.f.Truncate(p.size); err != nil {
		p.Drop()
		return err
	}
	if err := p.f.Close(); err != nil {
		p.Drop()
		return err
	}
	if err := os.Rename(filepath.Join(t.dir, p.key+".partial"), t.file(name)); err != nil {
		p.Drop()
		return err
	}
	t.mu.Lock()
	if old, dup := t.staged[name]; dup {
		t.used -= old
	}
	t.staged[name] = p.size
	t.wake()
	t.mu.Unlock()
	return nil
}

// dropLocked removes a partial that no one else holds. t.mu is held.
func (t *Transient) dropLocked(p *Partial) {
	p.stopTimer()
	_ = p.f.Close()
	_ = os.Remove(filepath.Join(t.dir, p.key+".partial"))
	t.used -= p.size
}

func (t *Transient) evictOldestLocked() bool {
	var oldest *Partial
	for _, p := range t.parked {
		if oldest == nil || p.idleFrom.Before(oldest.idleFrom) {
			oldest = p
		}
	}
	if oldest == nil {
		return false
	}
	delete(t.parked, oldest.key)
	t.dropLocked(oldest)
	return true
}

// ParkedGroups is the number of verified groups held by the interrupted
// transfers kept for a resume.
func (t *Transient) ParkedGroups() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	var n int64
	for _, p := range t.parked {
		n += p.Held()
	}
	return n
}

// Parked is the number of interrupted transfers kept for a resume.
func (t *Transient) Parked() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.parked)
}

// Window is private scratch space for a download: an unlinked file in the
// staging directory (it disappears with its descriptor, whatever happens to the
// process) whose size is counted in the quota while it is open.
type Window struct {
	*os.File
	t    *Transient
	size int64
	once sync.Once
}

// Window reserves size bytes for the window of a download and opens its
// file. It draws on the room kept for interactive use first, so that
// extraction cannot starve a download, and gives parked partials back when it
// needs more. ErrFull means no room now.
func (t *Transient) Window(size int64) (*Window, error) {
	ok, _, err := t.reserve(size, true)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrFull
	}
	f, err := PrivateFileIn(t.dir)
	if err != nil {
		t.release(size)
		return nil, err
	}
	return &Window{File: f, t: t, size: size}, nil
}

// Close closes the file and releases the space.
func (w *Window) Close() error {
	err := w.File.Close()
	w.once.Do(func() { w.t.release(w.size) })
	return err
}
