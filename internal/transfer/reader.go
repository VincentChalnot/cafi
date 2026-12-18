package transfer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// Backing holds the window of verified groups a Reader has ahead of its
// position: Window groups, slot k at offset k*GroupSize. It is a private,
// quota-accounted file in practice (staging.Window); Close releases it.
type Backing interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
}

// ReaderOptions tune a Reader.
type ReaderOptions struct {
	Policy Policy
	// Check, when set, runs before the first byte of a group is released and at
	// most every CheckEvery (default 30 s) afterwards: a revoked right ends the
	// stream with its error. Time between the end of the fetch and the release
	// is when rights can change.
	Check      func(context.Context) error
	CheckEvery time.Duration
	// OnClose runs once the Reader has stopped using the origin and the backing.
	OnClose func()
}

// Reader is an io.ReadSeekCloser over a verified file, filled on demand: a
// byte is returned only after the group holding it verified against the root
// of the file, at most Window groups are fetched ahead of the position and a
// group's space is reused as soon as the position moves past it. Seek is free
// (http.ServeContent measures the file with it); the groups of the new
// position are fetched by the next Read. A Reader is used by one goroutine.
type Reader struct {
	s    Spec
	o    Origin
	p    Policy
	back Backing
	opts ReaderOptions

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	slots     []slot
	pos       int64
	ahead     int   // groups fetched ahead of the position: 1, doubled while reads are sequential
	lastG     int64 // group of the last read, -1 before the first
	err       error
	lastCheck time.Time
	closed    bool

	groups, bytes, retries atomic.Int64
}

type slot struct {
	g      int64 // group held or being fetched, -1 when free
	gen    uint64
	done   chan struct{}
	err    error
	cancel context.CancelFunc
}

// NewReader returns a Reader over the file s describes. It owns back.
func NewReader(ctx context.Context, s Spec, o Origin, back Backing, opts ReaderOptions) *Reader {
	opts.Policy = opts.Policy.withDefaults()
	if opts.CheckEvery <= 0 {
		opts.CheckEvery = 30 * time.Second
	}
	r := &Reader{s: s, o: o, p: opts.Policy, back: back, opts: opts, lastCheck: time.Now(), ahead: 1, lastG: -1}
	r.ctx, r.cancel = context.WithCancel(ctx)
	r.slots = make([]slot, r.p.Window)
	for i := range r.slots {
		r.slots[i].g = -1
	}
	return r
}

// Size is the length of the file.
func (r *Reader) Size() int64 { return r.s.Size }

// Stats reports the verified groups received and the retries so far.
func (r *Reader) Stats() Stats {
	return Stats{Groups: r.groups.Load(), Bytes: r.bytes.Load(), Retries: r.retries.Load()}
}

// ensure starts the fetch of the groups g..g+ahead-1 that are neither held
// nor in flight, and returns the slot of g. The read-ahead starts at one group
// and doubles up to the window while the reads are sequential, so a short
// Range request fetches the group it needs and not a window of them.
func (r *Reader) ensure(g int64) *slot {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lastG >= 0 && (g == r.lastG || g == r.lastG+1) {
		if g != r.lastG {
			r.ahead = min(r.ahead*2, len(r.slots))
		}
	} else {
		r.ahead = 1
	}
	r.lastG = g
	groups := r.s.Groups()
	for k := int64(0); k < int64(r.ahead) && g+k < groups; k++ {
		gg := g + k
		sl := &r.slots[gg%int64(len(r.slots))]
		if sl.g == gg {
			continue
		}
		if sl.cancel != nil {
			sl.cancel()
		}
		sl.gen++
		sl.g, sl.err, sl.done = gg, nil, make(chan struct{})
		ctx, cancel := context.WithCancel(r.ctx)
		sl.cancel = cancel
		r.wg.Add(1)
		go r.fetch(ctx, sl, gg, sl.gen, int64(gg%int64(len(r.slots)))*r.s.GroupSize(), sl.done)
	}
	return &r.slots[g%int64(len(r.slots))]
}

func (r *Reader) fetch(ctx context.Context, sl *slot, g int64, gen uint64, at int64, done chan struct{}) {
	defer r.wg.Done()
	buf := make([]byte, r.s.GroupSize())
	err := fetchGroup(ctx, r.o, r.s, g, buf, r.p, func() { r.retries.Add(1) })
	r.mu.Lock()
	defer r.mu.Unlock()
	if sl.gen != gen {
		return // replaced or dropped meanwhile: nobody waits for this one
	}
	if err == nil {
		_, n := r.s.Bounds(g)
		if _, werr := r.back.WriteAt(buf[:n], at); werr != nil {
			err = werr
		} else {
			r.groups.Add(1)
			r.bytes.Add(n)
		}
	}
	sl.err = err
	close(done)
}

// wait blocks until the slot's group is verified and stored.
func (r *Reader) wait(sl *slot) error {
	r.mu.Lock()
	done := sl.done
	r.mu.Unlock()
	select {
	case <-done:
	case <-r.ctx.Done():
		return context.Cause(r.ctx)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return sl.err
}

// Err is the error that ended the stream, if any: a short copy by
// http.ServeContent is explained by it.
func (r *Reader) Err() error { return r.err }

// Read implements io.Reader.
func (r *Reader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	if r.pos >= r.s.Size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	gs := r.s.GroupSize()
	g := r.pos / gs
	sl := r.ensure(g)
	if err := r.wait(sl); err != nil {
		r.err = err
		return 0, err
	}
	if r.opts.Check != nil && time.Since(r.lastCheck) >= r.opts.CheckEvery {
		if err := r.opts.Check(r.ctx); err != nil {
			r.err = err
			return 0, err
		}
		r.lastCheck = time.Now()
	}
	_, glen := r.s.Bounds(g)
	in := r.pos - g*gs
	n := int(min(int64(len(p)), glen-in))
	if _, err := r.back.ReadAt(p[:n], (g%int64(len(r.slots)))*gs+in); err != nil {
		r.err = err
		return 0, err
	}
	r.pos += int64(n)
	return n, nil
}

// Seek implements io.Seeker. Fetches that the new position makes useless are
// cancelled.
func (r *Reader) Seek(offset int64, whence int) (int64, error) {
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = r.pos + offset
	case io.SeekEnd:
		abs = r.s.Size + offset
	default:
		return 0, errors.New("transfer: invalid whence")
	}
	if abs < 0 {
		return 0, errors.New("transfer: negative position")
	}
	r.pos = abs
	g := abs / r.s.GroupSize()
	r.mu.Lock()
	r.ahead, r.lastG = 1, -1
	for i := range r.slots {
		sl := &r.slots[i]
		if sl.g >= 0 && (sl.g < g || sl.g >= g+int64(len(r.slots))) {
			if sl.cancel != nil {
				sl.cancel()
			}
			sl.gen++
			sl.g = -1
		}
	}
	r.mu.Unlock()
	return abs, nil
}

// Close stops every fetch, waits for them and releases the window.
func (r *Reader) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()
	r.cancel()
	r.wg.Wait()
	err := r.back.Close()
	if r.opts.OnClose != nil {
		r.opts.OnClose()
	}
	return err
}

// checkEmpty verifies that an empty file has the BLAKE3 the spec says.
func checkEmpty(ctx context.Context, s Spec) error {
	t, err := BuildTree(ctx, bytes.NewReader(nil), 0, s.Log2, nil)
	if err != nil {
		return err
	}
	if t.Root != s.Root {
		return ErrChanged
	}
	return nil
}

// VerifyEmpty returns nil when s describes the empty file with its real hash.
func VerifyEmpty(s Spec) error { return checkEmpty(context.Background(), s) }
