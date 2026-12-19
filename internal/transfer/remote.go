package transfer

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Remote is the Origin of a holder reached through a message stream: Slice
// sends a ReadRange (through send) and waits for the matching answer, which the
// stream's reader hands over with Deliver. It is the same on both sides of the
// server (pulls into staging, downloads to a browser).
//
// Stall detection is by activity, not by request: a slow link serving a window
// of requests one after the other is alive as long as anything arrives
// (Deliver, Touch); only a transfer with nothing at all for Stall is stalled.
type Remote struct {
	send  func(seq uint64, off, n int64) error
	stall time.Duration

	seq  atomic.Uint64
	last atomic.Int64 // unix nanos of the last sign of life

	mu      sync.Mutex
	pending map[uint64]chan []byte
	dead    error
}

// NewRemote returns a Remote that asks through send and gives up on silence
// after stall (default 60 s).
func NewRemote(send func(seq uint64, off, n int64) error, stall time.Duration) *Remote {
	if stall <= 0 {
		stall = time.Minute
	}
	r := &Remote{send: send, stall: stall, pending: map[uint64]chan []byte{}}
	r.Touch()
	return r
}

// Touch records a sign of life that is not an answer (a progress message).
func (r *Remote) Touch() { r.last.Store(time.Now().UnixNano()) }

// Deliver hands over the answer to request seq. An answer nobody waits for (it
// came after a stall, a cancellation) is dropped. It never blocks.
func (r *Remote) Deliver(seq uint64, data []byte) {
	r.Touch()
	r.mu.Lock()
	ch := r.pending[seq]
	delete(r.pending, seq)
	r.mu.Unlock()
	if ch != nil {
		ch <- data // buffered: one answer per request
	}
}

// Fail ends the transfer for good: every waiting and future Slice returns err.
func (r *Remote) Fail(err error) {
	r.mu.Lock()
	if r.dead == nil {
		r.dead = err
	}
	r.mu.Unlock()
	r.wake()
}

func (r *Remote) wake() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for seq, ch := range r.pending {
		close(ch)
		delete(r.pending, seq)
	}
}

func (r *Remote) failure() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dead
}

// Slice implements Origin.
func (r *Remote) Slice(ctx context.Context, off, n int64) ([]byte, error) {
	seq := r.seq.Add(1)
	ch := make(chan []byte, 1)
	r.mu.Lock()
	if r.dead != nil {
		err := r.dead
		r.mu.Unlock()
		return nil, err
	}
	if len(r.pending) == 0 {
		r.Touch() // the clock of a quiet transfer starts at its next request
	}
	r.pending[seq] = ch
	r.mu.Unlock()
	forget := func() {
		r.mu.Lock()
		delete(r.pending, seq)
		r.mu.Unlock()
	}
	if err := r.send(seq, off, n); err != nil {
		forget()
		return nil, ErrOffline
	}
	timer := time.NewTimer(r.stall)
	defer timer.Stop()
	for {
		select {
		case data, ok := <-ch:
			if !ok {
				if err := r.failure(); err != nil {
					return nil, err
				}
				return nil, ErrOffline
			}
			return data, nil
		case <-ctx.Done():
			forget()
			return nil, context.Cause(ctx)
		case <-timer.C:
			idle := time.Since(time.Unix(0, r.last.Load()))
			if idle >= r.stall {
				forget()
				return nil, ErrStalled
			}
			timer.Reset(r.stall - idle)
		}
	}
}

// Idle is the time since the last sign of life.
func (r *Remote) Idle() time.Duration { return time.Since(time.Unix(0, r.last.Load())) }
