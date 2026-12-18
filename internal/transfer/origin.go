package transfer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// Origin supplies the groups of one file as Bao slices. Slice may be called
// concurrently (a window of groups is in flight at once); every answer is
// verified by the caller, so an Origin needs no trust.
type Origin interface {
	// Slice returns the slice encoding of [off, off+n): see Tree.Slice. It
	// returns ErrStalled when nothing came for too long, ErrOffline when the
	// holder is gone, ErrChanged when the holder says the file is not the one
	// asked for.
	Slice(ctx context.Context, off, n int64) ([]byte, error)
}

// Policy bounds the effort of a transfer.
type Policy struct {
	// Window is the number of groups requested at once (default 8).
	Window int
	// Attempts is how many times a group is asked for before the transfer
	// fails (default 4): a corrupt or stalled answer is retried alone.
	Attempts int
	// Backoff is the wait before the second attempt, then doubled with jitter up
	// to MaxBackoff (defaults 100 ms and 5 s).
	Backoff, MaxBackoff time.Duration
}

func (p Policy) withDefaults() Policy {
	if p.Window <= 0 {
		p.Window = 8
	}
	if p.Attempts <= 0 {
		p.Attempts = 4
	}
	if p.Backoff <= 0 {
		p.Backoff = 100 * time.Millisecond
	}
	if p.MaxBackoff <= 0 {
		p.MaxBackoff = 5 * time.Second
	}
	return p
}

func (p Policy) wait(ctx context.Context, attempt int) error {
	d := min(p.Backoff<<attempt, p.MaxBackoff)
	d = d/2 + rand.N(d/2+1)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats counts what a transfer asked for, for logs and tests.
type Stats struct {
	// Groups and Bytes are the verified groups received and their size.
	Groups, Bytes int64
	// Retries counts the groups asked for again.
	Retries int64
}

// fetchGroup obtains group g verified into dst (at least the group's length). A
// slice that does not verify, or that stalls, is asked for again with a
// backoff; the other failures are final.
func fetchGroup(ctx context.Context, o Origin, s Spec, g int64, dst []byte, p Policy, retries func()) error {
	off, n := s.Bounds(g)
	var last error
	for attempt := 0; attempt < p.Attempts; attempt++ {
		if attempt > 0 {
			if retries != nil {
				retries()
			}
			if err := p.wait(ctx, attempt-1); err != nil {
				return err
			}
		}
		slice, err := o.Slice(ctx, off, n)
		if err == nil {
			if err = VerifySlice(s, off, n, slice, dst); err == nil {
				return nil
			}
		}
		if !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrStalled) {
			return err
		}
		last = err
	}
	if errors.Is(last, ErrCorrupt) {
		// The holder keeps sending what does not belong to this file: from the
		// receiver's side the file is not the indexed one any more.
		return fmt.Errorf("%w: group %d failed verification %d times", ErrChanged, g, p.Attempts)
	}
	return last
}
