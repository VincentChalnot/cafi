package transfer

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
)

// Sink is where Fill puts a whole file: random-access storage that remembers
// which groups it holds, so a transfer interrupted anywhere resumes with
// the missing groups only. Mark is called after the group is written.
type Sink interface {
	io.WriterAt
	Has(g int64) bool
	Mark(g int64)
}

// Fill obtains every group the sink does not hold yet, Window at a time,
// each verified against the root of s before it is written. It returns when the
// file is complete (nil), when one group cannot be obtained (that error), or
// when ctx ends. The sink keeps what was verified, whatever the outcome.
// progress, when set, is called after each group.
func Fill(ctx context.Context, s Spec, o Origin, dst Sink, p Policy, progress func(Stats)) (Stats, error) {
	p = p.withDefaults()
	var st struct{ groups, bytes, retries atomic.Int64 }
	snap := func() Stats { return Stats{st.groups.Load(), st.bytes.Load(), st.retries.Load()} }
	groups := s.Groups()
	if s.Size == 0 {
		return Stats{}, VerifyEmpty(s)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var next atomic.Int64
	var once sync.Once
	var firstErr error
	fail := func(err error) {
		once.Do(func() { firstErr = err; cancel(err) })
	}
	var wg sync.WaitGroup
	for range min(int64(p.Window), max(groups, 1)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, s.GroupSize())
			for ctx.Err() == nil {
				g := next.Add(1) - 1
				if g >= groups {
					return
				}
				if dst.Has(g) {
					continue
				}
				if err := fetchGroup(ctx, o, s, g, buf, p, func() { st.retries.Add(1) }); err != nil {
					fail(err)
					return
				}
				off, n := s.Bounds(g)
				if _, err := dst.WriteAt(buf[:n], off); err != nil {
					fail(err)
					return
				}
				dst.Mark(g)
				st.groups.Add(1)
				st.bytes.Add(n)
				if progress != nil {
					progress(snap())
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return snap(), firstErr
	}
	if err := ctx.Err(); err != nil {
		return snap(), context.Cause(ctx)
	}
	return snap(), nil
}
