package indexer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strconv"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/staging"
)

// Stream is the server side of a Sync stream.
type Stream interface {
	Send(*cafiv1.ServerMessage) error
	Recv() (*cafiv1.ClientMessage, error)
}

// Session describes what a connected client can serve.
type Session struct {
	// Sources are the remote sources the client serves (code -> id).
	Sources map[string]int
	// MaxConcurrent is the number of transfers the client accepts at once; 0
	// when it does not pull at all.
	MaxConcurrent int
	// MaxBlobSize is the largest blob the client will send; 0 = unlimited.
	MaxBlobSize uint64
}

// CanPull reports whether the session can serve pulls.
func (s Session) CanPull() bool { return s.MaxConcurrent > 0 && len(s.Sources) > 0 }

// Puller drains the queue of a remote client during its sync session (spec 04
// §2.2): after EndOfQueue the server issues PullRequests, a few at a time,
// until nothing is left or the session budget is spent, then sends Stop.
type Puller struct{ s *Service }

// Puller returns the session puller of the service.
func (s *Service) Puller() *Puller { return &Puller{s} }

// SessionStarted is called when a client connects: rows parked until a holder
// of their blob was online become pending again.
func (p *Puller) SessionStarted(ctx context.Context, sess Session) {
	ids := make([]int, 0, len(sess.Sources))
	for _, id := range sess.Sources {
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return
	}
	if n, err := p.s.opts.DB.WakeAwaiting(ctx, ids); err != nil {
		p.s.log.Warn("waking rows awaiting a source", "error", err)
	} else if n > 0 {
		p.s.log.Info("rows awaiting this client are pending again", "rows", n)
	}
}

type transfer struct {
	req   string
	claim *db.Claim
	up    staging.Upload
	last  time.Time
}

type recvMsg struct {
	msg *cafiv1.ClientMessage
	err error
}

type drain struct {
	p      *Puller
	st     Stream
	sess   Session
	active map[string]*transfer
	seq    int
	// Budget.
	started   int
	bytes     int64
	exhausted bool // nothing more will be claimed in this session
	conc      int
	maxBlob   int64
}

// Drain runs the pull phase of a session. It returns nil after sending Stop,
// or the error that ended the session (the client went away): the transfers in
// flight are then abandoned and their rows wait for the next session.
func (p *Puller) Drain(ctx context.Context, st Stream, sess Session) error {
	cfg := p.s.opts.Config.Pull
	d := &drain{p: p, st: st, sess: sess, active: map[string]*transfer{},
		conc: min(cfg.Concurrency, sess.MaxConcurrent), maxBlob: p.s.maxBlob}
	if sess.MaxBlobSize > 0 && (d.maxBlob == 0 || int64(sess.MaxBlobSize) < d.maxBlob) {
		d.maxBlob = int64(sess.MaxBlobSize)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	recv := make(chan recvMsg, 8)
	go func() {
		for {
			m, err := st.Recv()
			select {
			case recv <- recvMsg{m, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer d.abandon(ctx)

	deadline := time.Now().Add(time.Duration(cfg.MaxDuration))
	// Often enough to notice a stall within about 1.5 times the timeout, at most every half second.
	tick := time.NewTicker(max(10*time.Millisecond, min(500*time.Millisecond, time.Duration(cfg.StallTimeout)/2)))
	defer tick.Stop()
	beat := time.NewTicker(HeartbeatInterval)
	defer beat.Stop()
	cancelling := time.Time{}
	for {
		if time.Now().After(deadline) && cancelling.IsZero() {
			p.s.log.Info("pull budget: time is up", "transfers", d.started, "bytes", d.bytes)
			d.exhausted = true
			d.cancelAll()
			cancelling = time.Now()
		}
		if !d.exhausted {
			if err := d.fill(ctx); err != nil {
				return err
			}
		}
		if d.exhausted && len(d.active) == 0 {
			return d.stop()
		}
		if !cancelling.IsZero() && time.Since(cancelling) > 5*time.Second {
			return d.stop() // the client does not acknowledge the cancellations
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			// What the client sent and we have not handled yet is not silence: a slow database or disk
			// on our side must not cancel transfers whose data is waiting in the queue.
			if len(recv) == 0 {
				d.stalled(time.Duration(cfg.StallTimeout))
			}
		case <-beat.C:
			// Waiting for staging space, a slow claim or a slow client is not
			// the silence of a dead server.
			if err := d.st.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}}); err != nil {
				return err
			}
		case r := <-recv:
			if r.err != nil {
				if errors.Is(r.err, io.EOF) && len(d.active) == 0 {
					return nil
				}
				return fmt.Errorf("client gone during the pull phase: %w", r.err)
			}
			if err := d.handle(ctx, r.msg); err != nil {
				return err
			}
		}
	}
}

// HeartbeatInterval is how often the server tells a client it is alive while
// it has nothing else to send. It must stay well under the client's patience.
var HeartbeatInterval = 5 * time.Second

func (d *drain) stop() error {
	return d.st.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Stop{Stop: &cafiv1.Stop{}}})
}

// fill starts transfers until the concurrency, the budget, the staging area or
// the queue says stop.
func (d *drain) fill(ctx context.Context) error {
	s, cfg := d.p.s, d.p.s.opts.Config.Pull
	for len(d.active) < d.conc && ctx.Err() == nil {
		if d.started >= cfg.MaxTransfers {
			s.log.Info("pull budget: transfer count reached", "transfers", d.started, "bytes", d.bytes)
			d.exhausted = true
			return nil
		}
		ids := make([]int, 0, len(d.sess.Sources))
		for _, id := range d.sess.Sources {
			ids = append(ids, id)
		}
		c, err := s.opts.DB.ClaimPull(ctx, s.instance, ids, s.policy, d.maxBlob)
		if err != nil {
			return fmt.Errorf("claiming a blob to pull: %w", err)
		}
		if c == nil {
			d.exhausted = true
			return nil
		}
		if d.started > 0 && d.bytes+c.Size > int64(cfg.MaxBytes) {
			s.log.Info("pull budget: byte count reached", "transfers", d.started, "bytes", d.bytes)
			_ = s.opts.DB.Release(ctx, c)
			d.exhausted = true
			return nil
		}
		d.seq++
		req := "pull-" + strconv.Itoa(d.seq)
		up, err := s.opts.Staging.TryBegin(c.ClaimID, c.Size)
		switch {
		case errors.Is(err, staging.ErrFull):
			// Wait for the workers to free space.
			_ = s.opts.DB.Release(ctx, c)
			return nil
		case errors.Is(err, staging.ErrTooLarge):
			s.log.Warn("blob larger than the staging area: skipped", "blob", c.BlobID, "size", c.Size)
			_ = s.opts.DB.MarkSkipped(ctx, c, "too_large")
			continue
		case err != nil:
			_ = s.opts.DB.Release(ctx, c)
			return fmt.Errorf("staging: %w", err)
		}
		tr := &transfer{req: req, claim: c, up: up, last: time.Now()}
		err = d.st.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_PullRequest{PullRequest: &cafiv1.PullRequest{
			RequestId: req, Blake3: c.Blake3, SourceCode: c.SourceCode, PathHint: path.Join(c.Folder, c.Filename),
			ChunkSize: uint32(cfg.ChunkSize), Size: uint64(c.Size),
		}}})
		if err != nil {
			up.Abort()
			_ = s.opts.DB.AwaitSource(context.WithoutCancel(ctx), c, "the session ended while asking for the file")
			return err
		}
		d.active[req] = tr
		d.started++
		d.bytes += c.Size
	}
	return nil
}

func (d *drain) handle(ctx context.Context, m *cafiv1.ClientMessage) error {
	switch msg := m.GetMessage().(type) {
	case *cafiv1.ClientMessage_BlobChunk:
		c := msg.BlobChunk
		tr := d.active[c.GetRequestId()]
		if tr == nil {
			return nil // late chunk of a transfer already settled
		}
		tr.last = time.Now()
		if c.GetOffset() != uint64(tr.up.Written()) {
			return d.fail(ctx, tr, true, fmt.Errorf("chunk at offset %d, expected %d", c.GetOffset(), tr.up.Written()), failedRetry)
		}
		if _, err := tr.up.Write(c.GetData()); err != nil {
			return d.fail(ctx, tr, true, err, failedRetry)
		}
	case *cafiv1.ClientMessage_BlobEnd:
		e := msg.BlobEnd
		if tr := d.active[e.GetRequestId()]; tr != nil {
			return d.complete(ctx, tr, e)
		}
	case *cafiv1.ClientMessage_BlobError:
		e := msg.BlobError
		if tr := d.active[e.GetRequestId()]; tr != nil {
			return d.clientError(ctx, tr, e)
		}
	}
	return nil
}

// complete verifies a finished transfer against the size and hash the queue
// holds, and against the hash the client computed while reading: bytes are
// never staged under a hash they do not have.
func (d *drain) complete(ctx context.Context, tr *transfer, e *cafiv1.BlobEnd) error {
	s := d.p.s
	delete(d.active, tr.req)
	c := tr.claim
	switch {
	case int64(e.GetTotalSize()) != c.Size || tr.up.Written() != c.Size:
		tr.up.Abort()
		return d.record(ctx, c, db.StepVerify, fmt.Errorf("the file is %d bytes now, the index says %d (it changed since the scan)", tr.up.Written(), c.Size), changedRetry)
	case e.GetBlake3() != c.Blake3 || tr.up.Sum() != c.Blake3:
		tr.up.Abort()
		return d.record(ctx, c, db.StepVerify, errors.New("the content no longer matches its hash (the file changed since the scan)"), changedRetry)
	}
	if err := tr.up.Commit(c.Blake3); err != nil {
		return d.record(ctx, c, db.StepVerify, err, failedRetry)
	}
	if err := s.opts.DB.MarkStaged(context.WithoutCancel(ctx), c); err != nil {
		s.opts.Staging.Discard(c.ClaimID)
		return fmt.Errorf("recording a staged blob: %w", err)
	}
	s.Wake()
	return nil
}

func (d *drain) clientError(ctx context.Context, tr *transfer, e *cafiv1.BlobError) error {
	delete(d.active, tr.req)
	tr.up.Abort()
	c := tr.claim
	bg := context.WithoutCancel(ctx)
	db_ := d.p.s.opts.DB
	err := fmt.Errorf("client: %s", e.GetMessage())
	switch e.GetCode() {
	case cafiv1.PullErrorCode_PULL_ERROR_BUSY, cafiv1.PullErrorCode_PULL_ERROR_CANCELLED:
		if e.GetCode() == cafiv1.PullErrorCode_PULL_ERROR_BUSY && d.conc > 1 {
			d.conc-- // the client cannot take that many: ask for fewer
		}
		return db_.Release(bg, c)
	case cafiv1.PullErrorCode_PULL_ERROR_TOO_LARGE:
		return db_.MarkSkipped(bg, c, "too_large")
	case cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND, cafiv1.PullErrorCode_PULL_ERROR_CHANGED:
		return d.record(ctx, c, db.StepVerify, fmt.Errorf("%v (%s)", err, e.GetCode()), changedRetry)
	default:
		return d.record(ctx, c, db.StepAcquire, fmt.Errorf("%v (%s)", err, e.GetCode()), failedRetry)
	}
}

// fail aborts one transfer (a protocol or disk problem on our side), telling
// the client to stop sending.
func (d *drain) fail(ctx context.Context, tr *transfer, cancelClient bool, cause error, delay time.Duration) error {
	delete(d.active, tr.req)
	tr.up.Abort()
	if cancelClient {
		_ = d.st.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_CancelPull{CancelPull: &cafiv1.CancelPull{RequestId: tr.req}}})
	}
	return d.record(ctx, tr.claim, db.StepAcquire, cause, delay)
}

// record notes a failed acquisition and schedules the retry.
func (d *drain) record(ctx context.Context, c *db.Claim, step int, cause error, delay time.Duration) error {
	s, bg := d.p.s, context.WithoutCancel(ctx)
	s.log.Warn("pull failed", "blob", c.BlobID, "source", c.SourceCode, "error", cause)
	_ = s.opts.DB.RecordError(bg, c, "", step, cause.Error())
	_, err := s.opts.DB.Retry(bg, c, delay, s.opts.MaxAttempts, cause.Error())
	return err
}

func (d *drain) cancelAll() {
	for _, tr := range d.active {
		_ = d.st.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_CancelPull{CancelPull: &cafiv1.CancelPull{RequestId: tr.req}}})
	}
}

// stalled cancels the transfers that went too long without a chunk.
func (d *drain) stalled(timeout time.Duration) {
	for _, tr := range d.active {
		if time.Since(tr.last) > timeout {
			_ = d.fail(context.Background(), tr, true, fmt.Errorf("no data for %s", timeout), failedRetry)
		}
	}
}

// abandon releases what is still in flight when the session ends abnormally:
// the rows wait for the next session of a client holding the blob.
func (d *drain) abandon(ctx context.Context) {
	bg := context.WithoutCancel(ctx)
	for req, tr := range d.active {
		tr.up.Abort()
		_ = d.p.s.opts.DB.AwaitSource(bg, tr.claim, "the client disconnected during the transfer")
		delete(d.active, req)
	}
}
