package indexer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"path"
	"strconv"
	"sync"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/VincentChalnot/cafi/internal/transfer"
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
	// Chunked: the client serves chunked, verifiable transfers (resumable by
	// group); the others are served by the whole-file protocol.
	Chunked bool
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

type pullTransfer struct {
	req   string
	claim *db.Claim
	up    staging.Upload // the whole-file protocol
	last  time.Time

	// The chunked protocol: the partial copy being filled, the origin that asks
	// the client for groups, and the goroutine that runs Fill once the client
	// has opened the file. err and stats are set before finished is closed.
	part     *staging.Partial
	remote   *transfer.Remote
	cancel   context.CancelFunc
	finished chan struct{}
	err      error
	stats    transfer.Stats
}

// running reports whether the transfer is being filled by its goroutine.
func (tr *pullTransfer) running() bool { return tr.finished != nil }

// abort ends a transfer that has not been consumed. drop discards the groups
// received (the file is no longer the indexed one); otherwise they are parked
// for a resume.
func (tr *pullTransfer) abort(drop bool) {
	switch {
	case tr.up != nil:
		tr.up.Abort()
	case tr.running():
		tr.cancel()
		<-tr.finished // the goroutine parks or drops what it holds, except after a success
		if tr.err == nil {
			tr.part.Park()
		}
	case drop:
		tr.part.Drop()
	default:
		tr.part.Park()
	}
}

// clientErr is an error a client reported for a transfer; it keeps the code,
// which decides how the row is retried.
type clientErr struct{ e *cafiv1.BlobError }

func (c clientErr) Error() string {
	return fmt.Sprintf("client: %s (%s)", c.e.GetMessage(), c.e.GetCode())
}

func (c clientErr) Is(target error) bool {
	return target == transfer.ErrChanged &&
		(c.e.GetCode() == cafiv1.PullErrorCode_PULL_ERROR_CHANGED || c.e.GetCode() == cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND)
}

type recvMsg struct {
	msg *cafiv1.ClientMessage
	err error
}

type drain struct {
	p      *Puller
	st     Stream
	sess   Session
	active map[string]*pullTransfer
	// sendMu serialises the sends: transfers ask for groups from their own goroutines.
	sendMu  sync.Mutex
	results chan *pullTransfer
	log2    int
	seq     int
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
	d := &drain{p: p, st: st, sess: sess, active: map[string]*pullTransfer{},
		conc: min(cfg.Concurrency, sess.MaxConcurrent), maxBlob: p.s.maxBlob,
		log2: bits.Len64(uint64(p.s.opts.TransferGroup/1024)) - 1}
	// At most one result per transfer is ever pending: a goroutine never blocks on it.
	d.results = make(chan *pullTransfer, max(cfg.Concurrency, sess.MaxConcurrent)+2)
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
			if err := d.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}}); err != nil {
				return err
			}
		case tr := <-d.results:
			if d.active[tr.req] == tr {
				if err := d.chunkDone(ctx, tr); err != nil {
					return err
				}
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

func (d *drain) send(m *cafiv1.ServerMessage) error {
	d.sendMu.Lock()
	defer d.sendMu.Unlock()
	return d.st.Send(m)
}

func (d *drain) stop() error {
	return d.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Stop{Stop: &cafiv1.Stop{}}})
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
		tr := &pullTransfer{req: req, claim: c, last: time.Now()}
		pr := &cafiv1.PullRequest{
			RequestId: req, Blake3: c.Blake3, SourceCode: c.SourceCode, PathHint: path.Join(c.Folder, c.Filename),
			ChunkSize: uint32(cfg.ChunkSize), Size: uint64(c.Size),
		}
		if d.sess.Chunked {
			// The identity of a partial copy is the owner's source and the blob, not the digest alone.
			key := fmt.Sprintf("s%d-b%d-%s", c.SourceID, c.BlobID, c.Blake3[:16])
			tr.part, _, err = s.opts.Staging.Partial(key, c.Size, s.opts.TransferGroup)
			pr.Chunked, pr.GroupLog2 = true, uint32(d.log2)
			tr.remote = transfer.NewRemote(func(seq uint64, off, n int64) error {
				return d.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_ReadRange{ReadRange: &cafiv1.ReadRange{
					RequestId: req, Seq: seq, Offset: uint64(off), Length: uint64(n),
				}}})
			}, time.Duration(cfg.StallTimeout))
		} else {
			tr.up, err = s.opts.Staging.TryBegin(c.ClaimID, c.Size)
		}
		switch {
		case errors.Is(err, staging.ErrFull), errors.Is(err, staging.ErrInUse):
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
		err = d.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_PullRequest{PullRequest: pr}})
		if err != nil {
			tr.abort(false)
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
		if tr.up == nil {
			return d.fail(ctx, tr, true, errors.New("the client sent a whole-file chunk of a chunked transfer"), failedRetry)
		}
		if c.GetOffset() != uint64(tr.up.Written()) {
			return d.fail(ctx, tr, true, fmt.Errorf("chunk at offset %d, expected %d", c.GetOffset(), tr.up.Written()), failedRetry)
		}
		if _, err := tr.up.Write(c.GetData()); err != nil {
			return d.fail(ctx, tr, true, err, failedRetry)
		}
	case *cafiv1.ClientMessage_BlobEnd:
		e := msg.BlobEnd
		if tr := d.active[e.GetRequestId()]; tr != nil && tr.up != nil {
			return d.complete(ctx, tr, e)
		}
	case *cafiv1.ClientMessage_BlobOpened:
		if tr := d.active[msg.BlobOpened.GetRequestId()]; tr != nil && tr.part != nil && !tr.running() {
			return d.opened(ctx, tr, msg.BlobOpened)
		}
	case *cafiv1.ClientMessage_BlobSlice:
		if tr := d.active[msg.BlobSlice.GetRequestId()]; tr != nil && tr.running() {
			tr.last = time.Now()
			tr.remote.Deliver(msg.BlobSlice.GetSeq(), msg.BlobSlice.GetData())
		}
	case *cafiv1.ClientMessage_BlobProgress:
		if tr := d.active[msg.BlobProgress.GetRequestId()]; tr != nil {
			tr.last = time.Now() // reading the file to build its tree
			if tr.remote != nil {
				tr.remote.Touch()
			}
		}
	case *cafiv1.ClientMessage_BlobError:
		e := msg.BlobError
		if tr := d.active[e.GetRequestId()]; tr != nil {
			if tr.running() {
				tr.remote.Fail(clientErr{e}) // the goroutine ends and chunkDone settles the row
				return nil
			}
			return d.clientError(ctx, tr, e)
		}
	}
	return nil
}

// complete verifies a finished transfer against the size and hash the queue
// holds, and against the hash the client computed while reading: bytes are
// never staged under a hash they do not have.
func (d *drain) complete(ctx context.Context, tr *pullTransfer, e *cafiv1.BlobEnd) error {
	delete(d.active, tr.req)
	c := tr.claim
	switch {
	case int64(e.GetTotalSize()) != c.Size || tr.up.Written() != c.Size:
		tr.up.Abort()
		return d.record(ctx, c, db.StepVerify, db.ClassSourceChanged, fmt.Errorf("the file is %d bytes now, the index says %d (it changed since the scan)", tr.up.Written(), c.Size), changedRetry)
	case e.GetBlake3() != c.Blake3 || tr.up.Sum() != c.Blake3:
		tr.up.Abort()
		return d.record(ctx, c, db.StepVerify, db.ClassSourceChanged, errors.New("the content no longer matches its hash (the file changed since the scan)"), changedRetry)
	}
	if err := tr.up.Commit(c.Blake3); err != nil {
		return d.record(ctx, c, db.StepVerify, db.ClassStorageError, err, failedRetry)
	}
	return d.staged(ctx, c)
}

// staged records a blob committed to staging and wakes the workers.
func (d *drain) staged(ctx context.Context, c *db.Claim) error {
	s := d.p.s
	if err := s.opts.DB.MarkStaged(context.WithoutCancel(ctx), c); err != nil {
		s.opts.Staging.Discard(c.ClaimID)
		return fmt.Errorf("recording a staged blob: %w", err)
	}
	s.Wake()
	return nil
}

// opened starts the transfer proper once the client has built the tree of the
// file and found it to be the indexed one: Fill asks for the groups the partial
// copy does not hold, each verified against the BLAKE3 of the blob before it is
// written.
func (d *drain) opened(ctx context.Context, tr *pullTransfer, o *cafiv1.BlobOpened) error {
	c, s := tr.claim, d.p.s
	if int64(o.GetSize()) != c.Size || int(o.GetGroupLog2()) != d.log2 {
		return d.fail(ctx, tr, true, fmt.Errorf("the client opened %d bytes in groups of 2^%d KiB, the index says %d bytes", o.GetSize(), o.GetGroupLog2(), c.Size), changedRetry)
	}
	spec, err := transfer.NewSpec(c.Blake3, c.Size, d.log2)
	if err != nil {
		return d.fail(ctx, tr, true, err, failedRetry)
	}
	fctx, cancel := context.WithCancel(ctx)
	tr.cancel, tr.finished, tr.last = cancel, make(chan struct{}), time.Now()
	policy := transfer.Policy{Window: s.opts.TransferWindow}
	go func() {
		stats, err := transfer.Fill(fctx, spec, tr.remote, tr.part, policy, nil)
		tr.stats, tr.err = stats, err
		switch {
		case err == nil:
		case errors.Is(err, transfer.ErrChanged):
			tr.part.Drop()
		default:
			tr.part.Park()
		}
		d.results <- tr
		close(tr.finished)
	}()
	return nil
}

// chunkDone settles a transfer whose goroutine ended.
func (d *drain) chunkDone(ctx context.Context, tr *pullTransfer) error {
	s, c, bg := d.p.s, tr.claim, context.WithoutCancel(ctx)
	<-tr.finished
	delete(d.active, tr.req)
	_ = d.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_CloseTransfer{CloseTransfer: &cafiv1.CloseTransfer{RequestId: tr.req}}})
	var ce clientErr
	switch err := tr.err; {
	case err == nil:
		s.log.Debug("chunked pull done", "blob", c.BlobID, "groups", tr.stats.Groups, "bytes", tr.stats.Bytes, "retries", tr.stats.Retries)
		if err := tr.part.Commit(c.ClaimID); err != nil {
			return d.record(ctx, c, db.StepVerify, db.ClassStorageError, err, failedRetry)
		}
		return d.staged(ctx, c)
	case errors.Is(err, context.Canceled):
		tr.part.Park() // nothing was lost: the groups received wait for the next session
		return s.opts.DB.Release(bg, c)
	case errors.Is(err, transfer.ErrBusy):
		if d.conc > 1 {
			d.conc--
		}
		return s.opts.DB.Release(bg, c)
	case errors.As(err, &ce) && ce.e.GetCode() == cafiv1.PullErrorCode_PULL_ERROR_TOO_LARGE:
		return s.opts.DB.MarkSkipped(bg, c, "too_large")
	case errors.Is(err, transfer.ErrChanged):
		return d.record(ctx, c, db.StepVerify, db.ClassSourceChanged, fmt.Errorf("the content no longer matches its hash (the file changed since the scan): %w", err), changedRetry)
	case errors.Is(err, transfer.ErrOffline):
		_ = s.opts.DB.AwaitSource(bg, c, "the client disconnected during the transfer")
		return fmt.Errorf("client gone during the pull phase: %w", err)
	}
	return d.record(ctx, c, db.StepAcquire, db.ClassReadError, tr.err, failedRetry)
}

func (d *drain) clientError(ctx context.Context, tr *pullTransfer, e *cafiv1.BlobError) error {
	delete(d.active, tr.req)
	// A whole-file transfer has an upload to abort; a chunked one that the client has not opened yet has a partial
	// copy (nothing in it is worth keeping when the file is gone or changed, the groups of an earlier session are
	// otherwise parked for a resume).
	tr.abort(e.GetCode() == cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND || e.GetCode() == cafiv1.PullErrorCode_PULL_ERROR_CHANGED)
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
		return d.record(ctx, c, db.StepVerify, db.ClassSourceChanged, fmt.Errorf("%v (%s)", err, e.GetCode()), changedRetry)
	default:
		return d.record(ctx, c, db.StepAcquire, db.ClassReadError, fmt.Errorf("%v (%s)", err, e.GetCode()), failedRetry)
	}
}

// fail aborts one transfer (a protocol or disk problem on our side), telling
// the client to stop sending.
func (d *drain) fail(ctx context.Context, tr *pullTransfer, cancelClient bool, cause error, delay time.Duration) error {
	delete(d.active, tr.req)
	tr.abort(false)
	if cancelClient {
		_ = d.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_CancelPull{CancelPull: &cafiv1.CancelPull{RequestId: tr.req}}})
	}
	return d.record(ctx, tr.claim, db.StepAcquire, db.ClassReadError, cause, delay)
}

// record notes a failed acquisition and schedules the retry.
func (d *drain) record(ctx context.Context, c *db.Claim, step int, class string, cause error, delay time.Duration) error {
	s, bg := d.p.s, context.WithoutCancel(ctx)
	s.log.Warn("pull failed", "blob", c.BlobID, "source", c.SourceCode, "error", cause)
	_ = s.opts.DB.RecordError(bg, c, "", step, cause.Error())
	_, err := s.opts.DB.Retry(bg, c, delay, s.opts.MaxAttempts, class, cause.Error())
	return err
}

func (d *drain) cancelAll() {
	for _, tr := range d.active {
		if tr.running() {
			tr.cancel()
		}
		_ = d.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_CancelPull{CancelPull: &cafiv1.CancelPull{RequestId: tr.req}}})
	}
}

// stalled cancels the transfers that went too long without a chunk.
func (d *drain) stalled(timeout time.Duration) {
	for _, tr := range d.active {
		if tr.running() {
			continue // its Remote watches its own silence
		}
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
		tr.abort(false)
		_ = d.p.s.opts.DB.AwaitSource(bg, tr.claim, "the client disconnected during the transfer")
		delete(d.active, req)
	}
}
