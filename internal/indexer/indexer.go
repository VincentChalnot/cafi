// Package indexer is content indexation (milestone C4, spec 04): a durable
// queue of blobs, the acquisition of their bytes (read from disk for a local
// source, pulled from the client over gRPC for a remote one), the processors
// run on them, and the purge of what was staged.
//
// A blob is queued when it is first recorded (db.EnqueueBlob), claimed under a
// lease that survives restarts (locked_by/locked_at, reclaimed when stale),
// processed, and its derived data stored; the original is never kept.
package indexer

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/processors"
	"github.com/VincentChalnot/cafi/internal/staging"
)

// Options configure a Service.
type Options struct {
	DB      *db.DB
	Config  *processors.Config
	Staging staging.Store
	// LocalOnly keeps the offline administrative worker away from remote transfers.
	LocalOnly bool
	// Previews, when set, makes the previews of every pulled blob of a type they are made of, while its bytes are in
	// staging (spec 10 §G): the server never mounts a remote source, so this is the only time it can.
	Previews PreviewMaker
	// Imported answers "was this text already extracted by another tool?".
	// NoImported when nil.
	Imported ImportedContent
	// Workers is the number of blobs processed at once (default 2).
	Workers int
	// WorkDir holds the private directories of processor runs (default: the
	// system temporary directory).
	WorkDir string
	// SandboxExe is the executable that applies resource limits to commands
	// (processors.RunSandboxChild); empty runs them without rlimits.
	SandboxExe string
	// MaxBlobSize is the largest blob that is ever pulled from a client
	// (default 2 GiB; 0 after defaulting is not possible: set it large).
	MaxBlobSize int64
	// TransferGroup is the size of the groups a chunked pull is verified in, a
	// power of two from 2 KiB to 2 MiB (default 1 MiB); TransferWindow how many are
	// asked for at once (default 8).
	TransferGroup  int64
	TransferWindow int
	// MaxAttempts is how many times a blob is tried before it fails (default 3).
	MaxAttempts int
	// Lease is how long a claimed row may go unrenewed before it is reclaimed
	// (default 15 minutes).
	Lease time.Duration
	// SweepEvery is the period of the maintenance sweep (default 30 s).
	SweepEvery time.Duration
	Logger     *slog.Logger
}

// PreviewMIMEs are the MIME patterns of the blobs previews may be made of (internal/previews.PreviewableMIMEs).
var PreviewMIMEs = []string{"image/jpeg", "image/png", "image/gif", "image/webp", "image/bmp", "image/tiff", "application/pdf", "video/"}

// Service runs the workers and the maintenance sweep.
type Service struct {
	opts     Options
	instance string
	policy   db.ContentPolicy
	runner   *processors.Runner
	maxBlob  int64
	wake     chan struct{}
	wg       sync.WaitGroup
	log      *slog.Logger
}

// New validates the options and builds the service. It does not start anything.
func New(o Options) (*Service, error) {
	if o.DB == nil || o.Config == nil || o.Staging == nil {
		return nil, fmt.Errorf("indexer: DB, Config and Staging are required")
	}
	if o.Imported == nil {
		o.Imported = NoImported{}
	}
	if o.Workers <= 0 {
		o.Workers = 2
	}
	if o.MaxBlobSize <= 0 {
		o.MaxBlobSize = 2 << 30
	}
	if o.TransferGroup <= 0 {
		o.TransferGroup = 1 << 20
	}
	if o.TransferGroup < 2048 || o.TransferGroup > 2<<20 || o.TransferGroup&(o.TransferGroup-1) != 0 {
		return nil, fmt.Errorf("indexer: a transfer group is a power of two between 2 KiB and 2 MiB, not %d", o.TransferGroup)
	}
	if o.TransferWindow <= 0 {
		o.TransferWindow = 8
	}
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 3
	}
	if o.Lease <= 0 {
		o.Lease = 15 * time.Minute
	}
	if o.SweepEvery <= 0 {
		o.SweepEvery = 30 * time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	pol := db.ContentPolicy{SkipProjects: o.Config.Content.Projects()}
	for _, e := range o.Config.Content.SkipPaths {
		src, folder, err := processors.SplitSkipPath(e)
		if err != nil {
			return nil, err
		}
		pol.SkipSources, pol.SkipPrefixes = append(pol.SkipSources, src), append(pol.SkipPrefixes, folder)
	}
	var id [4]byte
	_, _ = rand.Read(id[:])
	host, _ := os.Hostname()
	runner := &processors.Runner{Config: o.Config, WorkDir: o.WorkDir, SandboxExe: o.SandboxExe}
	if o.Logger != nil {
		runner.Logf = func(format string, args ...any) { o.Logger.Warn(fmt.Sprintf(format, args...)) }
	}
	return &Service{
		opts:     o,
		instance: fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(id[:])),
		policy:   pol,
		runner:   runner,
		maxBlob:  o.MaxBlobSize,
		wake:     make(chan struct{}, 1),
		log:      o.Logger,
	}, nil
}

// Instance identifies this process in the leases.
func (s *Service) Instance() string { return s.instance }

// Policy is the content policy in force.
func (s *Service) Policy() db.ContentPolicy { return s.policy }

// Wake tells the workers that something may be claimable.
func (s *Service) Wake() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Enqueue records a new blob in the queue: pending when a processor matches,
// skipped at once otherwise.
func (s *Service) Enqueue(ctx context.Context, blobID int, mime string, size int64, filename string) error {
	status, prio, reason, previewOnly := PlanWith(s.opts.Config, db.BlobRef{ID: blobID, Mime: mime, Size: size, Filename: filename}, s.opts.Previews)
	if err := s.opts.DB.EnqueueBlob(ctx, blobID, prio, status, reason, previewOnly); err != nil {
		return err
	}
	if status == db.QueuePending {
		s.Wake()
	}
	return nil
}

// Start prepares the queue and launches the workers and the sweep. The staging
// store must already be empty (staging.Open purges it): rows that were in
// flight when the previous process died start over.
func (s *Service) Start(ctx context.Context) error {
	n, err := s.opts.DB.ResetInFlight(ctx, s.opts.MaxAttempts)
	if err != nil {
		return fmt.Errorf("resetting the queue: %w", err)
	}
	if n > 0 {
		s.log.Info("queue rows in flight at the last stop restarted", "rows", n)
	}
	s.reportStale(ctx)
	for i := 0; i < s.opts.Workers; i++ {
		s.wg.Add(1)
		go s.worker(ctx)
	}
	s.wg.Add(2)
	go func() { defer s.wg.Done(); s.sweepLoop(ctx) }()
	go func() {
		defer s.wg.Done()
		s.backfill(ctx)
		s.backfillPreviews(ctx, PreviewMIMEs)
	}()
	return nil
}

// Wait blocks until the workers have stopped (after the context is cancelled).
func (s *Service) Wait() { s.wg.Wait() }

// Close releases the store after workers and pulls have stopped.
func (s *Service) Close() error {
	s.runner.Close()
	return s.opts.Staging.Close()
}

// reportStale logs how many blobs hold results of an older processor
// configuration. Running them again is explicit: `cafi-server reindex`.
func (s *Service) reportStale(ctx context.Context) {
	hashes := map[string]string{}
	for i := range s.opts.Config.Processors {
		hashes[s.opts.Config.Processors[i].Code] = s.opts.Config.Processors[i].Hash()
	}
	stale, err := s.opts.DB.StaleProcessors(ctx, hashes)
	if err != nil {
		s.log.Warn("counting stale processor results", "error", err)
		return
	}
	for code, n := range stale {
		s.log.Warn("blobs hold results of an older configuration of a processor: `cafi-server reindex --processor "+code+"` re-runs it",
			"processor", code, "blobs", n)
	}
}

// backfill queues the blobs recorded before content indexation existed and
// matches again those skipped for lack of a processor (the configuration may
// have changed).
func (s *Service) backfill(ctx context.Context) {
	const page = 2000
	for _, requeue := range []bool{false, true} {
		after := 0
		for ctx.Err() == nil {
			var refs []db.BlobRef
			var err error
			if requeue {
				refs, err = s.opts.DB.SkippedNoProcessor(ctx, after, page)
			} else {
				refs, err = s.opts.DB.UnqueuedBlobs(ctx, after, page)
			}
			if err != nil {
				s.log.Warn("queue backfill", "error", err)
				return
			}
			if len(refs) == 0 {
				break
			}
			for _, r := range refs {
				after = r.ID
				status, prio, reason, previewOnly := PlanWith(s.opts.Config, r, s.opts.Previews)
				if requeue {
					if status == db.QueuePending {
						err = s.opts.DB.Requeue(ctx, r.ID, prio, previewOnly)
					}
				} else {
					err = s.opts.DB.EnqueueBlob(ctx, r.ID, prio, status, reason, previewOnly)
				}
				if err != nil {
					s.log.Warn("queue backfill", "blob", r.ID, "error", err)
				}
			}
			s.Wake()
		}
	}
}

func (s *Service) sweepLoop(ctx context.Context) {
	t := time.NewTicker(s.opts.SweepEvery)
	defer t.Stop()
	s.sweep(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.sweep(ctx)
		}
	}
}

// Sweep runs one maintenance pass: reclaim stale leases, apply the content
// policy, wake rows parked on a local disk. Exported for tests and commands.
func (s *Service) Sweep(ctx context.Context) { s.sweep(ctx) }

func (s *Service) sweep(ctx context.Context) {
	d := s.opts.DB
	if n, err := d.ReclaimStale(ctx, s.opts.Lease, s.opts.MaxAttempts); err != nil {
		s.log.Warn("reclaiming stale leases", "error", err)
	} else if n > 0 {
		s.log.Warn("reclaimed rows whose worker disappeared", "rows", n)
	}
	if skipped, revived, err := d.PolicySweep(ctx, s.policy); err != nil {
		s.log.Warn("applying the content policy", "error", err)
	} else if skipped+revived > 0 {
		s.log.Info("content policy applied", "skipped", skipped, "revived", revived)
		if revived > 0 {
			s.Wake()
		}
	}
	if n, err := d.WakeLocalAwaiting(ctx, 5*time.Minute); err != nil {
		s.log.Warn("waking rows awaiting a local source", "error", err)
	} else if n > 0 {
		s.Wake()
	}
}

func (s *Service) worker(ctx context.Context) {
	defer s.wg.Done()
	for ctx.Err() == nil {
		claim, staged, err := s.next(ctx)
		if err != nil {
			s.log.Warn("claiming a blob", "error", err)
			sleep(ctx, 5*time.Second)
			continue
		}
		if claim == nil {
			select {
			case <-ctx.Done():
				return
			case <-s.wake:
			case <-time.After(10 * time.Second):
			}
			continue
		}
		s.process(ctx, claim, staged)
	}
}

// backfillPreviews asks for the previews of the blobs of remote sources that were indexed before previews were on (or
// whose previews were lost): each is queued as a preview-only row and made when its client next connects.
func (s *Service) backfillPreviews(ctx context.Context, mimes []string) {
	if s.opts.Previews == nil {
		return
	}
	const page = 2000
	after, queued := 0, 0
	for ctx.Err() == nil {
		cands, err := s.opts.DB.PreviewCandidates(ctx, mimes, after, page)
		if err != nil {
			s.log.Warn("preview backfill", "error", err)
			return
		}
		if len(cands) == 0 {
			break
		}
		for _, c := range cands {
			after = c.ID
			if s.opts.Previews.Has(c.Blake3, c.Mime) {
				continue
			}
			if err := s.opts.DB.EnqueuePreview(ctx, c.ID); err != nil {
				s.log.Warn("preview backfill", "blob", c.ID, "error", err)
				continue
			}
			queued++
		}
	}
	if queued > 0 {
		s.log.Info("previews missing for indexed files: they will be made when the files are next pulled", "blobs", queued)
		s.Wake()
	}
}

// next claims staged bytes first (they hold disk), then a local blob.
func (s *Service) next(ctx context.Context) (*db.Claim, bool, error) {
	if !s.opts.LocalOnly {
		c, err := s.opts.DB.ClaimStaged(ctx, s.instance)
		if err != nil || c != nil {
			return c, true, err
		}
	}
	c, err := s.opts.DB.ClaimLocal(ctx, s.instance, s.policy)
	return c, false, err
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// DrainLocal processes, in this goroutine, everything claimable until nothing
// is left: what `cafi-server index run` and the tests use instead of workers.
func (s *Service) DrainLocal(ctx context.Context) (int, error) {
	n := 0
	for ctx.Err() == nil {
		claim, staged, err := s.next(ctx)
		if err != nil {
			return n, err
		}
		if claim == nil {
			return n, nil
		}
		s.process(ctx, claim, staged)
		n++
	}
	return n, ctx.Err()
}
