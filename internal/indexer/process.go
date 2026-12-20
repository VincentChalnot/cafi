package indexer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os/exec"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/processors"
	"github.com/VincentChalnot/cafi/internal/staging"
)

// retry delays: a file that changed or vanished is looked at again after a
// while, a transient failure sooner.
const (
	changedRetry = time.Hour
	failedRetry  = 10 * time.Minute
)

// process runs every matching processor on one claimed blob and settles its
// queue row. Whatever happens, the staged copy is deleted afterwards.
func (s *Service) process(ctx context.Context, c *db.Claim, staged bool) {
	d := s.opts.DB
	if staged {
		defer s.opts.Staging.Discard(c.StageID)
	}
	stopBeat := s.heartbeat(ctx, c)
	defer stopBeat()

	var path string
	if staged {
		var ok bool
		path, ok = s.opts.Staging.Path(c.StageID)
		if !ok {
			s.acquireFailed(ctx, c, fmt.Errorf("the staged bytes are gone: %w", fs.ErrNotExist))
			return
		}
	} else {
		snap, err := s.opts.Staging.Local(ctx, c.SourcePath, c.Folder, c.Filename, c.Size, c.Blake3, s.maxBlob)
		if err != nil {
			s.acquireFailed(ctx, c, err)
			return
		}
		defer func() {
			if err := snap.Close(); err != nil {
				s.log.Warn("removing local snapshot", "blob", c.BlobID, "error", err)
			}
		}()
		path = snap.Path
	}
	// The bytes of a pulled blob are here and verified: make the previews now, whatever else happens to the blob. A
	// failure is the preview's, never the blob's. A file of a local source needs none: the server can read it again.
	if pv := s.opts.Previews; pv != nil && pv.Previewable(c.Mime) {
		if staged {
			if err := pv.Pregenerate(ctx, c.Blake3, path, c.Mime, c.Size); err != nil {
				s.log.Warn("making previews", "blob", c.BlobID, "error", firstLine(err.Error()))
			}
		}
	}
	if c.PreviewOnly {
		s.settle(ctx, c, d.MarkDone(ctx2(ctx), c))
		return
	}
	procs := s.opts.Config.For(processors.Subject{MIME: c.Mime, Size: c.Size, Filename: c.Filename})
	if len(procs) == 0 {
		// The configuration changed since the blob was queued.
		s.settle(ctx, c, d.MarkSkipped(ctx, c, db.SkipNoProcessor))
		return
	}
	in := processors.Input{Path: path, MIME: c.Mime, Blake3: c.Blake3, Size: c.Size, Filename: c.Filename}

	var failures []string
	class := "" // of the first failure
	for _, p := range procs {
		if ctx.Err() != nil {
			_ = d.Release(context.WithoutCancel(ctx), c)
			return
		}
		why, err := s.skipReason(ctx, c.BlobID, p)
		if err != nil {
			_, rerr := d.Retry(ctx2(ctx), c, failedRetry, s.opts.MaxAttempts, db.ClassStorageError, err.Error())
			s.settle(ctx, c, rerr)
			return
		}
		if why != "" {
			s.opts.Logger.Debug("processor skipped", "processor", p.Code, "blob", c.BlobID, "why", why)
			if err := d.RecordRun(ctx, c, p.Code, p.Hash(), "skipped", 0); err != nil {
				s.opts.Logger.Warn("recording a skipped run", "error", err)
			}
			continue
		}
		res, err := s.runner.Run(ctx, p, in)
		switch {
		case err == nil:
			if err := d.StoreClaimResult(ctx, c, toResult(p, res)); err != nil {
				failures = append(failures, fmt.Sprintf("%s: storing the result: %v", p.Code, err))
				class = cmp.Or(class, db.ClassStorageError)
				_ = d.RecordError(ctx2(ctx), c, p.Code, db.StepPersist, err.Error())
			}
		case errors.Is(err, processors.ErrNotApplicable):
			_ = d.RecordRun(ctx, c, p.Code, p.Hash(), "skipped", 0)
		case ctx.Err() != nil:
			// Shutting down: not the blob's fault.
			_ = d.Release(ctx2(ctx), c)
			return
		default:
			msg := err.Error()
			if res != nil && res.Stderr != "" && !strings.Contains(msg, strings.TrimSpace(res.Stderr)) {
				msg += ": " + strings.TrimSpace(res.Stderr)
			}
			failures = append(failures, p.Code+": "+firstLine(msg))
			class = cmp.Or(class, processorClass(err))
			_ = d.RecordError(ctx2(ctx), c, p.Code, db.StepProcess, msg)
			_ = d.RecordRun(ctx2(ctx), c, p.Code, p.Hash(), "failed", 0)
		}
	}
	if len(failures) > 0 {
		s.settle(ctx, c, d.MarkFailed(ctx2(ctx), c, class, strings.Join(failures, "; ")))
		return
	}
	s.settle(ctx, c, d.MarkDone(ctx2(ctx), c))
}

// processorClass is the class of a processor's failure (db.Class constants).
func processorClass(err error) string {
	var exit *exec.ExitError
	switch {
	case errors.Is(err, processors.ErrTimeout):
		return db.ClassTimeout
	case errors.Is(err, processors.ErrOutputLimit):
		return db.ClassOutputLimit
	case errors.Is(err, processors.ErrToolMissing):
		return db.ClassToolMissing
	case errors.Is(err, processors.ErrNoOutput):
		return db.ClassNoOutput
	case errors.As(err, &exit):
		return db.ClassToolError
	}
	return db.ClassOther
}

// ctx2 is a context that outlives the shutdown signal, for the writes that
// record what just happened.
func ctx2(ctx context.Context) context.Context { return context.WithoutCancel(ctx) }

func (s *Service) settle(ctx context.Context, c *db.Claim, err error) {
	if err != nil {
		s.log.Warn("settling a queue row", "blob", c.BlobID, "error", err)
	}
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

func toResult(p *processors.Processor, r *processors.Result) db.ProcessorResult {
	out := db.ProcessorResult{Code: p.Code, ConfigHash: p.Hash(), Status: "ok", Duration: r.Duration}
	for _, b := range r.Blocks {
		out.Blocks = append(out.Blocks, db.Block{Index: b.Index, Kind: b.Kind, Label: b.Label, Text: b.Text})
	}
	for _, m := range r.Metadata {
		out.Metadata = append(out.Metadata, db.MetaValue{Key: m.Key, Value: m.Value, Num: m.Num, TS: m.TS})
	}
	return out
}

// skipReason evaluates the conditions of a processor: "" to run it.
func (s *Service) skipReason(ctx context.Context, blobID int, p *processors.Processor) (string, error) {
	d := s.opts.DB
	if len(p.SkipIfContentFrom) > 0 {
		n, err := d.ContentChars(ctx, blobID, p.SkipIfContentFrom)
		if err != nil {
			return "", err
		}
		if n >= s.opts.Config.Content.MinTextChars {
			return "text already extracted", nil
		}
	}
	if len(p.SkipIfImported) > 0 {
		ok, err := s.opts.Imported.Has(ctx, blobID, p.SkipIfImported)
		if err != nil {
			return "", err
		}
		if ok {
			return "text imported from another tool", nil
		}
	}
	if len(p.SkipIfMetadata) > 0 {
		ok, err := d.HasMetadata(ctx, blobID, p.SkipIfMetadata)
		if err != nil {
			return "", err
		}
		if ok {
			return "metadata already known", nil
		}
	}
	return "", nil
}

func (s *Service) acquireFailed(ctx context.Context, c *db.Claim, err error) {
	d, bg := s.opts.DB, ctx2(ctx)
	if ctx.Err() != nil {
		_ = d.Release(bg, c)
		return
	}
	switch {
	case errors.Is(err, staging.ErrTooLarge):
		_ = d.MarkSkipped(bg, c, "too_large")
	case errors.Is(err, staging.ErrFull):
		_ = d.DeferClaim(bg, c, time.Second)
	case errors.Is(err, staging.ErrSourceOffline):
		_ = d.AwaitSource(bg, c, err.Error())
	case errors.Is(err, staging.ErrUnsafePath):
		_ = d.RecordError(bg, c, "", db.StepAcquire, err.Error())
		_ = d.MarkFailed(bg, c, db.ClassUnsafePath, err.Error())
	case errors.Is(err, staging.ErrChanged):
		// A scan will give the path its new hash; this blob then has no path left
		// and the sweep skips it.
		_ = d.RecordError(bg, c, "", db.StepVerify, err.Error())
		_, _ = d.Retry(bg, c, changedRetry, s.opts.MaxAttempts, db.ClassSourceChanged, err.Error())
	default:
		_ = d.RecordError(bg, c, "", db.StepAcquire, err.Error())
		delay, class := failedRetry, db.ClassReadError
		if errors.Is(err, fs.ErrNotExist) {
			delay, class = changedRetry, db.ClassSourceChanged
		}
		_, _ = d.Retry(bg, c, delay, s.opts.MaxAttempts, class, err.Error())
	}
}

// heartbeat renews the lease of a row while it is being worked on.
func (s *Service) heartbeat(ctx context.Context, c *db.Claim) (stop func()) {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(s.opts.Lease / 3)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				if err := s.opts.DB.Touch(ctx, c); err != nil {
					s.log.Warn("renewing a lease", "blob", c.BlobID, "error", err)
				}
			}
		}
	}()
	return func() { close(done) }
}
