package indexer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/processors"
	"github.com/VincentChalnot/cafi/internal/scanner"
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
		defer s.opts.Staging.Discard(c.Blake3)
	}
	stopBeat := s.heartbeat(ctx, c.BlobID)
	defer stopBeat()

	path, err := s.acquire(ctx, c, staged)
	if err != nil {
		s.acquireFailed(ctx, c, err)
		return
	}
	// The bytes of a pulled blob are here and verified: make the previews now, whatever else happens to the blob. A
	// failure is the preview's, never the blob's. A file of a local source needs none: the server can read it again.
	if pv := s.opts.Previews; pv != nil && pv.Previewable(c.Mime) {
		if staged {
			if err := pv.Pregenerate(ctx, c.Blake3, path, c.Mime, c.Size); err != nil {
				s.log.Warn("making previews", "blob", c.BlobID, "error", firstLine(err.Error()))
			}
		}
		if c.PreviewOnly {
			s.settle(ctx, c, d.MarkDone(ctx2(ctx), c.BlobID))
			return
		}
	}
	procs := s.opts.Config.For(processors.Subject{MIME: c.Mime, Size: c.Size, Filename: c.Filename})
	if len(procs) == 0 {
		// The configuration changed since the blob was queued.
		s.settle(ctx, c, d.MarkSkipped(ctx, c.BlobID, db.SkipNoProcessor))
		return
	}
	in := processors.Input{Path: path, MIME: c.Mime, Blake3: c.Blake3, Size: c.Size, Filename: c.Filename}

	var failures []string
	for _, p := range procs {
		if ctx.Err() != nil {
			_ = d.Release(context.WithoutCancel(ctx), c.BlobID)
			return
		}
		why, err := s.skipReason(ctx, c.BlobID, p)
		if err != nil {
			_, rerr := d.Retry(ctx2(ctx), c.BlobID, failedRetry, s.opts.MaxAttempts, err.Error())
			s.settle(ctx, c, rerr)
			return
		}
		if why != "" {
			s.opts.Logger.Debug("processor skipped", "processor", p.Code, "blob", c.BlobID, "why", why)
			if err := d.RecordRun(ctx, c.BlobID, p.Code, p.Hash(), "skipped", 0); err != nil {
				s.opts.Logger.Warn("recording a skipped run", "error", err)
			}
			continue
		}
		res, err := s.runner.Run(ctx, p, in)
		switch {
		case err == nil:
			if err := d.StoreResult(ctx, c.BlobID, toResult(p, res)); err != nil {
				failures = append(failures, fmt.Sprintf("%s: storing the result: %v", p.Code, err))
				_ = d.RecordError(ctx2(ctx), c.BlobID, p.Code, db.StepPersist, err.Error())
			}
		case errors.Is(err, processors.ErrNotApplicable):
			_ = d.RecordRun(ctx, c.BlobID, p.Code, p.Hash(), "skipped", 0)
		case ctx.Err() != nil:
			// Shutting down: not the blob's fault.
			_ = d.Release(ctx2(ctx), c.BlobID)
			return
		default:
			msg := err.Error()
			if res != nil && res.Stderr != "" && !strings.Contains(msg, strings.TrimSpace(res.Stderr)) {
				msg += ": " + strings.TrimSpace(res.Stderr)
			}
			failures = append(failures, p.Code+": "+firstLine(msg))
			_ = d.RecordError(ctx2(ctx), c.BlobID, p.Code, db.StepProcess, msg)
			_ = d.RecordRun(ctx2(ctx), c.BlobID, p.Code, p.Hash(), "failed", 0)
		}
	}
	if len(failures) > 0 {
		s.settle(ctx, c, d.MarkFailed(ctx2(ctx), c.BlobID, strings.Join(failures, "; ")))
		return
	}
	s.settle(ctx, c, d.MarkDone(ctx2(ctx), c.BlobID))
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

// acquire returns the file to run processors on: the staged copy of a pulled
// blob, or the original of a local source after the guard rails.
func (s *Service) acquire(ctx context.Context, c *db.Claim, staged bool) (string, error) {
	if staged {
		p, ok := s.opts.Staging.Path(c.Blake3)
		if !ok {
			return "", fmt.Errorf("the staged bytes are gone: %w", fs.ErrNotExist)
		}
		return p, nil
	}
	return AcquireLocal(c.SourcePath, c.Folder, c.Filename, c.Size, c.Mtime, c.Blake3)
}

// AcquireLocal returns the original of a file of a local source, after the guard
// rails: it must stay inside the source root, and while it looks unchanged (size
// and mtime as indexed) it is trusted; otherwise its hash is checked so no
// content is ever attributed to the wrong blob.
func AcquireLocal(root, folder, filename string, size, mtime int64, blake3 string) (string, error) {
	path, info, err := resolveLocal(root, folder, filename)
	if err != nil {
		return "", err
	}
	if info.Size() != size || info.ModTime().Unix() != mtime {
		sum, err := scanner.ComputeBLAKE3(path)
		if err != nil {
			return "", err
		}
		if sum != blake3 {
			return "", errChanged
		}
	}
	return path, nil
}

var errChanged = errors.New("the file changed since it was indexed: its content no longer matches the hash")

func (s *Service) acquireFailed(ctx context.Context, c *db.Claim, err error) {
	d, bg := s.opts.DB, ctx2(ctx)
	if ctx.Err() != nil {
		_ = d.Release(bg, c.BlobID)
		return
	}
	switch {
	case errors.Is(err, errSourceOffline):
		_ = d.AwaitSource(bg, c.BlobID, err.Error())
	case errors.Is(err, errEscapes):
		_ = d.RecordError(bg, c.BlobID, "", db.StepAcquire, err.Error())
		_ = d.MarkFailed(bg, c.BlobID, err.Error())
	case errors.Is(err, errChanged):
		// A scan will give the path its new hash; this blob then has no path left
		// and the sweep skips it.
		_ = d.RecordError(bg, c.BlobID, "", db.StepVerify, err.Error())
		_, _ = d.Retry(bg, c.BlobID, changedRetry, s.opts.MaxAttempts, err.Error())
	default:
		_ = d.RecordError(bg, c.BlobID, "", db.StepAcquire, err.Error())
		delay := failedRetry
		if errors.Is(err, fs.ErrNotExist) {
			delay = changedRetry
		}
		_, _ = d.Retry(bg, c.BlobID, delay, s.opts.MaxAttempts, err.Error())
	}
}

// heartbeat renews the lease of a row while it is being worked on.
func (s *Service) heartbeat(ctx context.Context, blobID int) (stop func()) {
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
				if err := s.opts.DB.Touch(ctx, blobID, s.instance); err != nil {
					s.log.Warn("renewing a lease", "blob", blobID, "error", err)
				}
			}
		}
	}()
	return func() { close(done) }
}
