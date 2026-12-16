package scanner

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zeebo/blake3"
)

// hashBufSize is the read size of HashFile. io.Copy would use 32 KiB, which
// on a network filesystem makes every read a round trip; 1 MiB amortises it.
const hashBufSize = 1 << 20

// HashFile computes the BLAKE3 of the full content and the MIME type sniffed
// from the first 512 bytes (steps 3 and 4) with a single open and a single
// pass over the file. The two results equal ComputeBLAKE3 and DetectMIME.
// Cancelling ctx abandons the read between two chunks, with ctx's error.
func HashFile(ctx context.Context, path string) (blake3Hex, mime string, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", "", fmt.Errorf("opening file %s: %w", path, err)
	}
	defer f.Close()

	hasher := blake3.New()

	// Sniff the MIME type from the first 512 bytes, like DetectMIME. A single
	// Read may return fewer bytes than the file has (short reads on network
	// filesystems), which would change the sniffed type: use ReadFull.
	head := make([]byte, 512)
	n, err := io.ReadFull(f, head)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return "", "", fmt.Errorf("reading file %s: %w", path, err)
	}
	mime = http.DetectContentType(head[:n])
	_, _ = hasher.Write(head[:n])

	if err == nil { // more than 512 bytes: hash the rest
		buf := make([]byte, hashBufSize)
		for {
			if err := ctx.Err(); err != nil {
				return "", "", err
			}
			m, rerr := f.Read(buf)
			if m > 0 {
				_, _ = hasher.Write(buf[:m])
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				return "", "", fmt.Errorf("hashing file %s: %w", path, rerr)
			}
		}
	}
	return fmt.Sprintf("%x", hasher.Sum(nil)), mime, nil
}

// Progress counts the work of ProcessCandidatesStream. All methods are safe
// for concurrent use. It holds aggregates only, never paths.
type Progress struct {
	Total      int   // candidates to process
	TotalBytes int64 // their summed size, as stat'ed by the walk
	files      atomic.Int64
	bytes      atomic.Int64
	failed     atomic.Int64
	started    time.Time
}

// NewProgress prepares the counters for a batch of candidates.
func NewProgress(candidates []Candidate) *Progress {
	p := &Progress{Total: len(candidates), started: time.Now()}
	for _, c := range candidates {
		p.TotalBytes += c.Size
	}
	return p
}

// Snapshot returns the counters so far: files and bytes processed, files that
// could not be read, and the elapsed time.
func (p *Progress) Snapshot() (files, bytes, failed int64, elapsed time.Duration) {
	return p.files.Load(), p.bytes.Load(), p.failed.Load(), time.Since(p.started)
}

// Line formats an aggregate progress line: counts, volume, average rate and an
// ETA based on the volume still to hash.
func (p *Progress) Line() string {
	files, bytes, failed, elapsed := p.Snapshot()
	rate := 0.0
	if s := elapsed.Seconds(); s > 0 {
		rate = float64(bytes) / s
	}
	eta := "n/a"
	if rate > 0 && p.TotalBytes > bytes {
		eta = (time.Duration(float64(p.TotalBytes-bytes)/rate) * time.Second).Round(time.Minute).String()
	}
	return fmt.Sprintf("Progress: %d/%d files (%d unreadable), %.1f/%.1f GB, %.1f MB/s average, ETA %s",
		files, p.Total, failed, float64(bytes)/1e9, float64(p.TotalBytes)/1e9, rate/1e6, eta)
}

// ProcessCandidatesStream hashes the candidates with a pool of workers (the
// reads are latency-bound on network filesystems: concurrent reads multiply
// the throughput) and hands each processed candidate to emit as soon as it is
// ready, so state and events are persisted while the scan runs instead of at
// its end. emit is called from the calling goroutine only, never
// concurrently, in completion order (not in input order unless workers == 1).
//
// A file that cannot be read is not an error of the scan: it is returned in
// failed, and its state must be left as it is (see ProcessCandidates). p may
// be nil.
//
// Cancelling ctx stops handing out files and abandons the reads in flight:
// those are neither emitted nor reported as failed (they were not read, so
// nothing is known about them); what was emitted before stays valid.
func ProcessCandidatesStream(ctx context.Context, root string, candidates []Candidate, workers int, p *Progress, emit func(Candidate)) (failed []Unreadable) {
	if workers < 1 {
		workers = 1
	}
	type result struct {
		c   Candidate
		err error
	}
	jobs := make(chan Candidate)
	results := make(chan result, workers*2)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range jobs {
				abs := filepath.Join(root, c.Path)
				var err error
				if c.Type == CandidatePendingRetry {
					// The hash is already known: only the MIME type is missing.
					c.MimeType, err = DetectMIME(abs)
				} else {
					c.Blake3, c.MimeType, err = HashFile(ctx, abs)
				}
				results <- result{c, err}
			}
		}()
	}
	go func() {
	feed:
		for _, c := range candidates {
			select {
			case jobs <- c:
			case <-ctx.Done():
				break feed
			}
		}
		close(jobs)
		wg.Wait()
		close(results)
	}()

	for r := range results {
		if ctx.Err() != nil && r.err != nil {
			continue // abandoned mid-read, not unreadable
		}
		if r.err != nil {
			failed = append(failed, Unreadable{Path: r.c.Path, Code: ErrCode(r.err)})
			if p != nil {
				p.failed.Add(1)
				p.files.Add(1)
			}
			continue
		}
		if p != nil {
			p.files.Add(1)
			p.bytes.Add(r.c.Size)
		}
		emit(r.c)
	}
	return failed
}
