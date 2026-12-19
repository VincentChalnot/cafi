package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"

	"github.com/VincentChalnot/cafi/internal/paths"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/VincentChalnot/cafi/internal/transfer"
	"github.com/zeebo/blake3"
)

// pullOptions are set from the scan flags.
var pullOptions = struct {
	// MaxConcurrent is the number of transfers served at once; 0 = the client
	// does not serve pulls (the server then never asks for content).
	MaxConcurrent int
	// MaxBlobSize refuses to send blobs larger than this many bytes; 0 = no limit.
	MaxBlobSize uint64
}{MaxConcurrent: 2}

const (
	defaultPullChunk = 512 << 10
	maxPullChunk     = 1 << 20
)

// pullServer answers the server's PullRequests during a sync session: it reads
// the file the server names, streams it in chunks interleaved with the other
// active transfers, and tells the server the BLAKE3 it computed on the way
// (spec 04 §2). It never reads outside a registered source.
type pullServer struct {
	roots   map[string]string // source code -> root directory
	send    func(*cafiv1.ClientMessage) error
	max     int
	maxBlob uint64
	verbose bool
	// downloads makes this the server of the daemon's Attach stream: it
	// answers requests flagged as downloads and nothing else, where the server
	// of a scan session answers everything but those. The two have separate
	// limits, so a download never spends the pull opt-out and vice versa.
	downloads bool

	mu     sync.Mutex
	active map[string]context.CancelFunc
	chunks map[string]*chunkSession
	trees  *transfer.TreeCache
	wg     sync.WaitGroup
}

func newPullServer(sources []sourceEntry, send func(*cafiv1.ClientMessage) error, max int, maxBlob uint64, verbose bool) *pullServer {
	roots := map[string]string{}
	for _, s := range sources {
		roots[s.Code] = s.Path
	}
	return &pullServer{roots: roots, send: send, max: max, maxBlob: maxBlob, verbose: verbose, active: map[string]context.CancelFunc{},
		chunks: map[string]*chunkSession{}, trees: transfer.NewTreeCache(treeCacheBytes)}
}

func (p *pullServer) fail(id string, code cafiv1.PullErrorCode, format string, args ...any) {
	err := p.send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobError{BlobError: &cafiv1.BlobError{
		RequestId: id, Code: code, Message: fmt.Sprintf(format, args...),
	}}})
	if err != nil {
		log.Printf("Reporting a pull error: %v", err)
	}
}

// handle starts serving a PullRequest, or refuses it when the client is busy.
func (p *pullServer) handle(req *cafiv1.PullRequest) {
	if req.GetDownload() != p.downloads {
		p.fail(req.GetRequestId(), cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED, "this request does not belong to this channel")
		return
	}
	if p.max <= 0 {
		// The opt-out is the client's own promise, whatever the server asks.
		p.fail(req.GetRequestId(), cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED, "this client does not serve file contents")
		return
	}
	p.mu.Lock()
	if len(p.active) >= p.max {
		p.mu.Unlock()
		p.fail(req.GetRequestId(), cafiv1.PullErrorCode_PULL_ERROR_BUSY, "%d transfers already running", p.max)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.active[req.GetRequestId()] = cancel
	p.mu.Unlock()
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer func() {
			p.mu.Lock()
			delete(p.active, req.GetRequestId())
			p.mu.Unlock()
			cancel()
		}()
		p.serve(ctx, req)
	}()
}

// cancel stops a transfer; the transfer acknowledges with PULL_ERROR_CANCELLED.
func (p *pullServer) cancel(id string) {
	p.mu.Lock()
	cancel := p.active[id]
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// wait blocks until every transfer has ended.
func (p *pullServer) wait() { p.wg.Wait() }

// cancelAll stops everything (the session is over).
func (p *pullServer) cancelAll() {
	p.mu.Lock()
	for _, c := range p.active {
		c()
	}
	p.mu.Unlock()
}

// pullAfterOpen is called once the file is open, before anything is read from
// it. Tests use it to swap the path under the transfer.
var pullAfterOpen func()

// open maps the server's hint to a descriptor on a regular file inside the
// source. Every component is opened relative to the previous one without
// following links (staging.OpenLocal), so a parent replaced by a symlink after
// the scan, or a path renamed later, cannot redirect the read; the caller then
// stats and streams this same descriptor.
func (p *pullServer) open(source, hint string) (*os.File, fs.FileInfo, error) {
	root, ok := p.roots[source]
	if !ok {
		return nil, nil, fmt.Errorf("unknown source %q: %w", source, fs.ErrNotExist)
	}
	rel := path.Clean(strings.TrimPrefix(hint, "/"))
	if rel == "." || !filepath.IsLocal(filepath.FromSlash(rel)) {
		return nil, nil, fmt.Errorf("refusing path %q: %w", hint, fs.ErrNotExist)
	}
	folder, name := paths.SplitPath(rel)
	f, err := staging.OpenLocal(root, folder, name)
	if err != nil {
		return nil, nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%q is not a regular file: %w", hint, fs.ErrNotExist)
	}
	return f, info, nil
}

func (p *pullServer) serve(ctx context.Context, req *cafiv1.PullRequest) {
	id := req.GetRequestId()
	f, info, err := p.open(req.GetSourceCode(), req.GetPathHint())
	if err != nil {
		p.fail(id, errorCode(err), "%s", pullErrorText(err))
		return
	}
	defer f.Close()
	if pullAfterOpen != nil {
		pullAfterOpen()
	}
	if p.maxBlob > 0 && uint64(info.Size()) > p.maxBlob {
		p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_TOO_LARGE, "%d bytes exceeds the client limit of %d", info.Size(), p.maxBlob)
		return
	}
	if want := req.GetSize(); want != 0 && uint64(info.Size()) != want {
		p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_CHANGED, "the file is %d bytes, the index says %d", info.Size(), want)
		return
	}

	if req.GetChunked() {
		p.serveChunked(ctx, req, f, info)
		return
	}
	chunk := int(req.GetChunkSize())
	if chunk <= 0 {
		chunk = defaultPullChunk
	}
	chunk = min(chunk, maxPullChunk)
	buf := make([]byte, chunk)
	h := blake3.New()
	var off uint64
	for {
		if ctx.Err() != nil {
			p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_CANCELLED, "cancelled")
			return
		}
		n, rerr := f.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
			if err := p.send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobChunk{BlobChunk: &cafiv1.BlobChunk{
				RequestId: id, Offset: off, Data: buf[:n],
			}}}); err != nil {
				log.Printf("Sending a chunk: %v", err)
				return
			}
			off += uint64(n)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_IO, "%v", rerr)
			return
		}
	}
	sum := hex.EncodeToString(h.Sum(nil))
	if want := req.GetBlake3(); want != "" && sum != want {
		p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_CHANGED, "the content no longer matches its hash")
		return
	}
	if err := p.send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobEnd{BlobEnd: &cafiv1.BlobEnd{
		RequestId: id, TotalSize: off, Blake3: sum,
	}}}); err != nil {
		log.Printf("Sending the end of a transfer: %v", err)
		return
	}
	if p.verbose {
		log.Printf("Served %s:%s (%d bytes)", req.GetSourceCode(), req.GetPathHint(), off)
	}
}

func errorCode(err error) cafiv1.PullErrorCode {
	switch {
	case errors.Is(err, staging.ErrUnsafePath), errors.Is(err, fs.ErrNotExist):
		return cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND
	case errors.Is(err, fs.ErrPermission):
		return cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED
	}
	return cafiv1.PullErrorCode_PULL_ERROR_IO
}

// pullErrorText is what the server is told of a failure to open: never the
// client's absolute paths.
func pullErrorText(err error) string {
	switch {
	case errors.Is(err, staging.ErrUnsafePath):
		return "the path contains a link or leaves the source"
	case errors.Is(err, staging.ErrSourceOffline):
		return "the source is not available"
	case errors.Is(err, fs.ErrNotExist):
		return "not found"
	case errors.Is(err, fs.ErrPermission):
		return "permission denied"
	}
	return "cannot be opened"
}
