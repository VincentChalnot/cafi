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

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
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

	mu     sync.Mutex
	active map[string]context.CancelFunc
	wg     sync.WaitGroup
}

func newPullServer(sources []sourceEntry, send func(*cafiv1.ClientMessage) error, max int, maxBlob uint64, verbose bool) *pullServer {
	roots := map[string]string{}
	for _, s := range sources {
		roots[s.Code] = s.Path
	}
	return &pullServer{roots: roots, send: send, max: max, maxBlob: maxBlob, verbose: verbose, active: map[string]context.CancelFunc{}}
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

// resolve maps the server's hint to a regular file inside the source.
func (p *pullServer) resolve(source, hint string) (string, fs.FileInfo, error) {
	root, ok := p.roots[source]
	if !ok {
		return "", nil, fmt.Errorf("unknown source %q: %w", source, fs.ErrNotExist)
	}
	rel := path.Clean(strings.TrimPrefix(hint, "/"))
	if rel == "." || !filepath.IsLocal(filepath.FromSlash(rel)) {
		return "", nil, fmt.Errorf("refusing path %q: %w", hint, fs.ErrNotExist)
	}
	full := filepath.Join(root, filepath.FromSlash(rel))
	info, err := os.Lstat(full)
	if err != nil {
		return "", nil, err
	}
	if !info.Mode().IsRegular() { // a symlink could lead out of the source
		return "", nil, fmt.Errorf("%q is not a regular file: %w", hint, fs.ErrNotExist)
	}
	return full, info, nil
}

func (p *pullServer) serve(ctx context.Context, req *cafiv1.PullRequest) {
	id := req.GetRequestId()
	full, info, err := p.resolve(req.GetSourceCode(), req.GetPathHint())
	if err != nil {
		p.fail(id, errorCode(err), "%v", err)
		return
	}
	if p.maxBlob > 0 && uint64(info.Size()) > p.maxBlob {
		p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_TOO_LARGE, "%d bytes exceeds the client limit of %d", info.Size(), p.maxBlob)
		return
	}
	if want := req.GetSize(); want != 0 && uint64(info.Size()) != want {
		p.fail(id, cafiv1.PullErrorCode_PULL_ERROR_CHANGED, "the file is %d bytes, the index says %d", info.Size(), want)
		return
	}
	f, err := os.Open(full)
	if err != nil {
		p.fail(id, errorCode(err), "%v", err)
		return
	}
	defer f.Close()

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
	case errors.Is(err, fs.ErrNotExist):
		return cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND
	case errors.Is(err, fs.ErrPermission):
		return cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED
	}
	return cafiv1.PullErrorCode_PULL_ERROR_IO
}
