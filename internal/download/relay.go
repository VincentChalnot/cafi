package download

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/VincentChalnot/cafi/internal/transfer"
	"github.com/zeebo/blake3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Capability is what an attaching client announces when it serves downloads.
const Capability = "download"

// PresenceCapability is what an attaching client announces when it only wants
// the server to know it is alive (cafi-client daemon --presence). It is announced
// alone, with no pull slot: such a client is never asked for a file, is never
// listed by Available and can never be opened by Open.
const PresenceCapability = "presence"

// AttachStream is the server side of the Indexer.Attach stream.
type AttachStream interface {
	Context() context.Context
	Send(*cafiv1.ServerMessage) error
	Recv() (*cafiv1.ClientMessage, error)
}

// Options bound what a download can cost the server. Zero values take the
// defaults.
type Options struct {
	// Store is where a download's window of verified groups lives: a private,
	// unlinked file counted in the staging quota while it is open (see
	// staging.Transient.Window). Without a Store every client is served by the
	// whole-file path below.
	Store staging.Store
	// Group is the size of the groups a chunked download is verified in, a power
	// of two between 2 KiB and 2 MiB (default 1 MiB); Window is how many are
	// fetched ahead of the reader (default 8). A download holds at most
	// Window*Group bytes of the quota, whatever the size of the file.
	Group  int64
	Window int
	// TempDir holds the private files the whole-file path (clients that do not
	// speak chunked transfers) verifies a download in (default: the system
	// temporary directory). They are unlinked at creation: nothing persists,
	// whatever happens to the process.
	TempDir string
	// PerSession is the concurrent downloads one attached client serves (2),
	// further capped by what the client announces.
	PerSession int
	// MaxBytes is the disk all running whole-file downloads may hold at once
	// (8 GiB); a file larger than it can never be downloaded through that path.
	// Chunked downloads are not bounded by it.
	MaxBytes int64
	// Timeout bounds a whole-file download, and the opening of a chunked one
	// (the client reads the file once to build its tree) (1 h); Stall the
	// silence after which a transfer is given up (60 s).
	Timeout, Stall time.Duration
	// Heartbeat is how often the server proves it is alive to an attached
	// client (30 s); a client silent for Silence (90 s) is dropped.
	Heartbeat, Silence time.Duration
}

func (o *Options) defaults() {
	if o.Group <= 0 {
		o.Group = 1 << 20
	}
	if o.Window <= 0 {
		o.Window = 8
	}
	if o.PerSession <= 0 {
		o.PerSession = 2
	}
	if o.MaxBytes <= 0 {
		o.MaxBytes = 8 << 30
	}
	if o.Timeout <= 0 {
		o.Timeout = time.Hour
	}
	if o.Stall <= 0 {
		o.Stall = time.Minute
	}
	if o.Heartbeat <= 0 {
		o.Heartbeat = 30 * time.Second
	}
	if o.Silence <= 0 {
		o.Silence = 90 * time.Second
	}
}

const chunkSize = 256 << 10

// Relay is the Service backed by attached clients. A download is store and
// forward: the client streams the exact file the index describes into a
// private, unlinked file here, and only when its size and BLAKE3 match the
// indexed ones is it released to the caller. Bytes of a file that changed
// after the scan are therefore never exposed under the indexed identity, and
// nothing is retained once the caller closes it.
type Relay struct {
	opts Options

	mu       sync.Mutex
	sessions map[int]*session // source id -> the client holding it
	// presences counts the clients attached only to be seen (PresenceCapability),
	// by source id. Only Online looks at it: they never replace, and are never
	// replaced by, a client serving downloads.
	presences map[int]int
	used      int64
	seq       atomic.Uint64
}

var _ Service = (*Relay)(nil)
var _ Presence = (*Relay)(nil)

// NewRelay creates a relay with no client attached.
func NewRelay(o Options) *Relay {
	o.defaults()
	return &Relay{opts: o, sessions: map[int]*session{}, presences: map[int]int{}}
}

type session struct {
	chunked bool // the client serves chunked transfers
	relay   *Relay
	stream  AttachStream
	sources map[int]string // source id -> the code the client knows it by
	max     int
	maxBlob uint64

	sendMu   sync.Mutex
	mu       sync.Mutex
	active   map[string]*pending
	replaced bool
	gone     chan struct{} // closed when the attachment ends
}

func (s *session) send(m *cafiv1.ServerMessage) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	return s.stream.Send(m)
}

// Attach serves one Indexer.Attach stream until it ends: the client's
// handshake, then its heartbeats and the answers to the requests the relay
// sends it. granted maps the codes the token may use to source ids.
func (r *Relay) Attach(ctx context.Context, stream AttachStream, granted map[string]int) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	hs := first.GetHandshake()
	if hs == nil {
		return status.Error(codes.InvalidArgument, "first message must be a Handshake")
	}
	if slices.Contains(hs.GetCapabilities(), PresenceCapability) {
		return r.attachPresence(ctx, stream, hs, granted)
	}
	if !slices.Contains(hs.GetCapabilities(), Capability) || hs.GetMaxConcurrentPulls() == 0 {
		return status.Error(codes.FailedPrecondition, "the client does not serve downloads")
	}
	s := &session{chunked: slices.Contains(hs.GetCapabilities(), transfer.Capability), relay: r, stream: stream, sources: map[int]string{}, active: map[string]*pending{},
		gone: make(chan struct{}), max: min(r.opts.PerSession, int(hs.GetMaxConcurrentPulls())), maxBlob: hs.GetMaxBlobSize()}
	for _, code := range append([]string{hs.GetSourceCode()}, hs.GetSourceCodes()...) {
		if id, ok := granted[code]; ok {
			s.sources[id] = code
		}
	}
	if len(s.sources) == 0 {
		return status.Error(codes.PermissionDenied, "no source of the handshake is accessible via this token")
	}
	r.register(s)
	defer r.unregister(s)
	return r.hold(ctx, stream, s.send, s.gone, func(m *cafiv1.ClientMessage) error { s.route(m); return nil })
}

// hold runs an attached stream until it ends: it answers silence with a
// drop, sends a heartbeat every Options.Heartbeat, hands every message of the
// client to route (an error ends the stream) and, when gone is closed because a
// newer attachment took the source over, tells the client to stop (a nil gone
// never fires).
func (r *Relay) hold(ctx context.Context, stream AttachStream, send func(*cafiv1.ServerMessage) error, gone <-chan struct{}, route func(*cafiv1.ClientMessage) error) error {
	type received struct {
		m   *cafiv1.ClientMessage
		err error
	}
	in := make(chan received)
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		for {
			m, err := stream.Recv()
			select {
			case in <- received{m, err}:
			case <-rctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	beat, silence := time.NewTicker(r.opts.Heartbeat), time.NewTimer(r.opts.Silence)
	defer beat.Stop()
	defer silence.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-gone:
			// Replaced by a newer attachment of one of the sources.
			return send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Stop{Stop: &cafiv1.Stop{}}})
		case <-beat.C:
			if err := send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}}); err != nil {
				return err
			}
		case <-silence.C:
			return status.Error(codes.DeadlineExceeded, "the client stopped sending heartbeats")
		case m := <-in:
			if m.err != nil {
				if errors.Is(m.err, io.EOF) {
					return nil
				}
				return m.err
			}
			if !silence.Stop() {
				select {
				case <-silence.C:
				default:
				}
			}
			silence.Reset(r.opts.Silence)
			if err := route(m.m); err != nil {
				return err
			}
		}
	}
}

// transfer is a download waiting for its answers; done is closed when it no
// longer reads them, so the stream is never held by an answer nobody wants.
type pending struct {
	ch   chan *cafiv1.ClientMessage
	done chan struct{}
	// onMsg, when set, takes every answer instead of ch (chunked transfers).
	onMsg func(*cafiv1.ClientMessage)
}

// route hands an answer to the download waiting for it. An answer nobody waits
// for (a late chunk of a cancelled download) is dropped.
func (s *session) route(m *cafiv1.ClientMessage) {
	var id string
	switch x := m.GetMessage().(type) {
	case *cafiv1.ClientMessage_BlobChunk:
		id = x.BlobChunk.GetRequestId()
	case *cafiv1.ClientMessage_BlobEnd:
		id = x.BlobEnd.GetRequestId()
	case *cafiv1.ClientMessage_BlobError:
		id = x.BlobError.GetRequestId()
	case *cafiv1.ClientMessage_BlobOpened:
		id = x.BlobOpened.GetRequestId()
	case *cafiv1.ClientMessage_BlobSlice:
		id = x.BlobSlice.GetRequestId()
	case *cafiv1.ClientMessage_BlobProgress:
		id = x.BlobProgress.GetRequestId()
	default:
		return // heartbeats: the silence timer already counted them
	}
	s.mu.Lock()
	tr := s.active[id]
	s.mu.Unlock()
	if tr == nil {
		return
	}
	if tr.onMsg != nil {
		tr.onMsg(m)
		return
	}
	select {
	case tr.ch <- m: // a slow download slows its stream down, nothing else
	case <-tr.done:
	case <-s.gone:
	}
}

func (r *Relay) register(s *session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id := range s.sources {
		if old := r.sessions[id]; old != nil && old != s {
			old.replace()
		}
		r.sessions[id] = s
	}
}

func (r *Relay) unregister(s *session) {
	r.mu.Lock()
	for id := range s.sources {
		if r.sessions[id] == s {
			delete(r.sessions, id)
		}
	}
	r.mu.Unlock()
	s.end()
}

func (s *session) replace() {
	s.mu.Lock()
	s.replaced = true
	s.mu.Unlock()
	s.end()
}

func (s *session) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.gone:
	default:
		close(s.gone)
	}
}

// holder is the session attached for exactly this source, if any. Nothing
// about any other source is looked at.
func (r *Relay) holder(sourceID int) *session {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sessions[sourceID]
}

// Available says whether the client holding exactly t.SourceID is attached and
// serves downloads. It does not look at the file: Open rechecks everything.
func (r *Relay) Available(_ context.Context, t Target) (bool, error) {
	return r.holder(t.SourceID) != nil, nil
}

func validHash(h string) bool {
	b, err := hex.DecodeString(h)
	return err == nil && len(b) == 32 && h == strings.ToLower(h)
}

// reserve takes size bytes of the disk budget.
func (r *Relay) reserve(size int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.used+size > r.opts.MaxBytes {
		return false
	}
	r.used += size
	return true
}

func (r *Relay) release(size int64) {
	r.mu.Lock()
	r.used -= size
	r.mu.Unlock()
}

// Open relays the exact file t describes and returns it verified: its size and
// BLAKE3 are t's. The result is private to this request; Close deletes it.
func (r *Relay) Open(ctx context.Context, t Target) (io.ReadSeekCloser, error) {
	if t.Path == "" || t.Size < 0 || !validHash(t.Blake3) {
		return nil, fmt.Errorf("download: %w", ErrChanged)
	}
	s := r.holder(t.SourceID)
	if s == nil {
		return nil, ErrOffline
	}
	if uint64(t.Size) > s.maxBlob && s.maxBlob > 0 {
		return nil, ErrRefused
	}
	if s.chunked && r.opts.Store != nil {
		return s.openChunked(ctx, t)
	}
	if !r.reserve(t.Size) {
		return nil, ErrBusy
	}
	snap, err := s.fetch(ctx, t)
	if err != nil {
		r.release(t.Size)
		return nil, err
	}
	return snap, nil
}

// fetch runs one transfer and returns the verified private file.
func (s *session) fetch(ctx context.Context, t Target) (*snapshot, error) {
	r := s.relay
	id := "dl-" + strconv.FormatUint(r.seq.Add(1), 10)
	tr := &pending{ch: make(chan *cafiv1.ClientMessage, 8), done: make(chan struct{})}
	s.mu.Lock()
	if len(s.active) >= s.max {
		s.mu.Unlock()
		return nil, ErrBusy
	}
	s.active[id] = tr
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.active, id)
		s.mu.Unlock()
		close(tr.done)
	}()

	f, err := staging.PrivateFileIn(r.opts.TempDir)
	if err != nil {
		return nil, fmt.Errorf("download: %w", err)
	}
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
		}
	}()

	ctx, cancel := context.WithTimeout(ctx, r.opts.Timeout)
	defer cancel()
	if err := s.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_PullRequest{PullRequest: &cafiv1.PullRequest{
		RequestId: id, Blake3: t.Blake3, SourceCode: s.sources[t.SourceID], PathHint: t.Path,
		ChunkSize: chunkSize, Size: uint64(t.Size), Download: true,
	}}}); err != nil {
		return nil, ErrOffline
	}
	abort := func(cause error) (*snapshot, error) {
		// Best effort: the client stops reading, whatever the cause.
		_ = s.send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_CancelPull{CancelPull: &cafiv1.CancelPull{RequestId: id}}})
		return nil, cause
	}

	h := blake3.New()
	var written int64
	stall := time.NewTimer(r.opts.Stall)
	defer stall.Stop()
	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return abort(ErrTimeout)
			}
			return abort(ctx.Err())
		case <-stall.C:
			return abort(ErrTimeout)
		case <-s.gone:
			return nil, ErrOffline
		case m := <-tr.ch:
			if !stall.Stop() {
				select {
				case <-stall.C:
				default:
				}
			}
			stall.Reset(r.opts.Stall)
			switch x := m.GetMessage().(type) {
			case *cafiv1.ClientMessage_BlobChunk:
				c := x.BlobChunk
				if int64(c.GetOffset()) != written || written+int64(len(c.GetData())) > t.Size {
					return abort(ErrChanged)
				}
				if _, err := f.Write(c.GetData()); err != nil {
					return abort(fmt.Errorf("download: %w", err))
				}
				_, _ = h.Write(c.GetData())
				written += int64(len(c.GetData()))
			case *cafiv1.ClientMessage_BlobEnd:
				end := x.BlobEnd
				sum := hex.EncodeToString(h.Sum(nil))
				if written != t.Size || int64(end.GetTotalSize()) != t.Size || sum != t.Blake3 || (end.GetBlake3() != "" && end.GetBlake3() != sum) {
					return nil, ErrChanged
				}
				if _, err := f.Seek(0, io.SeekStart); err != nil {
					return nil, fmt.Errorf("download: %w", err)
				}
				ok = true
				return &snapshot{File: f, relay: r, size: t.Size}, nil
			case *cafiv1.ClientMessage_BlobError:
				return nil, fromClient(x.BlobError)
			}
		}
	}
}

func fromClient(e *cafiv1.BlobError) error {
	switch e.GetCode() {
	case cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND, cafiv1.PullErrorCode_PULL_ERROR_CHANGED:
		return ErrChanged
	case cafiv1.PullErrorCode_PULL_ERROR_BUSY:
		return ErrBusy
	case cafiv1.PullErrorCode_PULL_ERROR_TOO_LARGE, cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED:
		return ErrRefused
	case cafiv1.PullErrorCode_PULL_ERROR_CANCELLED:
		return context.Canceled
	}
	log.Printf("download: the client could not read the file (%s)", e.GetCode())
	return ErrOffline
}

// snapshot is the verified private file; Close gives its disk budget back.
type snapshot struct {
	*os.File
	relay *Relay
	size  int64
	once  sync.Once
}

func (s *snapshot) Close() error {
	err := s.File.Close()
	s.once.Do(func() { s.relay.release(s.size) })
	return err
}
