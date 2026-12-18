package download

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/VincentChalnot/cafi/internal/transfer"
)

const (
	tGroup  = 4096
	tWindow = 4
)

func randomBytes(n int, seed uint64) []byte {
	b := make([]byte, n)
	r := rand.New(rand.NewPCG(seed, 7))
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func newStore(t *testing.T, quota int64) *staging.Transient {
	t.Helper()
	s, err := staging.Open(filepath.Join(t.TempDir(), "staging"), quota)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func chunkedRelay(t *testing.T, store staging.Store) *Relay {
	return NewRelay(Options{Store: store, Group: tGroup, Window: tWindow, Stall: 300 * time.Millisecond, Timeout: 5 * time.Second,
		Heartbeat: 20 * time.Millisecond, Silence: 5 * time.Second})
}

func chunkedHandshake(codes ...string) *cafiv1.ClientMessage {
	m := handshake(codes...)
	m.GetHandshake().Capabilities = []string{Capability, transfer.Capability}
	return m
}

// holder answers the relay the way a client does: it opens a chunked transfer
// of content, then serves slices. Hooks let a test hurt it.
type holder struct {
	c       *fakeClient
	content []byte

	open  func(req *cafiv1.PullRequest) *cafiv1.ClientMessage // overrides BlobOpened
	slice func(off int64, slice []byte, call int) ([]byte, bool)

	mu       sync.Mutex
	tree     *transfer.Tree
	asked    map[int64]int
	closed   atomic.Int32
	requests []*cafiv1.PullRequest
}

func serveChunks(t *testing.T, c *fakeClient, content []byte) *holder {
	t.Helper()
	h := &holder{c: c, content: content, asked: map[int64]int{}}
	tree, err := transfer.BuildTree(context.Background(), bytes.NewReader(content), int64(len(content)), 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.tree = tree
	go func() {
		for {
			select {
			case <-c.ctx.Done():
				return
			case m := <-c.toCli:
				switch x := m.GetMessage().(type) {
				case *cafiv1.ServerMessage_PullRequest:
					req := x.PullRequest
					h.mu.Lock()
					h.requests = append(h.requests, req)
					h.mu.Unlock()
					if h.open != nil {
						c.say(h.open(req))
						continue
					}
					c.say(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobOpened{BlobOpened: &cafiv1.BlobOpened{
						RequestId: req.GetRequestId(), Size: uint64(len(content)), GroupLog2: req.GetGroupLog2()}}})
				case *cafiv1.ServerMessage_ReadRange:
					go h.answer(x.ReadRange)
				case *cafiv1.ServerMessage_CloseTransfer:
					h.closed.Add(1)
				}
			}
		}
	}()
	return h
}

func (h *holder) answer(r *cafiv1.ReadRange) {
	off, n := int64(r.GetOffset()), int64(r.GetLength())
	sl, err := h.tree.Slice(bytes.NewReader(h.content), off, n)
	if err != nil {
		return
	}
	h.mu.Lock()
	h.asked[off]++
	call := h.asked[off]
	h.mu.Unlock()
	if h.slice != nil {
		var ok bool
		if sl, ok = h.slice(off, sl, call); !ok {
			return
		}
	}
	h.c.say(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobSlice{BlobSlice: &cafiv1.BlobSlice{
		RequestId: r.GetRequestId(), Seq: r.GetSeq(), Offset: uint64(off), Data: sl}}})
}

func (h *holder) calls(off int64) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.asked[off]
}

func targetFor(content []byte) Target {
	return Target{SourceID: 1, Path: "docs/a.bin", Blake3: sumBytes(content), Size: int64(len(content))}
}

func sumBytes(b []byte) string { return sum(string(b)) }

func empty(t *testing.T, s *staging.Transient) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for s.Used() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if ents, _ := filepath.Glob(filepath.Join(s.Dir(), "*")); len(ents) != 0 || s.Used() != 0 {
		t.Fatalf("staging not empty: %v used=%d", ents, s.Used())
	}
}

func startHolder(t *testing.T, store staging.Store, content []byte) (*Relay, *holder, *fakeClient) {
	t.Helper()
	r := chunkedRelay(t, store)
	c := newFakeClient()
	t.Cleanup(c.cancel)
	attach(t, r, map[string]int{"home": 1}, c, chunkedHandshake("home"), 1)
	return r, serveChunks(t, c, content), c
}

// A file far larger than the quota streams through a window of a few groups:
// the disk it holds is bounded by the window, not by the file, and it is all given back.
func TestChunkedDownloadNeedsOnlyItsWindowOfTheQuota(t *testing.T) {
	store := newStore(t, 5*tGroup) // room for one window, not for the 200 KiB file
	content := randomBytes(50*tGroup+123, 1)
	r, h, _ := startHolder(t, store, content)

	rc, err := r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	if store.Used() != tWindow*tGroup {
		t.Fatalf("an open download holds %d bytes of the quota, want one window (%d)", store.Used(), tWindow*tGroup)
	}
	got, err := io.ReadAll(rc)
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("read %d bytes: %v", len(got), err)
	}
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
	empty(t, store)
	deadline := time.Now().Add(2 * time.Second)
	for h.closed.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if h.closed.Load() != 1 {
		t.Fatalf("the holder was told %d times that the transfer is over, want 1", h.closed.Load())
	}
	// A second download fits again: nothing leaked.
	rc, err = r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	_ = rc.Close()
	empty(t, store)
}

func TestChunkedDownloadDoesNotWaitForTheWholeFile(t *testing.T) {
	store := newStore(t, 1<<20)
	content := randomBytes(40*tGroup, 2)
	r, h, _ := startHolder(t, store, content)
	release := make(chan struct{})
	h.slice = func(off int64, sl []byte, call int) ([]byte, bool) {
		if off >= 10*tGroup {
			<-release // the rest of the file is still on its way
		}
		return sl, true
	}
	rc, err := r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 3*tGroup)
	if _, err := io.ReadFull(rc, buf); err != nil || !bytes.Equal(buf, content[:len(buf)]) {
		t.Fatalf("the first bytes: %v", err)
	}
	close(release)
	rest, err := io.ReadAll(rc)
	if err != nil || !bytes.Equal(append(buf, rest...), content) {
		t.Fatalf("the rest: %v", err)
	}
	_ = rc.Close()
	empty(t, store)
}

func TestChunkedDownloadRefetchesACorruptGroupAlone(t *testing.T) {
	store := newStore(t, 1<<20)
	content := randomBytes(30*tGroup, 3)
	r, h, _ := startHolder(t, store, content)
	h.slice = func(off int64, sl []byte, call int) ([]byte, bool) {
		if off == 7*tGroup && call == 1 {
			sl = bytes.Clone(sl)
			sl[len(sl)-1] ^= 0x01
		}
		return sl, true
	}
	rc, err := r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("read: %v", err)
	}
	_ = rc.Close()
	for g := int64(0); g < 30; g++ {
		want := 1
		if g == 7 {
			want = 2
		}
		if n := h.calls(g * tGroup); n != want {
			t.Errorf("group %d was asked for %d times, want %d", g, n, want)
		}
	}
	empty(t, store)
}

// A holder that only ever sends bytes of another version is not the indexed
// file: the groups released before it are all verified and nothing after them is.
func TestChunkedDownloadNeverReleasesAnUnverifiedByte(t *testing.T) {
	store := newStore(t, 1<<20)
	content := randomBytes(30*tGroup, 4)
	r, h, _ := startHolder(t, store, content)
	h.slice = func(off int64, sl []byte, call int) ([]byte, bool) {
		if off >= 12*tGroup { // the file changed under the transfer: the tree no longer describes it
			sl = bytes.Clone(sl)
			sl[len(sl)-3] ^= 0xff
		}
		return sl, true
	}
	rc, err := r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	if !errors.Is(err, ErrChanged) {
		t.Fatalf("got %v, want ErrChanged", err)
	}
	if len(got) != 12*tGroup || !bytes.Equal(got, content[:len(got)]) {
		t.Fatalf("released %d bytes, want exactly the 12 verified groups", len(got))
	}
	_ = rc.Close()
	empty(t, store)
}

func TestChunkedDownloadStallsAreRetriedAndASlowLinkIsNotAStall(t *testing.T) {
	store := newStore(t, 1<<20)
	content := randomBytes(24*tGroup, 5)
	r, h, _ := startHolder(t, store, content)
	// Every answer takes 40 ms: the whole file takes longer than the stall timeout (300 ms), yet moves.
	h.slice = func(off int64, sl []byte, call int) ([]byte, bool) {
		time.Sleep(40 * time.Millisecond)
		return sl, off != 5*tGroup || call != 1 // and one answer is lost
	}
	start := time.Now()
	rc, err := r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("read: %v", err)
	}
	_ = rc.Close()
	if time.Since(start) < 300*time.Millisecond {
		t.Fatal("the lost answer was not waited for")
	}
	if h.calls(5*tGroup) != 2 {
		t.Fatalf("the lost group was asked for %d times, want 2", h.calls(5*tGroup))
	}
	empty(t, store)
}

func TestChunkedDownloadEndsWhenTheHolderGoesSilent(t *testing.T) {
	store := newStore(t, 1<<20)
	content := randomBytes(20*tGroup, 6)
	r, h, _ := startHolder(t, store, content)
	h.slice = func(off int64, sl []byte, call int) ([]byte, bool) { return sl, off < 6*tGroup }
	rc, err := r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v, want ErrTimeout", err)
	}
	if len(got) != 6*tGroup || !bytes.Equal(got, content[:len(got)]) {
		t.Fatalf("released %d bytes", len(got))
	}
	_ = rc.Close()
	empty(t, store)
}

func TestChunkedDownloadEndsWhenTheSessionEnds(t *testing.T) {
	store := newStore(t, 1<<20)
	content := randomBytes(20*tGroup, 7)
	r, h, c := startHolder(t, store, content)
	hold := make(chan struct{})
	h.slice = func(off int64, sl []byte, call int) ([]byte, bool) {
		if off >= 4*tGroup {
			<-hold
			return nil, false
		}
		return sl, true
	}
	defer close(hold)
	rc, err := r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4*tGroup)
	if _, err := io.ReadFull(rc, buf); err != nil {
		t.Fatal(err)
	}
	c.cancel() // the client goes away
	_, err = io.ReadAll(rc)
	if !errors.Is(err, ErrOffline) {
		t.Fatalf("got %v, want ErrOffline", err)
	}
	_ = rc.Close()
	empty(t, store)
}

func TestChunkedOpenRefusals(t *testing.T) {
	content := randomBytes(8*tGroup, 8)
	for name, tc := range map[string]struct {
		open func(*cafiv1.PullRequest) *cafiv1.ClientMessage
		want error
	}{
		"the holder's file is another size": {func(req *cafiv1.PullRequest) *cafiv1.ClientMessage {
			return &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobOpened{BlobOpened: &cafiv1.BlobOpened{RequestId: req.GetRequestId(), Size: uint64(len(content)) + 1, GroupLog2: req.GetGroupLog2()}}}
		}, ErrChanged},
		"the holder's tree has another root": {func(req *cafiv1.PullRequest) *cafiv1.ClientMessage {
			return blobError(req.GetRequestId(), cafiv1.PullErrorCode_PULL_ERROR_CHANGED)
		}, ErrChanged},
		"the holder refuses": {func(req *cafiv1.PullRequest) *cafiv1.ClientMessage {
			return blobError(req.GetRequestId(), cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED)
		}, ErrRefused},
		"the holder is busy": {func(req *cafiv1.PullRequest) *cafiv1.ClientMessage {
			return blobError(req.GetRequestId(), cafiv1.PullErrorCode_PULL_ERROR_BUSY)
		}, ErrBusy},
	} {
		t.Run(name, func(t *testing.T) {
			store := newStore(t, 1<<20)
			r, h, _ := startHolder(t, store, content)
			h.open = tc.open
			rc, err := r.Open(t.Context(), targetFor(content))
			if !errors.Is(err, tc.want) || rc != nil {
				t.Fatalf("got %v %v, want %v", rc, err, tc.want)
			}
			empty(t, store)
		})
	}
}

func TestChunkedOpenWaitsForATreeBeingBuiltButNotForever(t *testing.T) {
	store := newStore(t, 1<<20)
	content := randomBytes(8*tGroup, 9)
	r, h, c := startHolder(t, store, content)
	// The holder reads a big file for longer than the stall timeout, reporting progress.
	h.open = func(req *cafiv1.PullRequest) *cafiv1.ClientMessage {
		go func() {
			for range 6 {
				time.Sleep(100 * time.Millisecond)
				c.say(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobProgress{BlobProgress: &cafiv1.BlobProgress{RequestId: req.GetRequestId(), BytesRead: 1}}})
			}
			c.say(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobOpened{BlobOpened: &cafiv1.BlobOpened{
				RequestId: req.GetRequestId(), Size: uint64(len(content)), GroupLog2: req.GetGroupLog2()}}})
		}()
		return &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}}
	}
	rc, err := r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatalf("a holder reporting progress was given up on: %v", err)
	}
	_ = rc.Close()

	// Silence is a stall.
	h.open = func(req *cafiv1.PullRequest) *cafiv1.ClientMessage {
		return &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}}
	}
	if _, err := r.Open(t.Context(), targetFor(content)); !errors.Is(err, ErrTimeout) {
		t.Fatalf("a silent holder: %v", err)
	}
	empty(t, store)
}

func TestChunkedOpenCancelledAndCapacity(t *testing.T) {
	store := newStore(t, 4*tGroup) // exactly one window
	content := randomBytes(16*tGroup, 10)
	r, h, _ := startHolder(t, store, content)

	a, err := r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Open(t.Context(), targetFor(content)); !errors.Is(err, ErrBusy) {
		t.Fatalf("a second window over the quota: %v", err)
	}
	_ = a.Close()
	empty(t, store)

	// Cancelled while the holder builds its tree: the window and the slot come back at once.
	h.open = func(req *cafiv1.PullRequest) *cafiv1.ClientMessage {
		return &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}}
	}
	ctx, cancel := context.WithCancel(t.Context())
	res := make(chan error, 1)
	go func() { _, err := r.Open(ctx, targetFor(content)); res <- err }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled open: %v", err)
	}
	empty(t, store)
	h.open = nil
	rc, err := r.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatalf("after the cancellation: %v", err)
	}
	_ = rc.Close()
	empty(t, store)
}

func TestChunkedDownloadCancelledMidStreamStopsAskingAndFreesTheWindow(t *testing.T) {
	store := newStore(t, 1<<20)
	content := randomBytes(60*tGroup, 11)
	r, h, _ := startHolder(t, store, content)
	h.slice = func(off int64, sl []byte, call int) ([]byte, bool) { time.Sleep(5 * time.Millisecond); return sl, true }
	ctx, cancel := context.WithCancel(t.Context())
	rc, err := r.Open(ctx, targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2*tGroup)
	if _, err := io.ReadFull(rc, buf); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := io.ReadAll(rc); !errors.Is(err, context.Canceled) {
		t.Fatalf("read after cancel: %v", err)
	}
	_ = rc.Close()
	empty(t, store)
	time.Sleep(150 * time.Millisecond) // what was already on the wire is answered
	h.mu.Lock()
	n := len(h.asked)
	h.mu.Unlock()
	time.Sleep(150 * time.Millisecond)
	h.mu.Lock()
	m := len(h.asked)
	h.mu.Unlock()
	if n != m || m >= 60 {
		t.Fatalf("the relay kept asking after the cancellation (%d then %d groups)", n, m)
	}
}

func TestChunkedEmptyFile(t *testing.T) {
	store := newStore(t, 1<<20)
	r, _, _ := startHolder(t, store, nil)
	rc, err := r.Open(t.Context(), targetFor(nil))
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(rc); err != nil || len(b) != 0 {
		t.Fatalf("empty file: %q %v", b, err)
	}
	_ = rc.Close()
	empty(t, store)

	// Indexed empty but modified at the holder: never answered from the index alone.
	r2, h, _ := startHolder(t, store, randomBytes(10, 1))
	_ = h
	if _, err := r2.Open(t.Context(), targetFor(nil)); !errors.Is(err, ErrChanged) {
		t.Fatalf("an indexed empty file the holder reports modified: %v", err)
	}
}

// A client that does not speak chunked transfers is served by the whole-file
// path, whatever the server has configured.
func TestAnOlderClientIsServedByTheWholeFilePath(t *testing.T) {
	store := newStore(t, 1<<20)
	r := chunkedRelay(t, store)
	c := newFakeClient()
	defer c.cancel()
	attach(t, r, map[string]int{"home": 1}, c, handshake("home"), 1) // capability "download" only
	content := "an original served the old way"
	ch := open(r, t.Context(), target(content))
	req := c.next(t).GetPullRequest()
	if req.GetChunked() || !req.GetDownload() {
		t.Fatalf("the request to an older client: %v", req)
	}
	c.say(chunk(req.GetRequestId(), 0, content))
	c.say(end(req.GetRequestId(), len(content), sum(content)))
	o := wait(t, ch)
	if o.err != nil {
		t.Fatal(o.err)
	}
	b, _ := io.ReadAll(o.rc)
	_ = o.rc.Close()
	if string(b) != content {
		t.Fatalf("got %q", b)
	}
	empty(t, store) // the old path never touched the staging quota
}
