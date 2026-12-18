package download

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/zeebo/blake3"
)

func sum(s string) string {
	h := blake3.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

// fakeClient is the client end of an Attach stream, driven by the test.
type fakeClient struct {
	ctx    context.Context
	cancel context.CancelFunc
	toSrv  chan *cafiv1.ClientMessage
	toCli  chan *cafiv1.ServerMessage
}

func newFakeClient() *fakeClient {
	ctx, cancel := context.WithCancel(context.Background())
	return &fakeClient{ctx: ctx, cancel: cancel, toSrv: make(chan *cafiv1.ClientMessage, 64), toCli: make(chan *cafiv1.ServerMessage, 64)}
}

// The server's view of it.
func (f *fakeClient) Context() context.Context { return f.ctx }
func (f *fakeClient) Send(m *cafiv1.ServerMessage) error {
	select {
	case f.toCli <- m:
		return nil
	case <-f.ctx.Done():
		return f.ctx.Err()
	}
}
func (f *fakeClient) Recv() (*cafiv1.ClientMessage, error) {
	select {
	case m := <-f.toSrv:
		return m, nil
	case <-f.ctx.Done():
		return nil, io.EOF
	}
}

func (f *fakeClient) say(m *cafiv1.ClientMessage) { f.toSrv <- m }

// next returns the next request of the relay, skipping heartbeats.
func (f *fakeClient) next(t *testing.T) *cafiv1.ServerMessage {
	t.Helper()
	for {
		select {
		case m := <-f.toCli:
			if m.GetHeartbeat() != nil {
				continue
			}
			return m
		case <-time.After(5 * time.Second):
			t.Fatal("the relay said nothing")
		}
	}
}

func handshake(codes ...string) *cafiv1.ClientMessage {
	return &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Handshake{Handshake: &cafiv1.Handshake{
		SourceCode: codes[0], SourceCodes: codes, Capabilities: []string{Capability}, MaxConcurrentPulls: 2}}}
}

func chunk(id string, off uint64, data string) *cafiv1.ClientMessage {
	return &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobChunk{BlobChunk: &cafiv1.BlobChunk{RequestId: id, Offset: off, Data: []byte(data)}}}
}

func end(id string, total int, hash string) *cafiv1.ClientMessage {
	return &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobEnd{BlobEnd: &cafiv1.BlobEnd{RequestId: id, TotalSize: uint64(total), Blake3: hash}}}
}

func blobError(id string, code cafiv1.PullErrorCode) *cafiv1.ClientMessage {
	return &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_BlobError{BlobError: &cafiv1.BlobError{RequestId: id, Code: code}}}
}

// attach runs Attach for the fake client and waits until the source is held.
func attach(t *testing.T, r *Relay, granted map[string]int, c *fakeClient, hs *cafiv1.ClientMessage, sourceID int) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	c.say(hs)
	go func() { done <- r.Attach(c.ctx, c, granted) }()
	for range 500 {
		if ok, _ := r.Available(t.Context(), Target{SourceID: sourceID}); ok {
			return done
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("never attached")
	return nil
}

func testRelay() *Relay {
	return NewRelay(Options{TempDir: "", MaxBytes: 1 << 20, Stall: 300 * time.Millisecond, Timeout: 5 * time.Second, Heartbeat: 20 * time.Millisecond, Silence: time.Second})
}

func target(content string) Target {
	return Target{SourceID: 1, Path: "docs/a.txt", Blake3: sum(content), Size: int64(len(content))}
}

type opened struct {
	rc  io.ReadSeekCloser
	err error
}

func open(r *Relay, ctx context.Context, tg Target) <-chan opened {
	ch := make(chan opened, 1)
	go func() { rc, err := r.Open(ctx, tg); ch <- opened{rc, err} }()
	return ch
}

func wait(t *testing.T, ch <-chan opened) opened {
	t.Helper()
	select {
	case o := <-ch:
		return o
	case <-time.After(5 * time.Second):
		t.Fatal("Open never returned")
	}
	return opened{}
}

func TestOpenReleasesOnlyVerifiedBytesOfTheExactTarget(t *testing.T) {
	r := testRelay()
	c := newFakeClient()
	defer c.cancel()
	attach(t, r, map[string]int{"home": 1}, c, handshake("home"), 1)

	content := "hello, original world"
	run := func(tg Target, answer func(id string)) opened {
		ch := open(r, t.Context(), tg)
		req := c.next(t).GetPullRequest()
		if req == nil || !req.GetDownload() || req.GetSourceCode() != "home" || req.GetPathHint() != tg.Path || req.GetBlake3() != tg.Blake3 || req.GetSize() != uint64(tg.Size) {
			t.Fatalf("request: %v", req)
		}
		answer(req.GetRequestId())
		return wait(t, ch)
	}

	// The ordinary transfer: verified, seekable, private.
	o := run(target(content), func(id string) {
		c.say(chunk(id, 0, content[:5]))
		c.say(chunk(id, 5, content[5:]))
		c.say(end(id, len(content), sum(content)))
	})
	if o.err != nil {
		t.Fatal(o.err)
	}
	if _, err := o.rc.Seek(7, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if b, _ := io.ReadAll(o.rc); string(b) != content[7:] {
		t.Fatalf("read %q", b)
	}
	if r.used != int64(len(content)) {
		t.Fatalf("budget %d while open", r.used)
	}
	_ = o.rc.Close()
	_ = o.rc.Close()
	if r.used != 0 {
		t.Fatalf("budget %d after Close", r.used)
	}

	// A file that changed to different bytes of the same length is never released.
	other := strings.ToUpper(content)
	o = run(target(content), func(id string) {
		c.say(chunk(id, 0, other))
		c.say(end(id, len(other), sum(other)))
	})
	if !errors.Is(o.err, ErrChanged) || o.rc != nil {
		t.Fatalf("changed file: %v %v", o.rc, o.err)
	}
	// So is a client that lies about the hash of what it sent, a short file,
	// an overlong one, and out-of-order chunks.
	for name, answer := range map[string]func(id string){
		"lying end":  func(id string) { c.say(chunk(id, 0, other)); c.say(end(id, len(other), sum(content))) },
		"short":      func(id string) { c.say(chunk(id, 0, content[:5])); c.say(end(id, 5, sum(content[:5]))) },
		"long":       func(id string) { c.say(chunk(id, 0, content+"!")); c.say(end(id, len(content)+1, sum(content+"!"))) },
		"gap":        func(id string) { c.say(chunk(id, 3, content[3:])); c.say(end(id, len(content), sum(content))) },
		"client err": func(id string) { c.say(blobError(id, cafiv1.PullErrorCode_PULL_ERROR_CHANGED)) },
		"missing":    func(id string) { c.say(blobError(id, cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND)) },
	} {
		o = run(target(content), answer)
		if !errors.Is(o.err, ErrChanged) || o.rc != nil {
			t.Errorf("%s: %v %v", name, o.rc, o.err)
		}
		// Whatever the answer, the transfer's CancelPull may follow; nothing else.
		for len(c.toCli) > 0 {
			if m := <-c.toCli; m.GetCancelPull() == nil && m.GetHeartbeat() == nil {
				t.Errorf("%s: unexpected %v", name, m)
			}
		}
	}
	for name, tc := range map[string]struct {
		code cafiv1.PullErrorCode
		want error
	}{"busy": {cafiv1.PullErrorCode_PULL_ERROR_BUSY, ErrBusy}, "too large": {cafiv1.PullErrorCode_PULL_ERROR_TOO_LARGE, ErrRefused}, "denied": {cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED, ErrRefused}} {
		o = run(target(content), func(id string) { c.say(blobError(id, tc.code)) })
		if !errors.Is(o.err, tc.want) {
			t.Errorf("%s: %v", name, o.err)
		}
	}
	if r.used != 0 {
		t.Fatalf("budget leaked: %d", r.used)
	}
}

func TestNoHolderIsEverSubstituted(t *testing.T) {
	r := testRelay()
	c := newFakeClient()
	defer c.cancel()
	// The client holds source 2 only; the same bytes may exist under source 1.
	attach(t, r, map[string]int{"laptop": 2, "nas": 1}, c, handshake("laptop"), 2)
	if ok, _ := r.Available(t.Context(), Target{SourceID: 1}); ok {
		t.Fatal("source 1 reported available through another source's client")
	}
	if _, err := r.Open(t.Context(), target("x")); !errors.Is(err, ErrOffline) {
		t.Fatalf("got %v", err)
	}
	if len(c.toCli) != 0 {
		for m := range c.toCli {
			if m.GetPullRequest() != nil {
				t.Fatal("a request was sent for a source this client does not hold")
			}
			if len(c.toCli) == 0 {
				break
			}
		}
	}
	// A handshake naming a source the token does not grant attaches nothing.
	c2 := newFakeClient()
	defer c2.cancel()
	c2.say(handshake("secret"))
	if err := r.Attach(c2.ctx, c2, map[string]int{"laptop": 2}); err == nil {
		t.Fatal("attached a source the token does not grant")
	}
	// A client that opted out is not attached.
	c3 := newFakeClient()
	defer c3.cancel()
	c3.say(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Handshake{Handshake: &cafiv1.Handshake{SourceCode: "laptop", Capabilities: []string{Capability}}}})
	if err := r.Attach(c3.ctx, c3, map[string]int{"laptop": 2}); err == nil {
		t.Fatal("attached a client serving no downloads")
	}
}

func TestOpenBoundsCancellationsAndLoss(t *testing.T) {
	r := testRelay()
	c := newFakeClient()
	defer c.cancel()
	done := attach(t, r, map[string]int{"home": 1}, c, handshake("home"), 1)

	// The caller gives up: the client is told to stop, nothing is retained.
	ctx, cancel := context.WithCancel(t.Context())
	ch := open(r, ctx, target("abc"))
	req := c.next(t).GetPullRequest()
	cancel()
	if o := wait(t, ch); !errors.Is(o.err, context.Canceled) {
		t.Fatalf("cancelled: %v", o.err)
	}
	if m := c.next(t).GetCancelPull(); m.GetRequestId() != req.GetRequestId() {
		t.Fatalf("no CancelPull for %s: %v", req.GetRequestId(), m)
	}

	// A client that goes quiet mid-transfer.
	ch = open(r, t.Context(), target("abc"))
	req = c.next(t).GetPullRequest()
	c.say(chunk(req.GetRequestId(), 0, "a"))
	if o := wait(t, ch); !errors.Is(o.err, ErrTimeout) {
		t.Fatalf("stalled: %v", o.err)
	}
	// The stalled transfer told the client to stop before it returned: take that
	// message off the queue so the next reads are the requests below.
	if m := c.next(t).GetCancelPull(); m.GetRequestId() != req.GetRequestId() {
		t.Fatalf("no CancelPull for the stalled %s: %v", req.GetRequestId(), m)
	}

	// Concurrency: two at once, the third is refused at once. A request reaching the
	// client means its transfer holds its slot.
	var pend []<-chan opened
	for range 2 {
		pend = append(pend, open(r, t.Context(), target("abc")))
		if c.next(t).GetPullRequest() == nil {
			t.Fatal("the client was not sent a request")
		}
	}
	if _, err := r.Open(t.Context(), target("abc")); !errors.Is(err, ErrBusy) {
		t.Fatalf("third download: %v", err)
	}
	// The client disappears: everything running ends as offline.
	c.cancel()
	for _, p := range pend {
		if o := wait(t, p); !errors.Is(o.err, ErrOffline) {
			t.Fatalf("lost client: %v", o.err)
		}
	}
	<-done //nolint:errcheck // only waits for the attachment to end
	if r.used != 0 {
		t.Fatalf("budget leaked: %d", r.used)
	}
	if _, err := r.Open(t.Context(), target("abc")); !errors.Is(err, ErrOffline) {
		t.Fatalf("after detach: %v", err)
	}
}

func TestBudgetAndTimeoutAreBounded(t *testing.T) {
	r := NewRelay(Options{MaxBytes: 10, Stall: time.Minute, Timeout: 100 * time.Millisecond, Heartbeat: time.Hour, Silence: time.Hour})
	c := newFakeClient()
	defer c.cancel()
	attach(t, r, map[string]int{"home": 1}, c, handshake("home"), 1)
	big := Target{SourceID: 1, Path: "x", Blake3: sum("x"), Size: 11}
	if _, err := r.Open(t.Context(), big); !errors.Is(err, ErrBusy) {
		t.Fatalf("file above the budget: %v", err)
	}
	if _, err := r.Open(t.Context(), Target{SourceID: 1, Path: "x", Blake3: "nothex", Size: 1}); !errors.Is(err, ErrChanged) {
		t.Fatalf("malformed target: %v", err)
	}
	ch := open(r, t.Context(), Target{SourceID: 1, Path: "x", Blake3: sum("x"), Size: 1})
	c.next(t)
	if o := wait(t, ch); !errors.Is(o.err, ErrTimeout) {
		t.Fatalf("whole-download timeout: %v", o.err)
	}
}

func TestANewerAttachmentReplacesTheOlder(t *testing.T) {
	r := testRelay()
	old := newFakeClient()
	defer old.cancel()
	oldDone := attach(t, r, map[string]int{"home": 1}, old, handshake("home"), 1)
	ch := open(r, t.Context(), target("abc"))
	old.next(t)

	fresh := newFakeClient()
	defer fresh.cancel()
	attach(t, r, map[string]int{"home": 1}, fresh, handshake("home"), 1)
	if o := wait(t, ch); !errors.Is(o.err, ErrOffline) {
		t.Fatalf("download of the replaced client: %v", o.err)
	}
	select {
	case <-oldDone: //nolint:errcheck // only waits for the attachment to end
	case <-time.After(5 * time.Second):
		t.Fatal("the replaced attachment was not ended")
	}
	var stopped bool
	for len(old.toCli) > 0 {
		stopped = stopped || (<-old.toCli).GetStop() != nil
	}
	if !stopped {
		t.Fatal("the replaced client was not told to stop")
	}
	// The newer one serves.
	ch = open(r, t.Context(), target("abc"))
	req := fresh.next(t).GetPullRequest()
	fresh.say(chunk(req.GetRequestId(), 0, "abc"))
	fresh.say(end(req.GetRequestId(), 3, sum("abc")))
	if o := wait(t, ch); o.err != nil {
		t.Fatal(o.err)
	} else {
		_ = o.rc.Close()
	}
}

func TestSilentClientIsDroppedAndHeartbeatsKeepItAlive(t *testing.T) {
	r := NewRelay(Options{Heartbeat: 10 * time.Millisecond, Silence: 150 * time.Millisecond})
	quiet := newFakeClient()
	defer quiet.cancel()
	done := attach(t, r, map[string]int{"home": 1}, quiet, handshake("home"), 1)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a silent client was dropped without an error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a silent client stays attached")
	}
	if ok, _ := r.Available(t.Context(), Target{SourceID: 1}); ok {
		t.Fatal("still available after the drop")
	}

	alive := newFakeClient()
	defer alive.cancel()
	done = attach(t, r, map[string]int{"home": 1}, alive, handshake("home"), 1)
	var mu sync.Mutex
	stop := false
	go func() {
		for {
			mu.Lock()
			s := stop
			mu.Unlock()
			if s {
				return
			}
			alive.say(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}})
			time.Sleep(20 * time.Millisecond)
		}
	}()
	select {
	case err := <-done:
		t.Fatalf("a live client was dropped: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	mu.Lock()
	stop = true
	mu.Unlock()
}
