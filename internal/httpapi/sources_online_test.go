package httpapi

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/download"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
)

// attachedClient is the client end of an Attach stream the relay serves for a test.
type attachedClient struct {
	ctx    context.Context
	cancel context.CancelFunc
	toSrv  chan *cafiv1.ClientMessage
	done   chan error
}

func (a *attachedClient) Context() context.Context         { return a.ctx }
func (a *attachedClient) Send(*cafiv1.ServerMessage) error { return nil }
func (a *attachedClient) Recv() (*cafiv1.ClientMessage, error) {
	select {
	case m := <-a.toSrv:
		return m, nil
	case <-a.ctx.Done():
		return nil, io.EOF
	}
}

// attach starts a client of the relay with the given capabilities for the given codes and waits until the relay has registered it.
func attach(t *testing.T, relay *download.Relay, granted map[string]int, wait func() bool, caps []string, pulls uint32, codes ...string) *attachedClient {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	a := &attachedClient{ctx: ctx, cancel: cancel, toSrv: make(chan *cafiv1.ClientMessage, 4), done: make(chan error, 1)}
	a.toSrv <- &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Handshake{Handshake: &cafiv1.Handshake{
		SourceCode: codes[0], SourceCodes: codes, Capabilities: caps, MaxConcurrentPulls: pulls}}}
	go func() { a.done <- relay.Attach(ctx, a, granted) }()
	t.Cleanup(a.cancel)
	waitUntil(t, wait)
	return a
}

func (a *attachedClient) lose(t *testing.T) {
	t.Helper()
	a.cancel()
	select {
	case err := <-a.done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("Attach ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Attach never returned")
	}
}

func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	for range 500 {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition never met")
}

// onlineBySource reads GET /api/v1/sources.
func (e *env) onlineBySource() map[string]bool {
	e.t.Helper()
	r := e.get("/api/v1/sources")
	e.expect(r, 200, "")
	out := map[string]bool{}
	for _, s := range list(r.body["sources"]) {
		m := s.(map[string]any)
		on, ok := m["online"].(bool)
		if !ok {
			e.t.Fatalf("online is not a boolean: %s", r.raw)
		}
		out[m["code"].(string)] = on
	}
	return out
}

func (e *env) availableFile(source int, folder, name string) bool {
	e.t.Helper()
	var id string
	if err := e.d.Pool.QueryRow(context.Background(), `SELECT version_id::text FROM file_paths WHERE source_id = $1 AND folder = $2 AND filename = $3 AND deleted_at IS NULL`, source, folder, name).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	r := e.get("/api/v1/files/" + id + "/availability")
	e.expect(r, 200, "")
	return r.body["available"] == true
}

func TestSourcesOnlineFollowsLiveAttachments(t *testing.T) {
	relay := download.NewRelay(download.Options{Heartbeat: 20 * time.Millisecond, Silence: 5 * time.Second})
	e := newEnv(t, func(c *Config) { c.Downloads = relay })
	granted := map[string]int{"home": e.home, "nas": e.nas}
	has := func(id int) func() bool { return func() bool { return relay.Online(id) } }
	gone := func(id int) func() bool { return func() bool { return !relay.Online(id) } }

	if got := e.onlineBySource(); got["home"] || got["nas"] {
		t.Fatalf("nothing is attached: %v", got)
	}

	// A presence-only client of the nas: that source is online, the other is not, and no original becomes available.
	p := attach(t, relay, granted, has(e.nas), []string{download.PresenceCapability}, 0, "nas")
	if got := e.onlineBySource(); !got["nas"] || got["home"] {
		t.Fatalf("presence on nas only: %v", got)
	}
	if e.availableFile(e.nas, "backup", "invoice-acme-2024.pdf") {
		t.Error("a presence made an original available")
	}
	// The digest's availability lists the sources that can serve it, which presence is not.
	b := e.get("/api/v1/blobs/blobA")
	e.expect(b, 200, "")
	if av := b.body["availability"].(map[string]any); len(list(av["online_sources"])) != 0 {
		t.Errorf("online_sources lists a presence-only source: %v", av)
	}

	// A client serving downloads for home: online too, and its originals are available.
	h := attach(t, relay, granted, has(e.home), []string{download.Capability}, 2, "home")
	if got := e.onlineBySource(); !got["nas"] || !got["home"] {
		t.Fatalf("holder on home: %v", got)
	}
	if !e.availableFile(e.home, "docs/2024", "invoice-acme-2024.pdf") {
		t.Error("the holder's original is not available")
	}
	if e.availableFile(e.nas, "backup", "invoice-acme-2024.pdf") {
		t.Error("the other source's original became available")
	}

	// Connection lost: the flag follows, source by source.
	p.lose(t)
	waitUntil(t, gone(e.nas))
	if got := e.onlineBySource(); got["nas"] || !got["home"] {
		t.Fatalf("after the presence was lost: %v", got)
	}
	h.lose(t)
	waitUntil(t, gone(e.home))
	if got := e.onlineBySource(); got["nas"] || got["home"] {
		t.Fatalf("after everything was lost: %v", got)
	}
}

// Through Local (the wrapper the server uses when it can stage), and with no relay at all.
func TestSourcesOnlineThroughLocalAndWithoutADownloadService(t *testing.T) {
	relay := download.NewRelay(download.Options{Heartbeat: 20 * time.Millisecond, Silence: 5 * time.Second})
	resolve := func(context.Context, int) (string, bool, error) { return "", false, nil }
	e := newEnv(t, func(c *Config) { c.Downloads = download.NewLocal(resolve, nil, relay, 0, 0) })
	attach(t, relay, map[string]int{"nas": e.nas}, func() bool { return relay.Online(e.nas) }, []string{download.PresenceCapability}, 0, "nas")
	if got := e.onlineBySource(); !got["nas"] || got["home"] {
		t.Fatalf("through Local: %v", got)
	}

	none := newEnv(t, nil)
	if got := none.onlineBySource(); got["nas"] || got["home"] {
		t.Fatalf("without a download service: %v", got)
	}
}
