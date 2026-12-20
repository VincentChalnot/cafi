package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/download"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"google.golang.org/grpc"
)

// The client's presence capability is the relay's.
func TestPresenceCapabilityMatchesTheRelays(t *testing.T) {
	if presenceCapability != download.PresenceCapability {
		t.Fatalf("client %q, relay %q", presenceCapability, download.PresenceCapability)
	}
}

// recordingStream shows what the client said on an Attach stream.
type recordingStream struct {
	cafiv1.Indexer_AttachServer
	mu   sync.Mutex
	msgs []*cafiv1.ClientMessage
}

func (r *recordingStream) Recv() (*cafiv1.ClientMessage, error) {
	m, err := r.Indexer_AttachServer.Recv()
	if err == nil {
		r.mu.Lock()
		r.msgs = append(r.msgs, m)
		r.mu.Unlock()
	}
	return m, err
}

func (r *recordingStream) said() []*cafiv1.ClientMessage {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*cafiv1.ClientMessage(nil), r.msgs...)
}

// recordingRelayServer is startRelayServer with the stream recorded.
type recordingRelayServer struct {
	cafiv1.UnimplementedIndexerServer
	relay   *download.Relay
	granted map[string]int

	mu      sync.Mutex
	streams []*recordingStream
}

func (s *recordingRelayServer) Attach(stream cafiv1.Indexer_AttachServer) error {
	rec := &recordingStream{Indexer_AttachServer: stream}
	s.mu.Lock()
	s.streams = append(s.streams, rec)
	s.mu.Unlock()
	return s.relay.Attach(stream.Context(), rec, s.granted)
}

func (s *recordingRelayServer) last() *recordingStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.streams) == 0 {
		return nil
	}
	return s.streams[len(s.streams)-1]
}

func serveIndexerOn(t *testing.T, addr string, srv cafiv1.IndexerServer) (string, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	cafiv1.RegisterIndexerServer(g, srv)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	return lis.Addr().String(), g.Stop
}

func serveIndexer(t *testing.T, srv cafiv1.IndexerServer) (string, func()) {
	t.Helper()
	return serveIndexerOn(t, "127.0.0.1:0", srv)
}

func serveRecording(t *testing.T, relay *download.Relay) (*recordingRelayServer, string, func()) {
	t.Helper()
	rs := &recordingRelayServer{relay: relay, granted: map[string]int{"home": 1, "other": 2}}
	addr, stop := serveIndexer(t, rs)
	return rs, addr, stop
}

// presenceMode sets the daemon options the way `--max-downloads 0 --presence` does, and quick reconnections.
func presenceMode(t *testing.T, downloads int, presence bool) {
	t.Helper()
	was, backMin, backMax, beat, silence := downloadOptions, attachBackoffMin, attachBackoffMax, attachHeartbeat, attachSilence
	t.Cleanup(func() {
		downloadOptions, attachBackoffMin, attachBackoffMax, attachHeartbeat, attachSilence = was, backMin, backMax, beat, silence
	})
	downloadOptions.MaxConcurrent, downloadOptions.Presence = downloads, presence
	attachBackoffMin, attachBackoffMax, attachHeartbeat, attachSilence = 20*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond, time.Second
}

func startDaemonAttachment(t *testing.T) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { _ = keepAttached(ctx, false); close(done) }()
	return func() { cancel(); <-done }
}

// With --max-downloads 0 --presence the daemon attaches, announces the presence capability alone, shows its source as
// online, and nothing makes an original of it available or downloadable; ending it takes the source offline.
func TestPresenceOnlyAttachmentIsOnlineAndServesNothing(t *testing.T) {
	presenceMode(t, 0, true)
	root := filepath.Join(t.TempDir(), "home")
	content := strings.Repeat("an original that must stay home ", 100)
	writeTree(t, root, "docs/a.txt")
	if err := os.WriteFile(filepath.Join(root, "docs/a.txt"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	relay := relayForTests()
	rs, addr, _ := serveRecording(t, relay)
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), addr, "tok")
	runCLI(t, sourceAddCmd(), "home", root)

	stop := startDaemonAttachment(t)
	waitOnline(t, relay, 1, true)
	if relay.Online(2) {
		t.Error("a source of the token the client does not have is online")
	}
	if waitAvailableNow(t, relay, 1) {
		t.Fatal("a presence attachment made the source downloadable")
	}
	if _, err := relay.Open(t.Context(), targetOf(1, "docs/a.txt", content)); err == nil {
		t.Fatal("an original was opened through a presence attachment")
	}
	// The handshake announced the presence capability alone, with no slot and no limit; then heartbeats only.
	first := rs.last().said()[0].GetHandshake()
	if first == nil || len(first.GetCapabilities()) != 1 || first.GetCapabilities()[0] != download.PresenceCapability || first.GetMaxConcurrentPulls() != 0 || first.GetMaxBlobSize() != 0 {
		t.Fatalf("handshake: %v", first)
	}
	waitFor(t, "heartbeats", func() bool { return len(rs.last().said()) >= 3 })
	for _, m := range rs.last().said()[1:] {
		if m.GetHeartbeat() == nil {
			t.Fatalf("a presence attachment sent %v", m)
		}
	}

	stop()
	waitOnline(t, relay, 1, false)
}

func waitAvailableNow(t *testing.T, r *download.Relay, id int) bool {
	t.Helper()
	ok, err := r.Available(t.Context(), download.Target{SourceID: id})
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func waitOnline(t *testing.T, r *download.Relay, id int, want bool) {
	t.Helper()
	waitFor(t, "online state", func() bool { return r.Online(id) == want })
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s never happened", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A server that asks a presence attachment for a file anyway (a wrong or hostile one) gets a refusal, never bytes, and
// the attachment goes on.
type askingServer struct {
	cafiv1.UnimplementedIndexerServer
	granted map[string]int
	asked   chan []*cafiv1.ClientMessage
}

func (s *askingServer) Attach(stream cafiv1.Indexer_AttachServer) error {
	if _, err := stream.Recv(); err != nil { // the handshake
		return err
	}
	requests := []*cafiv1.ServerMessage{
		{Message: &cafiv1.ServerMessage_PullRequest{PullRequest: &cafiv1.PullRequest{
			RequestId: "d1", SourceCode: "home", PathHint: "docs/a.txt", Download: true, Size: 10, Chunked: true, GroupLog2: 10}}},
		{Message: &cafiv1.ServerMessage_PullRequest{PullRequest: &cafiv1.PullRequest{
			RequestId: "p1", SourceCode: "home", PathHint: "docs/a.txt", Size: 10}}},
		{Message: &cafiv1.ServerMessage_ReadRange{ReadRange: &cafiv1.ReadRange{RequestId: "d1", Offset: 0, Length: 1024}}},
		{Message: &cafiv1.ServerMessage_CloseTransfer{CloseTransfer: &cafiv1.CloseTransfer{RequestId: "d1"}}},
		{Message: &cafiv1.ServerMessage_CancelPull{CancelPull: &cafiv1.CancelPull{RequestId: "p1"}}},
	}
	for _, m := range requests {
		if err := stream.Send(m); err != nil {
			return err
		}
	}
	var got []*cafiv1.ClientMessage
	deadline := time.After(10 * time.Second)
	msgs := make(chan *cafiv1.ClientMessage)
	go func() {
		for {
			m, err := stream.Recv()
			if err != nil {
				close(msgs)
				return
			}
			msgs <- m
		}
	}()
	for refused := 0; refused < 2; {
		select {
		case m, ok := <-msgs:
			if !ok {
				s.asked <- got
				return nil
			}
			if m.GetHeartbeat() != nil {
				continue
			}
			got = append(got, m)
			if m.GetBlobError() != nil {
				refused++
			}
		case <-deadline:
			s.asked <- got
			return nil
		}
	}
	s.asked <- got
	<-stream.Context().Done()
	return nil
}

func TestPresenceAttachmentRefusesAnyRequestForAFile(t *testing.T) {
	presenceMode(t, 0, true)
	root := filepath.Join(t.TempDir(), "home")
	writeTree(t, root, "docs/a.txt")
	content := "must never leave"
	if err := os.WriteFile(filepath.Join(root, "docs/a.txt"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := &askingServer{granted: map[string]int{"home": 1}, asked: make(chan []*cafiv1.ClientMessage, 1)}
	addr, _ := serveIndexer(t, srv)
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), addr, "tok")
	runCLI(t, sourceAddCmd(), "home", root)
	stop := startDaemonAttachment(t)
	defer stop()

	var got []*cafiv1.ClientMessage
	select {
	case got = <-srv.asked:
	case <-time.After(15 * time.Second):
		t.Fatal("the server never heard back")
	}
	refused := map[string]cafiv1.PullErrorCode{}
	for _, m := range got {
		switch {
		case m.GetBlobError() != nil:
			refused[m.GetBlobError().GetRequestId()] = m.GetBlobError().GetCode()
		default:
			t.Fatalf("a presence attachment answered a request for a file with %v", m)
		}
	}
	for _, id := range []string{"d1", "p1"} {
		if refused[id] != cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED {
			t.Errorf("request %s: %v", id, refused[id])
		}
	}
}

// Presence survives the loss of the server: the client reconnects by itself and the source is online again.
func TestPresenceReconnectsAfterTheServerIsLost(t *testing.T) {
	presenceMode(t, 0, true)
	root := filepath.Join(t.TempDir(), "home")
	writeTree(t, root, "docs/a.txt")
	relay := relayForTests()
	_, addr, stopServer := serveRecording(t, relay)
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), addr, "tok")
	runCLI(t, sourceAddCmd(), "home", root)
	stop := startDaemonAttachment(t)
	defer stop()
	waitOnline(t, relay, 1, true)

	stopServer() // the connection drops
	waitOnline(t, relay, 1, false)

	serveIndexerOn(t, addr, &recordingRelayServer{relay: relay, granted: map[string]int{"home": 1}})
	waitOnline(t, relay, 1, true)
}

// The ordinary attachment is untouched: with downloads enabled, --presence or not, the client serves downloads as before.
func TestOrdinaryAttachmentStillServesDownloadsWithOrWithoutPresenceFlag(t *testing.T) {
	for _, flag := range []bool{false, true} {
		t.Run(map[bool]string{false: "no flag", true: "with --presence"}[flag], func(t *testing.T) {
			presenceMode(t, 2, flag)
			root := filepath.Join(t.TempDir(), "home")
			content := strings.Repeat("served as ever ", 400)
			writeTree(t, root, "docs/a.txt")
			if err := os.WriteFile(filepath.Join(root, "docs/a.txt"), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
			relay := relayForTests()
			rs, addr, _ := serveRecording(t, relay)
			useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), addr, "tok")
			runCLI(t, sourceAddCmd(), "home", root)
			stop := startDaemonAttachment(t)
			defer stop()
			waitAvailable(t, relay, 1, true)
			if !relay.Online(1) {
				t.Fatal("a downloading client is not online")
			}
			hs := rs.last().said()[0].GetHandshake()
			for _, c := range hs.GetCapabilities() {
				if c == download.PresenceCapability {
					t.Fatalf("a downloading client announced presence: %v", hs.GetCapabilities())
				}
			}
			rc, err := relay.Open(t.Context(), targetOf(1, "docs/a.txt", content))
			if err != nil || read(t, rc) != content {
				t.Fatalf("download: %v", err)
			}
		})
	}
}

// Without --presence and without downloads there is nothing to attach for: the daemon refuses to start when it has no schedule either.
func TestDaemonWithoutDownloadsOrPresenceHasNothingToDo(t *testing.T) {
	presenceMode(t, 0, false)
	cmd := daemonCmd()
	cmd.SetArgs([]string{"--max-downloads", "0"})
	cmd.SetOut(os.Stderr)
	cmd.SetErr(os.Stderr)
	err := cmd.Execute()
	if err == nil || !strings.Contains(err.Error(), "nothing to do") {
		t.Fatalf("daemon --max-downloads 0: %v", err)
	}
}
