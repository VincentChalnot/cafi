package main

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/auth"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/download"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/server"
	"github.com/VincentChalnot/cafi/internal/testdb"
	"google.golang.org/grpc"
)

// relayServer is the server side of Attach without a database: the real
// relay behind a real gRPC stream.
type relayServer struct {
	cafiv1.UnimplementedIndexerServer
	relay    *download.Relay
	granted  map[string]int
	attached atomic.Int32
}

func (s *relayServer) Attach(stream cafiv1.Indexer_AttachServer) error {
	s.attached.Add(1)
	return s.relay.Attach(stream.Context(), stream, s.granted)
}

func startRelayServer(t *testing.T, addr string, relay *download.Relay) (*relayServer, string, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	rs := &relayServer{relay: relay, granted: map[string]int{"home": 1, "other": 2}}
	srv := grpc.NewServer()
	cafiv1.RegisterIndexerServer(srv, rs)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return rs, lis.Addr().String(), srv.Stop
}

func relayForTests() *download.Relay {
	return download.NewRelay(download.Options{MaxBytes: 1 << 20, Stall: 5 * time.Second, Timeout: 20 * time.Second})
}

func waitAvailable(t *testing.T, r *download.Relay, id int, want bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if ok, _ := r.Available(t.Context(), download.Target{SourceID: id}); ok == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("source %d availability never became %v", id, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func targetOf(id int, path, content string) download.Target {
	return download.Target{SourceID: id, Path: path, Blake3: b3(content), Size: int64(len(content))}
}

func read(t *testing.T, rc interface {
	Read([]byte) (int, error)
	Close() error
}) string {
	t.Helper()
	defer rc.Close()
	var sb strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := rc.Read(buf)
		sb.Write(buf[:n])
		if err != nil {
			return sb.String()
		}
	}
}

// The daemon, the real relay and a real stream: only the exact file the index
// describes is ever released, and never through another holder.
func TestDaemonServesExactOriginalsOnly(t *testing.T) {
	root, outside := filepath.Join(t.TempDir(), "home"), t.TempDir()
	content := strings.Repeat("the original ", 5000)
	same := strings.Repeat("a replacement", 5000) // same length, other bytes
	if len(content) != len(same) {
		t.Fatal("fixture lengths differ")
	}
	writeTree(t, root, "docs/a.txt", "docs/gone.txt")
	for p, c := range map[string]string{"docs/a.txt": content, "docs/swapped.txt": content, "docs/gone.txt": content} {
		if err := os.WriteFile(filepath.Join(root, p), []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "docs/swapped.txt"), []byte(same), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "secret"), filepath.Join(root, "docs", "link.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "docs/gone.txt")); err != nil {
		t.Fatal(err)
	}

	relay := relayForTests()
	_, addr, _ := startRelayServer(t, "127.0.0.1:0", relay)
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), addr, "tok")
	runCLI(t, sourceAddCmd(), "home", root)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { _ = keepAttached(ctx, false); close(done) }()
	defer func() { cancel(); <-done }()
	waitAvailable(t, relay, 1, true)

	// The exact file.
	rc, err := relay.Open(t.Context(), targetOf(1, "docs/a.txt", content))
	if err != nil || read(t, rc) != content {
		t.Fatalf("exact file: %v", err)
	}
	// Same size, other bytes: the indexed identity is not that file any more.
	for name, tg := range map[string]download.Target{
		"replaced, same length":    targetOf(1, "docs/swapped.txt", content),
		"deleted":                  targetOf(1, "docs/gone.txt", content),
		"a link out of the source": targetOf(1, "docs/link.txt", content),
		"wrong size":               {SourceID: 1, Path: "docs/a.txt", Blake3: b3(content), Size: int64(len(content)) - 1},
		"wrong digest":             targetOf(1, "docs/a.txt", content+"x"),
		"traversal":                targetOf(1, "../"+filepath.Base(outside)+"/secret", content),
		"absolute":                 targetOf(1, filepath.Join(outside, "secret"), content),
	} {
		rc, err := relay.Open(t.Context(), tg)
		if !errors.Is(err, download.ErrChanged) || rc != nil {
			t.Errorf("%s: %v %v", name, rc, err)
		}
	}
	// Another source, which has the same bytes elsewhere, is never a substitute.
	if _, err := relay.Open(t.Context(), targetOf(2, "docs/a.txt", content)); !errors.Is(err, download.ErrOffline) {
		t.Fatalf("a source this client does not hold: %v", err)
	}
	// The files are still served after the refusals.
	rc, err = relay.Open(t.Context(), targetOf(1, "docs/a.txt", content))
	if err != nil || read(t, rc) != content {
		t.Fatalf("after refusals: %v", err)
	}
}

// Cancelling stops the client reading, and frees the slot at once; the server
// keeps nothing.
func TestDaemonStopsReadingWhenTheCallerCancels(t *testing.T) {
	root := filepath.Join(t.TempDir(), "home")
	content := strings.Repeat("0123456789", 100_000)
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "big.bin"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	relay := download.NewRelay(download.Options{PerSession: 1, MaxBytes: 4 << 20, Stall: 5 * time.Second})
	_, addr, _ := startRelayServer(t, "127.0.0.1:0", relay)
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), addr, "tok")
	runCLI(t, sourceAddCmd(), "home", root)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { _ = keepAttached(ctx, false); close(done) }()
	defer func() { cancel(); <-done }()
	waitAvailable(t, relay, 1, true)

	// Hold the transfer after the file is open, so the cancellation lands inside it.
	opened, release := make(chan struct{}), make(chan struct{})
	pullAfterOpen = func() { close(opened); <-release }
	defer func() { pullAfterOpen = nil }()
	callCtx, callCancel := context.WithCancel(t.Context())
	res := make(chan error, 1)
	go func() { _, err := relay.Open(callCtx, targetOf(1, "big.bin", content)); res <- err }()
	<-opened
	callCancel()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled download: %v", err)
	}
	close(release)
	pullAfterOpen = nil
	// The cancelled transfer frees its client slot (PerSession is 1).
	deadline := time.Now().Add(10 * time.Second)
	for {
		rc, err := relay.Open(t.Context(), targetOf(1, "big.bin", content))
		if err == nil {
			_ = rc.Close()
			return
		}
		if !errors.Is(err, download.ErrBusy) || time.Now().After(deadline) {
			t.Fatalf("after the cancellation: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The daemon comes back by itself when the server goes away and returns, and
// when the server stops talking to it.
func TestDaemonReattaches(t *testing.T) {
	oldMin, oldMax, oldSilence := attachBackoffMin, attachBackoffMax, attachSilence
	attachBackoffMin, attachBackoffMax = 20*time.Millisecond, 100*time.Millisecond
	defer func() { attachBackoffMin, attachBackoffMax, attachSilence = oldMin, oldMax, oldSilence }()
	root := filepath.Join(t.TempDir(), "home")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	relay := relayForTests()
	_, addr, stop := startRelayServer(t, "127.0.0.1:0", relay)
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), addr, "tok")
	runCLI(t, sourceAddCmd(), "home", root)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { _ = keepAttached(ctx, false); close(done) }()
	defer func() { cancel(); <-done }()
	waitAvailable(t, relay, 1, true)

	stop()
	waitAvailable(t, relay, 1, false)
	_, _, _ = startRelayServer(t, addr, relay)
	waitAvailable(t, relay, 1, true)

	// A server that attaches and then says nothing is given up on.
	attachSilence = 150 * time.Millisecond
	mute := &muteServer{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	cafiv1.RegisterIndexerServer(srv, mute)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	db, err := openClientDB()
	if err != nil {
		t.Fatal(err)
	}
	if err := setConfig(db, "server", lis.Addr().String()); err != nil {
		t.Fatal(err)
	}
	db.Close()
	stop2 := make(chan struct{})
	deadline := time.After(10 * time.Second)
	for mute.attached.Load() < 2 {
		select {
		case <-deadline:
			t.Fatalf("a mute server was attached %d time(s): the client never gave up", mute.attached.Load())
		case <-stop2:
		case <-time.After(20 * time.Millisecond):
		}
	}
}

type muteServer struct {
	cafiv1.UnimplementedIndexerServer
	attached atomic.Int32
}

func (m *muteServer) Attach(stream cafiv1.Indexer_AttachServer) error {
	m.attached.Add(1)
	<-stream.Context().Done()
	return nil
}

// A download request never reaches a scan session's pull server, and a pull
// request never the download one: their opt-outs and limits are separate.
func TestDownloadsAndPullsAreSeparateChannels(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, downloads := range []bool{false, true} {
		out := &sent{}
		p := newPullServer([]sourceEntry{{Code: "home", Path: root}}, out.send, 2, 0, false)
		p.downloads = downloads
		p.handle(&cafiv1.PullRequest{RequestId: "wrong", SourceCode: "home", PathHint: "f", Download: !downloads})
		p.wait()
		chunks, end, fail := out.byRequest("wrong")
		if len(chunks) != 0 || end != nil || fail == nil || fail.GetCode() != cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED {
			t.Fatalf("downloads=%v: %d chunks, end %v, error %v", downloads, len(chunks), end, fail)
		}
		p.handle(&cafiv1.PullRequest{RequestId: "right", SourceCode: "home", PathHint: "f", Download: downloads})
		p.wait()
		if _, end, fail := out.byRequest("right"); end == nil || fail != nil {
			t.Fatalf("downloads=%v: end %v error %v", downloads, end, fail)
		}
	}
	// Downloads switched off: the daemon does not even attach.
	cmd := daemonCmd()
	cmd.SetArgs([]string{"--max-downloads", "0"})
	if err := cmd.ExecuteContext(t.Context()); err == nil || !strings.Contains(err.Error(), "nothing to do") {
		t.Fatalf("daemon with no downloads and no schedule: %v", err)
	}
}

// The whole path: the daemon of a client with a token scans on its schedule and
// stays attached, and the original of a file it just indexed downloads through
// the real server (token interceptor, source map, relay) from the exact
// source, path and digest the database holds. No processors are enabled.
func TestDaemonScansAndServesThroughTheRealServer(t *testing.T) {
	ctx := t.Context()
	database := db.New(testdb.Pool(t))
	if err := database.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	userID, _ := database.CreateUser(ctx, "vincent")
	sourceID, err := database.CreateSource(ctx, userID, "home", db.StrategyRemote, nil)
	if err != nil {
		t.Fatal(err)
	}
	secret, hash, _ := auth.GenerateSecret()
	tokenID, err := database.CreateToken(ctx, userID, "t", hash, "9999-12-31T23:59:59Z")
	if err != nil {
		t.Fatal(err)
	}
	if err := database.AddTokenSources(ctx, tokenID, []int{sourceID}); err != nil {
		t.Fatal(err)
	}
	authInt := auth.NewInterceptor(database)
	if err := authInt.LoadTokens(ctx); err != nil {
		t.Fatal(err)
	}
	relay := relayForTests()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.StreamInterceptor(authInt.StreamInterceptor()), grpc.UnaryInterceptor(authInt.UnaryInterceptor()))
	idx := server.NewIndexerServer(database, false)
	idx.Relay = relay
	cafiv1.RegisterIndexerServer(srv, idx)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	root := filepath.Join(t.TempDir(), "home")
	content := "an original that stays on the laptop\n"
	writeTree(t, root, "Documents/a.txt")
	if err := os.WriteFile(filepath.Join(root, "Documents/a.txt"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), lis.Addr().String(), auth.FormatToken(tokenID, secret))
	runCLI(t, sourceAddCmd(), "home", root)

	dctx, cancel := context.WithCancel(ctx)
	cmd := daemonCmd()
	cmd.SetArgs([]string{"--schedule", "6h", "--run-now", "--parallelism", "1"})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	exited := make(chan error, 1)
	go func() { exited <- cmd.ExecuteContext(dctx) }()
	defer func() {
		cancel()
		select {
		case <-exited: //nolint:errcheck // the daemon ends with the context it was given
		case <-time.After(15 * time.Second):
			t.Error("the daemon did not stop")
		}
	}()

	// What the index says, read back the way the HTTP layer will.
	var rows []db.FilePathRow
	deadline := time.Now().Add(20 * time.Second)
	for len(rows) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the scheduled scan never reached the server")
		}
		time.Sleep(50 * time.Millisecond)
		rows, _ = database.QueryFilePaths(ctx, []int{sourceID}, "")
	}
	waitAvailable(t, relay, sourceID, true)
	r := rows[0]
	rc, err := relay.Open(ctx, download.Target{SourceID: r.SourceID, Path: r.Folder + "/" + r.Filename, Blake3: r.Blake3, Size: r.Size})
	if err != nil || read(t, rc) != content {
		t.Fatalf("download of %s/%s: %v", r.Folder, r.Filename, err)
	}
}
