package main

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/scanner"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
)

// recorder is a fake Indexer server: it acknowledges every event and keeps
// them, so tests can assert exactly what a scan sent.
type recorder struct {
	cafiv1.UnimplementedIndexerServer
	mu     sync.Mutex
	events []*cafiv1.FileEvent
	// onEvent, when set, is called with the number of events received since
	// the start, after each one is recorded and before it is acknowledged.
	onEvent  func(n int)
	onDelete func(cafiv1.Indexer_SyncServer) error
	// onEnd, when set, answers the end of the queue instead of the Stop.
	onEnd func(cafiv1.Indexer_SyncServer) error
	total int
}

func (r *recorder) Sync(stream cafiv1.Indexer_SyncServer) error {
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch m := msg.Message.(type) {
		case *cafiv1.ClientMessage_FileEvent:
			fe := m.FileEvent
			r.mu.Lock()
			r.events = append(r.events, fe)
			r.total++
			n, hook := r.total, r.onEvent
			onDelete := r.onDelete
			r.mu.Unlock()
			if hook != nil {
				hook(n)
			}
			if fe.GetEventType() == cafiv1.EventType_EVENT_TYPE_DELETED && onDelete != nil {
				return onDelete(stream)
			}
			if err := stream.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_EventAck{
				EventAck: &cafiv1.EventAck{Blake3: fe.GetBlake3(), Path: fe.GetPath(), SourceCode: fe.GetSourceCode()},
			}}); err != nil {
				return err
			}
		case *cafiv1.ClientMessage_EndOfQueue:
			r.mu.Lock()
			onEnd := r.onEnd
			r.mu.Unlock()
			if onEnd != nil {
				return onEnd(stream)
			}
			return stream.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Stop{Stop: &cafiv1.Stop{}}})
		}
	}
}

func (r *recorder) Ping(context.Context, *cafiv1.PingRequest) (*cafiv1.PingResponse, error) {
	return &cafiv1.PingResponse{}, nil
}

// take returns the events received since the last call.
func (r *recorder) take() []*cafiv1.FileEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	ev := r.events
	r.events = nil
	return ev
}

func startRecorder(t testing.TB) (*recorder, string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	srv := grpc.NewServer()
	cafiv1.RegisterIndexerServer(srv, rec)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return rec, lis.Addr().String()
}

// useMachine points the client at a state database and a server, the way a
// different machine (its own home, its own state file) would be configured.
func useMachine(t testing.TB, statePath, serverAddr, token string) {
	t.Helper()
	t.Setenv("CAFI_DB_URL", statePath)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CAFI_IGNORE_FILE", filepath.Join(t.TempDir(), "no-ignore-file"))
	db, err := openClientDB()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for k, v := range map[string]string{"server": serverAddr, "token": token, "tls": "false"} {
		if err := setConfig(db, k, v); err != nil {
			t.Fatal(err)
		}
	}
}

// runCLI runs a cobra command as the user would.
func runCLI(t testing.TB, cmd *cobra.Command, args ...string) {
	t.Helper()
	cmd.SetArgs(args)
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	if err := cmd.Execute(); err != nil {
		t.Fatalf("%s %v: %v", cmd.Name(), args, err)
	}
}

// scan runs a plain scan (sequential sends: gRPC streams are not safe for
// concurrent Send).
func scan(allowEmpty bool) error {
	return runScan(context.Background(), scanOptions{Parallelism: 1, AllowEmpty: allowEmpty})
}

// copyTree copies a directory tree, preserving file modification times at
// the precision the scanner uses.
func copyTree(t testing.TB, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.WriteFile(target, data, 0o644); err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return os.Chtimes(target, info.ModTime(), info.ModTime())
	})
	if err != nil {
		t.Fatal(err)
	}
}

func copyFile(t testing.TB, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// dumpState returns the scan state of a source as path -> "blake3|mtime|size|sent".
func dumpState(t testing.TB, statePath, source string) map[string]string {
	t.Helper()
	st, err := scanner.OpenStateDB(statePath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	entries, err := st.GetAll(source)
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]string, len(entries))
	for p, e := range entries {
		sent := "pending"
		if e.SentAt != nil {
			sent = "sent"
		}
		h := ""
		if e.Blake3 != nil {
			h = *e.Blake3
		}
		out[p] = fmt.Sprintf("%s|%d|%d|%s", h, e.Mtime, e.Size, sent)
	}
	return out
}

// captureOutput returns what fn wrote to stdout and to the standard logger.
func captureOutput(t testing.TB, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldOut, oldLog := os.Stdout, log.Writer()
	os.Stdout = w
	log.SetOutput(w)
	done := make(chan string)
	go func() {
		b, _ := io.ReadAll(r)
		done <- string(b)
	}()
	defer func() { os.Stdout = oldOut; log.SetOutput(oldLog) }()
	fn()
	os.Stdout = oldOut
	log.SetOutput(oldLog)
	_ = w.Close()
	return <-done
}
