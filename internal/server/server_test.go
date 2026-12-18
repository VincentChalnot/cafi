package server

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/auth"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/indexer"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/testdb"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// recordingScheduler records the sources the server asked to refresh.
type recordingScheduler struct {
	mu  sync.Mutex
	ids []int
}

func (r *recordingScheduler) Schedule(id int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ids = append(r.ids, id)
}

func (r *recordingScheduler) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.ids)
}

func TestSyncFlow(t *testing.T) {
	ctx := context.Background()
	scheduled := &recordingScheduler{}
	// testdb skips in short mode and uses DATABASE_URL when set, otherwise a
	// throwaway container.
	pool := testdb.Pool(t)
	database := db.New(pool)
	if err := database.RunMigrations(ctx); err != nil {
		t.Fatalf("Failed to run migrations: %v", err)
	}
	// Create test user, source, and a machine token in the cafi_<id>_<secret>
	// wire format. The hash is of the secret alone.
	secret, hash, err := auth.GenerateSecret()
	if err != nil {
		t.Fatalf("Failed to generate token: %v", err)
	}

	userID, err := database.CreateUser(ctx, "test-user")
	if err != nil {
		t.Fatalf("Failed to create user: %v", err)
	}

	sourceID, err := database.CreateSource(ctx, userID, "test-source", 0, nil)
	if err != nil {
		t.Fatalf("Failed to create source: %v", err)
	}

	tokenID, err := database.CreateToken(ctx, userID, "test-token", hash, "9999-12-31T23:59:59Z")
	if err != nil {
		t.Fatalf("Failed to create token: %v", err)
	}
	testToken := auth.FormatToken(tokenID, secret)

	if err := database.AddTokenSources(ctx, tokenID, []int{sourceID}); err != nil {
		t.Fatalf("Failed to add token sources: %v", err)
	}

	// Set up auth interceptor and load tokens
	authInt := auth.NewInterceptor(database)
	if err := authInt.LoadTokens(ctx); err != nil {
		t.Fatalf("Failed to load tokens: %v", err)
	}

	// Start gRPC server on a random port
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to listen: %v", err)
	}
	grpcServer := grpc.NewServer(grpc.StreamInterceptor(authInt.StreamInterceptor()))
	indexer := NewIndexerServer(database, false)
	indexer.Folders = scheduled
	indexer.FolderRefreshInterval = time.Nanosecond // refresh on every change
	cafiv1.RegisterIndexerServer(grpcServer, indexer)
	go func() { _ = grpcServer.Serve(lis) }()
	defer grpcServer.Stop()

	// Connect gRPC client with bearer token
	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer func() { _ = conn.Close() }()

	md := metadata.Pairs("authorization", "Bearer "+testToken)
	streamCtx := metadata.NewOutgoingContext(ctx, md)

	client := cafiv1.NewIndexerClient(conn)
	stream, err := client.Sync(streamCtx)
	if err != nil {
		t.Fatalf("Failed to open sync stream: %v", err)
	}

	// Send Handshake
	err = stream.Send(&cafiv1.ClientMessage{
		Message: &cafiv1.ClientMessage_Handshake{
			Handshake: &cafiv1.Handshake{
				ClientVersion: "test-v1.0",
				SourceCode:    "test-source",
			},
		},
	})
	if err != nil {
		t.Fatalf("Failed to send handshake: %v", err)
	}

	// Send UPSERT event
	err = stream.Send(&cafiv1.ClientMessage{
		Message: &cafiv1.ClientMessage_FileEvent{
			FileEvent: &cafiv1.FileEvent{
				Blake3:     "abc123def456",
				Path:       "/test/file.txt",
				Mtime:      1700000000,
				Size:       1024,
				MimeType:   "text/plain",
				EventType:  cafiv1.EventType_EVENT_TYPE_UPSERT,
				SourceCode: "test-source",
			},
		},
	})
	if err != nil {
		t.Fatalf("Failed to send upsert: %v", err)
	}

	// Receive ACK for upsert
	resp, err := stream.Recv()
	if err != nil {
		t.Fatalf("Failed to receive upsert ack: %v", err)
	}
	ack := resp.GetEventAck()
	if ack == nil {
		t.Fatal("Expected EventAck, got something else")
	}
	// A long session refreshes the folders while it runs: the source was
	// scheduled before the event was acknowledged, not only at the end.
	if scheduled.calls() != 1 {
		t.Fatalf("folders scheduled %d times after the first event, want 1", scheduled.calls())
	}
	// The ACK promises that the staleness of the folders is already durable.
	var stale bool
	if err := pool.QueryRow(ctx, `SELECT index_generation <> folders_generation FROM sources WHERE id = $1`, sourceID).Scan(&stale); err != nil || !stale {
		t.Fatalf("an acknowledged path left the folders marked fresh: %v %v", stale, err)
	}
	if ack.Blake3 != "abc123def456" || ack.Path != "/test/file.txt" || ack.SourceCode != "test-source" {
		t.Fatalf("Unexpected ack: %+v", ack)
	}

	// Send DELETED event
	err = stream.Send(&cafiv1.ClientMessage{
		Message: &cafiv1.ClientMessage_FileEvent{
			FileEvent: &cafiv1.FileEvent{
				Path:       "/test/file.txt",
				EventType:  cafiv1.EventType_EVENT_TYPE_DELETED,
				SourceCode: "test-source",
			},
		},
	})
	if err != nil {
		t.Fatalf("Failed to send delete: %v", err)
	}

	// Receive ACK for delete
	resp, err = stream.Recv()
	if err != nil {
		t.Fatalf("Failed to receive delete ack: %v", err)
	}
	ack = resp.GetEventAck()
	if ack == nil {
		t.Fatal("Expected EventAck for delete")
	}

	// Verify database state: file should be soft-deleted, so QueryFilePaths returns empty
	rows, err := database.QueryFilePaths(ctx, []int{sourceID}, "")
	if err != nil {
		t.Fatalf("Failed to query file paths: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("Expected 0 active file paths, got %d", len(rows))
	}

	// Send EndOfQueue
	err = stream.Send(&cafiv1.ClientMessage{
		Message: &cafiv1.ClientMessage_EndOfQueue{
			EndOfQueue: &cafiv1.EndOfQueue{},
		},
	})
	if err != nil {
		t.Fatalf("Failed to send EndOfQueue: %v", err)
	}

	// Receive Stop
	resp, err = stream.Recv()
	if err != nil {
		t.Fatalf("Failed to receive Stop: %v", err)
	}
	if resp.GetStop() == nil {
		t.Fatalf("Expected Stop message, got: %v", resp)
	}

	// Close stream
	_ = stream.CloseSend()
}

type beatStream struct {
	grpc.ServerStream
	mu    sync.Mutex
	beats int
	fail  error
}

func (b *beatStream) Send(m *cafiv1.ServerMessage) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m.GetHeartbeat() != nil {
		b.beats++
	}
	return b.fail
}

func (b *beatStream) Recv() (*cafiv1.ClientMessage, error) { return nil, errors.New("not used") }

func (b *beatStream) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.beats
}

type blockingRefresher struct {
	recordingScheduler
	release chan struct{}
}

func (b *blockingRefresher) Refresh(ctx context.Context, _ int) error {
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// A long folder rebuild before the pull phase must not look like a dead server.
func TestFolderRefreshSendsHeartbeats(t *testing.T) {
	old := indexer.HeartbeatInterval
	indexer.HeartbeatInterval = 5 * time.Millisecond
	defer func() { indexer.HeartbeatInterval = old }()
	r := &blockingRefresher{release: make(chan struct{})}
	s := &IndexerServer{Folders: r}
	st := &beatStream{}
	done := make(chan error, 1)
	go func() { done <- s.refreshFolders(t.Context(), st, map[int]bool{1: true}) }()
	deadline := time.After(5 * time.Second)
	for st.count() < 3 {
		select {
		case <-deadline:
			t.Fatalf("only %d heartbeats while refreshing", st.count())
		case err := <-done:
			t.Fatalf("returned before the refresh: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	close(r.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A client that is gone ends the wait instead of leaving the refresh attached.
func TestFolderRefreshStopsWhenTheClientIsGone(t *testing.T) {
	old := indexer.HeartbeatInterval
	indexer.HeartbeatInterval = time.Millisecond
	defer func() { indexer.HeartbeatInterval = old }()
	r := &blockingRefresher{release: make(chan struct{})}
	gone := errors.New("gone")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := &IndexerServer{Folders: r}
	done := make(chan error, 1)
	go func() { done <- s.refreshFolders(ctx, &beatStream{fail: gone}, map[int]bool{1: true}) }()
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	if err := <-done; !errors.Is(err, gone) {
		t.Fatalf("got %v", err)
	}
}

// The sync log is read by operators, not by the owner of the files: a rejected
// event is logged, and told to the client, without its path or the database's
// text (which quotes the row), unless verbose mode asks for them.
func TestRejectedEventsDoNotLogPaths(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)
	secret := "Taxes 2024/ma-maladie.pdf"
	dbErr := &pgconn.PgError{Code: "23505", Detail: "Key (folder, filename)=(" + secret + ") already exists."}
	fe := &cafiv1.FileEvent{Path: secret, EventType: cafiv1.EventType_EVENT_TYPE_UPSERT}
	for _, verbose := range []bool{false, true} {
		buf.Reset()
		s := &IndexerServer{Verbose: verbose}
		st := &captureStream{}
		if err := s.rejectEvent(st, "upsert", 7, fe, dbErr); err != nil {
			t.Fatal(err)
		}
		if msg := st.last.GetSyncError().GetMessage(); strings.Contains(msg, "Taxes") || !strings.Contains(msg, "23505") || st.last.GetSyncError().GetFatal() {
			t.Errorf("message to the client: %q", msg)
		}
		if got := strings.Contains(buf.String(), "Taxes"); got != verbose {
			t.Errorf("verbose=%v: path in the log = %v: %s", verbose, got, buf.String())
		}
		if !strings.Contains(buf.String(), "source 7") {
			t.Errorf("the log says nothing useful: %s", buf.String())
		}
	}
}

type captureStream struct {
	beatStream
	last *cafiv1.ServerMessage
}

func (c *captureStream) Send(m *cafiv1.ServerMessage) error { c.last = m; return nil }
