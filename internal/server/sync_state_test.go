package server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/auth"
	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/testdb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

type syncHarness struct {
	t       *testing.T
	db      *db.DB
	srv     *grpc.Server
	client  cafiv1.IndexerClient
	token   string
	user    int
	sources map[string]int
}

// newSyncHarness runs a Sync server over a database holding a user with the given sources and one token for all of them.
func newSyncHarness(t *testing.T, codes ...string) *syncHarness {
	t.Helper()
	ctx := context.Background()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	h := &syncHarness{t: t, db: d, sources: map[string]int{}}
	secret, hash, err := auth.GenerateSecret()
	if err != nil {
		t.Fatal(err)
	}
	if h.user, err = d.CreateUser(ctx, "scanner"); err != nil {
		t.Fatal(err)
	}
	var ids []int
	for _, c := range codes {
		id, err := d.CreateSource(ctx, h.user, c, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		h.sources[c] = id
		ids = append(ids, id)
	}
	tokenID, err := d.CreateToken(ctx, h.user, "t", hash, "9999-12-31T23:59:59Z")
	if err != nil {
		t.Fatal(err)
	}
	if err := d.AddTokenSources(ctx, tokenID, ids); err != nil {
		t.Fatal(err)
	}
	h.token = auth.FormatToken(tokenID, secret)
	interceptor := auth.NewInterceptor(d)
	if err := interceptor.LoadTokens(ctx); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h.srv = grpc.NewServer(grpc.StreamInterceptor(interceptor.StreamInterceptor()))
	indexer := NewIndexerServer(d, false)
	indexer.SyncProgressInterval = time.Nanosecond // write the count at every event
	cafiv1.RegisterIndexerServer(h.srv, indexer)
	go func() { _ = h.srv.Serve(lis) }()
	t.Cleanup(h.srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	h.client = cafiv1.NewIndexerClient(conn)
	return h
}

func (h *syncHarness) open(ctx context.Context, codes ...string) grpc.BidiStreamingClient[cafiv1.ClientMessage, cafiv1.ServerMessage] {
	h.t.Helper()
	stream, err := h.client.Sync(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+h.token))
	if err != nil {
		h.t.Fatal(err)
	}
	if err := stream.Send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Handshake{Handshake: &cafiv1.Handshake{
		ClientVersion: "test", SourceCode: codes[0], SourceCodes: codes}}}); err != nil {
		h.t.Fatal(err)
	}
	return stream
}

// event sends one upsert for a source and waits for its acknowledgement.
func (h *syncHarness) event(stream grpc.BidiStreamingClient[cafiv1.ClientMessage, cafiv1.ServerMessage], code, path string) {
	h.t.Helper()
	if err := stream.Send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_FileEvent{FileEvent: &cafiv1.FileEvent{
		Blake3: "b-" + path, Path: path, Mtime: 1, Size: 1, MimeType: "text/plain", EventType: cafiv1.EventType_EVENT_TYPE_UPSERT, SourceCode: code}}}); err != nil {
		h.t.Fatal(err)
	}
	msg, err := stream.Recv()
	if err != nil || msg.GetEventAck() == nil {
		h.t.Fatalf("ack: %v %v", msg, err)
	}
}

func (h *syncHarness) state(code string) db.SyncState {
	h.t.Helper()
	srcs, err := h.db.ListSourcesWithStats(context.Background(), authz.Compile(h.user, []int{h.sources[code]}, nil, nil, false))
	if err != nil || len(srcs) != 1 {
		h.t.Fatalf("sources: %v %v", srcs, err)
	}
	return srcs[0].Sync
}

// A scan shows as syncing from its handshake, counts the events recorded, and is idle again, with its end time and
// no error, once the client says its queue is over.
func TestSyncSessionIsRecordedOnItsSources(t *testing.T) {
	h := newSyncHarness(t, "home", "nas", "idle")
	ctx := t.Context()
	stream := h.open(ctx, "home", "nas")
	h.event(stream, "home", "/a.txt")
	h.event(stream, "home", "/b.txt")
	h.event(stream, "nas", "/c.txt")
	home, nas, other := h.state("home"), h.state("nas"), h.state("idle")
	if !home.Active || home.StartedAt == nil || home.FinishedAt != nil || *home.FilesReceived != 2 {
		t.Fatalf("home while syncing: %+v", home)
	}
	if !nas.Active || *nas.FilesReceived != 1 {
		t.Fatalf("nas while syncing: %+v", nas)
	}
	if other.Active || other.StartedAt != nil {
		t.Fatalf("a source the session does not name: %+v", other)
	}
	if err := stream.Send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_EndOfQueue{EndOfQueue: &cafiv1.EndOfQueue{}}}); err != nil {
		t.Fatal(err)
	}
	if msg, err := stream.Recv(); err != nil || msg.GetStop() == nil {
		t.Fatalf("stop: %v %v", msg, err)
	}
	for code, want := range map[string]int64{"home": 2, "nas": 1} {
		st := h.state(code)
		if st.Active || st.FinishedAt == nil || st.Error != nil || *st.FilesReceived != want {
			t.Errorf("%s after the end of the queue: %+v", code, st)
		}
	}
}

// A client that disappears mid-scan leaves a finished session with the class of the failure, not its message.
func TestSyncSessionCutShortRecordsTheFailure(t *testing.T) {
	h := newSyncHarness(t, "home")
	ctx, cancel := context.WithCancel(t.Context())
	stream := h.open(ctx, "home")
	h.event(stream, "home", "/Taxes 2024/secret.pdf")
	if st := h.state("home"); !st.Active || *st.FilesReceived != 1 {
		t.Fatalf("syncing: %+v", st)
	}
	cancel()
	h.srv.GracefulStop() // returns when the session's handler has returned
	st := h.state("home")
	if st.Active || st.FinishedAt == nil || st.Error == nil || *st.Error != "grpc canceled" || *st.FilesReceived != 1 {
		t.Fatalf("after the client left: %+v", st)
	}
}
