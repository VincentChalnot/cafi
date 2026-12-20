package server

import (
	"context"
	"errors"
	"io"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/auth"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/download"
	"github.com/VincentChalnot/cafi/internal/indexer"
	"github.com/VincentChalnot/cafi/internal/paths"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/transfer"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IndexerServer implements the Indexer gRPC service.
type IndexerServer struct {
	cafiv1.UnimplementedIndexerServer
	DB      *db.DB
	Verbose bool
	// Folders, when set, is told which sources a sync session changed so that
	// their folder statistics are recomputed.
	Folders FolderScheduler
	// SyncProgressInterval is how often a long session writes how many events it recorded
	// (GET /sources, sync.files_received). The count is also written when the session ends.
	SyncProgressInterval time.Duration
	// FolderRefreshInterval is how often a long session asks for a refresh of
	// the folders of the sources it changed. Zero disables it: they are then
	// refreshed when the session ends.
	FolderRefreshInterval time.Duration
	// Content, when set, is content indexation: new blobs are queued, and a
	// client that can serve pulls is drained of the blobs the server wants
	// after its EndOfQueue.
	Content *indexer.Service
	// Relay, when set, accepts Attach streams: clients that stay reachable
	// between scans so an original can be downloaded from them.
	Relay *download.Relay
}

// FolderScheduler asks for the folders of a source to be recomputed.
type FolderScheduler interface {
	Schedule(sourceID int)
}

// FolderRefresher recomputes the folders of a source synchronously. When the
// scheduler also is one, a session about to pull contents refreshes the
// folders of the sources it changed first: which files are inside projects
// decides which ones are worth pulling.
type FolderRefresher interface {
	Refresh(ctx context.Context, sourceID int) error
}

// DefaultFolderRefreshInterval is the period at which a long sync session
// refreshes the folder statistics of the sources it is changing.
const DefaultFolderRefreshInterval = 2 * time.Minute

// DefaultSyncProgressInterval is the period at which a session writes its event count.
const DefaultSyncProgressInterval = 10 * time.Second

// NewIndexerServer creates a new IndexerServer with the given database.
func NewIndexerServer(database *db.DB, verbose bool) *IndexerServer {
	return &IndexerServer{DB: database, Verbose: verbose, FolderRefreshInterval: DefaultFolderRefreshInterval, SyncProgressInterval: DefaultSyncProgressInterval}
}

// syncTracker records a session in the state of its sources (GET /sources, sync): it opens on the sources of
// the handshake, counts the events recorded per source, and closes once, however the session ends.
type syncTracker struct {
	db       *db.DB
	interval time.Duration
	open     map[int]bool
	received map[int]int64
	flushed  time.Time
	closed   bool
}

// begin opens the session on the sources it has not opened yet.
func (t *syncTracker) begin(ctx context.Context, ids ...int) {
	var fresh []int
	for _, id := range ids {
		if !t.open[id] {
			t.open[id] = true
			fresh = append(fresh, id)
		}
	}
	if len(fresh) == 0 {
		return
	}
	if err := t.db.BeginSourceSync(ctx, fresh); err != nil {
		log.Printf("Recording the start of a sync session: %s", errorClass(err))
	}
}

// recorded counts one event of a source (opening the session on it if the handshake did not name it), and writes
// the counts when the progress interval has passed.
func (t *syncTracker) recorded(ctx context.Context, id int) {
	t.begin(ctx, id)
	t.received[id]++
	if time.Since(t.flushed) >= t.interval {
		t.flush(ctx)
	}
}

func (t *syncTracker) flush(ctx context.Context) {
	t.flushed = time.Now()
	if len(t.received) == 0 {
		return
	}
	if err := t.db.AddSourceSyncProgress(ctx, t.received); err != nil {
		log.Printf("Recording the progress of a sync session: %s", errorClass(err))
		return
	}
	clear(t.received)
}

// end closes the session on every source it opened, with the class of its failure (nil: it ended well). It is
// written even when the stream's context is gone, and only the first call counts.
func (t *syncTracker) end(ctx context.Context, failure error) {
	if t.closed {
		return
	}
	t.closed = true
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	t.flush(ctx)
	ids := make([]int, 0, len(t.open))
	for id := range t.open {
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return
	}
	class := ""
	if failure != nil {
		class = failureClass(failure)
	}
	if err := t.db.EndSourceSync(ctx, ids, class); err != nil {
		log.Printf("Recording the end of a sync session: %s", errorClass(err))
	}
}

// failureClass names why a session failed without quoting data: the gRPC code of a stream error, else the class
// errorClass gives.
func failureClass(err error) string {
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return "grpc " + strings.ToLower(st.Code().String())
	}
	return errorClass(err)
}

// Sync handles the bidirectional streaming Sync RPC.
func (s *IndexerServer) Sync(stream cafiv1.Indexer_SyncServer) error {
	t := &syncTracker{db: s.DB, interval: s.SyncProgressInterval, open: map[int]bool{}, received: map[int]int64{}, flushed: time.Now()}
	err := s.sync(stream, t)
	t.end(stream.Context(), err)
	return err
}

func (s *IndexerServer) sync(stream cafiv1.Indexer_SyncServer, t *syncTracker) error {
	ctx := stream.Context()

	_, ok := auth.UserIDFromContext(ctx)
	if !ok {
		return status.Error(codes.Internal, "user_id not found in context")
	}

	sourceMap, ok := auth.SourceMapFromContext(ctx)
	if !ok {
		return status.Error(codes.Internal, "source_map not found in context")
	}

	// Expect Handshake as first message
	firstMsg, err := stream.Recv()
	if err != nil {
		return err
	}
	if s.Verbose {
		log.Printf("Received: %v", firstMsg)
	}
	hs := firstMsg.GetHandshake()
	if hs == nil {
		return status.Error(codes.InvalidArgument, "first message must be a Handshake")
	}

	// Validate the handshake source_code against authenticated sources
	hsSourceCode := hs.GetSourceCode()
	if _, ok := sourceMap[hsSourceCode]; !ok {
		return sendFatalSyncError(stream, "source_code not accessible via this token")
	}
	log.Printf("Sync started: source=%s version=%s", hsSourceCode, hs.GetClientVersion())
	if err := s.DB.TouchSourceSeen(ctx, sourceMap[hsSourceCode]); err != nil {
		log.Printf("Recording handshake of source %s: %s", hsSourceCode, errorClass(err))
	}
	for _, c := range append([]string{hsSourceCode}, hs.GetSourceCodes()...) {
		if id, ok := sourceMap[c]; ok {
			t.begin(ctx, id)
		}
	}

	pullSession := s.pullSession(ctx, hs, sourceMap)
	if s.Content != nil && pullSession.CanPull() {
		s.Content.Puller().SessionStarted(ctx, pullSession)
	}

	// Sources whose paths this session changed: their folders are stale once
	// the session is over, however it ends.
	changed := map[int]bool{}
	lastNotify := time.Now()
	defer func() { s.sessionEnded(changed) }()

	// Process file events
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		if s.Verbose {
			log.Printf("Received: %v", msg)
		}

		fe := msg.GetFileEvent()
		if fe == nil {
			if msg.GetEndOfQueue() != nil {
				// The scan is over: what follows (pulling contents) is not part of it.
				t.end(ctx, nil)
				// A client that can serve pulls is drained of the blobs the server
				// wants (it sends Stop itself); any other gets Stop at once.
				if s.Content != nil && pullSession.CanPull() {
					if s.Verbose {
						log.Printf("Received EndOfQueue, pulling")
					}
					if err := s.refreshFolders(ctx, stream, changed); err != nil {
						return err
					}
					changed = map[int]bool{}
					return s.Content.Puller().Drain(ctx, stream, pullSession)
				}
				if s.Verbose {
					log.Printf("Received EndOfQueue, sending Stop")
				}
				stopMsg := &cafiv1.ServerMessage{
					Message: &cafiv1.ServerMessage_Stop{
						Stop: &cafiv1.Stop{},
					},
				}
				return stream.Send(stopMsg)
			}
			continue
		}

		// Resolve source_code for this event
		sourceCode := fe.GetSourceCode()
		if sourceCode == "" {
			sourceCode = hsSourceCode
		}
		sourceID, ok := sourceMap[sourceCode]
		if !ok {
			sendErr := stream.Send(&cafiv1.ServerMessage{
				Message: &cafiv1.ServerMessage_SyncError{
					SyncError: &cafiv1.SyncError{Message: "source_code not accessible via this token", Fatal: true},
				},
			})
			if sendErr != nil {
				return sendErr
			}
			return status.Error(codes.PermissionDenied, "source_code not accessible via this token")
		}

		switch fe.GetEventType() {
		case cafiv1.EventType_EVENT_TYPE_UPSERT:
			if err := s.handleUpsert(ctx, sourceID, fe); err != nil {
				sendErr := s.rejectEvent(stream, "upsert", sourceID, fe, err)
				if sendErr != nil {
					return sendErr
				}
				continue
			}
		case cafiv1.EventType_EVENT_TYPE_DELETED:
			if err := s.handleDelete(ctx, sourceID, fe); err != nil {
				sendErr := s.rejectEvent(stream, "delete", sourceID, fe, err)
				if sendErr != nil {
					return sendErr
				}
				continue
			}
		default:
			sendErr := stream.Send(&cafiv1.ServerMessage{
				Message: &cafiv1.ServerMessage_SyncError{
					SyncError: &cafiv1.SyncError{Message: "unknown event type", Fatal: false},
				},
			})
			if sendErr != nil {
				return sendErr
			}
			continue
		}

		t.recorded(ctx, sourceID)
		changed[sourceID] = true
		// A first scan of a large tree is one session lasting hours: refresh the
		// folders while it runs, not only at its end.
		if s.FolderRefreshInterval > 0 && time.Since(lastNotify) >= s.FolderRefreshInterval {
			s.sessionEnded(changed)
			changed = map[int]bool{}
			lastNotify = time.Now()
		}

		// Send ACK
		serverMsg := &cafiv1.ServerMessage{
			Message: &cafiv1.ServerMessage_EventAck{
				EventAck: &cafiv1.EventAck{
					Blake3:     fe.GetBlake3(),
					Path:       fe.GetPath(),
					SourceCode: sourceCode,
				},
			},
		}
		if err := stream.Send(serverMsg); err != nil {
			return err
		}
		if s.Verbose {
			log.Printf("Sent: %v", serverMsg)
		}
	}
}

// sessionEnded schedules the folders of the sources a session changed. Their
// staleness is already recorded: the path mutation advanced the source's
// generation in its own transaction, before the event was acknowledged, so a
// crash here only delays the rebuild (the next start resumes it). It runs when
// the stream is over, or periodically during a long session.
func (s *IndexerServer) sessionEnded(changed map[int]bool) {
	if s.Folders == nil {
		return
	}
	for id := range changed {
		s.Folders.Schedule(id)
	}
}

// refreshFolders recomputes the folders of the changed sources now (or
// schedules them when the scheduler cannot do it synchronously). The client
// hears a Heartbeat meanwhile: a large source takes minutes, and silence is
// what a dead server looks like. A failed refresh is retried by the scheduler;
// pulling carries on, the sources whose folders are stale simply have nothing
// eligible until it succeeds.
func (s *IndexerServer) refreshFolders(ctx context.Context, stream cafiv1.Indexer_SyncServer, changed map[int]bool) error {
	r, ok := s.Folders.(FolderRefresher)
	if !ok {
		s.sessionEnded(changed)
		return nil
	}
	for id := range changed {
		done := make(chan error, 1)
		go func() { done <- r.Refresh(ctx, id) }()
		beat := time.NewTicker(indexer.HeartbeatInterval)
		var err error
	wait:
		for {
			select {
			case err = <-done:
				break wait
			case <-beat.C:
				if sendErr := stream.Send(&cafiv1.ServerMessage{Message: &cafiv1.ServerMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}}); sendErr != nil {
					beat.Stop()
					<-done //nolint:errcheck // only waits for the pull loop to end; sendErr is the error to report
					return sendErr
				}
			}
		}
		beat.Stop()
		if err != nil {
			log.Printf("Refreshing the folders of source %d: %v", id, err)
		}
	}
	return nil
}

// rejectEvent tells the client an event was not recorded (it gets no ACK, so
// the client keeps it to retry). Neither the log nor the message carry the
// path or the database's error text, which quotes row values: both are
// private to the user who owns the files. Verbose mode logs them in full.
func (s *IndexerServer) rejectEvent(stream cafiv1.Indexer_SyncServer, kind string, sourceID int, fe *cafiv1.FileEvent, err error) error {
	log.Printf("Sync: %s event of source %d not recorded (%s)", kind, sourceID, errorClass(err))
	if s.Verbose {
		log.Printf("Sync: %s %s: %v", kind, fe.GetPath(), err)
	}
	return stream.Send(&cafiv1.ServerMessage{
		Message: &cafiv1.ServerMessage_SyncError{
			SyncError: &cafiv1.SyncError{Message: "the server could not record the " + kind + " event (" + errorClass(err) + ")", Fatal: false},
		},
	})
}

// errorClass names a failure without quoting data: the SQLSTATE of a database
// error, otherwise its kind.
func errorClass(err error) string {
	var pg *pgconn.PgError
	switch {
	case errors.As(err, &pg):
		return "sqlstate " + pg.Code
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timed out"
	}
	return "internal error"
}

func sendFatalSyncError(stream cafiv1.Indexer_SyncServer, message string) error {
	_ = stream.Send(&cafiv1.ServerMessage{
		Message: &cafiv1.ServerMessage_SyncError{
			SyncError: &cafiv1.SyncError{Message: message, Fatal: true},
		},
	})
	return status.Error(codes.PermissionDenied, message)
}

// handleUpsert records the path before anything else is derived from it: the
// generation advance that invalidates the folders commits with the path.
func (s *IndexerServer) handleUpsert(ctx context.Context, sourceID int, fe *cafiv1.FileEvent) error {
	return db.RetryTransient(ctx, func() error { return s.upsert(ctx, sourceID, fe) })
}

func (s *IndexerServer) upsert(ctx context.Context, sourceID int, fe *cafiv1.FileEvent) error {
	blobID, err := s.DB.UpsertBlob(ctx, sourceID, fe.GetBlake3(), fe.GetMimeType(), fe.GetSize())
	if err != nil {
		return err
	}
	folder, filename := paths.SplitPath(fe.GetPath())
	if err := s.DB.UpsertFilePath(ctx, sourceID, folder, filename, blobID, fe.GetMtime()); err != nil {
		return err
	}
	if s.Content != nil {
		// Not fatal: the blob is recorded, and the queue is completed from the
		// blobs table at the next start.
		if err := s.Content.Enqueue(ctx, blobID, fe.GetMimeType(), fe.GetSize(), filename); err != nil {
			log.Printf("Queueing a blob of source %d for content indexation: %s", sourceID, errorClass(err))
			if s.Verbose {
				log.Printf("Queueing %s for content indexation: %v", fe.GetPath(), err)
			}
		}
	}
	return nil
}

// ContentPullCapability is what a client announces in its handshake when it
// can serve PullRequests.
const ContentPullCapability = "content-pull"

// pullSession works out which of the session's sources can be pulled from: the
// sources of the handshake that the token grants and whose strategy is remote.
func (s *IndexerServer) pullSession(ctx context.Context, hs *cafiv1.Handshake, sourceMap map[string]int) indexer.Session {
	var sess indexer.Session
	if s.Content == nil || hs.GetMaxConcurrentPulls() == 0 || !slices.Contains(hs.GetCapabilities(), ContentPullCapability) {
		return sess
	}
	codes := append([]string{hs.GetSourceCode()}, hs.GetSourceCodes()...)
	ids := map[int]string{}
	var all []int
	for _, c := range codes {
		if id, ok := sourceMap[c]; ok && ids[id] == "" {
			ids[id] = c
			all = append(all, id)
		}
	}
	strategies, err := s.DB.SourceStrategies(ctx, all)
	if err != nil {
		log.Printf("Reading the strategies of the session's sources: %v", err)
		return sess
	}
	sess.Sources = map[string]int{}
	for id, strategy := range strategies {
		if strategy == db.StrategyRemote {
			sess.Sources[ids[id]] = id
		}
	}
	sess.MaxConcurrent = int(hs.GetMaxConcurrentPulls())
	sess.MaxBlobSize = hs.GetMaxBlobSize()
	sess.Chunked = slices.Contains(hs.GetCapabilities(), transfer.Capability)
	return sess
}

func (s *IndexerServer) handleDelete(ctx context.Context, sourceID int, fe *cafiv1.FileEvent) error {
	folder, filename := paths.SplitPath(fe.GetPath())
	return db.RetryTransient(ctx, func() error { return s.DB.MarkFileDeleted(ctx, sourceID, folder, filename) })
}

// Attach registers the client as the holder of its sources for downloads until
// its stream ends. It needs no content indexation and no scan session.
func (s *IndexerServer) Attach(stream cafiv1.Indexer_AttachServer) error {
	if s.Relay == nil {
		return status.Error(codes.Unimplemented, "downloads are not enabled on this server")
	}
	if _, ok := auth.UserIDFromContext(stream.Context()); !ok {
		return status.Error(codes.Internal, "user_id not found in context")
	}
	sourceMap, ok := auth.SourceMapFromContext(stream.Context())
	if !ok {
		return status.Error(codes.Internal, "source_map not found in context")
	}
	return s.Relay.Attach(stream.Context(), stream, sourceMap)
}

// Ping verifies connectivity and authentication.
func (s *IndexerServer) Ping(ctx context.Context, _ *cafiv1.PingRequest) (*cafiv1.PingResponse, error) {
	if _, ok := auth.UserIDFromContext(ctx); !ok {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}
	// No payload needed, returning empty response indicates success
	return &cafiv1.PingResponse{}, nil
}
