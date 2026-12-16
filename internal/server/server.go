package server

import (
	"context"
	"io"
	"log"
	"slices"
	"time"

	"github.com/VincentChalnot/cafi/internal/auth"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/indexer"
	"github.com/VincentChalnot/cafi/internal/paths"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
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
	// FolderRefreshInterval is how often a long session asks for a refresh of
	// the folders of the sources it changed. Zero disables it: they are then
	// refreshed when the session ends.
	FolderRefreshInterval time.Duration
	// Content, when set, is content indexation: new blobs are queued, and a
	// client that can serve pulls is drained of the blobs the server wants
	// after its EndOfQueue.
	Content *indexer.Service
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

// NewIndexerServer creates a new IndexerServer with the given database.
func NewIndexerServer(database *db.DB, verbose bool) *IndexerServer {
	return &IndexerServer{DB: database, Verbose: verbose, FolderRefreshInterval: DefaultFolderRefreshInterval}
}

// Sync handles the bidirectional streaming Sync RPC.
func (s *IndexerServer) Sync(stream cafiv1.Indexer_SyncServer) error {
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
		log.Printf("Recording handshake of source %s: %v", hsSourceCode, err)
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
				// A client that can serve pulls is drained of the blobs the server
				// wants (it sends Stop itself); any other gets Stop at once.
				if s.Content != nil && pullSession.CanPull() {
					if s.Verbose {
						log.Printf("Received EndOfQueue, pulling")
					}
					s.refreshFolders(ctx, changed)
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
				log.Printf("Error handling upsert for %s: %v", fe.GetPath(), err)
				sendErr := stream.Send(&cafiv1.ServerMessage{
					Message: &cafiv1.ServerMessage_SyncError{
						SyncError: &cafiv1.SyncError{Message: err.Error(), Fatal: false},
					},
				})
				if sendErr != nil {
					return sendErr
				}
				if s.Verbose {
					log.Printf("Sent error for %s: %v", fe.GetPath(), err)
				}
				continue
			}
		case cafiv1.EventType_EVENT_TYPE_DELETED:
			if err := s.handleDelete(ctx, sourceID, fe); err != nil {
				log.Printf("Error handling delete for %s: %v", fe.GetPath(), err)
				sendErr := stream.Send(&cafiv1.ServerMessage{
					Message: &cafiv1.ServerMessage_SyncError{
						SyncError: &cafiv1.SyncError{Message: err.Error(), Fatal: false},
					},
				})
				if sendErr != nil {
					return sendErr
				}
				if s.Verbose {
					log.Printf("Sent error for %s: %v", fe.GetPath(), err)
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

// sessionEnded records the sources a session changed and schedules their
// folders. It runs when the stream is over, or periodically during a long
// session, with its own context.
func (s *IndexerServer) sessionEnded(changed map[int]bool) {
	for id := range changed {
		if err := s.DB.MarkIndexChanged(context.Background(), id); err != nil {
			log.Printf("Recording index change of source %d: %v", id, err)
		}
		if s.Folders != nil {
			s.Folders.Schedule(id)
		}
	}
}

// refreshFolders records what the session changed and recomputes the folders of
// those sources now (or schedules them when the scheduler cannot do it
// synchronously).
func (s *IndexerServer) refreshFolders(ctx context.Context, changed map[int]bool) {
	for id := range changed {
		if err := s.DB.MarkIndexChanged(ctx, id); err != nil {
			log.Printf("Recording index change of source %d: %v", id, err)
		}
		if r, ok := s.Folders.(FolderRefresher); ok {
			if err := r.Refresh(ctx, id); err != nil {
				log.Printf("Refreshing the folders of source %d: %v", id, err)
			}
		} else if s.Folders != nil {
			s.Folders.Schedule(id)
		}
	}
}

func sendFatalSyncError(stream cafiv1.Indexer_SyncServer, message string) error {
	_ = stream.Send(&cafiv1.ServerMessage{
		Message: &cafiv1.ServerMessage_SyncError{
			SyncError: &cafiv1.SyncError{Message: message, Fatal: true},
		},
	})
	return status.Error(codes.PermissionDenied, message)
}

func (s *IndexerServer) handleUpsert(ctx context.Context, sourceID int, fe *cafiv1.FileEvent) error {
	blobID, err := s.DB.UpsertBlob(ctx, fe.GetBlake3(), fe.GetMimeType(), fe.GetSize())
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
			log.Printf("Queueing %s for content indexation: %v", fe.GetPath(), err)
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
	return sess
}

func (s *IndexerServer) handleDelete(ctx context.Context, sourceID int, fe *cafiv1.FileEvent) error {
	folder, filename := paths.SplitPath(fe.GetPath())
	return s.DB.MarkFileDeleted(ctx, sourceID, folder, filename)
}

// Ping verifies connectivity and authentication.
func (s *IndexerServer) Ping(ctx context.Context, _ *cafiv1.PingRequest) (*cafiv1.PingResponse, error) {
	if _, ok := auth.UserIDFromContext(ctx); !ok {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}
	// No payload needed, returning empty response indicates success
	return &cafiv1.PingResponse{}, nil
}
