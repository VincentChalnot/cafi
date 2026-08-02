package auth

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type contextKey string

const (
	userIDKey    contextKey = "user_id"
	sourceMapKey contextKey = "source_map"

	// cacheTTL bounds how long an on-demand token lookup is trusted in memory,
	// so a hot sync stream does not hit Postgres per message (foundations §2).
	cacheTTL = 60 * time.Second
)

// Interceptor provides gRPC authentication via machine tokens. Tokens are
// resolved on demand by their embedded id and cached briefly, rather than
// loaded wholesale and compared against in a loop.
type Interceptor struct {
	db    *db.DB
	mu    sync.RWMutex
	cache map[int]cacheEntry
}

// cacheEntry holds a resolved token and the instant the cache entry expires.
type cacheEntry struct {
	token   db.TokenInfo
	expires time.Time
}

// NewInterceptor creates a new auth interceptor.
func NewInterceptor(database *db.DB) *Interceptor {
	return &Interceptor{db: database, cache: make(map[int]cacheEntry)}
}

// LoadTokens is retained for compatibility but is now a no-op: tokens are
// resolved on demand by id with a short-lived cache, so issuing a token no
// longer requires a restart (foundations §2).
func (a *Interceptor) LoadTokens(_ context.Context) error { return nil }

// StreamInterceptor returns a gRPC stream server interceptor that validates
// machine tokens.
func (a *Interceptor) StreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		userID, sourceIDs, err := a.authenticate(ss.Context())
		if err != nil {
			return err
		}
		sourceMap, err := a.db.GetSourceCodeToID(ss.Context(), sourceIDs)
		if err != nil {
			return status.Error(codes.Internal, "failed to resolve source codes")
		}
		ctx := context.WithValue(ss.Context(), userIDKey, userID)
		ctx = context.WithValue(ctx, sourceMapKey, sourceMap)
		wrapped := &wrappedStream{ServerStream: ss, ctx: ctx}
		return handler(srv, wrapped)
	}
}

// UnaryInterceptor returns a gRPC unary server interceptor that validates
// machine tokens.
func (a *Interceptor) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		userID, sourceIDs, err := a.authenticate(ctx)
		if err != nil {
			return nil, err
		}
		sourceMap, err := a.db.GetSourceCodeToID(ctx, sourceIDs)
		if err != nil {
			return nil, status.Error(codes.Internal, "failed to resolve source codes")
		}
		ctx = context.WithValue(ctx, userIDKey, userID)
		ctx = context.WithValue(ctx, sourceMapKey, sourceMap)
		return handler(ctx, req)
	}
}

// authenticate parses a machine token, resolves it by id (cached), enforces
// expiry, and performs exactly one bcrypt comparison. Malformed tokens are
// rejected before any database access.
func (a *Interceptor) authenticate(ctx context.Context) (int, []int, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return 0, nil, status.Error(codes.Unauthenticated, "missing metadata")
	}
	authHeader := md.Get("authorization")
	if len(authHeader) == 0 {
		return 0, nil, status.Error(codes.Unauthenticated, "missing authorization header")
	}
	raw := strings.TrimPrefix(authHeader[0], "Bearer ")
	if raw == authHeader[0] {
		return 0, nil, status.Error(codes.Unauthenticated, "invalid authorization format")
	}

	id, secret, ok := ParseToken(raw)
	if !ok {
		return 0, nil, status.Error(codes.Unauthenticated, "invalid token")
	}

	ti, err := a.lookup(ctx, id)
	if err != nil {
		return 0, nil, err
	}
	// Enforce the token's own expiry. This was previously never checked, which
	// let expired tokens authenticate indefinitely (foundations §2).
	if !ti.ExpireAt.IsZero() && !time.Now().Before(ti.ExpireAt) {
		return 0, nil, status.Error(codes.Unauthenticated, "token expired")
	}
	if err := bcrypt.CompareHashAndPassword([]byte(ti.TokenHash), []byte(secret)); err != nil {
		return 0, nil, status.Error(codes.Unauthenticated, "invalid token")
	}
	return ti.UserID, ti.SourceIDs, nil
}

// lookup resolves a token by id, serving from the in-memory cache for the
// cacheTTL window. The cache stores only positive lookups; a missing or
// revoked token falls through to the database each time until it exists.
func (a *Interceptor) lookup(ctx context.Context, id int) (db.TokenInfo, error) {
	now := time.Now()

	a.mu.RLock()
	if e, ok := a.cache[id]; ok && now.Before(e.expires) {
		a.mu.RUnlock()
		return e.token, nil
	}
	a.mu.RUnlock()

	ti, err := a.db.GetTokenByID(ctx, id)
	if err != nil {
		return db.TokenInfo{}, status.Error(codes.Internal, "token lookup failed")
	}
	if ti == nil {
		return db.TokenInfo{}, status.Error(codes.Unauthenticated, "invalid token")
	}

	a.mu.Lock()
	a.cache[id] = cacheEntry{token: *ti, expires: now.Add(cacheTTL)}
	a.mu.Unlock()
	return *ti, nil
}

// UserIDFromContext extracts the authenticated user ID from the context.
func UserIDFromContext(ctx context.Context) (int, bool) {
	id, ok := ctx.Value(userIDKey).(int)
	return id, ok
}

// SourceMapFromContext extracts the source_code->source_id map from the context.
func SourceMapFromContext(ctx context.Context) (map[string]int, bool) {
	m, ok := ctx.Value(sourceMapKey).(map[string]int)
	return m, ok
}

type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context {
	return w.ctx
}
