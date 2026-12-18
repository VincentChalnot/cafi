package webauth

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// CacheTTL bounds how long a verified token is trusted without asking the
// database again: a revoked token stops working within this delay, without a
// restart. last_used_at is written at most once per CacheTTL per token.
const CacheTTL = 60 * time.Second

// ErrUnauthorized is returned for every token that must be answered with 401
// (bad signature, expired, unknown, revoked, machine token…).
var ErrUnauthorized = errors.New("invalid token")

// Principal is the authenticated caller.
type Principal struct {
	UserID    int
	Username  string
	Scope     string
	Name      string // the name of the token, for the audit log
	JTI       string
	TokenID   int
	ExpiresAt time.Time
	// Narrow restricts the token to part of what its user has (nil: not narrowed).
	Narrow []authz.Narrow
}

type cacheEntry struct {
	p       Principal
	expires time.Time
}

// Verifier authenticates web tokens.
type Verifier struct {
	DB     *db.DB
	Secret []byte
	// Now is the clock; time.Now when nil.
	Now func() time.Time

	mu    sync.Mutex
	cache map[string]cacheEntry
}

// NewVerifier returns a verifier for the given signing key.
func NewVerifier(database *db.DB, secret string) (*Verifier, error) {
	if err := ValidateSecret(secret); err != nil {
		return nil, err
	}
	return &Verifier{DB: database, Secret: []byte(secret), cache: map[string]cacheEntry{}}, nil
}

func (v *Verifier) now() time.Time {
	if v.Now != nil {
		return v.Now()
	}
	return time.Now()
}

// Verify authenticates a raw token (without the "Bearer " prefix): signature,
// validity window, then the revocation list. The returned error wraps
// ErrUnauthorized, except for database failures.
func (v *Verifier) Verify(ctx context.Context, raw string) (*Principal, error) {
	if strings.HasPrefix(raw, "cafi_") {
		return nil, fmt.Errorf("%w: machine tokens are not accepted on the HTTP API", ErrUnauthorized)
	}
	now := v.now()
	claims, err := Parse(v.Secret, raw, now)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnauthorized, err)
	}

	v.mu.Lock()
	if e, ok := v.cache[claims.Jti]; ok && now.Before(e.expires) {
		p := e.p
		v.mu.Unlock()
		return &p, nil
	}
	v.mu.Unlock()

	t, err := v.DB.GetWebTokenByJTI(ctx, claims.Jti)
	switch {
	case errors.Is(err, db.ErrWebTokenNotFound):
		return nil, fmt.Errorf("%w: unknown token", ErrUnauthorized)
	case err != nil:
		return nil, err
	}
	if t.RevokedAt != nil {
		v.forget(claims.Jti)
		return nil, fmt.Errorf("%w: token revoked", ErrUnauthorized)
	}
	if !now.Before(t.ExpiresAt) {
		return nil, fmt.Errorf("%w: %v", ErrUnauthorized, ErrExpired)
	}
	if sub, err := strconv.Atoi(claims.Sub); err != nil || sub != t.UserID || claims.Scope != t.Scope {
		return nil, fmt.Errorf("%w: claims do not match the issued token", ErrUnauthorized)
	}
	if t.UserDisabled {
		return nil, fmt.Errorf("%w: the account is disabled", ErrUnauthorized)
	}
	p := Principal{UserID: t.UserID, Username: t.Username, Scope: t.Scope, Name: t.Name, JTI: t.JTI, TokenID: t.ID, ExpiresAt: t.ExpiresAt, Narrow: t.Narrow}
	v.mu.Lock()
	v.cache[claims.Jti] = cacheEntry{p: p, expires: now.Add(CacheTTL)}
	v.mu.Unlock()
	// Once per cache period: the cache is what keeps this from being a write
	// per request.
	_ = v.DB.TouchWebToken(ctx, t.ID)
	return &p, nil
}

func (v *Verifier) forget(jti string) {
	v.mu.Lock()
	delete(v.cache, jti)
	v.mu.Unlock()
}

// Issue creates and records a web token for a user and returns the JWT. The
// JWT is not recoverable afterwards: only its jti is stored.
func Issue(ctx context.Context, database *db.DB, secret string, userID int, name, scope string, ttl time.Duration, now time.Time) (string, *db.WebToken, error) {
	jti, err := NewJTI()
	if err != nil {
		return "", nil, err
	}
	exp := now.Add(ttl).UTC().Truncate(time.Second)
	t, err := database.CreateWebToken(ctx, userID, jti, name, scope, exp)
	if err != nil {
		return "", nil, err
	}
	jwt, err := Sign([]byte(secret), Claims{
		Iss: Issuer, Sub: strconv.Itoa(userID), Jti: jti, Scope: scope, Iat: now.Unix(), Exp: exp.Unix(),
	})
	if err != nil {
		return "", nil, err
	}
	return jwt, t, nil
}
