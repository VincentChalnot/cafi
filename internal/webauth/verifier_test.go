package webauth

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

func setup(t *testing.T) (*db.DB, *Verifier, string, int, *time.Time) {
	t.Helper()
	ctx := context.Background()
	database := db.New(testdb.Pool(t))
	if err := database.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, err := database.CreateUser(ctx, "vincent")
	if err != nil {
		t.Fatal(err)
	}
	secret := strings.Repeat("k", 40)
	v, err := NewVerifier(database, secret)
	if err != nil {
		t.Fatal(err)
	}
	clock := time.Now().Truncate(time.Second)
	v.Now = func() time.Time { return clock }
	return database, v, secret, uid, &clock
}

func TestVerifyIssuedToken(t *testing.T) {
	ctx := context.Background()
	database, v, secret, uid, clock := setup(t)
	jwt, tok, err := Issue(ctx, database, secret, uid, "laptop", "admin", 24*time.Hour, *clock)
	if err != nil {
		t.Fatal(err)
	}
	p, err := v.Verify(ctx, jwt)
	if err != nil {
		t.Fatal(err)
	}
	if p.UserID != uid || p.Username != "vincent" || p.Scope != "admin" || p.JTI != tok.JTI {
		t.Errorf("principal %+v", p)
	}
	got, err := database.GetWebTokenByJTI(ctx, tok.JTI)
	if err != nil || got.LastUsedAt == nil {
		t.Errorf("last_used_at not recorded: %+v %v", got, err)
	}
}

// Revocation must take effect within CacheTTL, without a restart; until then
// the cached verdict stands.
func TestRevocationWithinCacheTTL(t *testing.T) {
	ctx := context.Background()
	database, v, secret, uid, clock := setup(t)
	jwt, _, err := Issue(ctx, database, secret, uid, "laptop", "admin", 24*time.Hour, *clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.Verify(ctx, jwt); err != nil {
		t.Fatal(err)
	}
	if err := database.RevokeWebToken(ctx, uid, "laptop"); err != nil {
		t.Fatal(err)
	}
	*clock = clock.Add(CacheTTL - time.Second)
	if _, err := v.Verify(ctx, jwt); err != nil {
		t.Errorf("verdict should still be cached after %s: %v", CacheTTL-time.Second, err)
	}
	*clock = clock.Add(2 * time.Second)
	if _, err := v.Verify(ctx, jwt); !errors.Is(err, ErrUnauthorized) {
		t.Errorf("revoked token still accepted after the cache expired: %v", err)
	}
	// A new token may reuse the name of a revoked one.
	if _, _, err := Issue(ctx, database, secret, uid, "laptop", "admin", time.Hour, *clock); err != nil {
		t.Errorf("name not reusable after revocation: %v", err)
	}
}

func TestRejections(t *testing.T) {
	ctx := context.Background()
	database, v, secret, uid, clock := setup(t)

	// Machine tokens are not web tokens.
	if _, err := v.Verify(ctx, "cafi_12_abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQ"); !errors.Is(err, ErrUnauthorized) {
		t.Errorf("machine token: %v", err)
	}
	if _, err := v.Verify(ctx, "garbage"); !errors.Is(err, ErrUnauthorized) {
		t.Errorf("garbage: %v", err)
	}
	// Valid signature, but never recorded: unknown jti.
	forged, _ := Sign([]byte(secret), Claims{Iss: Issuer, Sub: "1", Jti: "11111111-1111-4111-8111-111111111111", Scope: "admin", Iat: clock.Unix(), Exp: clock.Add(time.Hour).Unix()})
	if _, err := v.Verify(ctx, forged); !errors.Is(err, ErrUnauthorized) {
		t.Errorf("unknown jti: %v", err)
	}
	// Recorded jti, but claims that do not match the record (other user, other scope).
	_, tok, err := Issue(ctx, database, secret, uid, "t", "admin", time.Hour, *clock)
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]Claims{
		"other user":  {Iss: Issuer, Sub: "999", Jti: tok.JTI, Scope: "admin", Iat: clock.Unix(), Exp: clock.Add(time.Hour).Unix()},
		"other scope": {Iss: Issuer, Sub: strconv.Itoa(uid), Jti: tok.JTI, Scope: "root", Iat: clock.Unix(), Exp: clock.Add(time.Hour).Unix()},
	} {
		forged, _ := Sign([]byte(secret), c)
		if _, err := v.Verify(ctx, forged); !errors.Is(err, ErrUnauthorized) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Expired by the clock.
	jwt, _, _ := Issue(ctx, database, secret, uid, "short", "admin", time.Minute, *clock)
	*clock = clock.Add(2 * time.Minute)
	if _, err := v.Verify(ctx, jwt); !errors.Is(err, ErrUnauthorized) {
		t.Errorf("expired: %v", err)
	}
}
