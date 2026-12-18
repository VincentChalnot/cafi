package db

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

func TestIdentityModel(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	// The users of before the identity layer belong to the default organisation.
	vid, err := d.CreateUser(ctx, "vincent")
	if err != nil {
		t.Fatal(err)
	}
	v, err := d.GetUser(ctx, vid)
	if err != nil || v.OrgID != 1 || v.DisabledAt != nil {
		t.Fatalf("existing user: %+v %v", v, err)
	}

	mail := "alice@example.net"
	a, err := d.ProvisionUser(ctx, "alice", "Alice", &mail, "https://idp", "sub-1")
	if err != nil {
		t.Fatal(err)
	}
	got, err := d.UserByIdentity(ctx, "https://idp", "sub-1")
	if err != nil || got.ID != a.ID {
		t.Fatalf("by identity: %+v %v", got, err)
	}
	// The same subject at another issuer is another person.
	if _, err := d.UserByIdentity(ctx, "https://other", "sub-1"); !errors.Is(err, ErrNotFound) {
		t.Errorf("another issuer: %v", err)
	}
	if name, _ := d.UniqueUsername(ctx, "alice"); name != "alice-2" {
		t.Errorf("unique username: %q", name)
	}
	if err := d.LinkIdentity(ctx, a.ID, "https://idp", "sub-1", nil); err == nil {
		t.Error("an identity can be linked twice")
	}

	// Links: subject always, e-mail only when allowed; consumed once.
	s := "sub-v"
	vm := "Vincent@Example.net"
	if err := d.AddIdentityLink(ctx, vid, &s, &vm); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ConsumeIdentityLink(ctx, "other", "vincent@example.net", false); !errors.Is(err, ErrNotFound) {
		t.Errorf("an unverified e-mail matched: %v", err)
	}
	if u, err := d.ConsumeIdentityLink(ctx, "other", "vincent@example.net", true); err != nil || u.ID != vid {
		t.Errorf("a verified, case-folded e-mail: %v %v", u, err)
	}
	if _, err := d.ConsumeIdentityLink(ctx, "sub-v", "", false); !errors.Is(err, ErrNotFound) {
		t.Errorf("a link was used twice: %v", err)
	}
}

func TestSessionsAndFlows(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, _ := d.CreateUser(ctx, "vincent")
	now := time.Now().Truncate(time.Second)
	mk := func(h string, exp, idle time.Time) {
		t.Helper()
		if err := d.CreateSession(ctx, Session{IDHash: []byte(h), UserID: uid, CreatedAt: now, LastSeenAt: now, ExpiresAt: exp, IdleExpiresAt: idle, RevalidatedAt: now,
			RefreshTokenEnc: []byte("r"), IDTokenEnc: []byte("i")}, "127.0.0.1", "test"); err != nil {
			t.Fatal(err)
		}
	}
	mk("live", now.Add(time.Hour), now.Add(time.Hour))
	mk("idle", now.Add(time.Hour), now.Add(-time.Minute))
	mk("old", now.Add(-time.Minute), now.Add(time.Hour))
	if err := d.CreateAuthFlow(ctx, []byte("f-live"), "n", []byte("v"), "/", now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := d.CreateAuthFlow(ctx, []byte("f-old"), "n", []byte("v"), "/", now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	if n, err := d.PurgeSessions(ctx, now); err != nil || n != 2 {
		t.Fatalf("purge: %d %v", n, err)
	}
	if _, err := d.GetSession(ctx, []byte("live")); err != nil {
		t.Errorf("a live session was purged: %v", err)
	}
	for _, h := range []string{"idle", "old"} {
		if _, err := d.GetSession(ctx, []byte(h)); !errors.Is(err, ErrNotFound) {
			t.Errorf("%s survived the purge: %v", h, err)
		}
	}
	if _, err := d.ConsumeAuthFlow(ctx, []byte("f-old"), now); !errors.Is(err, ErrNotFound) {
		t.Errorf("an expired flow: %v", err)
	}
	if f, err := d.ConsumeAuthFlow(ctx, []byte("f-live"), now); err != nil || f.ReturnTo != "/" {
		t.Errorf("a live flow: %v %v", f, err)
	}
	if _, err := d.ConsumeAuthFlow(ctx, []byte("f-live"), now); !errors.Is(err, ErrNotFound) {
		t.Errorf("a flow was consumed twice: %v", err)
	}
	if n, err := d.DeleteSessionsOfUser(ctx, uid); err != nil || n != 1 {
		t.Errorf("delete of a user's sessions: %d %v", n, err)
	}
}
