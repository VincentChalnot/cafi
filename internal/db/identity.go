package db

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// User is a person (or the owner of sources): a row of users with its profile.
type User struct {
	ID          int
	OrgID       int
	Username    string
	DisplayName string
	Email       *string
	DisabledAt  *time.Time
	CreatedAt   time.Time
}

const userColumns = `id, org_id, username, display_name, email, disabled_at, created_at`

func scanUser(row pgx.Row) (*User, error) {
	var u User
	if err := row.Scan(&u.ID, &u.OrgID, &u.Username, &u.DisplayName, &u.Email, &u.DisabledAt, &u.CreatedAt); err != nil {
		return nil, err
	}
	return &u, nil
}

// GetUser returns a user by id; ErrNotFound when there is none.
func (d *DB) GetUser(ctx context.Context, id int) (*User, error) {
	u, err := scanUser(d.Pool.QueryRow(ctx, `SELECT `+userColumns+` FROM users WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return u, err
}

// GetUserByName returns a user by username; ErrNotFound when there is none.
func (d *DB) GetUserByName(ctx context.Context, username string) (*User, error) {
	u, err := scanUser(d.Pool.QueryRow(ctx, `SELECT `+userColumns+` FROM users WHERE username = $1`, username))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return u, err
}

// UserByIdentity returns the user linked to a provider identity, or ErrNotFound.
func (d *DB) UserByIdentity(ctx context.Context, issuer, subject string) (*User, error) {
	u, err := scanUser(d.Pool.QueryRow(ctx, `
		SELECT `+prefixed("u", userColumns)+` FROM identities i JOIN users u ON u.id = i.user_id
		 WHERE i.issuer = $1 AND i.subject = $2`, issuer, subject))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return u, err
}

// UniqueUsername returns base, or base-2, base-3… the first free one.
func (d *DB) UniqueUsername(ctx context.Context, base string) (string, error) {
	base = strings.TrimSpace(base)
	if base == "" {
		base = "user"
	}
	for i := 1; i < 1000; i++ {
		name := base
		if i > 1 {
			name = fmt.Sprintf("%s-%d", base, i)
		}
		var n int
		if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM users WHERE username = $1`, name).Scan(&n); err != nil {
			return "", err
		}
		if n == 0 {
			return name, nil
		}
	}
	return "", fmt.Errorf("no free username for %q", base)
}

// ProvisionUser creates a user and its identity in one transaction (first login).
func (d *DB) ProvisionUser(ctx context.Context, username, displayName string, email *string, issuer, subject string) (*User, error) {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	u, err := scanUser(tx.QueryRow(ctx,
		`INSERT INTO users (username, display_name, email) VALUES ($1, $2, $3) RETURNING `+userColumns, username, displayName, email))
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO identities (user_id, issuer, subject, email, last_login) VALUES ($1, $2, $3, $4, now())`,
		u.ID, issuer, subject, email); err != nil {
		return nil, err
	}
	return u, tx.Commit(ctx)
}

// LinkIdentity attaches a provider identity to an existing user.
func (d *DB) LinkIdentity(ctx context.Context, userID int, issuer, subject string, email *string) error {
	_, err := d.Pool.Exec(ctx, `INSERT INTO identities (user_id, issuer, subject, email, last_login) VALUES ($1, $2, $3, $4, now())`,
		userID, issuer, subject, email)
	return err
}

// TouchIdentity records a login and refreshes the profile the provider gave. The
// username is frozen: later changes at the provider change the display name and
// the e-mail, not the name that appears in logs and URLs.
func (d *DB) TouchIdentity(ctx context.Context, userID int, issuer, subject, displayName string, email *string) error {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `UPDATE identities SET last_login = now(), email = $4 WHERE user_id = $1 AND issuer = $2 AND subject = $3`,
		userID, issuer, subject, email); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE users SET display_name = CASE WHEN $2 <> '' THEN $2 ELSE display_name END,
		email = coalesce($3, email) WHERE id = $1`, userID, displayName, email); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// AddIdentityLink records "the next login matching this subject or e-mail is
// this user" (cafi-server auth adopt).
func (d *DB) AddIdentityLink(ctx context.Context, userID int, subject, email *string) error {
	_, err := d.Pool.Exec(ctx, `INSERT INTO identity_links (user_id, subject, email) VALUES ($1, $2, lower($3))`, userID, subject, email)
	return err
}

// ConsumeIdentityLink finds a pending link for a login and deletes it. The
// subject match always works; the e-mail match only when emailOK (verified, or a
// provider declared to be trusted for e-mail).
func (d *DB) ConsumeIdentityLink(ctx context.Context, subject, email string, emailOK bool) (*User, error) {
	u, err := scanUser(d.Pool.QueryRow(ctx, `
		WITH l AS (
		  DELETE FROM identity_links
		   WHERE id = (SELECT id FROM identity_links
		                WHERE subject = $1 OR ($3 AND email IS NOT NULL AND email = lower($2))
		                ORDER BY (subject = $1) DESC, id LIMIT 1)
		  RETURNING user_id)
		SELECT `+prefixed("u", userColumns)+` FROM l JOIN users u ON u.id = l.user_id`, subject, email, emailOK))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return u, err
}

// ---- sessions ----

// Session is a browser session.
type Session struct {
	IDHash          []byte
	UserID          int
	CreatedAt       time.Time
	LastSeenAt      time.Time
	ExpiresAt       time.Time
	IdleExpiresAt   time.Time
	RevalidatedAt   time.Time
	IdPSid          *string
	RefreshTokenEnc []byte
	IDTokenEnc      []byte
}

const sessionColumns = `id_hash, user_id, created_at, last_seen_at, expires_at, idle_expires_at, revalidated_at, idp_sid, refresh_token_enc, id_token_enc`

func scanSession(row pgx.Row) (*Session, error) {
	var s Session
	if err := row.Scan(&s.IDHash, &s.UserID, &s.CreatedAt, &s.LastSeenAt, &s.ExpiresAt, &s.IdleExpiresAt, &s.RevalidatedAt, &s.IdPSid, &s.RefreshTokenEnc, &s.IDTokenEnc); err != nil {
		return nil, err
	}
	return &s, nil
}

// CreateSession stores a new session.
func (d *DB) CreateSession(ctx context.Context, s Session, ip, userAgent string) error {
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO sessions (id_hash, user_id, expires_at, idle_expires_at, idp_sid, refresh_token_enc, id_token_enc, ip, user_agent)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		s.IDHash, s.UserID, s.ExpiresAt, s.IdleExpiresAt, s.IdPSid, s.RefreshTokenEnc, s.IDTokenEnc, ip, userAgent)
	return err
}

// GetSession returns a session by the hash of its cookie value, or ErrNotFound.
func (d *DB) GetSession(ctx context.Context, idHash []byte) (*Session, error) {
	s, err := scanSession(d.Pool.QueryRow(ctx, `SELECT `+sessionColumns+` FROM sessions WHERE id_hash = $1`, idHash))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return s, err
}

// TouchSession records activity and pushes the idle expiry.
func (d *DB) TouchSession(ctx context.Context, idHash []byte, seen, idleExpires time.Time) error {
	_, err := d.Pool.Exec(ctx, `UPDATE sessions SET last_seen_at = $2, idle_expires_at = $3 WHERE id_hash = $1`, idHash, seen, idleExpires)
	return err
}

// LockSession serializes refreshes across server processes. Under READ COMMITTED
// a waiting request sees the winner's new timestamp and rotated credentials.
func LockSession(ctx context.Context, tx pgx.Tx, idHash []byte) (*Session, error) {
	s, err := scanSession(tx.QueryRow(ctx, `SELECT `+sessionColumns+` FROM sessions WHERE id_hash = $1 FOR UPDATE`, idHash))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return s, err
}

// CommitSessionRefresh saves any rotated credentials even if the group update
// fails. Authorization freshness and membership change together in a savepoint.
// A zero timestamp means the provider could not supply the required claims.
func CommitSessionRefresh(ctx context.Context, tx pgx.Tx, s *Session, at time.Time, groups map[string]bool) ([]string, error) {
	if _, err := tx.Exec(ctx, `UPDATE sessions SET refresh_token_enc = $2, id_token_enc = $3 WHERE id_hash = $1`,
		s.IDHash, s.RefreshTokenEnc, s.IDTokenEnc); err != nil {
		return nil, err
	}
	if at.IsZero() {
		return nil, tx.Commit(ctx)
	}
	var changes []string
	syncErr := pgx.BeginFunc(ctx, tx, func(sp pgx.Tx) error {
		var err error
		changes, err = syncProviderGroups(ctx, sp, s.UserID, groups)
		if err != nil {
			return err
		}
		_, err = sp.Exec(ctx, `UPDATE sessions SET revalidated_at = $2 WHERE id_hash = $1`, s.IDHash, at)
		return err
	})
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return changes, syncErr
}

// DeleteSession ends a session.
func (d *DB) DeleteSession(ctx context.Context, idHash []byte) error {
	_, err := d.Pool.Exec(ctx, `DELETE FROM sessions WHERE id_hash = $1`, idHash)
	return err
}

// DeleteSessionsOfUser ends every session of a user and returns how many.
func (d *DB) DeleteSessionsOfUser(ctx context.Context, userID int) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `DELETE FROM sessions WHERE user_id = $1`, userID)
	return tag.RowsAffected(), err
}

// PurgeSessions deletes sessions past their absolute or idle expiry and the
// authorization flows that were never completed.
func (d *DB) PurgeSessions(ctx context.Context, now time.Time) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `DELETE FROM sessions WHERE expires_at <= $1 OR idle_expires_at <= $1`, now)
	if err != nil {
		return 0, err
	}
	if _, err := d.Pool.Exec(ctx, `DELETE FROM auth_flows WHERE expires_at <= $1`, now); err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// ---- authorization flows ----

// AuthFlow is a login in progress.
type AuthFlow struct {
	Nonce       string
	VerifierEnc []byte
	ReturnTo    string
}

// CreateAuthFlow stores the state of a started login.
func (d *DB) CreateAuthFlow(ctx context.Context, stateHash []byte, nonce string, verifierEnc []byte, returnTo string, expires time.Time) error {
	_, err := d.Pool.Exec(ctx, `INSERT INTO auth_flows (state_hash, nonce, verifier_enc, return_to, expires_at) VALUES ($1, $2, $3, $4, $5)`,
		stateHash, nonce, verifierEnc, returnTo, expires)
	return err
}

// ConsumeAuthFlow returns and deletes a flow (single use); ErrNotFound when it
// does not exist or has expired.
func (d *DB) ConsumeAuthFlow(ctx context.Context, stateHash []byte, now time.Time) (*AuthFlow, error) {
	var f AuthFlow
	err := d.Pool.QueryRow(ctx, `DELETE FROM auth_flows WHERE state_hash = $1 AND expires_at > $2 RETURNING nonce, verifier_enc, return_to`,
		stateHash, now).Scan(&f.Nonce, &f.VerifierEnc, &f.ReturnTo)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &f, nil
}
