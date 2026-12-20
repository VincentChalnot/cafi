package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/jackc/pgx/v5"
)

// WebToken is a row of web_tokens (the JWT revocation list).
type WebToken struct {
	ID         int
	UserID     int
	Username   string
	JTI        string
	Name       string
	Scope      string
	IssuedAt   time.Time
	ExpiresAt  time.Time
	RevokedAt  *time.Time
	LastUsedAt *time.Time
	// Narrow restricts the token to part of what its user has (nil: not narrowed).
	Narrow []authz.Narrow
	// UserDisabled: the account is disabled, the token no longer works.
	UserDisabled bool
}

// ErrWebTokenNotFound is returned when no web token matches.
var ErrWebTokenNotFound = errors.New("web token not found")

const webTokenColumns = `t.id, t.user_id, u.username, t.jti::text, t.name, t.scope, t.issued_at, t.expires_at, t.revoked_at, t.last_used_at, t.narrow, u.disabled_at IS NOT NULL`

func scanWebToken(row pgx.Row) (*WebToken, error) {
	var t WebToken
	var narrow []byte
	if err := row.Scan(&t.ID, &t.UserID, &t.Username, &t.JTI, &t.Name, &t.Scope, &t.IssuedAt, &t.ExpiresAt, &t.RevokedAt, &t.LastUsedAt, &narrow, &t.UserDisabled); err != nil {
		return nil, err
	}
	if narrow != nil {
		if err := json.Unmarshal(narrow, &t.Narrow); err != nil {
			return nil, fmt.Errorf("web token %d: unreadable narrowing: %w", t.ID, err)
		}
		if t.Narrow == nil {
			t.Narrow = []authz.Narrow{}
		}
	}
	return &t, nil
}

// CreateWebToken records a newly issued web token.
func (d *DB) CreateWebToken(ctx context.Context, userID int, jti, name, scope string, expiresAt time.Time) (*WebToken, error) {
	row := d.Pool.QueryRow(ctx,
		`WITH t AS (
		   INSERT INTO web_tokens (user_id, jti, name, scope, expires_at) VALUES ($1, $2::uuid, $3, $4, $5)
		   RETURNING *)
		 SELECT `+webTokenColumns+` FROM t JOIN users u ON u.id = t.user_id`,
		userID, jti, name, scope, expiresAt)
	return scanWebToken(row)
}

// GetWebTokenByJTI returns the web token with the given jti.
func (d *DB) GetWebTokenByJTI(ctx context.Context, jti string) (*WebToken, error) {
	row := d.Pool.QueryRow(ctx,
		`SELECT `+webTokenColumns+` FROM web_tokens t JOIN users u ON u.id = t.user_id WHERE t.jti = $1::uuid`, jti)
	t, err := scanWebToken(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWebTokenNotFound
	}
	return t, err
}

// TouchWebToken sets last_used_at to now.
func (d *DB) TouchWebToken(ctx context.Context, id int) error {
	_, err := d.Pool.Exec(ctx, `UPDATE web_tokens SET last_used_at = now() WHERE id = $1`, id)
	return err
}

// ListWebTokens returns every web token, newest first.
func (d *DB) ListWebTokens(ctx context.Context) ([]WebToken, error) {
	rows, err := d.Pool.Query(ctx,
		`SELECT `+webTokenColumns+` FROM web_tokens t JOIN users u ON u.id = t.user_id ORDER BY t.id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WebToken
	for rows.Next() {
		t, err := scanWebToken(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *t)
	}
	return out, rows.Err()
}

// RevokeWebToken revokes the active token of a user by name.
func (d *DB) RevokeWebToken(ctx context.Context, userID int, name string) error {
	ct, err := d.Pool.Exec(ctx,
		`UPDATE web_tokens SET revoked_at = now() WHERE user_id = $1 AND name = $2 AND revoked_at IS NULL`, userID, name)
	if err != nil {
		return err
	}
	if ct.RowsAffected() == 0 {
		return fmt.Errorf("no active web token %q for user %d", name, userID)
	}
	return nil
}

// --- Source bookkeeping ---

// TouchSourceSeen records a client handshake on a source.
func (d *DB) TouchSourceSeen(ctx context.Context, sourceID int) error {
	_, err := d.Pool.Exec(ctx, `UPDATE sources SET last_seen_at = now() WHERE id = $1`, sourceID)
	return err
}

// BeginSourceSync records that a sync session opened on the sources. The first session of a burst resets the
// counters and the error; a second one on a source already syncing only joins it.
func (d *DB) BeginSourceSync(ctx context.Context, sourceIDs []int) error {
	_, err := d.Pool.Exec(ctx, `UPDATE sources SET
		sync_started_at     = CASE WHEN sync_active = 0 THEN now() ELSE sync_started_at END,
		sync_finished_at    = CASE WHEN sync_active = 0 THEN NULL ELSE sync_finished_at END,
		sync_files_received = CASE WHEN sync_active = 0 THEN 0 ELSE sync_files_received END,
		sync_error          = CASE WHEN sync_active = 0 THEN NULL ELSE sync_error END,
		sync_active         = sync_active + 1
		WHERE id = ANY($1)`, sourceIDs)
	return err
}

// AddSourceSyncProgress adds to the number of events a session recorded, per source.
func (d *DB) AddSourceSyncProgress(ctx context.Context, received map[int]int64) error {
	if len(received) == 0 {
		return nil
	}
	ids := make([]int, 0, len(received))
	counts := make([]int64, 0, len(received))
	for id, n := range received {
		ids = append(ids, id)
		counts = append(counts, n)
	}
	_, err := d.Pool.Exec(ctx, `UPDATE sources s SET sync_files_received = s.sync_files_received + c.n
		FROM unnest($1::int[], $2::bigint[]) AS c(id, n) WHERE s.id = c.id`, ids, counts)
	return err
}

// EndSourceSync records that a session closed on the sources, with the class of its failure ("" for none). The
// burst is over, and its end time is set, when the last open session closes.
func (d *DB) EndSourceSync(ctx context.Context, sourceIDs []int, failure string) error {
	_, err := d.Pool.Exec(ctx, `UPDATE sources SET
		sync_finished_at = CASE WHEN sync_active <= 1 THEN now() ELSE sync_finished_at END,
		sync_error       = coalesce(sync_error, NULLIF($2, '')),
		sync_active      = greatest(sync_active - 1, 0)
		WHERE id = ANY($1) AND sync_active > 0`, sourceIDs, failure)
	return err
}

// InterruptSourceSyncs ends the sessions that were open when the server stopped: their streams are gone
// whatever the client does next. Called once at start-up.
func (d *DB) InterruptSourceSyncs(ctx context.Context) error {
	_, err := d.Pool.Exec(ctx, `UPDATE sources SET sync_active = 0, sync_finished_at = now(), sync_error = coalesce(sync_error, 'server restarted')
		WHERE sync_active > 0`)
	return err
}

// MarkIndexChanged records that a sync session changed the paths of a source,
// which makes its folder statistics stale.
func (d *DB) MarkIndexChanged(ctx context.Context, sourceID int) error {
	_, err := d.Pool.Exec(ctx, invalidateFolders, sourceID)
	return err
}
