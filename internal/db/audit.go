package db

import (
	"context"
	"encoding/json"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// AuditEntry is one row of the audit log. Subject is small and holds identifiers,
// counts and hashes: never file content, an excerpt, a token or a query text.
type AuditEntry struct {
	ActorUserID *int
	Via         string // session:<id prefix>, idp_token, web_token:<name>, cli, system
	Action      string
	SourceID    *int
	PathPrefix  string
	Subject     map[string]any
	IP          string
	RequestID   string
	Outcome     string // ok (default), denied, error
}

// Audit appends a row to the audit log.
func (d *DB) Audit(ctx context.Context, e AuditEntry) error {
	subject := e.Subject
	if subject == nil {
		subject = map[string]any{}
	}
	raw, err := json.Marshal(subject)
	if err != nil {
		return err
	}
	if e.Outcome == "" {
		e.Outcome = "ok"
	}
	var prefix, ip, req *string
	if e.PathPrefix != "" {
		prefix = &e.PathPrefix
	}
	if e.IP != "" {
		ip = &e.IP
	}
	if e.RequestID != "" {
		req = &e.RequestID
	}
	_, err = d.Pool.Exec(ctx, `INSERT INTO audit_log (actor_user_id, via, action, source_id, path_prefix, subject, ip, request_id, outcome)
		VALUES ($1, $2, $3, $4, $5, $6, $7::inet, $8, $9)`, e.ActorUserID, e.Via, e.Action, e.SourceID, prefix, raw, ip, req, e.Outcome)
	return err
}

// AuditRow is a row read back, with the actor's name.
type AuditRow struct {
	ID         int64
	At         time.Time
	Actor      *string
	ActorID    *int
	Via        string
	Action     string
	SourceCode *string
	PathPrefix *string
	Subject    map[string]any
	IP         *string
	RequestID  *string
	Outcome    string
}

// AuditFilter narrows ListAudit; zero values mean "any".
type AuditFilter struct {
	Action string
	Actor  string // username
	Since  time.Time
	Until  time.Time
	// Mine restricts to the caller's own rows (and shows them whatever their source).
	Mine   bool
	Limit  int
	Offset int
}

// ListAudit returns the audit rows the scope may read, newest first. Everyone reads
// their own rows; rows about a source are read by those who administer the whole of
// it, rows about no source (sign-ins, accounts) by those who administer a source.
func (d *DB) ListAudit(ctx context.Context, sc authz.Scope, f AuditFilter) ([]AuditRow, int, error) {
	var a sqlArgs
	visible := "a.actor_user_id = " + a.add(sc.UserID)
	if !f.Mine {
		parts := []string{visible}
		if sc.CanSomewhere(authz.Admin) {
			parts = append(parts, "a.source_id IS NULL")
		}
		if full := sc.FullSources(authz.Admin); len(full) > 0 {
			ids := make([]int32, len(full))
			for i, id := range full {
				ids[i] = int32(id)
			}
			parts = append(parts, "a.source_id = ANY("+a.add(ids)+")")
		}
		visible = "(" + join(parts, " OR ") + ")"
	}
	where := visible
	if f.Action != "" {
		where += " AND a.action = " + a.add(f.Action)
	}
	if f.Actor != "" {
		where += " AND u.username = " + a.add(f.Actor)
	}
	if !f.Since.IsZero() {
		where += " AND a.at >= " + a.add(f.Since)
	}
	if !f.Until.IsZero() {
		where += " AND a.at < " + a.add(f.Until)
	}
	var total int
	if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_log a LEFT JOIN users u ON u.id = a.actor_user_id WHERE `+where, a.vals...).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := d.Pool.Query(ctx, `SELECT a.id, a.at, u.username, a.actor_user_id, a.via, a.action, s.code, a.path_prefix, a.subject, host(a.ip), a.request_id, a.outcome
		FROM audit_log a LEFT JOIN users u ON u.id = a.actor_user_id LEFT JOIN sources s ON s.id = a.source_id
		WHERE `+where+` ORDER BY a.id DESC LIMIT `+a.add(f.Limit)+` OFFSET `+a.add(f.Offset), a.vals...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []AuditRow
	for rows.Next() {
		var r AuditRow
		var subject []byte
		if err := rows.Scan(&r.ID, &r.At, &r.Actor, &r.ActorID, &r.Via, &r.Action, &r.SourceCode, &r.PathPrefix, &subject, &r.IP, &r.RequestID, &r.Outcome); err != nil {
			return nil, 0, err
		}
		_ = json.Unmarshal(subject, &r.Subject)
		out = append(out, r)
	}
	return out, total, rows.Err()
}

// PurgeAudit deletes the rows older than a date: the one way a row ever leaves the
// log, explicit and never part of normal running.
func (d *DB) PurgeAudit(ctx context.Context, before time.Time) (int64, error) {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL cafi.audit_purge = 'on'`); err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, `DELETE FROM audit_log WHERE at < $1`, before)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), tx.Commit(ctx)
}

func join(parts []string, sep string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += sep
		}
		out += p
	}
	return out
}

// UserNames maps user ids to usernames (for names next to decisions and conflicts).
func (d *DB) UserNames(ctx context.Context, ids []int) (map[int]string, error) {
	out := map[int]string{}
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := d.Pool.Query(ctx, `SELECT id, username FROM users WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int
		var n string
		if err := rows.Scan(&id, &n); err != nil {
			return nil, err
		}
		out[id] = n
	}
	return out, rows.Err()
}
