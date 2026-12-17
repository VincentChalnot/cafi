package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// LoadScope compiles what a user may reach: the sources they own (implicit admin),
// the grants of the user and of their groups, intersected with the narrowing of
// the credential (nil: none) and capped at browse and content for a read token.
func (d *DB) LoadScope(ctx context.Context, userID int, narrow []authz.Narrow, readOnly bool) (authz.Scope, error) {
	var owned []int
	rows, err := d.Pool.Query(ctx, `SELECT id FROM sources WHERE user_id = $1`, userID)
	if err != nil {
		return authz.Scope{}, err
	}
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return authz.Scope{}, err
		}
		owned = append(owned, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return authz.Scope{}, err
	}
	rows, err = d.Pool.Query(ctx,
		`SELECT source_id, path_prefix, effect = 'deny', permissions FROM grants
		  WHERE user_id = $1 OR group_id IN (SELECT group_id FROM group_members WHERE user_id = $1)`, userID)
	if err != nil {
		return authz.Scope{}, err
	}
	defer rows.Close()
	var grants []authz.Grant
	for rows.Next() {
		var g authz.Grant
		var perms []string
		if err := rows.Scan(&g.SourceID, &g.Prefix, &g.Deny, &perms); err != nil {
			return authz.Scope{}, err
		}
		for _, p := range perms {
			g.Perms = append(g.Perms, authz.Perm(p))
		}
		grants = append(grants, g)
	}
	if err := rows.Err(); err != nil {
		return authz.Scope{}, err
	}
	return authz.Compile(userID, owned, grants, narrow, readOnly), nil
}

// ---- groups ----

// Group is a named set of users of the organisation.
type Group struct {
	ID      int
	Name    string
	Origin  string
	Members int
}

// EnsureGroup returns the id of a group, creating it with the given origin.
func (d *DB) EnsureGroup(ctx context.Context, name, origin string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx, `
		INSERT INTO groups (name, origin) VALUES ($1, $2)
		ON CONFLICT (org_id, name) DO UPDATE SET name = excluded.name RETURNING id`, name, origin).Scan(&id)
	return id, err
}

// GroupByName finds a group (ErrNotFound when none).
func (d *DB) GroupByName(ctx context.Context, name string) (*Group, error) {
	var g Group
	err := d.Pool.QueryRow(ctx, `SELECT id, name, origin, (SELECT count(*) FROM group_members m WHERE m.group_id = g.id) FROM groups g WHERE name = $1`, name).
		Scan(&g.ID, &g.Name, &g.Origin, &g.Members)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return &g, err
}

// ListGroups lists the groups by name.
func (d *DB) ListGroups(ctx context.Context) ([]Group, error) {
	rows, err := d.Pool.Query(ctx, `SELECT id, name, origin, (SELECT count(*) FROM group_members m WHERE m.group_id = g.id) FROM groups g ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Group
	for rows.Next() {
		var g Group
		if err := rows.Scan(&g.ID, &g.Name, &g.Origin, &g.Members); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// SetMember adds a user to a group by hand (origin local), or removes them.
func (d *DB) SetMember(ctx context.Context, groupID, userID int, member bool) error {
	if member {
		_, err := d.Pool.Exec(ctx, `INSERT INTO group_members (group_id, user_id, origin) VALUES ($1, $2, 'local') ON CONFLICT DO NOTHING`, groupID, userID)
		return err
	}
	_, err := d.Pool.Exec(ctx, `DELETE FROM group_members WHERE group_id = $1 AND user_id = $2`, groupID, userID)
	return err
}

// GroupMembers lists the usernames of a group.
func (d *DB) GroupMembers(ctx context.Context, groupID int) ([]string, error) {
	rows, err := d.Pool.Query(ctx, `SELECT u.username FROM group_members m JOIN users u ON u.id = m.user_id WHERE m.group_id = $1 ORDER BY 1`, groupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// SyncProviderGroups makes the membership of a user in the given mapped groups
// exactly what the provider said: want maps each mapped Cafi group to whether the
// user is in it. Memberships an admin added by hand are never removed, and groups
// the synchronisation does not know are left alone.
//
// It returns what changed: "+name" for a membership added, "-name" for one removed.
func (d *DB) SyncProviderGroups(ctx context.Context, userID int, want map[string]bool) ([]string, error) {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	changes, err := syncProviderGroups(ctx, tx, userID, want)
	if err != nil {
		return nil, err
	}
	return changes, tx.Commit(ctx)
}

func syncProviderGroups(ctx context.Context, tx pgx.Tx, userID int, want map[string]bool) ([]string, error) {
	var changes []string
	for name, in := range want {
		var gid int
		if err := tx.QueryRow(ctx, `
			INSERT INTO groups (name, origin) VALUES ($1, 'idp')
			ON CONFLICT (org_id, name) DO UPDATE SET name = excluded.name RETURNING id`, name).Scan(&gid); err != nil {
			return nil, err
		}
		var tag pgconn.CommandTag
		var err error
		if in {
			tag, err = tx.Exec(ctx, `INSERT INTO group_members (group_id, user_id, origin) VALUES ($1, $2, 'idp') ON CONFLICT DO NOTHING`, gid, userID)
			if err == nil && tag.RowsAffected() > 0 {
				changes = append(changes, "+"+name)
			}
		} else {
			tag, err = tx.Exec(ctx, `DELETE FROM group_members WHERE group_id = $1 AND user_id = $2 AND origin = 'idp'`, gid, userID)
			if err == nil && tag.RowsAffected() > 0 {
				changes = append(changes, "-"+name)
			}
		}
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(changes)
	return changes, nil
}

// ---- grants ----

// GrantRow is a grant with the names of its principal and source.
type GrantRow struct {
	ID         int64
	User       *string
	Group      *string
	SourceID   int
	SourceCode string
	Owner      string
	Prefix     string
	Deny       bool
	Perms      []string
	Note       string
	CreatedAt  time.Time
}

// Principal names the subject of the grant.
func (g GrantRow) Principal() string {
	if g.User != nil {
		return "user " + *g.User
	}
	return "group " + *g.Group
}

// NewGrant is a grant to create; exactly one of UserID and GroupID is set.
type NewGrant struct {
	UserID, GroupID *int
	SourceID        int
	Prefix          string
	Deny            bool
	Perms           []authz.Perm
	CreatedBy       *int
	Note            string
}

// AddGrant records a grant.
func (d *DB) AddGrant(ctx context.Context, g NewGrant) (int64, error) {
	if len(g.Perms) == 0 {
		return 0, errors.New("a grant needs at least one permission")
	}
	effect := "allow"
	if g.Deny {
		effect = "deny"
	}
	perms := make([]string, len(g.Perms))
	for i, p := range g.Perms {
		perms[i] = string(p)
	}
	var id int64
	err := d.Pool.QueryRow(ctx, `
		INSERT INTO grants (user_id, group_id, source_id, path_prefix, effect, permissions, created_by, note)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id`,
		g.UserID, g.GroupID, g.SourceID, authz.Clean(g.Prefix), effect, perms, g.CreatedBy, g.Note).Scan(&id)
	return id, err
}

// DeleteGrant removes a grant by id (ErrNotFound when none).
func (d *DB) DeleteGrant(ctx context.Context, id int64) error {
	tag, err := d.Pool.Exec(ctx, `DELETE FROM grants WHERE id = $1`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// GrantFilter narrows ListGrants; zero values mean "any".
type GrantFilter struct {
	UserID, GroupID, SourceID int
}

// ListGrants lists grants, by source then principal.
func (d *DB) ListGrants(ctx context.Context, f GrantFilter) ([]GrantRow, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT g.id, u.username, gr.name, g.source_id, s.code, o.username, g.path_prefix, g.effect = 'deny', g.permissions, g.note, g.created_at
		  FROM grants g
		  JOIN sources s ON s.id = g.source_id JOIN users o ON o.id = s.user_id
		  LEFT JOIN users u ON u.id = g.user_id LEFT JOIN groups gr ON gr.id = g.group_id
		 WHERE ($1 = 0 OR g.user_id = $1) AND ($2 = 0 OR g.group_id = $2) AND ($3 = 0 OR g.source_id = $3)
		 ORDER BY o.username, s.code, g.path_prefix, g.id`, f.UserID, f.GroupID, f.SourceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []GrantRow
	for rows.Next() {
		var g GrantRow
		if err := rows.Scan(&g.ID, &g.User, &g.Group, &g.SourceID, &g.SourceCode, &g.Owner, &g.Prefix, &g.Deny, &g.Perms, &g.Note, &g.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// ResolveSource finds a source by code; owner disambiguates when two users have
// a source of the same code.
func (d *DB) ResolveSource(ctx context.Context, code, owner string) (int, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT s.id, u.username FROM sources s JOIN users u ON u.id = s.user_id
		 WHERE s.code = $1 AND ($2 = '' OR u.username = $2) ORDER BY s.id`, code, owner)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var ids []int
	var owners []string
	for rows.Next() {
		var id int
		var o string
		if err := rows.Scan(&id, &o); err != nil {
			return 0, err
		}
		ids, owners = append(ids, id), append(owners, o)
	}
	switch {
	case len(ids) == 0:
		return 0, fmt.Errorf("no source %q", code)
	case len(ids) > 1:
		return 0, fmt.Errorf("source code %q exists for several owners (%s): add --owner", code, strings.Join(owners, ", "))
	}
	return ids[0], rows.Err()
}

// ---- web token narrowing ----

// SetWebTokenNarrow stores the narrowing of a token (nil clears it).
func (d *DB) SetWebTokenNarrow(ctx context.Context, tokenID int, narrow []authz.Narrow) error {
	var raw []byte
	if narrow != nil {
		var err error
		if raw, err = json.Marshal(narrow); err != nil {
			return err
		}
	}
	_, err := d.Pool.Exec(ctx, `UPDATE web_tokens SET narrow = $2 WHERE id = $1`, tokenID, raw)
	return err
}

// EffectiveGrants are the grants that apply to a user: their own and those of their
// groups, with the principal's name, for the effective-rights report.
func (d *DB) EffectiveGrants(ctx context.Context, userID int) ([]GrantRow, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT g.id, u.username, gr.name, g.source_id, s.code, o.username, g.path_prefix, g.effect = 'deny', g.permissions, g.note, g.created_at
		  FROM grants g
		  JOIN sources s ON s.id = g.source_id JOIN users o ON o.id = s.user_id
		  LEFT JOIN users u ON u.id = g.user_id LEFT JOIN groups gr ON gr.id = g.group_id
		 WHERE g.user_id = $1 OR g.group_id IN (SELECT group_id FROM group_members WHERE user_id = $1)
		 ORDER BY o.username, s.code, g.path_prefix, g.id`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []GrantRow
	for rows.Next() {
		var g GrantRow
		if err := rows.Scan(&g.ID, &g.User, &g.Group, &g.SourceID, &g.SourceCode, &g.Owner, &g.Prefix, &g.Deny, &g.Perms, &g.Note, &g.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// OwnedSource is a source with its owner, for reports.
type OwnedSource struct {
	ID    int
	Code  string
	Owner string
}

// SourcesOf lists the sources a user owns.
func (d *DB) SourcesOf(ctx context.Context, userID int) ([]OwnedSource, error) {
	rows, err := d.Pool.Query(ctx, `SELECT s.id, s.code, u.username FROM sources s JOIN users u ON u.id = s.user_id WHERE s.user_id = $1 ORDER BY s.code`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OwnedSource
	for rows.Next() {
		var s OwnedSource
		if err := rows.Scan(&s.ID, &s.Code, &s.Owner); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// SourceLabels maps source ids to "code (owner)".
func (d *DB) SourceLabels(ctx context.Context) (map[int]string, error) {
	rows, err := d.Pool.Query(ctx, `SELECT s.id, s.code || ' (' || u.username || ')' FROM sources s JOIN users u ON u.id = s.user_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int]string{}
	for rows.Next() {
		var id int
		var l string
		if err := rows.Scan(&id, &l); err != nil {
			return nil, err
		}
		out[id] = l
	}
	return out, rows.Err()
}
