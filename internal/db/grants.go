package db

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// LoadScope compiles only personal ownership. Spaces are a separate read relation.
func (d *DB) LoadScope(ctx context.Context, userID int, narrow []authz.Narrow, readOnly bool) (authz.Scope, error) {
	var owned []int
	rows, err := d.Pool.Query(ctx, `SELECT id FROM sources WHERE user_id = $1 AND retired_at IS NULL`, userID)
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
	return authz.Compile(userID, owned, nil, narrow, readOnly), nil
}

// ResolveSource finds a source by code; owner disambiguates when two users have
// a source of the same code.
func (d *DB) ResolveSource(ctx context.Context, code, owner string) (int, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT s.id, u.username FROM sources s JOIN users u ON u.id = s.user_id
		 WHERE s.retired_at IS NULL AND s.code = $1 AND ($2 = '' OR u.username = $2) ORDER BY s.id`, code, owner)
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
