package db

import (
	"context"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// ownerScope is what a user may reach: their own sources and their grants.
func ownerScope(t testing.TB, d *DB, userID int) authz.Scope {
	t.Helper()
	sc, err := d.LoadScope(context.Background(), userID, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	return sc
}
