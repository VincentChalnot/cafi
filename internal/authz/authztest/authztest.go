// Package authztest builds scopes for tests of packages outside internal/db.
package authztest

import (
	"context"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// Scope is what the user may reach: their own sources and their grants.
func Scope(t testing.TB, d *db.DB, userID int) authz.Scope {
	t.Helper()
	sc, err := d.LoadScope(context.Background(), userID, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	return sc
}
