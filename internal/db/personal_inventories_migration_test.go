package db

import (
	"context"
	"testing"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

// legacyInventories builds the schema of the shared-inventory release (migrations up to 00067: one global
// blob per digest, grants and groups) holding what an instance with one real OIDC user and a partner would,
// then returns the database still at that version.
func legacyInventories(t *testing.T, partner bool) (*DB, map[string]int64) {
	t.Helper()
	ctx := context.Background()
	d := New(testdb.Pool(t))
	provider, cleanup, err := d.newMigrationProvider()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if _, err := provider.UpTo(ctx, 67); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	id := func(q string, args ...any) int64 {
		t.Helper()
		var n int64
		if err := d.Pool.QueryRow(ctx, q, args...).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return n
	}
	ids := map[string]int64{}
	ids["vincent"] = id(`INSERT INTO users (username, display_name) VALUES ('vincent', 'Vincent') RETURNING id`)
	exec(`INSERT INTO identities (user_id, issuer, subject, email) VALUES ($1, 'https://auth.example/application/o/cafi/', 'sub-123', 'v@example.org')`, ids["vincent"])
	ids["homeSrc"] = id(`INSERT INTO sources (user_id, code) VALUES ($1, 'home') RETURNING id`, ids["vincent"])
	ids["shared"] = id(`INSERT INTO blobs (blake3, size, mime_type) VALUES ('d1', 10, 'text/plain') RETURNING id`)
	ids["only"] = id(`INSERT INTO blobs (blake3, size, mime_type) VALUES ('o1', 20, 'text/plain') RETURNING id`)
	exec(`INSERT INTO blob_content (blob_id, processor_code, content, char_count) VALUES ($1, 'text', 'only mine', 9), ($2, 'text', 'derived of a shared digest', 26)`, ids["only"], ids["shared"])
	for _, f := range [][3]any{{"Docs", "a.txt", ids["only"]}, {"Docs", "copy.txt", ids["shared"]}} {
		exec(`INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime) VALUES ($1, $2, $3, $4, 1)`, ids["homeSrc"], f[0], f[1], f[2])
	}
	// The machine token of the client, bound to the source; a web token narrowed to it.
	ids["token"] = id(`INSERT INTO tokens (user_id, name, token_hash, expire_at) VALUES ($1, 'client', 'x', now() + interval '1 day') RETURNING id`, ids["vincent"])
	exec(`INSERT INTO token_sources (token_id, source_id) VALUES ($1, $2)`, ids["token"], ids["homeSrc"])
	if partner {
		ids["partner"] = id(`INSERT INTO users (username) VALUES ('partner') RETURNING id`)
		ids["pSrc"] = id(`INSERT INTO sources (user_id, code) VALUES ($1, 'home') RETURNING id`, ids["partner"])
		exec(`INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime) VALUES ($1, 'Pics', 'same.txt', $2, 1)`, ids["pSrc"], ids["shared"])
		// The old model let one user administer another's source and bind a token to it.
		ids["group"] = id(`INSERT INTO groups (name) VALUES ('household') RETURNING id`)
		exec(`INSERT INTO group_members (group_id, user_id) VALUES ($1, $2)`, ids["group"], ids["partner"])
		exec(`INSERT INTO grants (source_id, group_id, effect, permissions, path_prefix) VALUES ($1, $2, 'allow', ARRAY['admin','browse','content','decide'], '')`, ids["homeSrc"], ids["group"])
		exec(`INSERT INTO token_sources (token_id, source_id) VALUES ($1, $2)`, ids["token"], ids["pSrc"])
	}
	return d, ids
}

// The only owner keeps everything: the inventory, what was derived from it, the identity, the machine token and its
// binding. Nothing is re-hashed and the old access list is gone.
func TestUpgradeKeepsASingleOwnersInventoryWhole(t *testing.T) {
	d, ids := legacyInventories(t, false)
	ctx := context.Background()
	if err := d.Up(ctx); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if n := countOf(t, d, `SELECT count(*) FROM blobs WHERE owner_id = $1`, ids["vincent"]); n != 2 {
		t.Errorf("%d blobs owned", n)
	}
	if n := countOf(t, d, `SELECT count(*) FROM blobs WHERE owner_id IS NULL`); n != 0 {
		t.Errorf("%d blobs without an owner", n)
	}
	if n := countOf(t, d, `SELECT count(*) FROM blob_content bc JOIN blobs b ON b.id = bc.blob_id WHERE b.owner_id = $1`, ids["vincent"]); n != 2 {
		t.Errorf("derivatives lost: %d", n)
	}
	if n := countOf(t, d, `SELECT count(*) FROM identities WHERE user_id = $1 AND subject = 'sub-123'`, ids["vincent"]); n != 1 {
		t.Error("the OIDC identity moved")
	}
	if n := countOf(t, d, `SELECT count(*) FROM token_sources WHERE token_id = $1`, ids["token"]); n != 1 {
		t.Errorf("the machine token's binding: %d", n)
	}
	if n := countOf(t, d, `SELECT count(DISTINCT version_id) FROM file_paths`); n != 2 {
		t.Errorf("file versions: %d", n)
	}
	// The user is the owner now; the old administration of sources is owner-only.
	if !countBool(t, d, `SELECT is_source_admin($1, $2)`, ids["homeSrc"], ids["vincent"]) {
		t.Error("the owner is not the administrator of his source")
	}
	// A migrated instance can share: spaces exist and can be built on its files.
	var space string
	if err := d.Pool.QueryRow(ctx, `INSERT INTO spaces (owner_id, name) VALUES ($1, 's') RETURNING id::text`, ids["vincent"]).Scan(&space); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, `INSERT INTO space_items (space_id, owner_id, source_id, path) VALUES ($1, $2, $3, 'Docs')`, space, ids["vincent"], ids["homeSrc"]); err != nil {
		t.Fatal(err)
	}
	if n := countOf(t, d, `SELECT count(*) FROM space_files WHERE space_id = $1 AND user_id = $2`, space, ids["vincent"]); n != 2 {
		t.Errorf("space files of the owner: %d", n)
	}
	roundTrip(t, d)
}

func countBool(t *testing.T, d *DB, q string, args ...any) bool {
	t.Helper()
	var b bool
	if err := d.Pool.QueryRow(context.Background(), q, args...).Scan(&b); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return b
}

// With two owners, a digest both hold is two blobs; the old derivatives of it stay on a pathless row that nobody
// holds; the old access list, and a machine token bound to somebody else's source, are gone.
func TestUpgradeSeparatesTwoOwnersAndEndsCrossOwnerAccess(t *testing.T) {
	d, ids := legacyInventories(t, true)
	ctx := context.Background()
	if err := d.Up(ctx); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if n := countOf(t, d, `SELECT count(*) FROM blobs WHERE blake3 = 'd1' AND owner_id IS NOT NULL`); n != 2 {
		t.Errorf("owner blobs of the shared digest: %d", n)
	}
	for _, u := range []string{"vincent", "partner"} {
		if n := countOf(t, d, `SELECT count(*) FROM file_paths f JOIN sources s ON s.id = f.source_id JOIN blobs b ON b.id = f.blob_id
			WHERE s.user_id = $1 AND b.owner_id = s.user_id AND b.blake3 = 'd1'`, ids[u]); n == 0 {
			t.Errorf("%s holds no blob of his own for the shared digest", u)
		}
	}
	// The derivatives of the ambiguous digest are not given to whoever was first.
	if n := countOf(t, d, `SELECT count(*) FROM blob_content bc JOIN blobs b ON b.id = bc.blob_id WHERE b.blake3 = 'd1' AND b.owner_id IS NOT NULL`); n != 0 {
		t.Errorf("derivatives of a shared digest moved to an owner: %d", n)
	}
	if n := countOf(t, d, `SELECT count(*) FROM blob_content bc JOIN blobs b ON b.id = bc.blob_id WHERE b.owner_id = $1`, ids["vincent"]); n != 1 {
		t.Errorf("the unambiguous derivatives: %d", n)
	}
	if n := countOf(t, d, `SELECT count(*) FROM grants`); n != 0 {
		t.Errorf("%d grants survive", n)
	}
	if countBool(t, d, `SELECT is_source_admin($1, $2)`, ids["homeSrc"], ids["partner"]) {
		t.Error("the partner still administers the owner's source")
	}
	if n := countOf(t, d, `SELECT count(*) FROM token_sources WHERE token_id = $1 AND source_id = $2`, ids["token"], ids["pSrc"]); n != 0 {
		t.Error("a token still reaches another owner's source")
	}
	if n := countOf(t, d, `SELECT count(*) FROM token_sources WHERE token_id = $1`, ids["token"]); n != 1 {
		t.Errorf("the token's own binding: %d", n)
	}
	// A file cannot be bound to a blob of another owner, and a token cannot be bound to another owner's source.
	if _, err := d.Pool.Exec(ctx, `UPDATE file_paths SET blob_id = (SELECT id FROM blobs WHERE blake3 = 'o1') WHERE source_id = $1`, ids["pSrc"]); err == nil {
		t.Error("a file was bound to another owner's blob")
	}
	if _, err := d.Pool.Exec(ctx, `INSERT INTO token_sources (token_id, source_id) VALUES ($1, $2)`, ids["token"], ids["pSrc"]); err == nil {
		t.Error("a token was bound to another owner's source")
	}
	roundTrip(t, d)
}

// roundTrip takes the schema back to the shared-inventory release and forward again, with the data in place.
func roundTrip(t *testing.T, d *DB) {
	t.Helper()
	ctx := context.Background()
	for countOf(t, d, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blobs' AND column_name = 'owner_id'`) > 0 ||
		countOf(t, d, `SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name IN ('spaces', 'space_items')`) > 0 {
		if err := d.Down(ctx); err != nil {
			t.Fatalf("down: %v", err)
		}
	}
	if n := countOf(t, d, `SELECT count(*) FROM (SELECT blake3 FROM blobs GROUP BY blake3 HAVING count(*) > 1) x`); n != 0 {
		t.Errorf("a digest has two blobs after the downgrade")
	}
	if n := countOf(t, d, `SELECT count(*) FROM file_paths WHERE blob_id IS NULL`); n != 0 {
		t.Errorf("files lost their blob")
	}
	if n := countOf(t, d, `SELECT count(*) FROM grants`); n != 0 {
		t.Errorf("the old access list came back: %d", n)
	}
	if err := d.Up(ctx); err != nil {
		t.Fatalf("up again: %v", err)
	}
}
