package db

import (
	"context"
	"testing"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

// legacyTaxonomy builds a database at the schema before the personal taxonomy (one global
// taxonomy, one endpoint state, a label vector) with the given owners of sources, plus a login
// account that owns nothing, and upgrades it.
func legacyTaxonomy(t *testing.T, sourceOwners ...string) (*DB, map[string]int64) {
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
	ids := map[string]int64{}
	for _, u := range append(sourceOwners, "oidc-login") {
		var id int64
		if err := d.Pool.QueryRow(ctx, `INSERT INTO users (username) VALUES ($1) RETURNING id`, u).Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids[u] = id
	}
	for _, u := range sourceOwners {
		exec(`INSERT INTO sources (user_id, code) VALUES ($1, 'home')`, ids[u])
	}
	var cat int64
	if err := d.Pool.QueryRow(ctx, `INSERT INTO theme_categories (canonical, status) VALUES ('Factures', 'validated') RETURNING id`).Scan(&cat); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO theme_labels (label, display, category_id, pinned) VALUES ('facture edf', 'Facture EDF', $1, true), ('musique', 'Musique', NULL, false)`, cat)
	exec(`INSERT INTO embedding_models (code, dimension, active) VALUES ('m', 2, true)`)
	exec(`INSERT INTO label_embeddings (model_id, label, embedding) SELECT id, 'musique', '[1,0]'::public.halfvec FROM embedding_models`)
	exec(`INSERT INTO llm_state (state, model) VALUES ('up', 'qwen')`)
	if err := d.Up(ctx); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	return d, ids
}

func countOf(t *testing.T, d *DB, q string, args ...any) int {
	t.Helper()
	var n int
	if err := d.Pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

// An instance with one owner of sources keeps its taxonomy and endpoint state for them, whatever
// the number of login accounts.
func TestUpgradeGivesTheTaxonomyToTheOnlySourceOwner(t *testing.T) {
	d, ids := legacyTaxonomy(t, "vincent")
	owner := ids["vincent"]
	for _, table := range []string{"theme_categories", "theme_labels", "label_embeddings", "llm_state"} {
		if n := countOf(t, d, `SELECT count(*) FROM `+table+` WHERE owner_id = $1`, owner); n == 0 {
			t.Errorf("%s: nothing kept for the owner", table)
		}
		if n := countOf(t, d, `SELECT count(*) FROM `+table+` WHERE owner_id IS DISTINCT FROM $1`, owner); n != 0 {
			t.Errorf("%s: %d rows of someone else", table, n)
		}
	}
	// Another owner can now have the same names.
	ctx := context.Background()
	if _, err := d.CreateCategory(ctx, int(ids["oidc-login"]), "Factures"); err != nil {
		t.Errorf("a second owner cannot reuse a category name: %v", err)
	}
	cats, loose, err := d.Taxonomy(ctx, int(owner))
	if err != nil || len(cats) != 1 || len(cats[0].Labels) != 1 || len(loose) != 1 {
		t.Errorf("taxonomy after upgrade: %+v %+v %v", cats, loose, err)
	}
}

// With several owners the old shared taxonomy cannot be attributed: it is kept out of everyone's
// reach (not copied, not handed to the first user) and the caches are dropped.
func TestUpgradeQuarantinesAnAmbiguousTaxonomy(t *testing.T) {
	d, ids := legacyTaxonomy(t, "vincent", "alice")
	ctx := context.Background()
	for _, u := range []string{"vincent", "alice", "oidc-login"} {
		cats, loose, err := d.Taxonomy(ctx, int(ids[u]))
		if err != nil || len(cats) != 0 || len(loose) != 0 {
			t.Errorf("%s sees the legacy taxonomy: %+v %+v %v", u, cats, loose, err)
		}
		if v, _ := d.Vocabulary(ctx, int(ids[u])); len(v) != 0 {
			t.Errorf("%s is offered %v", u, v)
		}
		if st, _ := d.GetLLMState(ctx, int(ids[u])); st != nil {
			t.Errorf("%s sees an endpoint state: %+v", u, st)
		}
	}
	if n := countOf(t, d, `SELECT count(*) FROM label_embeddings`) + countOf(t, d, `SELECT count(*) FROM llm_state`); n != 0 {
		t.Errorf("%d cache rows kept without owner", n)
	}
	// New rows must be owned.
	if _, err := d.Pool.Exec(ctx, `INSERT INTO theme_categories (canonical) VALUES ('Orpheline')`); err == nil {
		t.Error("a category without owner is accepted")
	}
	// Owners start their own.
	if _, err := d.CreateCategory(ctx, int(ids["vincent"]), "Factures"); err != nil {
		t.Errorf("owner cannot create a category: %v", err)
	}
}
