package db

import (
	"context"
	"testing"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

// An instance that ran the Paperless migration (00067) upgrades past its removal: the unexecuted
// copy_to_paperless operations leave with their events, the other operations stay, and the schema
// can no longer hold the kind. Rolling the removal back restores the schema, not the data.
func TestUpgradeFromPaperlessRemovesItsData(t *testing.T) {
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
	var userID, srcID, blobID, planID, keepOp, paperlessOp int64
	one := func(dst *int64, q string, args ...any) {
		t.Helper()
		if err := d.Pool.QueryRow(ctx, q, args...).Scan(dst); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	one(&userID, `INSERT INTO users (username) VALUES ('vincent') RETURNING id`)
	one(&srcID, `INSERT INTO sources (user_id, code) VALUES ($1, 'home') RETURNING id`, userID)
	one(&blobID, `INSERT INTO blobs (blake3, size, mime_type) VALUES ('aa', 1, 'application/pdf') RETURNING id`)
	exec(`INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime) VALUES ($1, 'docs', 'a.pdf', $2, 1)`, srcID, blobID)
	exec(`INSERT INTO theme_categories (canonical, paperless) VALUES ('Factures', true)`)
	one(&planID, `INSERT INTO tidy_plans (name, scope, layout_hash, taxonomy_ver, created_by) VALUES ('Paperless', '{"manual": true}', 'h', 'v', $1) RETURNING id`, userID)
	for _, op := range []struct {
		dst  *int64
		kind string
	}{{&keepOp, "delete_copy"}, {&paperlessOp, "copy_to_paperless"}} {
		one(op.dst, `INSERT INTO tidy_ops (plan_id, seq, kind, node_type, src_source_id, src_path, basis, rationale) VALUES ($1, 1, $2, 'file', $3, $2, '{}', '{}') RETURNING id`, planID, op.kind, srcID)
		exec(`INSERT INTO tidy_op_events (op_id, event) VALUES ($1, 'created')`, *op.dst)
	}
	exec(`INSERT INTO paperless_decisions (blob_id, action, op_id, decided_by) VALUES ($1, 'send', $2, $3)`, blobID, paperlessOp, userID)

	if err := d.Up(ctx); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	var ops, events, tables, cols int
	count := func(dst *int, q string, args ...any) {
		t.Helper()
		if err := d.Pool.QueryRow(ctx, q, args...).Scan(dst); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	count(&ops, `SELECT count(*) FROM tidy_ops WHERE id = $1`, keepOp)
	if ops != 1 {
		t.Errorf("the delete_copy operation is gone")
	}
	count(&ops, `SELECT count(*) FROM tidy_ops WHERE id = $1`, paperlessOp)
	count(&events, `SELECT count(*) FROM tidy_op_events WHERE op_id = $1`, paperlessOp)
	if ops != 0 || events != 0 {
		t.Errorf("copy_to_paperless operation kept: %d ops, %d events", ops, events)
	}
	count(&tables, `SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name LIKE '%paperless%'`)
	count(&cols, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND column_name = 'paperless'`)
	if tables != 0 || cols != 0 {
		t.Errorf("Paperless schema left: %d tables, %d columns", tables, cols)
	}
	if _, err := d.Pool.Exec(ctx, `INSERT INTO tidy_ops (plan_id, seq, kind, node_type, src_source_id, src_path, basis, rationale) VALUES ($1, 9, 'copy_to_paperless', 'file', $2, 'x', '{}', '{}')`, planID, srcID); err == nil {
		t.Error("the schema still accepts copy_to_paperless")
	}
	count(&ops, `SELECT count(*) FROM tidy_plans WHERE id = $1`, planID)
	if ops != 1 {
		t.Errorf("a Paperless plan that still holds an operation was deleted")
	}
}
