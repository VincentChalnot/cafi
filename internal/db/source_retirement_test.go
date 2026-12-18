package db

import (
	"context"
	"fmt"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

// Removing a source must work however much history it has: audit rows, decisions and approved plan revisions are
// append-only or immutable, so the source is retired, never deleted. Its history stays, for its owner only.
func TestRetiringASourceKeepsItsHistoryAndItsAuditTrail(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	owner, _ := d.CreateUser(ctx, "owner")
	other, _ := d.CreateUser(ctx, "other")
	src, err := d.CreateSource(ctx, owner, "home", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	blob, err := d.UpsertBlob(ctx, src, "b1", "text/plain", 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.UpsertFilePath(ctx, src, "Docs", "a.txt", blob, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := d.RebuildFolders(ctx, src); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.InsertDecision(ctx, Decision{SourceID: src, NodeType: NodeFolder, Path: "Docs", Kind: KindBlock, Theme: "x", Confidence: 1, Source: SrcHuman, DecidedBy: &owner}); err != nil {
		t.Fatal(err)
	}
	var plan int64
	if err := d.Pool.QueryRow(ctx, `INSERT INTO tidy_plans (name, scope, layout_hash, taxonomy_ver, created_by) VALUES ('p', '{}', 'h', 'v', $1) RETURNING id`, owner).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, `INSERT INTO tidy_ops (plan_id, seq, kind, node_type, src_source_id, src_path, basis, rationale) VALUES ($1, 1, 'move_folder', 'folder', $2, 'Docs', '{}', '{}')`, plan, src); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, `INSERT INTO tidy_revisions (plan_id, rev, scope, ops, layout_hash, sha256, approved_by) VALUES ($1, 1, '{}', '[]', 'h', 's', $2)`, plan, owner); err != nil {
		t.Fatal(err)
	}
	if err := d.Audit(ctx, AuditEntry{ActorUserID: &owner, Via: "system", Action: "decision", SourceID: &src, PathPrefix: "Docs"}); err != nil {
		t.Fatal(err)
	}

	if err := d.DeleteSource(ctx, owner, "home"); err != nil {
		t.Fatalf("removing a source with history: %v", err)
	}
	if err := d.DeleteSource(ctx, owner, "home"); err == nil {
		t.Error("a retired source was removed twice")
	}
	// The history is there; the paths and the tree are not.
	for q, want := range map[string]int{
		`SELECT count(*) FROM decisions WHERE source_id = ` + fmt.Sprint(src):                              1,
		`SELECT count(*) FROM tidy_ops WHERE src_source_id = ` + fmt.Sprint(src):                           1,
		`SELECT count(*) FROM tidy_revisions`:                                                              1,
		`SELECT count(*) FROM audit_log WHERE source_id = ` + fmt.Sprint(src):                              2, // the decision and source_removed
		`SELECT count(*) FROM file_paths WHERE source_id = ` + fmt.Sprint(src) + ` AND deleted_at IS NULL`: 0,
		`SELECT count(*) FROM folders WHERE source_id = ` + fmt.Sprint(src):                                0,
	} {
		if n := countOf(t, d, q); n != want {
			t.Errorf("%s = %d, want %d", q, n, want)
		}
	}
	// The immutable and append-only guarantees are untouched.
	if _, err := d.Pool.Exec(ctx, `UPDATE tidy_revisions SET note = 'x'`); err == nil {
		t.Error("a revision was changed")
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE audit_log SET action = 'x'`); err == nil {
		t.Error("an audit row was changed")
	}
	// Its owner still reads the trail (the removal included); nobody else does.
	sc, err := d.LoadScope(ctx, owner, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	rows, _, err := d.ListAudit(ctx, sc, AuditFilter{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	actions := map[string]bool{}
	for _, r := range rows {
		actions[r.Action] = true
	}
	if !actions["decision"] || !actions["source_removed"] {
		t.Errorf("the owner's trail: %v", actions)
	}
	osc, _ := d.LoadScope(ctx, other, nil, false)
	if rows, _, err := d.ListAudit(ctx, osc, AuditFilter{Limit: 100}); err != nil || len(rows) != 0 {
		t.Errorf("another user's view of the trail: %d rows, %v", len(rows), err)
	}
	// The retired source reaches nobody, and its code is free again.
	if len(sc.Sources(authz.Browse)) != 0 {
		t.Error("the retired source is still in the owner's scope")
	}
	if _, err := d.CreateSource(ctx, owner, "home", 0, nil); err != nil {
		t.Errorf("the code of a retired source cannot be reused: %v", err)
	}
	if _, err := d.UpsertBlob(ctx, src, "b2", "text/plain", 5); err == nil {
		// A retired source takes no new file.
		if _, err := d.Pool.Exec(ctx, `INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime) SELECT $1, '', 'late.txt', id, 1 FROM blobs WHERE blake3 = 'b2'`, src); err == nil {
			t.Error("a retired source received a file")
		}
	}
}
