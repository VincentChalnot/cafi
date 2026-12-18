package main

import (
	"context"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
	"github.com/VincentChalnot/cafi/internal/tidy"
)

func TestTidyPlanCommands(t *testing.T) {
	pool, dsn := testdb.PoolDSN(t)
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("CAFI_JWT_SECRET", strings.Repeat("s", 40))
	ctx := context.Background()
	d := db.New(pool)
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, _ := d.CreateUser(ctx, "vincent")
	src, err := d.CreateSource(ctx, uid, "home", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	blob, _ := d.UpsertBlob(ctx, src, "b1", "application/pdf", 100)
	if err := d.UpsertFilePath(ctx, src, "Downloads/Impots", "a.pdf", blob, 1700000000); err != nil {
		t.Fatal(err)
	}
	if _, err := d.RebuildFolders(ctx, src); err != nil {
		t.Fatal(err)
	}
	var cat int
	if err := pool.QueryRow(ctx, `INSERT INTO theme_categories (owner_id, canonical, status) VALUES ($1, 'Impôts', 'validated') RETURNING id`, uid).Scan(&cat); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO theme_labels (owner_id, label, display, category_id) VALUES ($1, 'impots', 'impots', $2)`, uid, cat); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.InsertDecision(ctx, db.Decision{SourceID: src, NodeType: db.NodeFolder, Path: "Downloads/Impots", Kind: db.KindBlock, Theme: "impots", Confidence: 0.9, Source: db.SrcLLM, InputHash: "h"}); err != nil {
		t.Fatal(err)
	}

	if _, err := run(t, tidyCmd(), "plan", "create", "--user", "vincent"); err == nil {
		t.Fatal("create without a name")
	}
	out, err := run(t, tidyCmd(), "plan", "create", "--user", "vincent", "--name", "Spring")
	if err != nil || !strings.Contains(out, "plan 1 created: 1 operation(s) proposed") {
		t.Fatalf("%q %v", out, err)
	}
	for _, args := range [][]string{{"plan", "list", "--user", "vincent"}, {"plan", "show", "1", "--user", "vincent"}, {"plan", "regenerate", "1", "--user", "vincent"}} {
		out, err = run(t, tidyCmd(), args...)
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		// The command line shows counts, never names.
		if strings.Contains(out, "Impots") || strings.Contains(out, "Downloads") {
			t.Errorf("%v prints paths: %s", args, out)
		}
	}
	if out, _ := run(t, tidyCmd(), "plan", "show", "1", "--user", "vincent"); !strings.Contains(out, "move_folder") || !strings.Contains(out, "to move 100 B") {
		t.Fatalf("%s", out)
	}
	if out, _ := run(t, tidyCmd(), "plan", "regenerate", "1", "--user", "vincent"); !strings.Contains(out, "0 added, 1 unchanged") {
		t.Fatalf("%s", out)
	}
	if _, err := run(t, tidyCmd(), "plan", "show", "9", "--user", "vincent"); err == nil {
		t.Fatal("an unknown plan")
	}

	// Approve with the store, export with the command.
	store := tidy.NewStore(d, nil, nil)
	sc, _ := d.LoadScope(ctx, uid, nil, false)
	ops, _, _ := store.ListOps(ctx, sc, 1, tidy.OpFilter{})
	accepted := tidy.StateAccepted
	if _, err := store.PatchOp(ctx, sc, uid, 1, ops[0].ID, tidy.OpPatch{State: &accepted}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Approve(ctx, sc, uid, 1, tidy.ApproveRequest{}); err != nil {
		t.Fatal(err)
	}
	js, err := run(t, tidyCmd(), "plan", "export", "1", "--rev", "1", "--user", "vincent")
	if err != nil || !strings.Contains(js, `"dst_path": "Documents/Impôts"`) || !strings.Contains(js, `"sha256"`) {
		t.Fatalf("%s %v", js, err)
	}
	md, err := run(t, tidyCmd(), "plan", "export", "1", "--rev", "1", "--user", "vincent", "--md")
	if err != nil || !strings.Contains(md, "Move folder `home:Downloads/Impots` → `home:Documents/Impôts`") {
		t.Fatalf("%s %v", md, err)
	}
}
