package main

import (
	"context"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

// Two users may both have a source "home": the commands that take --source need --owner then, and
// say so; with one user holding the code it is inferred.
func TestSourceCodesAreResolvedPerOwner(t *testing.T) {
	pool, dsn := testdb.PoolDSN(t)
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("CAFI_JWT_SECRET", strings.Repeat("s", 40))
	ctx := context.Background()
	d := db.New(pool)
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	ids := map[string]int{}
	for _, u := range []string{"vincent", "alice"} {
		uid, err := d.CreateUser(ctx, u)
		if err != nil {
			t.Fatal(err)
		}
		for _, code := range []string{"home", "only-" + u} {
			src, err := d.CreateSource(ctx, uid, code, 0, nil)
			if err != nil {
				t.Fatal(err)
			}
			ids[u+"/"+code] = src
			blob, _ := d.UpsertBlob(ctx, src, "b-"+u+code, "text/plain", 10)
			if err := d.UpsertFilePath(ctx, src, "Docs", "a.txt", blob, 1); err != nil {
				t.Fatal(err)
			}
			if _, err := d.RebuildFolders(ctx, src); err != nil {
				t.Fatal(err)
			}
		}
	}
	queued := func(u string) int {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM classify_queue WHERE source_id = $1`, ids[u+"/home"]).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// Ambiguous: the error names the code, the owners and the flag, and nothing was touched.
	for _, args := range [][]string{
		{"enqueue", "--source", "home"},
		{"rescan", "--source", "home"},
	} {
		_, err := run(t, classifyCmd(), args...)
		if err == nil || !strings.Contains(err.Error(), `"home"`) || !strings.Contains(err.Error(), "vincent") || !strings.Contains(err.Error(), "alice") || !strings.Contains(err.Error(), "--owner") {
			t.Errorf("classify %v: %v", args, err)
		}
	}
	if queued("vincent")+queued("alice") != 0 {
		t.Error("an ambiguous enqueue queued folders")
	}
	if _, err := run(t, foldersCmd(), "rebuild", "--source", "home"); err == nil || !strings.Contains(err.Error(), "--owner") {
		t.Errorf("folders rebuild: %v", err)
	}
	if _, err := run(t, classifyCmd(), "taxonomy", "list"); err == nil || !strings.Contains(err.Error(), "--owner") {
		t.Errorf("taxonomy list: %v", err)
	}
	if _, err := run(t, classifyCmd(), "enqueue", "--source", "home", "--owner", "nobody"); err == nil || !strings.Contains(err.Error(), "no source") {
		t.Errorf("unknown owner: %v", err)
	}

	// With --owner only that user's source is touched.
	if _, err := run(t, classifyCmd(), "enqueue", "--source", "home", "--owner", "alice"); err != nil {
		t.Fatal(err)
	}
	if queued("alice") == 0 || queued("vincent") != 0 {
		t.Errorf("queued: alice %d, vincent %d", queued("alice"), queued("vincent"))
	}
	if _, err := run(t, classifyCmd(), "taxonomy", "list", "--owner", "alice"); err != nil {
		t.Errorf("taxonomy list --owner: %v", err)
	}
	if _, err := run(t, foldersCmd(), "rebuild", "--source", "home", "--owner", "vincent"); err != nil {
		t.Errorf("folders rebuild --owner: %v", err)
	}

	// One owner holds the code: no flag needed.
	if out, err := run(t, classifyCmd(), "enqueue", "--source", "only-vincent"); err != nil || !strings.Contains(out, "queued") {
		t.Errorf("inferred owner: %q %v", out, err)
	}
	// Without --source, --owner narrows to that user's sources.
	if _, err := run(t, classifyCmd(), "enqueue", "--owner", "vincent"); err != nil {
		t.Fatal(err)
	}
	if queued("vincent") == 0 {
		t.Error("enqueue --owner without --source queued nothing for the user")
	}
	var foreign int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM classify_queue q JOIN sources s ON s.id = q.source_id JOIN users u ON u.id = s.user_id
		 WHERE u.username = 'alice' AND s.code = 'only-alice'`).Scan(&foreign); err != nil {
		t.Fatal(err)
	}
	if foreign != 0 {
		t.Error("enqueue --owner vincent queued alice's source")
	}
}
