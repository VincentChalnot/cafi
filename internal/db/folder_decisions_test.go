package db

import (
	"context"
	"fmt"
	"testing"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

// The decisions of all folders at once (FolderDecisionsCTE) are the ones FolderDecisionLateral finds folder by
// folder, whatever the history of a folder: latest wins, a human verdict beats a later model one, an undone verdict
// is ignored, a review flag raised after a human verdict shows, and under owner_priority the owner's verdict beats a
// later one of somebody else.
func TestFolderDecisionsInOneGoAreThoseOfTheLateral(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	owner, src := seedSource(t, d, sampleFiles)
	if _, err := d.RebuildFolders(ctx, src); err != nil {
		t.Fatal(err)
	}
	other, err := d.CreateUser(ctx, "guest")
	if err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	decide := func(path, kind, theme, source string, by *int, review bool) int64 {
		t.Helper()
		var id int64
		err := d.Pool.QueryRow(ctx, `INSERT INTO decisions (source_id, node_type, path, kind, theme, confidence, source, needs_review, decided_by, input_hash)
			VALUES ($1, 'folder', $2, $3, $4, 0.7, $5, $6, $7, $8) RETURNING id`, src, path, kind, theme, source, review, by, fmt.Sprint(path, kind, theme, source)).Scan(&id)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	// docs: the latest of two model verdicts. photos: a human verdict, then a later model one. code/app: the latest
	// verdict undone. docs/2021: a human verdict, then a review flag raised after it. code: nothing.
	decide("docs", "thematic_block", "old", "llm", nil, false)
	decide("docs", "mixed", "new", "llm", nil, true)
	decide("photos", "thematic_block", "holidays", "human", &owner, false)
	decide("photos", "mixed", "later", "llm", nil, false)
	decide("code/app", "project", "first", "llm", nil, false)
	undone := decide("code/app", "mixed", "second", "llm", nil, false)
	exec(`INSERT INTO decision_undos (decision_id, undone_by) VALUES ($1, $2)`, undone, owner)
	decide("docs/2021", "thematic_block", "invoices", "human", &owner, false)
	exec(`INSERT INTO review_flags (source_id, path, reason, change_ratio) VALUES ($1, 'docs/2021', 'content_changed', 0.5)`, src)

	read := func(q string, args ...any) map[string]string {
		t.Helper()
		rows, err := d.Pool.Query(ctx, q, args...)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := map[string]string{}
		for rows.Next() {
			var path string
			var id *int64
			var kind, theme, source, reason *string
			var conf *float64
			var review *bool
			if err := rows.Scan(&path, &id, &kind, &theme, &conf, &source, &review, &reason); err != nil {
				t.Fatal(err)
			}
			out[path] = fmt.Sprint(orNil(id), orNil(kind), orNil(theme), orNil(conf), orNil(source), orNil(review), orNil(reason))
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	cols := `f.path, cd.id, cd.kind, cd.theme, cd.confidence, cd.source, cd.needs_review, cd.review_reason`
	check := func(label string) {
		t.Helper()
		lateral := read(`SELECT `+cols+` FROM folders f JOIN sources s ON s.id = f.source_id `+FolderDecisionLateral+` WHERE f.source_id = $1`, src)
		set := read(`WITH `+FolderDecisionsCTE("$1")+` SELECT `+cols+` FROM folders f JOIN sources s ON s.id = f.source_id `+FolderDecisionsJoin+` WHERE f.source_id = $2`, []int32{int32(src)}, src)
		if len(lateral) < 5 || len(set) != len(lateral) {
			t.Fatalf("%s: %d folders by lateral, %d at once", label, len(lateral), len(set))
		}
		for path, want := range lateral {
			if set[path] != want {
				t.Errorf("%s: %q: lateral %s, at once %s", label, path, want, set[path])
			}
		}
	}
	check("last_writer")
	if got := read(`SELECT `+cols+` FROM folders f JOIN sources s ON s.id = f.source_id `+FolderDecisionLateral+` WHERE f.source_id = $1`, src); got["photos"] == got["docs"] || got["docs/2021"] == "" {
		t.Fatalf("the fixture does not distinguish the cases: %v", got)
	}

	// Under owner_priority the owner's verdict outranks a later one of somebody else.
	exec(`UPDATE sources SET decision_policy = 'owner_priority' WHERE id = $1`, src)
	decide("docs/2021", "project", "guest-says", "human", &other, false)
	check("owner_priority")
}

func orNil[T any](p *T) any {
	if p == nil {
		return "<nil>"
	}
	return *p
}
