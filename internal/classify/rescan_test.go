package classify

import (
	"context"
	"fmt"
	"github.com/VincentChalnot/cafi/internal/authz/authztest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fakellm"
	"github.com/VincentChalnot/cafi/internal/markers"
)

func rescanTree(s *stack) {
	var files []seed
	for i := range 10 {
		files = append(files, seed{"Docs/Gros", "doc-" + string(rune('a'+i)) + ".txt", 1600000000 + int64(i), 100, ""})
	}
	files = append(files,
		seed{"Factures/EDF", "facture-edf-01.pdf", 1609459200, 1000, "application/pdf"},
		seed{"Factures/EDF", "facture-edf-02.pdf", 1612137600, 1000, "application/pdf"},
		seed{"Factures/Eau", "facture-eau-2021.pdf", 1609459200, 1000, "application/pdf"},
		seed{"Vrac", "a.txt", 1500000000, 10, ""},
		seed{"Vrac", "b.jpg", 1400000000, 10, "image/jpeg"},
	)
	s.add(files...)
	s.fake.SetDefault(folderOnly(func(*fakellm.ChatRequest) fakellm.Reply { return answer("thematic_block", "Divers", 0.9) }))
}

func (s *stack) askedFolders(from int) []string {
	var out []string
	for _, r := range s.fake.ChatRequests()[from:] {
		if p, ok := folderPathOf(r); ok && isFolderRequest(r) {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

func (s *stack) pending() []string {
	rows, err := s.d.Pool.Query(context.Background(), `SELECT path FROM classify_queue WHERE status = 'pending' ORDER BY path COLLATE "C"`)
	if err != nil {
		s.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var p string
		_ = rows.Scan(&p)
		out = append(out, p)
	}
	return out
}

func (s *stack) rescan() *db.RescanReport {
	s.t.Helper()
	if _, err := s.d.RebuildFolders(context.Background(), s.src); err != nil {
		s.t.Fatal(err)
	}
	rep, err := s.svc.Rescan(context.Background(), s.src)
	if err != nil {
		s.t.Fatal(err)
	}
	return rep
}

func TestARescanQueuesOnlyWhatChangedAndItsAncestors(t *testing.T) {
	s := newEmpty(t, "", false)
	rescanTree(s)
	ctx := context.Background()

	// A source nobody classified is left alone: a rescan is not a way to start classifying.
	if rep := s.rescan(); !rep.Skipped || len(s.pending()) != 0 {
		t.Fatalf("never classified: %+v %v", rep, s.pending())
	}

	s.enqueue("", false)
	s.drain()
	baseline := s.chatCount()

	// Nothing changed: nothing is queued, nothing is asked.
	if rep := s.rescan(); rep.Changed != 0 || rep.Requeued != 0 || rep.Flagged != 0 || len(s.pending()) != 0 {
		t.Fatalf("no change: %+v", rep)
	}

	// A file arrives in Factures/EDF: that folder and its ancestors, not its siblings.
	s.add(seed{"Factures/EDF", "facture-edf-03.pdf", 1614556800, 1000, "application/pdf"})
	rep := s.rescan()
	if rep.Changed != 1 || rep.ChangedPaths[0] != "Factures/EDF" || rep.Requeued != 3 {
		t.Fatalf("a new file: %+v", rep)
	}
	if got := strings.Join(s.pending(), "|"); got != "|Factures|Factures/EDF" {
		t.Errorf("queued: %q", got)
	}
	s.drain()
	if got := strings.Join(s.askedFolders(baseline), "|"); got != "|Factures|Factures/EDF" {
		t.Errorf("the model was asked about: %q", got)
	}
	if rep := s.rescan(); rep.Changed != 0 {
		t.Errorf("the rescan must settle once the folders are classified again: %+v", rep)
	}

	// A file modified in place (same name, other content) is a change too.
	id, err := s.d.UpsertBlob(ctx, s.src, "new-content-of-a", "text/plain", 99)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.d.UpsertFilePath(ctx, s.src, "Vrac", "a.txt", id, 1700000000); err != nil {
		t.Fatal(err)
	}
	if rep := s.rescan(); strings.Join(rep.ChangedPaths, "|") != "Vrac" || rep.Requeued != 2 {
		t.Errorf("modified file: %+v", rep)
	}
	s.drain()

	// A folder that disappears: its parent changed, and nothing is left behind for it.
	for _, f := range []string{"facture-eau-2021.pdf"} {
		if err := s.d.MarkFileDeleted(ctx, s.src, "Factures/Eau", f); err != nil {
			t.Fatal(err)
		}
	}
	rep = s.rescan()
	if strings.Join(rep.ChangedPaths, "|") != "|Factures" && strings.Join(rep.ChangedPaths, "|") != "Factures" {
		t.Errorf("a vanished folder changes its parent: %+v", rep)
	}
	var left int
	_ = s.d.Pool.QueryRow(ctx, `SELECT count(*) FROM classify_queue WHERE path = 'Factures/Eau'`).Scan(&left)
	var state int
	_ = s.d.Pool.QueryRow(ctx, `SELECT count(*) FROM classify_state WHERE path = 'Factures/Eau'`).Scan(&state)
	if left != 0 || state != 0 {
		t.Errorf("leftovers of a vanished folder: queue %d, state %d", left, state)
	}
	s.drain()
	// ...but its decisions stay on record.
	var hist int
	_ = s.d.Pool.QueryRow(ctx, `SELECT count(*) FROM decisions WHERE path = 'Factures/Eau'`).Scan(&hist)
	if hist == 0 {
		t.Error("the history of a vanished folder was deleted")
	}

	// A brand new folder gets its verdict.
	s.add(seed{"Photos/2024", "x.jpg", 1700000000, 10, "image/jpeg"})
	rep = s.rescan()
	if !strings.Contains(strings.Join(rep.ChangedPaths, "|"), "Photos/2024") || len(s.pending()) < 2 {
		t.Errorf("new folder: %+v %v", rep, s.pending())
	}
	s.drain()
	if s.current("Photos/2024") == nil {
		t.Error("the new folder was not classified")
	}
}

func TestARescanBaselinesWhatWasClassifiedBeforeSnapshotsExisted(t *testing.T) {
	s := newEmpty(t, "", false)
	rescanTree(s)
	s.enqueue("", false)
	s.drain()
	if _, err := s.d.Pool.Exec(context.Background(), `DELETE FROM classify_state`); err != nil {
		t.Fatal(err)
	}
	rep := s.rescan()
	if rep.Baselined == 0 || rep.Changed != 0 || rep.Requeued != 0 {
		t.Errorf("the first rescan takes the present as the baseline: %+v", rep)
	}
	s.add(seed{"Vrac", "c.txt", 1700000000, 10, ""})
	if rep := s.rescan(); rep.Changed != 1 || rep.Baselined != 0 {
		t.Errorf("then it sees changes: %+v", rep)
	}
}

func TestAHumanDecisionIsNeverOverwrittenButFlaggedWhenItsFolderChangedALot(t *testing.T) {
	s := newEmpty(t, "", false)
	rescanTree(s)
	ctx := context.Background()
	if _, err := s.svc.Correct(ctx, 1, s.src, db.NodeFolder, "Factures/EDF", db.KindBlock, "Énergie", "mine"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.svc.Correct(ctx, 1, s.src, db.NodeFolder, "Docs/Gros", db.KindBlock, "Documents", ""); err != nil {
		t.Fatal(err)
	}
	s.enqueue("", false)
	s.drain()
	before := s.chatCount()

	// A little change in a big folder: requeued, not flagged.
	s.add(seed{"Docs/Gros", "doc-new.txt", 1700000000, 100, ""})
	rep := s.rescan()
	if rep.Flagged != 0 {
		t.Errorf("1 file in 10 is not a lot: %+v", rep)
	}
	// A lot in a small one (2 files + 1 = +50 %): flagged.
	s.add(seed{"Factures/EDF", "facture-edf-03.pdf", 1614556800, 1000, "application/pdf"})
	rep = s.rescan()
	if rep.Flagged != 1 {
		t.Fatalf("flagged: %+v", rep)
	}
	s.drain()

	// The decision is untouched and the model was not asked about it.
	d := s.current("Factures/EDF")
	if d.Source != db.SrcHuman || d.Theme != "Énergie" {
		t.Errorf("the human decision was overwritten: %+v", d)
	}
	for _, p := range s.askedFolders(before) {
		if p == "Factures/EDF" || p == "Docs/Gros" {
			t.Errorf("the model was asked about a folder a human decided: %s", p)
		}
	}
	// The folder reports it: needs review, reason, in the review list's query.
	f, err := s.d.FolderOf(ctx, s.src, "Factures/EDF")
	if err != nil || f.Class == nil || !f.Class.NeedsReview || f.Class.ReviewReason == nil || *f.Class.ReviewReason != "content_changed" || f.Class.Source != db.SrcHuman {
		t.Fatalf("flagged folder: %+v %v", f.Class, err)
	}
	if f2, _ := s.d.FolderOf(ctx, s.src, "Docs/Gros"); f2.Class.NeedsReview {
		t.Error("the small change was flagged")
	}
	list, total, err := s.d.ListReview(ctx, authztest.Scope(t, s.d, 1), db.ReviewFilter{Filter: db.ReviewNeedsReview}, 10, 0)
	if err != nil || total != 1 || list[0].Path != "Factures/EDF" {
		t.Errorf("needs_review list: %v %d %v", list, total, err)
	}

	// The human confirms again: the flag closes, and there is nothing left to validate.
	if _, err := s.svc.Validate(ctx, 1, s.src, "Factures/EDF", ""); err != nil {
		t.Fatal(err)
	}
	if open, _ := s.d.HasOpenFlag(ctx, s.src, "Factures/EDF"); open {
		t.Error("the flag stays open after a new human decision")
	}
	if _, err := s.svc.Validate(ctx, 1, s.src, "Factures/EDF", ""); err != ErrNothingToValidate {
		t.Errorf("validating an unflagged human decision: %v", err)
	}
	if f, _ := s.d.FolderOf(ctx, s.src, "Factures/EDF"); f.Class.NeedsReview {
		t.Error("still flagged after confirming")
	}
	// The new baseline is the confirmed state: another rescan flags nothing.
	if rep := s.rescan(); rep.Flagged != 0 || rep.Changed != 0 {
		t.Errorf("after confirming: %+v", rep)
	}
}

func TestHumanChangeMeasure(t *testing.T) {
	names := func(n int) []int32 {
		out := make([]int32, n)
		for i := range out {
			out[i] = int32(i)
		}
		return out
	}
	cases := []struct {
		name           string
		oc, nc, os, ns int64
		on, nn         []int32
		min, max       float64
	}{
		{"nothing", 10, 10, 1000, 1000, names(10), names(10), 0, 0},
		{"one file in ten", 10, 11, 1000, 1100, names(10), names(11), 0.09, 0.1},
		{"half as many again", 2, 3, 2000, 3000, names(2), names(3), 0.33, 0.34},
		{"emptied", 10, 0, 1000, 0, names(10), nil, 1, 1},
		{"same count, other files", 4, 4, 400, 400, []int32{1, 2, 3, 4}, []int32{5, 6, 7, 8}, 1, 1},
		{"a big file grew", 5, 5, 100, 900, names(5), names(5), 0.88, 0.89},
		{"only sub-folders changed", 100, 150, 1000, 1500, nil, nil, 0.33, 0.34},
	}
	for _, c := range cases {
		if got := db.HumanChange(c.oc, c.nc, c.os, c.ns, c.on, c.nn); got < c.min-1e-9 || got > c.max+1e-9 {
			t.Errorf("%s: %.3f, want %.2f–%.2f", c.name, got, c.min, c.max)
		}
	}
}

// Dependency directories (D130): a vendor/ is named and counted in the summary of
// its folder and nothing else of it reaches the model; it is never classified; a
// folder known only by its vendor/ is a low-confidence project that says why.
func TestDependencyDirsAreCountedNotShownAndNeverClassified(t *testing.T) {
	s := newEmpty(t, "", false)
	ctx := context.Background()
	s.add(
		seed{"Sites/app", "composer.json", 1600000000, 100, "application/json"},
		seed{"Sites/app/src", "Shop.php", 1600000000, 100, "text/x-php"},
		seed{"Sites/app/vendor/acme/lib", "composer.json", 1600000000, 100, "application/json"},
		seed{"Sites/app/vendor/acme/lib/src", "Lib.php", 1600000000, 5000, "text/x-php"},
		seed{"Sites/app/vendor/acme/lib/src", "Util.php", 1600000000, 5000, "text/x-php"},
		seed{"Archives/ancien", "index.php", 1500000000, 100, "text/x-php"},
		seed{"Archives/ancien/vendor/acme/forms", "composer.json", 1500000000, 100, "application/json"},
		seed{"Archives/ancien/vendor/acme/forms", "Form.php", 1500000000, 4000, "text/x-php"},
		seed{"Documents/Vendor", "commande.pdf", 1550000000, 3000, "application/pdf"},
		seed{"Documents/packages", "offre.pdf", 1550000000, 3000, "application/pdf"},
	)
	s.fake.SetDefault(folderOnly(func(*fakellm.ChatRequest) fakellm.Reply { return answer("thematic_block", "Divers", 0.9) }))

	// The summary of a folder with a vendor/ below: named and counted, out of the figures.
	app, err := s.d.FolderOf(ctx, s.src, "Sites/app")
	if err != nil {
		t.Fatal(err)
	}
	sum, err := s.svc.builder.Build(ctx, app)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.DependencyDirs) != 1 || sum.DependencyDirs[0] != (DependencyInfo{Name: "vendor", Directories: 1, Files: 3}) {
		t.Errorf("dependency dirs: %+v", sum.DependencyDirs)
	}
	if sum.Stats.FilesTotal != 2 || sum.Stats.SizeMB != 0 || fmt.Sprint(sum.Stats.Types) != "[application/json: 1 text/x-php: 1]" {
		t.Errorf("stats must leave the vendor files out: %+v", sum.Stats)
	}
	var vendorEntry *SubEntry
	for i, e := range sum.Subfolders.Items {
		if e.Name == "vendor" {
			vendorEntry = &sum.Subfolders.Items[i]
		}
	}
	if vendorEntry == nil || !vendorEntry.DependencyDir || vendorEntry.Files != 3 || vendorEntry.Decision != nil {
		t.Errorf("the vendor sub-folder: %+v", vendorEntry)
	}
	if strings.Contains(sum.Render(), "acme") || strings.Contains(sum.Render(), "Lib.php") {
		t.Errorf("what is in the vendor directory leaked into the summary: %s", sum.Render())
	}
	// Folders with nothing of the kind keep the summary they had (no new keys).
	docs, _ := s.d.FolderOf(ctx, s.src, "Documents")
	plain, _ := s.svc.builder.Build(ctx, docs)
	if strings.Contains(plain.Render(), "dependency") {
		t.Errorf("a summary without dependency directories grew a key: %s", plain.Render())
	}

	// A queue left over from before the table knew about vendor/ is not worked off.
	if _, err := s.d.Pool.Exec(ctx, `INSERT INTO classify_queue (source_id, path, depth) VALUES ($1, 'Sites/app/vendor', 3)`, s.src); err != nil {
		t.Fatal(err)
	}
	s.enqueue("", false)
	s.drain()
	for _, p := range []string{"Sites/app/vendor", "Sites/app/vendor/acme/lib", "Archives/ancien/vendor"} {
		if d := s.current(p); d != nil {
			t.Errorf("%s was classified: %+v", p, d)
		}
	}
	for _, r := range s.fake.ChatRequests() {
		if body := fmt.Sprint(r); strings.Contains(body, "acme") || strings.Contains(body, "Lib.php") || strings.Contains(body, "Form.php") {
			t.Fatalf("a request mentions what is in a vendor directory: %.300s", body)
		}
	}
	// The thematic folders with the names are classified like any other.
	for _, p := range []string{"Documents/Vendor", "Documents/packages"} {
		if s.current(p) == nil {
			t.Errorf("%s holds documents and must be classified", p)
		}
	}
	// The orphan: a project candidate with the reason, then the model's say.
	old := s.current("Archives/ancien")
	if old == nil {
		t.Fatal("Archives/ancien was not classified")
	}
	var marker *db.Decision
	hist, err := s.d.Decisions(ctx, authztest.Scope(t, s.d, 1), s.src, db.NodeFolder, "Archives/ancien", 10)
	if err != nil {
		t.Fatal(err)
	}
	for i := range hist {
		if hist[i].Source == db.SrcMarker {
			marker = &hist[i]
		}
	}
	if marker == nil || marker.Kind != db.KindProject || !marker.NeedsReview || marker.Confidence >= 0.5 ||
		len(marker.Reasons) != 1 || !strings.Contains(marker.Reasons[0], "dependency dir without manifest") || !strings.Contains(marker.Reasons[0], "vendor/") {
		t.Errorf("marker decision of the orphan: %+v", marker)
	}
}

// After a change of the marker table (the upgrade that brings dependency
// directories), the folders are recomputed at startup and a rescan puts right
// what changed, with no new scan: the packages of a vendor tree stop being projects,
// the folder above them gets its verdict, and the stale verdicts are not counted.
func TestAChangedTableCorrectsTheVerdictsWithoutARescan(t *testing.T) {
	ctx := context.Background()
	s := newEmpty(t, "", false)
	s.add(
		seed{"Archives/ancien", "index.php", 1500000000, 100, "text/x-php"},
		seed{"Archives/ancien/vendor/acme/forms", "composer.json", 1500000000, 100, "application/json"},
		seed{"Archives/ancien/vendor/acme/forms", "Form.php", 1500000000, 4000, "text/x-php"},
		seed{"Archives/ancien/vendor/acme/orm", "composer.json", 1500000000, 100, "application/json"},
		seed{"Archives/ancien/vendor/acme/orm", "Orm.php", 1500000000, 4000, "text/x-php"},
		seed{"Documents", "lettre.txt", 1500000000, 100, "text/plain"},
	)
	upgraded := false
	s.fake.SetDefault(folderOnly(func(r *fakellm.ChatRequest) fakellm.Reply {
		p, _ := folderPathOf(r)
		if strings.HasSuffix(p, "acme/forms") || strings.HasSuffix(p, "acme/orm") || (upgraded && p == "Archives/ancien") {
			return answer("project", "Développement logiciel", 0.9)
		}
		return answer("thematic_block", "Divers", 0.9)
	}))

	// The table as it was: the packages of the vendor tree are projects.
	var names []string
	for _, d := range markers.Default().DependencyDirs() {
		names = append(names, d.Name)
	}
	f := filepath.Join(t.TempDir(), "before.yaml")
	if err := os.WriteFile(f, []byte("version: 1\nskip_dirs: [node_modules, .venv, venv]\ndisable_dependency_dirs: ["+strings.Join(names, ", ")+"]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	before, err := markers.Load(f)
	if err != nil {
		t.Fatal(err)
	}
	s.d.Markers = before
	if _, err := s.d.RebuildFolders(ctx, s.src); err != nil {
		t.Fatal(err)
	}
	s.enqueue("", false)
	s.drain()
	for _, p := range []string{"Archives/ancien/vendor/acme/forms", "Archives/ancien/vendor/acme/orm"} {
		if d := s.current(p); d == nil || d.Kind != db.KindProject {
			t.Fatalf("before: %s should be a project: %+v", p, d)
		}
	}
	if s.current("Archives/ancien") != nil && s.current("Archives/ancien").Kind == db.KindProject {
		t.Fatalf("before: the folder above was not a project")
	}
	uses := func() int64 {
		owner, err := s.d.SourceOwner(ctx, s.src)
		if err != nil {
			t.Fatal(err)
		}
		out, err := s.d.ThemeUses(ctx, owner)
		if err != nil {
			t.Fatal(err)
		}
		var n int64
		for _, u := range out {
			if u.Display == "Développement logiciel" {
				n += u.Uses
			}
		}
		return n
	}
	if n := uses(); n != 2 {
		t.Fatalf("before: %d decisions on software development, want the 2 packages", n)
	}

	// The upgrade: the default table. The server finds the source stale at startup,
	// rebuilds its folders, then rescans (what the folder worker's hook does).
	s.d.Markers, upgraded = nil, true
	if ids, _ := s.d.SourcesNeedingFolders(ctx); len(ids) != 1 {
		t.Fatalf("the source must need a rebuild: %v", ids)
	}
	rep := s.rescan()
	if rep.Skipped || rep.Requeued == 0 {
		t.Fatalf("rescan: %+v", rep)
	}
	if got := strings.Join(s.pending(), "|"); got != "|Archives|Archives/ancien" {
		t.Errorf("queued: %q (the new root and its ancestors, not the vendor folders)", got)
	}
	s.drain()
	if d := s.current("Archives/ancien"); d == nil || d.Source == db.SrcMarker {
		t.Errorf("the folder above the vendor tree has no verdict: %+v", d)
	}
	if n := uses(); n != 1 {
		t.Errorf("after: %d decisions on software development; the stale ones of the packages must not count (the folder above counts once)", n)
	}
	// Eligible folders for review lists: the new root, not the packages.
	var uid int
	if err := s.d.Pool.QueryRow(ctx, `SELECT user_id FROM sources WHERE id = $1`, s.src).Scan(&uid); err != nil {
		t.Fatal(err)
	}
	list, _, err := s.d.ListReview(ctx, authztest.Scope(t, s.d, uid), db.ReviewFilter{Filter: db.ReviewAll}, 50, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range list {
		if strings.Contains(f.Path, "vendor") {
			t.Errorf("review lists a dependency folder: %s", f.Path)
		}
	}
}
