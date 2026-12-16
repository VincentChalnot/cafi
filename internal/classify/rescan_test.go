package classify

import (
	"context"
	"sort"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fakellm"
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
	baseline = s.chatCount()
	if rep := s.rescan(); rep.Changed != 0 {
		t.Errorf("the rescan must settle once the folders are classified again: %+v", rep)
	}

	// A file modified in place (same name, other content) is a change too.
	id, err := s.d.UpsertBlob(ctx, "new-content-of-a", "text/plain", 99)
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
	if _, err := s.svc.Correct(ctx, s.src, db.NodeFolder, "Factures/EDF", db.KindBlock, "Énergie", "mine"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.svc.Correct(ctx, s.src, db.NodeFolder, "Docs/Gros", db.KindBlock, "Documents", ""); err != nil {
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
	list, total, err := s.d.ListReview(ctx, 1, db.ReviewFilter{Filter: db.ReviewNeedsReview}, 10, 0)
	if err != nil || total != 1 || list[0].Path != "Factures/EDF" {
		t.Errorf("needs_review list: %v %d %v", list, total, err)
	}

	// The human confirms again: the flag closes, and there is nothing left to validate.
	if _, err := s.svc.Validate(ctx, s.src, "Factures/EDF", ""); err != nil {
		t.Fatal(err)
	}
	if open, _ := s.d.HasOpenFlag(ctx, s.src, "Factures/EDF"); open {
		t.Error("the flag stays open after a new human decision")
	}
	if _, err := s.svc.Validate(ctx, s.src, "Factures/EDF", ""); err != ErrNothingToValidate {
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
