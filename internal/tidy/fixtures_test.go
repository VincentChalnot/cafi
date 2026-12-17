package tidy

import (
	"context"
	"fmt"
	"path"
	"sort"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/fixtures"
)

// The acceptance test of spec 09 §11: over the synthetic tree of spec 05, with every directory
// classified as the oracle of the classification tests classifies it (its manifest label, 0.9), the plan
// is exactly the moves the manifest implies, and nothing else.
func TestPlanOverTheFixtureTree(t *testing.T) {
	root := t.TempDir()
	m, err := fixtures.Generate(root+"/tree", 42)
	if err != nil {
		t.Fatal(err)
	}
	w := newWorld(t)
	ctx := context.Background()
	for _, f := range m.Files {
		if f.Excluded {
			continue
		}
		id, err := w.d.UpsertBlob(ctx, w.home, f.Blake3, f.MimeSniffed, f.Size)
		if err != nil {
			t.Fatal(err)
		}
		folder := ""
		if d := path.Dir(f.Path); d != "." {
			folder = d
		}
		if err := w.d.UpsertFilePath(ctx, w.home, folder, path.Base(f.Path), id, f.Mtime); err != nil {
			t.Fatal(err)
		}
	}
	w.rebuild()

	// The theme work done: one validated category per theme of the manifest.
	canonical := map[string]string{}
	for _, d := range m.Dirs {
		if d.Kind == fixtures.KindThematicBlock && d.Theme != "" && canonical[classify.Normalize(d.Theme)] == "" {
			canonical[classify.Normalize(d.Theme)] = d.Theme
		}
	}
	var labels []string
	for l := range canonical {
		labels = append(labels, l)
	}
	sort.Strings(labels)
	for _, l := range labels {
		w.category(canonical[l], l)
	}
	// The oracle's verdicts. Every seventh model verdict is a doubtful one.
	doubtful := map[string]bool{}
	i := 0
	for _, d := range m.Dirs {
		if d.Excluded || d.DependencyDir != "" || d.Path == "" {
			continue
		}
		kind, theme, conf := d.Kind, d.Theme, 0.9
		if kind == "" {
			kind, theme, conf = fixtures.KindMixed, "", 0.3 // inside a project: the oracle does not know
		}
		if i++; i%7 == 0 && kind != fixtures.KindMixed {
			conf, doubtful[d.Path] = 0.5, true
		}
		w.decide(d.Path, kind, theme, conf)
	}

	before := w.indexDigest()
	p, ch := w.plan(CreateRequest{})
	if after := w.indexDigest(); after != before {
		t.Fatal("I1: creating a plan changed the index")
	}

	// What the manifest implies: topmost folders only, the layout's default rules.
	want := map[string]string{}
	var moved []string
	for _, d := range m.Dirs { // sorted by path: parents first
		if d.Path == "" || d.Excluded || d.Protected || d.DependencyDir != "" || d.InsideProject != "" || d.Kind == "" || d.Kind == fixtures.KindMixed || doubtful[d.Path] {
			continue
		}
		if underAny(moved, d.Path) || underProtected(m, d.Path) {
			continue
		}
		var dst string
		switch d.Kind {
		case fixtures.KindThematicBlock:
			dst = "Documents/" + SanitizeSegment(canonical[classify.Normalize(d.Theme)])
		case fixtures.KindProject:
			if d.Project == nil || !d.Project.MarkerDetectable {
				continue // a project no marker shows: the proposer cannot place a folder it does not know is one
			}
			switch d.Project.Category {
			case "code":
				dst = "Projets/" + d.Project.Type + "/" + path.Base(d.Path)
			case "creative":
				dst = "Créations/" + d.Project.Type + "/" + path.Base(d.Path)
			default:
				continue
			}
		}
		if dst == d.Path || strings.HasPrefix(d.Path, dst+"/") {
			continue
		}
		want[d.Path] = dst
		moved = append(moved, d.Path)
	}
	got := map[string]string{}
	for _, o := range w.ops(p.ID, OpFilter{}) {
		got[o.SrcPath] = *o.DstPath
		if o.Basis.DecisionID == 0 || o.Rationale["rule"] == nil || o.ImpactFiles == 0 {
			t.Errorf("an operation without its basis: %+v", o)
		}
	}
	if len(want) < 5 {
		t.Fatalf("the manifest implies only %d moves: the test would prove little", len(want))
	}
	for src, dst := range want {
		if got[src] != dst {
			t.Errorf("%s: plan says %q, manifest implies %q", src, got[src], dst)
		}
	}
	for src, dst := range got {
		if _, ok := want[src]; !ok {
			t.Errorf("%s -> %s is not implied by the manifest", src, dst)
		}
	}

	t.Logf("%d moves implied by the manifest; left alone: %v", len(want), ch.Skipped)

	// I4, I8: nothing from Photos, from inside a project, from a dependency directory.
	for src := range got {
		d := m.Dir(src)
		if d.Protected || underProtected(m, src) || d.InsideProject != "" || d.DependencyDir != "" || d.Excluded {
			t.Errorf("%s must never move", src)
		}
	}

	// Every folder is a proposal or counts under one reason.
	var folders int
	if err := w.d.Pool.QueryRow(ctx, `SELECT count(*) FROM folders WHERE source_id = $1`, w.home).Scan(&folders); err != nil {
		t.Fatal(err)
	}
	accounted := ch.Added
	for _, n := range ch.Skipped {
		accounted += n
	}
	if accounted != folders {
		t.Errorf("%d folders, %d accounted for: %v", folders, accounted, ch.Skipped)
	}
	if ch.Skipped[SkipLowConfidence] == 0 {
		t.Errorf("no doubtful verdict is counted: %v", ch.Skipped)
	}

	// Generating again changes nothing.
	snapshot := string(jsonb(w.ops(p.ID, OpFilter{})))
	if ch2, err := w.store.Regenerate(ctx, w.sc, w.vincent, p.ID); err != nil || ch2.Added != 0 || ch2.Stale != 0 {
		t.Fatalf("%+v %v", ch2, err)
	}
	if string(jsonb(w.ops(p.ID, OpFilter{}))) != snapshot {
		t.Fatal("a second generation changed the operations")
	}
	if w.indexDigest() != before {
		t.Fatal("I1: regenerating changed the index")
	}
}

func underAny(moved []string, p string) bool {
	for _, m := range moved {
		if strictlyUnder(m, p) {
			return true
		}
	}
	return false
}

func underProtected(m *fixtures.Manifest, p string) bool {
	for q := p; ; q = parent(q) {
		if d := m.Dir(q); d != nil && d.Protected {
			return true
		}
		if q == "" {
			return false
		}
	}
}

// indexDigest hashes what a scan wrote: plans must leave it alone.
func (w *world) indexDigest() string {
	w.t.Helper()
	var s string
	err := w.d.Pool.QueryRow(context.Background(), `
		SELECT md5(coalesce(string_agg(fp.folder || '/' || fp.filename || ':' || fp.blob_id || ':' || coalesce(fp.deleted_at::text, ''), ',' ORDER BY fp.id), ''))
		       || (SELECT md5(coalesce(string_agg(path || ':' || file_count, ',' ORDER BY id), '')) FROM folders)
		  FROM file_paths fp`).Scan(&s)
	if err != nil {
		w.t.Fatal(err)
	}
	return fmt.Sprint(s)
}
