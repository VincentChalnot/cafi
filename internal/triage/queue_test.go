package triage

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

func byPath(p *Page) map[string]Item {
	m := map[string]Item{}
	for _, it := range p.Items {
		m[it.Path] = it
	}
	return m
}

func TestQueueIsOrderedByVolumeTimesUncertainty(t *testing.T) {
	w := household(t)
	p := w.queue(QueueFilter{})
	items := byPath(p)
	// Parents without a verdict are questions too (full uncertainty over the bytes below them): top-down, a
	// decided parent removes its children from the queue.
	want := []string{"Downloads", "Documents", "Downloads/Divers 2021", "Documents/Factures"}
	got := paths(p)
	if len(got) < 4 || strings.Join(got[:4], "|") != strings.Join(want, "|") {
		t.Fatalf("queue %v, want it to start with %v", got, want)
	}
	d := items["Downloads/Divers 2021"]
	if d.Bytes != 10_000_000 || math.Abs(d.Uncertainty-0.45) > 1e-6 || math.Abs(d.Impact-4_500_000) > 1 || d.Files != 10 || len(d.Flags) != 0 || d.Kind == nil || *d.Kind != db.KindBlock {
		t.Errorf("Divers: %+v", d)
	}
	if f := items["Documents/Factures"]; math.Abs(f.Impact-250_000) > 1 {
		t.Errorf("a confident verdict is a cheap question: %+v", f)
	}
	if m := items["Misc/petit"]; m.Uncertainty != 1 || m.Impact != 1000 || m.Kind != nil || len(m.Flags) != 1 || m.Flags[0] != "unclassified" {
		t.Errorf("an unclassified folder is a question of full uncertainty: %+v", m)
	}
	// Dependency directories are nobody's work: not cards, and not in the bytes of the folders around them.
	for path, it := range items {
		if strings.Contains(path, "node_modules") {
			t.Errorf("a dependency directory is a card: %s", path)
		}
		if path == "code" && it.Bytes != 200 {
			t.Errorf("code holds 9 MB of dependencies, which do not count: %d bytes", it.Bytes)
		}
	}
	// Inside a project, under a path another tool manages: no cards.
	for _, path := range []string{"code/app/internal", "Photos", "Photos/2020", ""} {
		if _, ok := items[path]; ok {
			t.Errorf("%q must not be a card", path)
		}
	}
	if _, ok := items["code/app"]; !ok {
		t.Error("a project root is a card: its verdict can be confirmed")
	}
	if p.Total != len(p.Items) {
		t.Errorf("total %d for %d items", p.Total, len(p.Items))
	}
}

func TestImmichImportedFoldersAreNeverAsked(t *testing.T) {
	w := household(t)
	w.exec(`INSERT INTO imports (kind, source_id) VALUES ('immich', $1)`, w.home)
	w.exec(`INSERT INTO imported_files (import_id, external_id, folder, filename, mtime, status, reason) VALUES (1, 'a', 'Documents/Factures', 'f0.pdf', 0, 'matched', 'test')`)
	items := byPath(w.queue(QueueFilter{}))
	for _, path := range []string{"Documents/Factures", "Documents"} {
		if _, ok := items[path]; ok {
			t.Errorf("%s holds what Immich manages", path)
		}
	}
	if _, ok := items["Downloads"]; !ok {
		t.Error("the rest stays")
	}
}

func TestADecidedParentCoversItsChildren(t *testing.T) {
	w := household(t)
	w.human("Downloads", db.KindBlock, "Archives")
	items := byPath(w.queue(QueueFilter{}))
	for _, path := range []string{"Downloads", "Downloads/Divers 2021"} {
		if _, ok := items[path]; ok {
			t.Errorf("%s is covered by a person's verdict on Downloads", path)
		}
	}
	// A person's verdict on a mixed folder covers nothing: its children are still asked.
	w.human("Documents", db.KindMixed, "")
	items = byPath(w.queue(QueueFilter{}))
	if _, ok := items["Documents/Factures"]; !ok {
		t.Error("a mixed verdict covers nothing")
	}
	if _, ok := items["Documents"]; ok {
		t.Error("a decided folder is not a card")
	}
	// The bytes of a folder leave out what was decided below it.
	w2 := household(t)
	w2.human("Downloads/Divers 2021", db.KindBlock, "Vacances")
	if it := byPath(w2.queue(QueueFilter{}))["Downloads"]; it.Bytes != 0 {
		t.Errorf("Downloads holds only a decided folder: %+v", it)
	}
}

func TestAPersonsVerdictIsAskedAgainOnlyWhenItsFolderChangedALot(t *testing.T) {
	w := household(t)
	w.human("Downloads/Divers 2021", db.KindBlock, "Vacances")
	if _, ok := byPath(w.queue(QueueFilter{}))["Downloads/Divers 2021"]; ok {
		t.Fatal("a person decided this folder")
	}
	w.exec(`INSERT INTO review_flags (source_id, path, reason, change_ratio, flagged_at) VALUES ($1, 'Downloads/Divers 2021', 'content_changed', 0.6, now() + interval '1 second')`, w.home)
	it, ok := byPath(w.queue(QueueFilter{}))["Downloads/Divers 2021"]
	if !ok || it.Uncertainty != 0.5 || !strings.Contains(strings.Join(it.Flags, ","), "content_changed") {
		t.Fatalf("a flagged human decision is a re-check at half uncertainty: %+v %v", it, ok)
	}
	re := w.queue(QueueFilter{Recheck: true})
	if len(re.Items) != 1 || re.Items[0].Path != "Downloads/Divers 2021" {
		t.Fatalf("recheck filter: %v", paths(re))
	}
}

func TestFilters(t *testing.T) {
	w := household(t)
	if got := paths(w.queue(QueueFilter{Kind: db.KindProject})); strings.Join(got, "|") != "code/app" {
		t.Errorf("kind: %v", got)
	}
	if got := paths(w.queue(QueueFilter{MinBytes: 1_000_000})); len(got) != 4 {
		t.Errorf("min_bytes: %v", got)
	}
	if got := paths(w.queue(QueueFilter{Path: "Documents"})); strings.Join(got, "|") != "Documents|Documents/Factures" {
		t.Errorf("path: %v", got)
	}
	if _, err := w.store.Queue(context.Background(), QueueFilter{Scope: w.sc, UserID: w.vincent, Source: "nowhere"}); err == nil {
		t.Error("an unknown source")
	}
	if _, err := w.store.Queue(context.Background(), QueueFilter{Scope: w.sc, UserID: w.vincent, Kind: "banana"}); err == nil {
		t.Error("an unknown kind")
	}
	if _, err := w.store.Queue(context.Background(), QueueFilter{Scope: w.sc, UserID: w.vincent, Cursor: "garbage"}); err == nil {
		t.Error("a cursor nobody gave")
	}
}

func TestCursorPagingIsStableWhileDeciding(t *testing.T) {
	w := household(t)
	all := paths(w.queue(QueueFilter{Limit: 200}))
	var seen []string
	cursor := ""
	for {
		p := w.queue(QueueFilter{Limit: 2, Cursor: cursor})
		if p.Total != len(all) {
			t.Fatalf("total %d, want %d", p.Total, len(all))
		}
		seen = append(seen, paths(p)...)
		if p.Next == "" {
			break
		}
		cursor = p.Next
	}
	if strings.Join(seen, "|") != strings.Join(all, "|") {
		t.Fatalf("paging gave %v, one page gives %v", seen, all)
	}
	// Decide the first card between two pages: nothing is shown twice, nothing is skipped.
	p1 := w.queue(QueueFilter{Limit: 2})
	w.human(p1.Items[0].Path, db.KindBlock, "Divers")
	p2 := w.queue(QueueFilter{Limit: 200, Cursor: p1.Next})
	for _, it := range p2.Items {
		for _, prev := range p1.Items {
			if it.Path == prev.Path {
				t.Errorf("%s shown twice", it.Path)
			}
		}
	}
}

func TestSkippedCardsGoBehindTheOthersAndComeBack(t *testing.T) {
	w := household(t)
	first := w.queue(QueueFilter{}).Items[0]
	if err := w.store.Skip(context.Background(), w.sc, w.vincent, first.FolderID, true); err != nil {
		t.Fatal(err)
	}
	p := w.queue(QueueFilter{})
	if p.Items[0].Path == first.Path || p.Items[len(p.Items)-1].Path != first.Path || !p.Items[len(p.Items)-1].Skipped {
		t.Fatalf("the skipped card goes last: %v", paths(p))
	}
	// Per person: the partner's queue is not affected, and who=all ignores skips.
	if got := w.queue(QueueFilter{All: true}).Items[0].Path; got != first.Path {
		t.Errorf("all: %s", got)
	}
	// Paging through a queue with a skipped card finishes at it.
	var seen []string
	cursor := ""
	for {
		pg := w.queue(QueueFilter{Limit: 3, Cursor: cursor})
		seen = append(seen, paths(pg)...)
		if pg.Next == "" {
			break
		}
		cursor = pg.Next
	}
	if len(seen) != len(p.Items) || seen[len(seen)-1] != first.Path {
		t.Errorf("paged: %v", seen)
	}
	if err := w.store.Skip(context.Background(), w.sc, w.vincent, first.FolderID, false); err != nil {
		t.Fatal(err)
	}
	if w.queue(QueueFilter{}).Items[0].Path != first.Path {
		t.Error("un-skipping puts the card back")
	}
}

// A partner who may not see Perso: its bytes do not exist for her, not in a total and not in a rank.
func TestHiddenSubtreesDoNotShapeWhatTheReaderSees(t *testing.T) {
	w := newWorld(t)
	for i := range 3 {
		w.file("Docs/Visible", fmt.Sprintf("v%d.txt", i), 100, "text/plain")
	}
	w.file("Docs/Perso", "secret.pdf", 50_000_000, "application/pdf")
	w.rebuild()
	w.llm("Docs/Visible", db.KindBlock, "Divers", 0.5)
	w.llm("Docs/Perso", db.KindBlock, "Intime", 0.5)
	ctx := context.Background()
	for _, g := range []db.NewGrant{
		{UserID: &w.partner, SourceID: w.home, Perms: []authz.Perm{authz.Browse, authz.Decide}},
		{UserID: &w.partner, SourceID: w.home, Prefix: "Docs/Perso", Deny: true, Perms: authz.All},
	} {
		if _, err := w.d.AddGrant(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	partner := w.scopeOf(w.partner)
	page := w.queue(QueueFilter{Scope: partner, UserID: w.partner})
	items := byPath(page)
	if _, ok := items["Docs/Perso"]; ok {
		t.Fatal("a hidden folder is a card")
	}
	if docs := items["Docs"]; docs.Bytes != 300 || docs.Files != 3 {
		t.Errorf("the bytes of the hidden subtree are in the figures of Docs: %+v", docs)
	}
	if page.Total != 2 {
		t.Errorf("total %d", page.Total)
	}
	// For the owner the same folder is worth 50 MB.
	if docs := byPath(w.queue(QueueFilter{}))["Docs"]; docs.Bytes != 50_000_300 {
		t.Errorf("owner: %+v", docs)
	}
}
