package classify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fakellm"
)

// second adds another user with a source of the same code and returns both ids.
func (s *stack) second(name string) (owner, src int) {
	s.t.Helper()
	ctx := context.Background()
	owner, err := s.d.CreateUser(ctx, name)
	if err != nil {
		s.t.Fatal(err)
	}
	src, err = s.d.CreateSource(ctx, owner, "home", db.StrategyLocal, nil)
	if err != nil {
		s.t.Fatal(err)
	}
	return owner, src
}

func (s *stack) addTo(src int, folder, name string) {
	s.t.Helper()
	ctx := context.Background()
	id, err := s.d.UpsertBlob(ctx, src, fmt.Sprintf("h-%d-%s-%s", src, folder, name), "text/plain", 10)
	if err != nil {
		s.t.Fatal(err)
	}
	if err := s.d.UpsertFilePath(ctx, src, folder, name, id, 1); err != nil {
		s.t.Fatal(err)
	}
	if _, err := s.d.RebuildFolders(ctx, src); err != nil {
		s.t.Fatal(err)
	}
}

func (s *stack) decideLLM(src int, folder, theme string) {
	s.t.Helper()
	if _, _, err := s.d.InsertDecision(context.Background(), db.Decision{SourceID: src, NodeType: db.NodeFolder, Path: folder, Kind: db.KindBlock,
		Theme: theme, Confidence: 0.9, Source: db.SrcLLM, InputHash: fmt.Sprintf("%d-%s", src, folder)}); err != nil {
		s.t.Fatal(err)
	}
}

func (s *stack) validated(owner int, canonical, label string) int {
	s.t.Helper()
	ctx := context.Background()
	id, err := s.d.CreateCategory(ctx, owner, canonical)
	if err != nil {
		s.t.Fatal(err)
	}
	if err := s.d.AssignLabel(ctx, owner, Normalize(label), label, &id, nil, true); err != nil {
		s.t.Fatal(err)
	}
	if err := s.d.SetCategoryStatus(ctx, owner, id, db.CategoryValidated); err != nil {
		s.t.Fatal(err)
	}
	return id
}

func TestEachOwnerHasTheirOwnTaxonomyAndNobodyElseCanEditIt(t *testing.T) {
	s := newEmpty(t, "", false)
	ctx := context.Background()
	a := s.owner()
	b, _ := s.second("alice")

	// The same name is a different category for each owner.
	ca := s.validated(a, "Factures", "Facture EDF")
	cb := s.validated(b, "Factures", "Loyer")
	if ca == cb {
		t.Fatal("two owners share one category row")
	}
	if va, _ := s.d.Vocabulary(ctx, a); !slices.Equal(va, []string{"Factures"}) {
		t.Errorf("a vocabulary: %v", va)
	}
	cats, loose, _ := s.d.Taxonomy(ctx, b)
	if len(cats) != 1 || cats[0].ID != cb || len(cats[0].Labels) != 1 || cats[0].Labels[0].Label != "loyer" || len(loose) != 0 {
		t.Errorf("b taxonomy: %+v %+v", cats, loose)
	}
	if id, err := s.d.CategoryByName(ctx, b, "Factures"); err != nil || id != cb {
		t.Errorf("b lookup: %d %v", id, err)
	}

	// Another owner's category cannot be renamed, validated, merged or filled.
	if err := s.d.RenameCategory(ctx, b, ca, "Piraté"); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("rename: %v", err)
	}
	if err := s.d.SetCategoryStatus(ctx, b, ca, db.CategoryRejected); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("status: %v", err)
	}
	if err := s.d.MergeCategories(ctx, b, cb, ca); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("merge into: %v", err)
	}
	if err := s.d.MergeCategories(ctx, b, ca, cb); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("merge from: %v", err)
	}
	if err := s.d.AssignLabel(ctx, b, "x", "x", &ca, nil, true); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("assign into: %v", err)
	}
	if _, err := (&Curator{DB: s.d}).MoveLabel(ctx, b, "loyer", ca); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("move: %v", err)
	}
	cats, _, _ = s.d.Taxonomy(ctx, a)
	if len(cats) != 1 || cats[0].Canonical != "Factures" || cats[0].Status != db.CategoryValidated || len(cats[0].Labels) != 1 {
		t.Errorf("a's taxonomy was touched: %+v", cats)
	}

	// Deleting one's own category leaves the other's labels.
	other, _ := s.d.CreateCategory(ctx, b, "Autres")
	if err := s.d.MergeCategories(ctx, b, other, cb); err != nil {
		t.Fatal(err)
	}
	if cats, _, _ := s.d.Taxonomy(ctx, a); len(cats) != 1 || len(cats[0].Labels) != 1 {
		t.Errorf("a after b's merge: %+v", cats)
	}
}

func TestThemeUsesAndDashboardsCountOneOwnersFoldersOnly(t *testing.T) {
	s := newEmpty(t, "", false)
	ctx := context.Background()
	a := s.owner()
	b, srcB := s.second("alice")
	s.add(seed{"T/a1", "f.txt", 1, 10, ""}, seed{"T/a2", "f.txt", 1, 10, ""})
	s.addTo(srcB, "T/b1", "f.txt")
	s.decideLLM(s.src, "T/a1", "Factures")
	s.decideLLM(s.src, "T/a2", "Factures")
	s.decideLLM(srcB, "T/b1", "Divorce")

	for owner, want := range map[int]map[string]int64{a: {"Factures": 2}, b: {"Divorce": 1}} {
		uses, err := s.d.ThemeUses(ctx, owner)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]int64{}
		for _, u := range uses {
			got[u.Display] = u.Uses
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("owner %d uses: %v, want %v", owner, got, want)
		}
	}
	// A scope that wrongly names a foreign source still counts the user's own folders only.
	wide := authz.Compile(b, []int{s.src, srcB}, nil, nil, false)
	uses, err := s.d.VisibleThemeUses(ctx, wide)
	if err != nil {
		t.Fatal(err)
	}
	if len(uses) != 1 || uses[0].Display != "Divorce" {
		t.Errorf("visible uses of b: %v", uses)
	}

	// The dashboard and the review lists of a scope count its own folders.
	scopeB := authz.Compile(b, []int{srcB}, nil, nil, false)
	p, err := s.d.ClassificationProgress(ctx, scopeB, "")
	if err != nil {
		t.Fatal(err)
	}
	if p.Decided != 1 || p.ByKind[db.KindBlock] != 1 {
		t.Errorf("progress of b: %+v", p)
	}
	counts, err := s.d.ReviewCounts(ctx, scopeB, db.ReviewFilter{}, 0.6)
	if err != nil {
		t.Fatal(err)
	}
	if counts[db.ReviewAll] == 0 || counts[db.ReviewUnclassified] != counts[db.ReviewAll]-1 {
		t.Errorf("review counts of b: %v", counts)
	}
	rows, total, err := s.d.ListReview(ctx, scopeB, db.ReviewFilter{Filter: db.ReviewAll}, 50, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range rows {
		if f.SourceID != srcB {
			t.Errorf("review of b lists a foreign folder %d:%s", f.SourceID, f.Path)
		}
	}
	if int64(len(rows)) != total {
		t.Errorf("review total %d for %d rows", total, len(rows))
	}
}

func TestLLMStateIsKeptPerOwner(t *testing.T) {
	s := newEmpty(t, "", false)
	ctx := context.Background()
	a := s.owner()
	b, _ := s.second("alice")
	if err := s.d.SetLLMState(ctx, a, false, "m", "http://llm", "down"); err != nil {
		t.Fatal(err)
	}
	if st, err := s.d.GetLLMState(ctx, b); err != nil || st != nil {
		t.Errorf("b sees a's endpoint state: %+v %v", st, err)
	}
	if err := s.d.SetLLMState(ctx, b, true, "m", "http://llm", ""); err != nil {
		t.Fatal(err)
	}
	if st, _ := s.d.GetLLMState(ctx, a); st == nil || st.State != "down" {
		t.Errorf("a's state was overwritten: %+v", st)
	}
}

// folderVocabulary decodes the theme vocabulary the model was given for a folder.
func folderVocabulary(req *fakellm.ChatRequest) (string, []string, bool) {
	var user string
	for _, m := range req.Messages {
		if m.Role == "user" {
			user = m.Content
		}
	}
	if i := strings.Index(user, "\n\nYour previous answer"); i >= 0 {
		user = user[:i]
	}
	var v struct {
		Path       []Segment `json:"path"`
		Vocabulary []string  `json:"theme_vocabulary"`
	}
	if err := json.Unmarshal([]byte(user), &v); err != nil {
		return "", nil, false
	}
	var parts []string
	for _, s := range v.Path {
		parts = append(parts, s.Name)
	}
	return strings.Join(parts, "/"), v.Vocabulary, true
}

func TestTheWorkerOffersEachOwnerOnlyTheirOwnVocabularyAndExamples(t *testing.T) {
	s := newEmpty(t, "", false)
	ctx := context.Background()
	a := s.owner()
	b, srcB := s.second("alice")
	s.add(seed{"Compta", "f.txt", 1, 10, ""}, seed{"Archive", "f.txt", 1, 10, ""})
	s.addTo(srcB, "Droit", "f.txt")
	s.validated(a, "Factures", "Facture")
	s.validated(b, "Juridique", "Divorce")
	// A human decision of a must not teach b's folders.
	if _, err := s.svc.Correct(ctx, a, s.src, db.NodeFolder, "Compta", db.KindBlock, "Factures", "mine"); err != nil {
		t.Fatal(err)
	}
	s.fake.SetDefault(func(req *fakellm.ChatRequest) fakellm.Reply {
		return fakellm.Reply{JSON: map[string]any{"kind": "thematic_block", "theme": "Divers", "confidence": 0.9, "reasons": []string{"ok"}}}
	})
	for _, src := range []int{s.src, srcB} {
		if _, err := s.d.EnqueueClassification(ctx, src, "", true); err != nil {
			t.Fatal(err)
		}
	}
	s.drain()

	seen := map[string]int{}
	for _, req := range s.fake.ChatRequests() {
		if !isFolderRequest(req) {
			continue
		}
		p, vocab, ok := folderVocabulary(req)
		if !ok {
			continue
		}
		seen[p]++
		switch p {
		case "Droit":
			if !slices.Equal(vocab, []string{"Juridique"}) {
				t.Errorf("vocabulary offered for b's folder: %v", vocab)
			}
			for _, m := range req.Messages {
				if strings.Contains(m.Content, "Compta") || strings.Contains(m.Content, "mine") {
					t.Errorf("a human decision of a reached a request about b's folder: %s", m.Content)
				}
			}
		case "Archive":
			if !slices.Equal(vocab, []string{"Factures"}) {
				t.Errorf("vocabulary offered for a's folder: %v", vocab)
			}
		}
	}
	if seen["Droit"] == 0 || seen["Archive"] == 0 {
		t.Fatalf("folders were not classified: %v", seen)
	}
	// The recorded state belongs to the owners whose folders were worked on.
	for _, o := range []int{a, b} {
		if st, _ := s.d.GetLLMState(ctx, o); st == nil || st.State != "up" {
			t.Errorf("state of %d: %+v", o, st)
		}
	}
	// Examples: the human decisions offered for one owner's folders are theirs only.
	hs, err := s.d.HumanDecisions(ctx, srcB, "Droit", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(hs) != 0 {
		t.Errorf("b was offered a's human decisions: %+v", hs)
	}
	hs, err = s.d.HumanDecisions(ctx, s.src, "Archive", 50)
	if err != nil || len(hs) != 1 {
		t.Errorf("a's own decisions: %+v %v", hs, err)
	}
}

func TestTidySnapshotIsReadForOneOwner(t *testing.T) {
	s := newEmpty(t, "", false)
	ctx := context.Background()
	a := s.owner()
	b, srcB := s.second("alice")
	s.add(seed{"Compta", "f.txt", 1, 10, ""})
	s.validated(a, "Factures", "Facture")
	s.validated(b, "Juridique", "Divorce")

	if nodes, err := s.d.TidyNodes(ctx, b, []int{s.src}, ""); err != nil || len(nodes) != 0 {
		t.Errorf("b reads a's folders: %d %v", len(nodes), err)
	}
	if nodes, err := s.d.TidyNodes(ctx, a, []int{s.src, srcB}, ""); err != nil || len(nodes) == 0 {
		t.Errorf("a's own folders: %d %v", len(nodes), err)
	} else {
		for _, n := range nodes {
			if n.SourceID == srcB {
				t.Errorf("a reads b's folder %q", n.Path)
			}
		}
	}
	tax, ver, err := s.d.TidyTaxonomy(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if _, leaked := tax["facture"]; leaked || tax["divorce"].Canonical != "Juridique" {
		t.Errorf("b's tidy taxonomy: %v", tax)
	}
	if _, verA, _ := s.d.TidyTaxonomy(ctx, a); verA == ver {
		t.Error("two different taxonomies share a version")
	}
}
