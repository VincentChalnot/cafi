package tidy

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

var mtime2024 = int64(1710000000) // March 2024

func block(path, theme string, conf float64) db.TidyNode {
	return node(path, db.KindBlock, theme, conf)
}

func node(path, kind, theme string, conf float64) db.TidyNode {
	m := mtime2024
	n := db.TidyNode{FolderID: int64(len(path)), SourceID: 1, SourceCode: "home", Path: path, Name: base(path), Depth: depth(path), FileCount: 5, TotalSize: 5000,
		MaxMtime: &m, DirectSig: "sig:" + path, DecisionID: int64(100 + len(path)), Kind: kind, Theme: theme, Confidence: conf, DecisionSource: db.SrcLLM}
	return n
}

func taxonomy() map[string]db.TidyCategory {
	return map[string]db.TidyCategory{
		"impots":         {Canonical: "Impôts", Validated: true},
		"taxes":          {Canonical: "Impôts", Validated: true},
		"factures":       {Canonical: "Factures", Validated: true},
		"vacances corse": {Canonical: "Vacances", Validated: false},
	}
}

func input(nodes ...db.TidyNode) Input {
	return Input{Layout: DefaultLayout(), Nodes: nodes, Taxonomy: taxonomy(), TaxonomyVer: "tax1", Now: time.Unix(mtime2024, 0).AddDate(3, 0, 0),
		Protected: func(source, path string) bool { return under("Photos", path) }}
}

func TestProposeMovesBlocksAndProjectsToTheirRuleTarget(t *testing.T) {
	proj := node("Downloads/myapp", db.KindProject, "", 0.95)
	proj.ProjectRole, proj.ProjectType, proj.ProjectCategory = "root", "go", "code"
	res := Propose(input(block("Downloads/Impots 2023", "Impôts", 0.9), block("Downloads/Taxes", "taxes", 0.8), proj))
	got := map[string]string{}
	for _, p := range res.Proposals {
		got[p.SrcPath] = p.DstPath
	}
	want := map[string]string{
		"Downloads/Impots 2023": "Documents/Impôts",
		"Downloads/Taxes":       "Documents/Impôts", // synonyms never fork a folder
		"Downloads/myapp":       "Projets/go/myapp",
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("proposals\n got %v\nwant %v", got, want)
	}
}

func TestProposeLeavesWhatItShouldNotTouchAndCountsWhy(t *testing.T) {
	human := block("Divers/Papiers", "impots", 0.2)
	human.DecisionSource = db.SrcHuman // a person's verdict is not second-guessed for its confidence
	insideProj := block("code/app/docs", "factures", 0.99)
	insideProj.ProjectRole = "inside"
	dep := block("code/app/node_modules", "factures", 0.99)
	dep.DependencyDir = true
	noDecision := block("Misc", "", 0.9)
	noDecision.DecisionID = 0
	mixed := node("Vrac", db.KindMixed, "", 0.9)
	review := block("A trier", "factures", 0.9)
	review.NeedsReview = true
	empty := block("Vide", "factures", 0.9)
	empty.FileCount = 0
	root := block("", "factures", 0.9)
	already := block("Documents/Impôts", "impots", 0.95)
	under := block("Documents/Impôts/2020", "impots", 0.95)
	photos := block("Photos/2020", "factures", 0.99)
	pending := block("Vacances/Corse", "vacances corse", 0.99)
	low := block("Downloads/Machin", "factures", 0.4)
	unknownTheme := block("Downloads/Truc", "inconnu", 0.99)
	res := Propose(input(root, human, insideProj, dep, noDecision, mixed, review, empty, already, under, photos, pending, low, unknownTheme))

	if len(res.Proposals) != 1 || res.Proposals[0].SrcPath != "Divers/Papiers" || res.Proposals[0].DstPath != "Documents/Impôts" {
		t.Fatalf("proposals: %+v", res.Proposals)
	}
	if res.Proposals[0].Uncertain != 0 || res.Proposals[0].Rationale["human"] != true {
		t.Fatalf("a human verdict carries no uncertainty: %+v", res.Proposals[0])
	}
	wantSkips := map[string]int{
		SkipRoot: 1, SkipInsideProject: 1, SkipDependencyDir: 1, SkipNoDecision: 1, SkipMixed: 1, SkipNeedsReview: 1, SkipEmpty: 1,
		SkipAlreadyPlaced: 2, SkipProtected: 1, SkipThemeNotValid: 2, SkipLowConfidence: 1,
	}
	if fmt.Sprint(res.Skipped) != fmt.Sprint(wantSkips) {
		t.Fatalf("skips\n got %v\nwant %v", res.Skipped, wantSkips)
	}
	if res.Waiting != 2 {
		t.Fatalf("waiting: %d", res.Waiting)
	}
	// Every folder considered is a proposal or counts under exactly one reason.
	total := len(res.Proposals)
	for _, n := range res.Skipped {
		total += n
	}
	if total != 14 {
		t.Fatalf("%d of 14 folders accounted for", total)
	}
}

func TestProposeTakesTheTopmostFolderOnly(t *testing.T) {
	parent := block("Downloads/Papiers", "impots", 0.9)
	child := block("Downloads/Papiers/2023", "factures", 0.99)
	res := Propose(input(parent, child))
	if len(res.Proposals) != 1 || res.Proposals[0].SrcPath != "Downloads/Papiers" || res.Skipped[SkipCovered] != 1 {
		t.Fatalf("%+v %v", res.Proposals, res.Skipped)
	}
}

func TestProposeIsDeterministicAndOrdered(t *testing.T) {
	var nodes []db.TidyNode
	for _, n := range []string{"z/b", "a/c", "m/a", "a/b"} {
		nodes = append(nodes, block("Downloads/"+n, "impots", 0.9))
	}
	a := Propose(input(nodes...))
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Path > nodes[j].Path })
	b := Propose(input(nodes...))
	if fmt.Sprint(a.Proposals) != fmt.Sprint(b.Proposals) {
		t.Fatal("the proposals depend on the order of the input")
	}
	var paths []string
	for _, p := range a.Proposals {
		paths = append(paths, p.SrcPath)
	}
	if !sort.StringsAreSorted(paths) {
		t.Fatalf("not ordered: %v", paths)
	}
}

func TestProposeFollowsTheCategoryRule(t *testing.T) {
	tax := taxonomy()
	tax["impots"] = db.TidyCategory{Canonical: "Administratif", Validated: true}
	in := input(block("Downloads/Impots", "impots", 0.9))
	in.Taxonomy = tax
	res := Propose(in)
	if len(res.Proposals) != 1 || res.Proposals[0].DstPath != "Documents/Administratif/Administratif" || res.Proposals[0].Basis.Rule != "admin-documents" {
		t.Fatalf("%+v", res.Proposals)
	}
}

func TestProposeArchivesWhatAPersonArchived(t *testing.T) {
	proj := node("Projets/go/old", db.KindProject, "", 0.95)
	proj.ProjectRole, proj.ProjectType, proj.ProjectCategory = "root", "go", "code"
	in := input(proj)
	in.Archived = map[string]bool{"home:Projets/go/old": true}
	res := Propose(in)
	if len(res.Proposals) != 1 || res.Proposals[0].Kind != KindArchiveProject || res.Proposals[0].DstPath != "Archives/Projets/2024/old" {
		t.Fatalf("%+v", res.Proposals)
	}
	// A person's word does not wait for the project to be idle: archive_after only makes the catalogue suggest.
	recent := input(proj)
	recent.Archived = in.Archived
	recent.Now = time.Unix(mtime2024, 0).AddDate(0, 3, 0)
	if res := Propose(recent); len(res.Proposals) != 1 || res.Proposals[0].Kind != KindArchiveProject {
		t.Fatalf("a project marked archived was not proposed: %+v", res.Proposals)
	}
	// Not marked: never archived, however idle (it is where the layout wants it).
	if res := Propose(input(proj)); len(res.Proposals) != 0 || res.Skipped[SkipAlreadyPlaced] != 1 {
		t.Fatalf("%+v", res)
	}
}

// The invariants of spec 09 §1, over arbitrary inputs.
func TestProposalsNeverBreakTheInvariants(t *testing.T) {
	themes := []string{"impots", "factures", "vacances corse", "inconnu", ""}
	kinds := []string{db.KindBlock, db.KindProject, db.KindMixed, "unknown"}
	paths := []string{"Photos", "Photos/2020", "Downloads", "Downloads/a", "Downloads/a/b", "code/app", "code/app/src", "code/app/node_modules", "Documents/Impôts", "Documents/Impôts/2020", "Misc/x y", "Misc/é"}
	var nodes []db.TidyNode
	for i, p := range paths {
		for j := 0; j < 6; j++ {
			n := node(p, kinds[(i+j)%len(kinds)], themes[(i*j+j)%len(themes)], 0.5+float64((i+j)%5)/10)
			n.DecisionID = int64(i*10 + j + 1)
			n.FileCount = int64((i + j) % 3)
			switch {
			case strings.HasPrefix(p, "code/app/src"):
				n.ProjectRole = "inside"
			case p == "code/app":
				n.ProjectRole, n.ProjectType, n.ProjectCategory = "root", "go", "code"
			case strings.HasSuffix(p, "node_modules"):
				n.DependencyDir = true
			}
			if j == 5 {
				n.DecisionSource = db.SrcHuman
			}
			n.SourceCode = fmt.Sprintf("s%d", j)
			nodes = append(nodes, n)
		}
	}
	in := input()
	in.Protected = func(source, path string) bool { return under("Photos", path) }
	// Nodes must be ordered as the database gives them.
	sort.SliceStable(nodes, func(i, j int) bool {
		a, b := nodes[i], nodes[j]
		if a.SourceCode != b.SourceCode {
			return a.SourceCode < b.SourceCode
		}
		if a.Depth != b.Depth {
			return a.Depth < b.Depth
		}
		return a.Path < b.Path
	})
	in.Nodes = nodes
	res := Propose(in)
	if len(res.Proposals) == 0 {
		t.Fatal("the property test proposes nothing: it tests nothing")
	}
	byKey := map[string]db.TidyNode{}
	for _, n := range nodes {
		byKey[n.SourceCode+":"+n.Path] = n
	}
	var moved []Proposal
	for _, p := range res.Proposals {
		n := byKey[p.SourceCode+":"+p.SrcPath]
		switch {
		case under("Photos", p.SrcPath) || under("Photos", p.DstPath):
			t.Errorf("I4: %s moved from or into Photos", p.SrcPath)
		case n.ProjectRole == "inside" || n.ProjectRole == "subproject":
			t.Errorf("I8: %s is inside a project", p.SrcPath)
		case n.DependencyDir:
			t.Errorf("a dependency directory is proposed: %s", p.SrcPath)
		case n.Kind == db.KindMixed || n.Kind == "unknown":
			t.Errorf("a %s folder is proposed: %s", n.Kind, p.SrcPath)
		case n.FileCount == 0:
			t.Errorf("an empty folder is proposed: %s", p.SrcPath)
		case n.DecisionSource != db.SrcHuman && n.Confidence < DefaultLayout().MinConfidence:
			t.Errorf("a model verdict at %.1f is proposed: %s", n.Confidence, p.SrcPath)
		case p.DstPath == "" || p.DstPath == p.SrcPath || strictlyUnder(p.DstPath, p.SrcPath) || p.Basis.DecisionID != n.DecisionID:
			t.Errorf("incoherent proposal: %+v", p)
		}
		for _, q := range moved {
			if q.SourceCode == p.SourceCode && strictlyUnder(q.SrcPath, p.SrcPath) {
				t.Errorf("%s is proposed below %s, which moves already", p.SrcPath, q.SrcPath)
			}
		}
		moved = append(moved, p)
	}
	again := Propose(in)
	if fmt.Sprint(again) != fmt.Sprint(res) {
		t.Fatal("a second run differs")
	}
}
