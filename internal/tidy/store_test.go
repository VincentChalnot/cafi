package tidy

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
)

func TestPlanProposesFromTheVerdicts(t *testing.T) {
	w := household(t)
	p, ch := w.plan(CreateRequest{})
	got := map[string]string{}
	for _, o := range w.ops(p.ID, OpFilter{}) {
		if o.State != StateProposed || o.Kind != KindMoveFolder || o.DstPath == nil {
			t.Fatalf("op %+v", o)
		}
		got[o.SrcPath] = *o.DstPath
	}
	want := map[string]string{
		"Downloads/Impots 2023": "Documents/Impôts",
		"Downloads/Taxes 2022":  "Documents/Impôts",
		"Downloads/Facturettes": "Documents/Factures",
		"Downloads/myapp":       "Projets/go/myapp",
		"Perso/Secret":          "Documents/Factures",
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("operations\n got %v\nwant %v", got, want)
	}
	if ch.Added != 5 || ch.Skipped[SkipProtected] != 2 || ch.Skipped[SkipLowConfidence] != 1 || ch.Skipped[SkipCovered] != 1 {
		t.Fatalf("%+v", ch)
	}
	// Two folders for one target, a target that exists: the conflicts say so.
	if c := codeSet(w.op(p.ID, "Downloads/Impots 2023").Conflicts); c != "dst_taken_by_op" {
		t.Errorf("Impots 2023: %q", c)
	}
	if c := codeSet(w.op(p.ID, "Downloads/Facturettes").Conflicts); c != "dst_exists,dst_taken_by_op" {
		t.Errorf("Facturettes: %q", c)
	}
	if c := codeSet(w.op(p.ID, "Downloads/myapp").Conflicts); c != "" {
		t.Errorf("myapp: %q", c)
	}
	o := w.op(p.ID, "Downloads/Impots 2023")
	if o.ImpactBytes != 6000 || o.ImpactFiles != 2 || o.Basis.Rule != "documents" || o.Basis.Layout != DefaultLayout().Fingerprint() || o.Basis.FolderSig == "" || o.Basis.DecisionID == 0 {
		t.Errorf("basis %+v impact %d/%d", o.Basis, o.ImpactBytes, o.ImpactFiles)
	}
	// Ordered for an executor: by depth then path.
	var seqs []string
	for _, o := range w.ops(p.ID, OpFilter{}) {
		seqs = append(seqs, fmt.Sprint(o.Seq))
	}
	if strings.Join(seqs, ",") != "1,2,3,4,5" {
		t.Errorf("seq %v", seqs)
	}
	ov, err := w.store.Overview(context.Background(), w.sc, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if ov.Summary.Operations != 5 || ov.Summary.Blocked != 4 || ov.Summary.BytesToMove != 6000+3000+500+200+700 || ov.Summary.Skipped[SkipProtected] != 2 {
		t.Errorf("summary %+v", ov.Summary)
	}
}

func TestGeneratingTwiceChangesNothing(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	before := string(jsonb(w.ops(p.ID, OpFilter{})))
	for i := 0; i < 2; i++ {
		ch, err := w.store.Regenerate(context.Background(), w.sc, w.vincent, p.ID)
		if err != nil {
			t.Fatal(err)
		}
		if ch.Added != 0 || ch.Stale != 0 || ch.Unchanged != 5 {
			t.Fatalf("regenerate: %+v", ch)
		}
	}
	if after := string(jsonb(w.ops(p.ID, OpFilter{}))); after != before {
		t.Fatalf("operations changed:\n%s\n%s", before, after)
	}
}

func TestATidyTreeGivesAnEmptyPlan(t *testing.T) {
	w := newWorld(t)
	w.files(wfile{"Documents/Impôts", "a.pdf", 0, 0}, wfile{"Documents/Impôts/2023", "b.pdf", 0, 0}, wfile{"Documents/Factures", "c.pdf", 0, 0})
	w.category("Impôts", "impots")
	w.category("Factures", "factures")
	w.decide("Documents/Impôts", db.KindBlock, "impots", 0.95)
	w.decide("Documents/Impôts/2023", db.KindBlock, "impots", 0.95)
	w.decide("Documents/Factures", db.KindBlock, "factures", 0.95)
	p, ch := w.plan(CreateRequest{})
	if ch.Added != 0 || len(w.ops(p.ID, OpFilter{})) != 0 || ch.Skipped[SkipAlreadyPlaced] != 3 {
		t.Fatalf("%+v", ch)
	}
}

func TestAPendingThemeWaitsForTheTaxonomy(t *testing.T) {
	w := newWorld(t)
	w.files(wfile{"Downloads/Corse", "a.pdf", 0, 0})
	w.decide("Downloads/Corse", db.KindBlock, "vacances corse", 0.95)
	p, ch := w.plan(CreateRequest{})
	if ch.Added != 0 || ch.Waiting != 1 || ch.Skipped[SkipThemeNotValid] != 1 {
		t.Fatalf("%+v", ch)
	}
	// Validating a category unlocks it: consolidating the themes is what unlocks proposals.
	w.category("Vacances", "vacances corse")
	ch, err := w.store.Regenerate(context.Background(), w.sc, w.vincent, p.ID)
	if err != nil || ch.Added != 1 {
		t.Fatalf("%+v %v", ch, err)
	}
	if o := w.op(p.ID, "Downloads/Corse"); *o.DstPath != "Documents/Vacances" {
		t.Fatalf("%+v", o)
	}
}

func TestAHumanVerdictIsNeverOverridden(t *testing.T) {
	w := household(t)
	// A person says the folder is a mixed one: nothing is proposed even though a model said otherwise.
	if _, _, err := w.d.InsertDecision(context.Background(), db.Decision{SourceID: w.home, NodeType: db.NodeFolder, Path: "Downloads/Taxes 2022", Kind: db.KindMixed, Theme: "", Confidence: 1,
		Source: db.SrcHuman, DecidedBy: &w.vincent, InputHash: "h"}); err != nil {
		t.Fatal(err)
	}
	p, ch := w.plan(CreateRequest{})
	for _, o := range w.ops(p.ID, OpFilter{}) {
		if o.SrcPath == "Downloads/Taxes 2022" {
			t.Fatal("a folder a person called mixed is proposed")
		}
	}
	if ch.Skipped[SkipMixed] != 1 {
		t.Fatalf("%+v", ch)
	}
}

func TestStateMachine(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	app := w.op(p.ID, "Downloads/myapp")

	// proposed -> accepted -> rejected -> proposed -> accepted
	if r := w.patch(p.ID, app.ID, OpPatch{State: str(StateAccepted)}); r.AcceptRefused != "" || r.Op.State != StateAccepted || r.Op.StateBy == nil || *r.Op.StateBy != "vincent" {
		t.Fatalf("%+v", r)
	}
	if r := w.patch(p.ID, app.ID, OpPatch{State: str(StateRejected)}); r.Op.State != StateRejected {
		t.Fatalf("%+v", r.Op)
	}
	if r := w.patch(p.ID, app.ID, OpPatch{State: str(StateProposed)}); r.Op.State != StateProposed {
		t.Fatalf("%+v", r.Op)
	}
	// An edit alone keeps it proposed; an edit with accept makes it "edited" and remembers what the rules proposed.
	r := w.patch(p.ID, app.ID, OpPatch{DstPath: str("Projets/Go/myapp"), State: str(StateAccepted)})
	if r.AcceptRefused != "" || r.Op.State != StateEdited || *r.Op.DstPath != "Projets/Go/myapp" || r.Op.ProposedDstPath == nil || *r.Op.ProposedDstPath != "Projets/go/myapp" {
		t.Fatalf("%+v", r.Op)
	}
	if _, err := w.store.PatchOp(context.Background(), w.sc, w.vincent, p.ID, app.ID, OpPatch{DstPath: str("../escape")}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a target with .. : %v", err)
	}
	if _, err := w.store.PatchOp(context.Background(), w.sc, w.vincent, p.ID, app.ID, OpPatch{State: str("applied")}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a state a person cannot set: %v", err)
	}

	// A blocked operation cannot be accepted, and says why; the edit that fixes it can come with the accept.
	facts := w.op(p.ID, "Downloads/Facturettes")
	r = w.patch(p.ID, facts.ID, OpPatch{State: str(StateAccepted)})
	if r.AcceptRefused != "blocked" || r.Op.State != StateProposed {
		t.Fatalf("%+v", r)
	}
	r = w.patch(p.ID, facts.ID, OpPatch{DstPath: str("Documents/Factures/Facturettes"), State: str(StateAccepted)})
	if r.AcceptRefused != "" || r.Op.State != StateEdited {
		t.Fatalf("%+v %q", r.Op, r.AcceptRefused)
	}

	// The event trail says who did what.
	d, err := w.store.GetOp(context.Background(), w.sc, p.ID, app.ID)
	if err != nil {
		t.Fatal(err)
	}
	var evs []string
	for _, e := range d.Events {
		evs = append(evs, e.Event)
	}
	if got := strings.Join(evs, ","); got != "proposed,accepted,rejected,reopened,edited,accepted" {
		t.Fatalf("events %s", got)
	}
}

func TestCollisionWaysOut(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	a, b := w.op(p.ID, "Downloads/Impots 2023"), w.op(p.ID, "Downloads/Taxes 2022")
	// suffix: the first gets a free name, which frees the other.
	r := w.patch(p.ID, a.ID, OpPatch{Collision: str(CollisionSuffix)})
	if *r.Op.DstPath != "Documents/Impôts (2)" || codeSet(r.Op.Conflicts) != "" {
		t.Fatalf("%+v", r.Op)
	}
	if c := codeSet(w.op(p.ID, "Downloads/Taxes 2022").Conflicts); c != "" {
		t.Fatalf("the other still conflicts: %q", c)
	}
	// merge needs an existing folder to merge into.
	if _, err := w.store.PatchOp(context.Background(), w.sc, w.vincent, p.ID, b.ID, OpPatch{Collision: str(CollisionMerge)}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("merge onto nothing: %v", err)
	}
	f := w.op(p.ID, "Downloads/Facturettes")
	r = w.patch(p.ID, f.ID, OpPatch{Collision: str(CollisionMerge), State: str(StateAccepted)})
	// The target is also another operation's: still blocked, but now a merge.
	if r.Op.Kind != KindMergeFolders {
		t.Fatalf("%+v", r.Op)
	}
	if hasCode(r.Op.Conflicts, CodeDstExists) {
		t.Fatalf("a merge onto an existing folder is not a collision: %+v", r.Op.Conflicts)
	}
	if r.AcceptRefused != "blocked" || !hasCode(r.Op.Conflicts, CodeDstTakenByOp) {
		t.Fatalf("%+v %q", r.Op.Conflicts, r.AcceptRefused)
	}
}

func TestBulkActionsAndTheirUndo(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	ctx := context.Background()
	res, err := w.store.Bulk(ctx, w.sc, w.vincent, p.ID, BulkRequest{Action: "accept", Filter: OpFilter{Path: "Downloads"}})
	if err != nil {
		t.Fatal(err)
	}
	// Only the unblocked one: the three that fight for a target stay.
	if res.Changed != 1 || res.Skipped["blocked"] != 3 {
		t.Fatalf("%+v", res)
	}
	if o := w.op(p.ID, "Downloads/myapp"); o.State != StateAccepted || o.BatchID == nil || *o.BatchID != res.BatchID {
		t.Fatalf("%+v", o)
	}
	rej, err := w.store.Bulk(ctx, w.sc, w.vincent, p.ID, BulkRequest{Action: "reject", Filter: OpFilter{Path: "Downloads/Taxes 2022"}})
	if err != nil || rej.Changed != 1 {
		t.Fatalf("%+v %v", rej, err)
	}
	// Rejecting Taxes 2022 freed the target of Impots 2023.
	if c := codeSet(w.op(p.ID, "Downloads/Impots 2023").Conflicts); c != "" {
		t.Fatalf("conflicts after the reject: %q", c)
	}
	// Somebody touches myapp after the batch: undoing the first batch leaves it alone and says so.
	app := w.op(p.ID, "Downloads/myapp")
	w.patch(p.ID, app.ID, OpPatch{DstPath: str("Projets/Go/myapp")})
	restored, left, err := w.store.UndoBatch(ctx, w.sc, w.vincent, p.ID, res.BatchID)
	if err != nil {
		t.Fatal(err)
	}
	if restored != 0 || left != 1 {
		t.Fatalf("restored %d, left %d", restored, left)
	}
	restored, left, err = w.store.UndoBatch(ctx, w.sc, w.vincent, p.ID, rej.BatchID)
	if err != nil || restored != 1 || left != 0 {
		t.Fatalf("%d %d %v", restored, left, err)
	}
	if o := w.op(p.ID, "Downloads/Taxes 2022"); o.State != StateProposed || o.BatchID != nil {
		t.Fatalf("restored exactly: %+v", o)
	}
	if c := codeSet(w.op(p.ID, "Downloads/Impots 2023").Conflicts); c != "dst_taken_by_op" {
		t.Fatalf("the conflict is back: %q", c)
	}
	// Suffix in bulk.
	sfx, err := w.store.Bulk(ctx, w.sc, w.vincent, p.ID, BulkRequest{Action: "suffix", Filter: OpFilter{Conflict: "blocking"}})
	if err != nil || sfx.Changed == 0 {
		t.Fatalf("%+v %v", sfx, err)
	}
	for _, o := range w.ops(p.ID, OpFilter{}) {
		if Blocking(o.Conflicts) {
			t.Errorf("%s is still blocked after suffixing: %s", o.SrcPath, codeSet(o.Conflicts))
		}
	}
	if _, err := w.store.Bulk(ctx, w.sc, w.vincent, p.ID, BulkRequest{Action: "delete"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("%v", err)
	}
}

func TestTreeCountsOperationsPerLevel(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	nodes, err := w.store.Tree(context.Background(), w.sc, p.ID, "target", "")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, n := range nodes {
		got[n.Name] = n.Ops
	}
	if fmt.Sprint(got) != "map[Documents:4 Projets:1]" {
		t.Fatalf("%v", got)
	}
	nodes, _ = w.store.Tree(context.Background(), w.sc, p.ID, "target", "Documents")
	if len(nodes) != 2 || nodes[0].Name != "Factures" || nodes[0].Ops != 2 || !nodes[0].Leaf || nodes[1].Name != "Impôts" || nodes[1].Ops != 2 {
		t.Fatalf("%+v", nodes)
	}
	src, _ := w.store.Tree(context.Background(), w.sc, p.ID, "source", "Downloads")
	if len(src) != 4 {
		t.Fatalf("%+v", src)
	}
	if _, err := w.store.Tree(context.Background(), w.sc, p.ID, "middle", ""); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestListFilters(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	app := w.op(p.ID, "Downloads/myapp")
	w.patch(p.ID, app.ID, OpPatch{State: str(StateAccepted)})
	count := func(f OpFilter) int { return len(w.ops(p.ID, f)) }
	yes := true
	for name, c := range map[string]struct {
		f    OpFilter
		want int
	}{
		"accepted":       {OpFilter{States: []string{StateAccepted}}, 1},
		"blocking":       {OpFilter{Conflict: "blocking"}, 4},
		"none":           {OpFilter{Conflict: "none"}, 1},
		"target prefix":  {OpFilter{Path: "Documents", Side: "target"}, 4},
		"source prefix":  {OpFilter{Path: "Downloads"}, 4},
		"stale":          {OpFilter{Stale: &yes}, 0},
		"min confidence": {OpFilter{MinConfidence: ptr(0.9)}, 4},
		"kind":           {OpFilter{Kinds: []string{KindArchiveProject}}, 0},
	} {
		if got := count(c.f); got != c.want {
			t.Errorf("%s: %d, want %d", name, got, c.want)
		}
	}
	if first := w.ops(p.ID, OpFilter{Order: "-impact"})[0]; first.SrcPath != "Downloads/Impots 2023" {
		t.Errorf("-impact: %s", first.SrcPath)
	}
	if first := w.ops(p.ID, OpFilter{Order: "path"})[0]; first.SrcPath != "Downloads/Facturettes" {
		t.Errorf("path: %s", first.SrcPath)
	}
	if _, _, err := w.store.ListOps(context.Background(), w.sc, p.ID, OpFilter{Order: "random"}); !errors.Is(err, ErrInvalid) {
		t.Errorf("order: %v", err)
	}
}

func ptr[T any](v T) *T { return &v }
