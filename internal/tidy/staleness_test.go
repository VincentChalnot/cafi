package tidy

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/VincentChalnot/cafi/internal/db"
)

func (w *world) sweep(planID int64) int {
	w.t.Helper()
	n, err := w.store.Sweep(context.Background(), planID)
	if err != nil {
		w.t.Fatal(err)
	}
	return n
}

func (w *world) refresh(planID int64, f OpFilter) *RefreshResult {
	w.t.Helper()
	r, err := w.store.Refresh(context.Background(), w.sc, w.vincent, planID, f)
	if err != nil {
		w.t.Fatal(err)
	}
	return r
}

func staleReason(o OpRow) string {
	if o.StaleAt == nil {
		return ""
	}
	return deref(o.StaleReason)
}

func TestAFileAddedMakesTheOperationStaleUntilRefreshed(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	app := w.op(p.ID, "Downloads/myapp")
	w.patch(p.ID, app.ID, OpPatch{State: str(StateAccepted)})
	if n := w.sweep(p.ID); n != 0 {
		t.Fatalf("nothing changed, %d became stale", n)
	}
	w.files(wfile{"Downloads/myapp", "extra.go", 77, 0})
	if n := w.sweep(p.ID); n != 1 {
		t.Fatalf("%d became stale", n)
	}
	app = w.op(p.ID, "Downloads/myapp")
	if staleReason(app) != "src_changed" || app.State != StateAccepted {
		t.Fatalf("stale is a flag, not a state: %+v", app)
	}
	// Sweeping again does not pile up events nor change the flag.
	if n := w.sweep(p.ID); n != 0 {
		t.Fatalf("%d", n)
	}
	// It cannot be accepted again, nor approved, until refreshed.
	if r := w.patch(p.ID, app.ID, OpPatch{State: str(StateAccepted)}); r.Op.State != StateAccepted {
		t.Fatalf("accepting an accepted one: %+v", r.Op)
	}
	if _, err := w.store.Approve(context.Background(), w.sc, w.vincent, p.ID, ApproveRequest{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("approving a stale operation: %v", err)
	}
	res := w.refresh(p.ID, OpFilter{})
	if res.Reproposed != 1 || res.Revalidated != 0 {
		t.Fatalf("%+v", res)
	}
	app = w.op(p.ID, "Downloads/myapp")
	if app.StaleAt != nil || app.State != StateProposed || app.ImpactBytes != 277 || app.Basis.FileCount != 4 {
		t.Fatalf("%+v", app)
	}
	d, _ := w.store.GetOp(context.Background(), w.sc, p.ID, app.ID)
	var last string
	for _, e := range d.Events {
		last = e.Event
	}
	if last != "refreshed" {
		t.Fatalf("last event %s", last)
	}
}

func TestACorrectedVerdictMakesItsOperationsStale(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	if _, _, err := w.d.InsertDecision(context.Background(), db.Decision{SourceID: w.home, NodeType: db.NodeFolder, Path: "Downloads/Facturettes", Kind: db.KindBlock, Theme: "impots",
		Confidence: 1, Source: db.SrcHuman, DecidedBy: &w.vincent, InputHash: "h2"}); err != nil {
		t.Fatal(err)
	}
	if n := w.sweep(p.ID); n != 1 {
		t.Fatalf("%d", n)
	}
	o := w.op(p.ID, "Downloads/Facturettes")
	if staleReason(o) != "decision_changed" {
		t.Fatalf("%s", staleReason(o))
	}
	if res := w.refresh(p.ID, OpFilter{}); res.Reproposed != 1 {
		t.Fatalf("%+v", res)
	}
	o = w.op(p.ID, "Downloads/Facturettes")
	if *o.DstPath != "Documents/Impôts" || o.Rationale["human"] != true || o.Uncertainty != 0 {
		t.Fatalf("%+v", o)
	}
}

func TestMarkerChangeMakesProjectOperationsStale(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	// The folder stops being a project (its markers are gone): the detection changed.
	w.exec(`UPDATE file_paths SET deleted_at = now() WHERE source_id = $1 AND filename = 'go.mod'`, w.home)
	w.rebuild()
	w.sweep(p.ID)
	if r := staleReason(w.op(p.ID, "Downloads/myapp")); r != "src_changed" && r != "detection_changed" {
		t.Fatalf("%q", r)
	}
}

func TestEditingTheTaxonomyOrTheLayout(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	// Another category is validated: every operation is stale, and a refresh revalidates, silently, the ones whose answer is the same.
	w.category("Vacances", "vacances")
	if n := w.sweep(p.ID); n != 5 {
		t.Fatalf("%d", n)
	}
	if r := staleReason(w.op(p.ID, "Downloads/myapp")); r != "taxonomy_changed" {
		t.Fatalf("%q", r)
	}
	res := w.refresh(p.ID, OpFilter{})
	if res.Revalidated != 5 || res.Reproposed != 0 {
		t.Fatalf("%+v", res)
	}
	if o := w.op(p.ID, "Downloads/myapp"); o.StaleAt != nil || o.Basis.Taxonomy == "" {
		t.Fatalf("%+v", o)
	}

	// A layout that puts documents elsewhere: the rules changed.
	file := filepath.Join(t.TempDir(), "tidy.yaml")
	if err := os.WriteFile(file, []byte("version: 1\nrules:\n  - { id: documents, match: { kind: thematic_block }, target: \"Classés/{theme}\" }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	layout, err := LoadLayout(file)
	if err != nil {
		t.Fatal(err)
	}
	w.store.Layout = layout
	if n := w.sweep(p.ID); n != 5 {
		t.Fatalf("%d", n)
	}
	if r := staleReason(w.op(p.ID, "Downloads/myapp")); r != "rule_changed" {
		t.Fatalf("%q", r)
	}
	res = w.refresh(p.ID, OpFilter{})
	// myapp's rule did not change its answer; the documents' did.
	if res.Revalidated != 1 || res.Reproposed != 4 {
		t.Fatalf("%+v", res)
	}
	if o := w.op(p.ID, "Downloads/Taxes 2022"); *o.DstPath != "Classés/Impôts" {
		t.Fatalf("%+v", o)
	}
}

func TestAFolderThatVanishesCannotBeRefreshed(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	w.exec(`UPDATE file_paths SET deleted_at = now() WHERE source_id = $1 AND folder = 'Downloads/Taxes 2022'`, w.home)
	w.rebuild()
	w.sweep(p.ID)
	o := w.op(p.ID, "Downloads/Taxes 2022")
	if staleReason(o) != "src_gone" {
		t.Fatalf("%q", staleReason(o))
	}
	if res := w.refresh(p.ID, OpFilter{}); res.Unresolved != 1 {
		t.Fatalf("%+v", res)
	}
	if o = w.op(p.ID, "Downloads/Taxes 2022"); o.StaleAt == nil {
		t.Fatal("the operation lost its flag although nothing proposes it")
	}
	// The person rejects it.
	if r := w.patch(p.ID, o.ID, OpPatch{State: str(StateRejected)}); r.Op.State != StateRejected {
		t.Fatalf("%+v", r.Op)
	}
}

func TestRegenerationKeepsPeoplesWork(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	ctx := context.Background()
	app := w.op(p.ID, "Downloads/myapp")
	edited := w.patch(p.ID, app.ID, OpPatch{DstPath: str("Projets/Go/myapp"), State: str(StateAccepted)}).Op
	tax := w.op(p.ID, "Downloads/Taxes 2022")
	w.patch(p.ID, tax.ID, OpPatch{State: str(StateRejected)})

	// Same index: nothing happens, the edit stays, the rejected one stays rejected.
	ch, err := w.store.Regenerate(ctx, w.sc, w.vincent, p.ID)
	if err != nil || ch.Added != 0 || ch.Stale != 0 {
		t.Fatalf("%+v %v", ch, err)
	}
	if o := w.op(p.ID, "Downloads/myapp"); o.State != StateEdited || *o.DstPath != "Projets/Go/myapp" || o.ID != edited.ID {
		t.Fatalf("%+v", o)
	}
	if o := w.op(p.ID, "Downloads/Taxes 2022"); o.State != StateRejected || o.ID != tax.ID {
		t.Fatalf("%+v", o)
	}
	// The rules now propose another target: the person's target is kept and the proposal recorded.
	w.store.Layout, _ = LoadLayout(layoutFile(t, "version: 1\nrules:\n  - { id: projects-code, match: { kind: project, project_category: code }, target: \"Code/{name}\" }\n"))
	w.refresh(p.ID, OpFilter{})
	if _, err = w.store.Regenerate(ctx, w.sc, w.vincent, p.ID); err != nil {
		t.Fatal(err)
	}
	if o := w.op(p.ID, "Downloads/myapp"); o.State != StateEdited || *o.DstPath != "Projets/Go/myapp" || o.StaleAt != nil || o.ProposedDstPath == nil || *o.ProposedDstPath != "Code/myapp" {
		t.Fatalf("%+v", o)
	}
	// The rejected folder changes: it is proposed again, next to the rejected record.
	w.files(wfile{"Downloads/Taxes 2022", "d.pdf", 10, 0})
	if _, err := w.store.Regenerate(ctx, w.sc, w.vincent, p.ID); err != nil {
		t.Fatal(err)
	}
	live, rejected := 0, 0
	for _, o := range w.ops(p.ID, OpFilter{}) {
		if o.SrcPath == "Downloads/Taxes 2022" {
			if o.State == StateRejected {
				rejected++
			} else {
				live++
				if o.Note == "" {
					t.Error("a proposal after a reject says why it is back")
				}
			}
		}
	}
	if live != 1 || rejected != 1 {
		t.Fatalf("live %d rejected %d", live, rejected)
	}
	// A verdict that stops being placeable: no longer proposed, flagged, not deleted.
	w.decide("Downloads/Impots 2023", db.KindMixed, "", 0.99)
	if _, err := w.store.Regenerate(ctx, w.sc, w.vincent, p.ID); err != nil {
		t.Fatal(err)
	}
	if r := staleReason(w.op(p.ID, "Downloads/Impots 2023")); r != "decision_changed" && r != "no_longer_proposed" {
		t.Fatalf("%q", r)
	}
}

func layoutFile(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "tidy.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSweepAllAndTheRescanLog(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	w.exec(`INSERT INTO rescan_log (source_id, changed, requeued, flagged, baselined) VALUES ($1, 1, 1, 0, 0)`, w.home)
	w.files(wfile{"Downloads/Taxes 2022", "d.pdf", 10, 0})
	n, err := w.store.SweepAll(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	if err := w.d.RecordTidyStale(context.Background(), w.home, n); err != nil {
		t.Fatal(err)
	}
	var got int
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT tidy_stale FROM rescan_log WHERE source_id = $1`, w.home).Scan(&got); err != nil || got != 1 {
		t.Fatalf("%d %v", got, err)
	}
	// An archived plan is no longer swept.
	if err := w.store.UpdatePlan(context.Background(), w.sc, p.ID, "", StatusArchived); err != nil {
		t.Fatal(err)
	}
	w.files(wfile{"Downloads/Taxes 2022", "e.pdf", 10, 0})
	if n, _ := w.store.SweepAll(context.Background()); n != 0 {
		t.Fatalf("an archived plan was swept: %d", n)
	}
}
