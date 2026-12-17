package tidy

import (
	"context"
	"errors"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

func catalogueWorld(t *testing.T) *world {
	w := newWorld(t)
	w.files(
		wfile{folder: "Projets/old/.git", name: "HEAD", size: 10},
		wfile{folder: "Projets/old", name: "main.go", size: 5000},
		wfile{folder: "Projets/other/.git", name: "HEAD", size: 10},
		wfile{folder: "Projets/other", name: "main.go", size: 3000},
	)
	w.decide("Projets/old", db.KindProject, "", 0.95)
	w.decide("Projets/other", db.KindProject, "", 0.95)
	return w
}

func (w *world) project(path string) *db.Folder {
	w.t.Helper()
	f, err := w.d.GetFolderByPath(context.Background(), w.sc, "home", path)
	if err != nil {
		w.t.Fatal(err)
	}
	return f
}

func TestMarkingAProjectArchivedProposesItAndUnmarkingWithdraws(t *testing.T) {
	w := catalogueWorld(t)
	ctx := context.Background()
	f := w.project("Projets/old")
	// No plan yet: the operation goes to the person's "Archive" plan, whatever the project's idleness.
	if _, err := w.d.SetProjectState(ctx, w.sc, w.vincent, f, db.ProjectArchived, "done"); err != nil {
		t.Fatal(err)
	}
	out, err := w.store.SyncArchive(ctx, w.sc, w.vincent, f, true)
	if err != nil || out.Action != ArchiveProposed {
		t.Fatalf("%+v %v", out, err)
	}
	ops, _, err := w.store.ListOps(ctx, w.sc, out.PlanID, OpFilter{Kinds: []string{KindArchiveProject}})
	if err != nil || len(ops) != 1 || ops[0].SrcPath != "Projets/old" || ops[0].State != StateProposed || *ops[0].DstPath != "Archives/Projets/2024/old" {
		t.Fatalf("%+v %v", ops, err)
	}
	p, _ := w.store.loadPlan(ctx, w.sc, out.PlanID)
	if p.Name != ArchivePlanName || !p.Scope.Manual {
		t.Fatalf("%+v", p)
	}
	// Again: nothing more.
	if again, _ := w.store.SyncArchive(ctx, w.sc, w.vincent, f, true); again.Action != ArchiveExisting || again.OpID != out.OpID {
		t.Fatalf("%+v", again)
	}
	// The other project is not touched, and a proposer-managed plan generated now includes the archive of the marked one
	// (the plan's own operation, next to the one in "Archive").
	other := w.project("Projets/other")
	if o, _ := w.store.SyncArchive(ctx, w.sc, w.vincent, other, false); o.Action != ArchiveNone {
		t.Fatalf("%+v", o)
	}
	plan, _, err := w.store.CreatePlan(ctx, w.sc, w.vincent, CreateRequest{Name: "All", Sources: []string{"home"}})
	if err != nil {
		t.Fatal(err)
	}
	got, _, _ := w.store.ListOps(ctx, w.sc, plan.ID, OpFilter{})
	kinds := map[string]string{}
	for _, o := range got {
		kinds[o.SrcPath] = o.Kind
	}
	if kinds["Projets/old"] != KindArchiveProject || kinds["Projets/other"] != KindMoveFolder {
		t.Fatalf("the proposer follows the catalogue: %v", kinds)
	}
	// Archived no more: the operations that were not executed are withdrawn, in both plans.
	if _, err := w.d.SetProjectState(ctx, w.sc, w.vincent, f, db.ProjectActive, ""); err != nil {
		t.Fatal(err)
	}
	if w1, err := w.store.SyncArchive(ctx, w.sc, w.vincent, f, false); err != nil || w1.Action != ArchiveWithdrawn {
		t.Fatalf("%+v %v", w1, err)
	}
	if live, _ := w.store.liveArchiveOps(ctx, f.SourceID, f.Path); len(live) != 0 {
		t.Fatalf("%v", live)
	}
	// A regeneration does not bring it back: the person's word changed.
	if _, err := w.store.Regenerate(ctx, w.sc, w.vincent, plan.ID); err != nil {
		t.Fatal(err)
	}
	if live, _ := w.store.liveArchiveOps(ctx, f.SourceID, f.Path); len(live) != 0 {
		t.Fatalf("an operation came back: %v", live)
	}
}

func TestArchivingAFolderTheProposerCannotMoveSaysWhy(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	w.files(
		wfile{folder: "Projets/guess/.git", name: "HEAD", size: 10},
		wfile{folder: "Projets/guess", name: "a.go", size: 100},
		wfile{folder: "Projets/unjudged/.git", name: "HEAD", size: 10},
		wfile{folder: "Projets/unjudged", name: "a.go", size: 100},
	)
	w.decide("Projets/guess", db.KindMixed, "", 0.95)
	for path, want := range map[string]string{"Projets/guess": SkipMixed, "Projets/unjudged": SkipNoDecision} {
		out, err := w.store.SyncArchive(ctx, w.sc, w.vincent, w.project(path), true)
		if err != nil || out.Action != ArchiveNone || out.Reason != want {
			t.Errorf("%s: %+v %v, want %s", path, out, err, want)
		}
	}
}

func TestArchivingWithoutThePlanPermissionOnlyRecordsTheState(t *testing.T) {
	w := catalogueWorld(t)
	ctx := context.Background()
	for _, g := range []db.NewGrant{
		{UserID: &w.partner, SourceID: w.home, Perms: []authz.Perm{authz.Browse, authz.Decide}},
	} {
		if _, err := w.d.AddGrant(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	partner := w.scopeOf(w.partner)
	f, err := w.d.GetFolderByPath(ctx, partner, "home", "Projets/old")
	if err != nil {
		t.Fatal(err)
	}
	st, err := w.d.SetProjectState(ctx, partner, w.partner, f, db.ProjectArchived, "")
	if err != nil || st.DecidedBy == nil || *st.DecidedBy != "partner" {
		t.Fatalf("%+v %v", st, err)
	}
	out, err := w.store.SyncArchive(ctx, partner, w.partner, f, true)
	if err != nil || out.Action != ArchiveNone || out.Reason != "no_plan_permission" {
		t.Fatalf("%+v %v", out, err)
	}
	// Without decide, not even the state.
	if _, err := w.d.SetProjectState(ctx, authz.Scope{}, w.partner, f, db.ProjectActive, ""); !errors.Is(err, db.ErrNoPermission) {
		t.Fatalf("%v", err)
	}
	// Only project roots have a state.
	docs := w.project("Projets")
	if _, err := w.d.SetProjectState(ctx, w.sc, w.vincent, docs, db.ProjectActive, ""); !errors.Is(err, db.ErrNotAProject) {
		t.Fatalf("%v", err)
	}
	// The history is append-only.
	if _, err := w.d.Pool.Exec(ctx, `UPDATE project_states SET state = 'active'`); err == nil {
		t.Fatal("a statement was rewritten")
	}
}
