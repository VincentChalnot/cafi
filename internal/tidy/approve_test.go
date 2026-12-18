package tidy

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// accepted puts the operations of the household that can be accepted in that state.
func acceptAll(t *testing.T, w *world, p *Plan) {
	t.Helper()
	// Resolve the collisions with a suffix, accept everything.
	ctx := context.Background()
	if _, err := w.store.Bulk(ctx, w.sc, w.vincent, p.ID, BulkRequest{Action: "suffix", Filter: OpFilter{Conflict: "blocking"}}); err != nil {
		t.Fatal(err)
	}
	res, err := w.store.Bulk(ctx, w.sc, w.vincent, p.ID, BulkRequest{Action: "accept"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Changed != 5 {
		t.Fatalf("%+v", res)
	}
}

func TestApprovalMakesAnImmutableRevision(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	ctx := context.Background()
	if _, err := w.store.Approve(ctx, w.sc, w.vincent, p.ID, ApproveRequest{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nothing accepted yet: %v", err)
	}
	acceptAll(t, w, p)
	// A refused operation is left out and counted.
	app := w.op(p.ID, "Downloads/myapp")
	w.patch(p.ID, app.ID, OpPatch{State: str(StateRejected)})

	res, err := w.store.Approve(ctx, w.sc, w.vincent, p.ID, ApproveRequest{Note: "first pass"})
	if err != nil {
		t.Fatal(err)
	}
	r := res.Revision
	if r.Rev != 1 || len(r.Ops) != 4 || r.ApprovedBy != "vincent" || r.Note != "first pass" || len(r.SHA256) != 64 || r.Scope.Side != "source" {
		t.Fatalf("%+v", r)
	}
	for _, o := range r.Ops {
		if o.Kind != KindMoveFolder || o.DstPath == "" || o.Rationale["rule"] == nil {
			t.Errorf("revision op: %+v", o)
		}
	}
	got, err := w.store.GetRevision(ctx, w.sc, p.ID, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got.SHA256 != r.SHA256 || !VerifyRevision(got) {
		t.Fatalf("the stored revision does not match its hash: %s / %s", got.SHA256, r.SHA256)
	}
	// Renderings are byte-identical on every request.
	again, _ := w.store.GetRevision(ctx, w.sc, p.ID, 1)
	if !bytes.Equal(RenderJSON(got), RenderJSON(again)) || !bytes.Equal(RenderMarkdown(got), RenderMarkdown(again)) {
		t.Fatal("a rendering changed between two requests")
	}
	md := string(RenderMarkdown(got))
	for _, want := range []string{"revision 1", "Approved by **vincent**", r.SHA256, "Move folder `home:Downloads/Impots 2023`", "→ `home:Documents/Impôts`", "rule `documents`", "nothing is ever deleted", "first pass"} {
		if !strings.Contains(md, want) {
			t.Errorf("the dry-run lacks %q:\n%s", want, md)
		}
	}

	// Immutable: neither an update nor a delete gets through.
	if _, err := w.d.Pool.Exec(ctx, `UPDATE tidy_revisions SET note = 'tampered'`); err == nil {
		t.Fatal("a revision was updated")
	}
	if _, err := w.d.Pool.Exec(ctx, `DELETE FROM tidy_revisions`); err == nil {
		t.Fatal("a revision was deleted")
	}
	// Editing the plan afterwards changes no revision; approving again makes revision 2.
	tax := w.op(p.ID, "Downloads/Taxes 2022")
	w.patch(p.ID, tax.ID, OpPatch{State: str(StateRejected)})
	res2, err := w.store.Approve(ctx, w.sc, w.vincent, p.ID, ApproveRequest{})
	if err != nil || res2.Revision.Rev != 2 || len(res2.Revision.Ops) != 3 {
		t.Fatalf("%+v %v", res2, err)
	}
	if first, _ := w.store.GetRevision(ctx, w.sc, p.ID, 1); first.SHA256 != r.SHA256 || len(first.Ops) != 4 {
		t.Fatal("revision 1 changed")
	}
	revs, _ := w.store.Revisions(ctx, w.sc, p.ID)
	if len(revs) != 2 || revs[0].Rev != 2 {
		t.Fatalf("%+v", revs)
	}
	if ov, _ := w.store.Overview(ctx, w.sc, p.ID); ov.Status != StatusReviewing {
		t.Fatalf("status %s", ov.Status)
	}
}

func TestApprovalLeavesOutWhatIsStaleOrOutsideTheScope(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	ctx := context.Background()
	acceptAll(t, w, p)
	w.files(wfile{"Downloads/Facturettes", "f2.pdf", 1, 0})
	w.sweep(p.ID)
	// Only the subtree asked for is approved.
	res, err := w.store.Approve(ctx, w.sc, w.vincent, p.ID, ApproveRequest{Path: "Downloads"})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Revision.Ops) != 3 || res.Excluded["stale"] != 1 || res.Revision.Scope.Path != "Downloads" {
		t.Fatalf("%+v %v", res.Revision.Ops, res.Excluded)
	}
	// By target side.
	res, err = w.store.Approve(ctx, w.sc, w.vincent, p.ID, ApproveRequest{Path: "Projets", Side: "target"})
	if err != nil || len(res.Revision.Ops) != 1 || res.Revision.Ops[0].SrcPath != "Downloads/myapp" {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestOnlyAnApproverApproves(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	ctx := context.Background()
	acceptAll(t, w, p)
	grant := func(perms ...authz.Perm) {
		w.t.Helper()
		if _, err := w.d.AddGrant(ctx, db.NewGrant{UserID: &w.partner, SourceID: w.home, Perms: perms}); err != nil {
			t.Fatal(err)
		}
	}
	grant(authz.Browse, authz.Decide, authz.Plan)
	partner := w.scopeOf(w.partner)
	if _, err := w.store.Approve(ctx, partner, w.partner, p.ID, ApproveRequest{}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a planner without approve: %v", err)
	}
	grant(authz.Approve)
	partner = w.scopeOf(w.partner)
	res, err := w.store.Approve(ctx, partner, w.partner, p.ID, ApproveRequest{})
	if err != nil || res.Revision.ApprovedBy != "partner" || len(res.Revision.Ops) != 5 {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestADeleteCopyIsNotApprovedWithoutTheMoveItDependsOn(t *testing.T) {
	w := newWorld(t)
	for _, f := range []wfile{{"Downloads/Impots", "keep.pdf", 0, wMtime - 100}, {"Backup", "copy.pdf", 0, wMtime}} {
		w.fileBlob(f, "same")
	}
	w.rebuild()
	w.category("Impôts", "impots")
	w.decide("Downloads/Impots", db.KindBlock, "impots", 0.95)
	p, _ := w.plan(CreateRequest{})
	copyOp := insertDeleteCopy(t, w, p.ID, "Backup/copy.pdf", "Downloads/Impots/keep.pdf", "same")
	ctx := context.Background()
	if err := w.store.recompute(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	move := w.op(p.ID, "Downloads/Impots")
	w.patch(p.ID, move.ID, OpPatch{State: str(StateAccepted)})
	got := w.op(p.ID, "Backup/copy.pdf")
	if got.ID != copyOp || len(got.DependsOn) != 1 || got.DependsOn[0] != move.ID || !hasCode(got.Conflicts, CodeKeptIsMoved) {
		t.Fatalf("%+v", got)
	}
	// Approving the copy's subtree alone leaves it out: the kept file would be elsewhere.
	if _, err := w.store.Approve(ctx, w.sc, w.vincent, p.ID, ApproveRequest{Path: "Backup"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("%v", err)
	}
	res, err := w.store.Approve(ctx, w.sc, w.vincent, p.ID, ApproveRequest{})
	if err != nil || len(res.Revision.Ops) != 2 {
		t.Fatalf("%+v %v", res, err)
	}
	// The move comes first in the steps.
	if res.Revision.Ops[0].Kind != KindMoveFolder || res.Revision.Ops[1].Kind != KindDeleteCopy {
		t.Fatalf("%+v", res.Revision.Ops)
	}
}

// insertDeleteCopy adds an accepted quarantine operation by hand.
func insertDeleteCopy(t *testing.T, w *world, planID int64, path, kept, blake3 string) int64 {
	t.Helper()
	var id int64
	err := w.d.Pool.QueryRow(context.Background(), `
		INSERT INTO tidy_ops (plan_id, seq, kind, state, node_type, src_source_id, src_path, blake3, basis, rationale, impact_bytes, impact_files, state_by, state_at)
		VALUES ($1, 0, 'delete_copy', 'accepted', 'file', $2, $3, $4, $5, $6, 1000, 1, $7, now()) RETURNING id`,
		planID, w.home, path, blake3, jsonb(Basis{Blake3: blake3}), jsonb(map[string]any{"kept_path": kept, "kept_source": "home", "kept_blake3": blake3}), w.vincent).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
