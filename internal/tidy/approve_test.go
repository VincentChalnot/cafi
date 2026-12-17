package tidy

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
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

func TestApprovalWaitsForTheValidatedEditOfAnAcceptedOperation(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	ctx := context.Background()
	acceptAll(t, w, p)
	edited := w.op(p.ID, "Downloads/Impots 2023")
	if edited.State != StateAccepted && edited.State != StateEdited {
		t.Fatalf("%s", edited.State)
	}
	// Hold the edit of the destination after it was written and before its conflicts are recomputed.
	barrier := testdb.Hold(t, w.d.Pool, `BEFORE UPDATE ON tidy_ops FOR EACH ROW WHEN (NEW.dst_path IS DISTINCT FROM OLD.dst_path)`)
	patched := make(chan error, 1)
	go func() {
		_, err := w.store.PatchOp(ctx, w.sc, w.vincent, p.ID, edited.ID, OpPatch{DstPath: str("Documents/Factures")}) // a folder that exists
		patched <- err
	}()
	barrier.Wait(1)
	type approval struct {
		res *ApproveResult
		err error
	}
	approved := make(chan approval, 1)
	go func() {
		res, err := w.store.Approve(ctx, w.sc, w.vincent, p.ID, ApproveRequest{})
		approved <- approval{res, err}
	}()
	barrier.Wait(2) // approval is waiting for the plan lock the edit holds
	barrier.Release()
	if err := <-patched; err != nil {
		t.Fatal(err)
	}
	a := <-approved
	if a.err != nil {
		t.Fatal(a.err)
	}
	if a.res.Excluded["blocked"]+a.res.Excluded["stale"] != 1 { // an accepted operation that meets a blocking conflict is flagged stale
		t.Fatalf("the edited operation froze with the validation of its previous target: %+v", a.res.Excluded)
	}
	for _, o := range a.res.Revision.Ops {
		if o.ID == edited.ID {
			t.Fatalf("a revision holds an operation whose target conflicts: %+v", o)
		}
	}
}

func TestRevisionsAttestTheFolderBasisOfEachOperation(t *testing.T) {
	w := household(t)
	p, _ := w.plan(CreateRequest{})
	ctx := context.Background()
	acceptAll(t, w, p)
	res, err := w.store.Approve(ctx, w.sc, w.vincent, p.ID, ApproveRequest{})
	if err != nil {
		t.Fatal(err)
	}
	r, err := w.store.GetRevision(ctx, w.sc, p.ID, 1)
	if err != nil || r.ReviewOnly || r.Scope.Format != RevisionFormat || !VerifyRevision(r) {
		t.Fatalf("%+v %v", r, err)
	}
	sigs := map[string]bool{}
	for _, o := range r.Ops {
		if o.Basis == nil || o.Basis.FolderSig == "" || o.Basis.DecisionID == 0 || o.Basis.Layout == "" || o.Basis.Rule == "" {
			t.Fatalf("an operation without its verification basis: %+v", o)
		}
		sigs[o.Basis.FolderSig] = true
	}
	if len(sigs) != len(r.Ops) {
		t.Fatalf("%d signatures for %d folders", len(sigs), len(r.Ops))
	}
	// The basis is part of the hashed payload: changing one signature breaks the digest.
	forged := *res.Revision
	forged.Ops = append([]RevOp(nil), r.Ops...)
	b := *forged.Ops[0].Basis
	b.FolderSig = "forged"
	forged.Ops[0].Basis = &b
	if VerifyRevision(&forged) {
		t.Fatal("the hash does not cover the basis")
	}
	// A revision approved before the basis was recorded verifies against its hash but is review-only.
	legacyOps := append([]RevOp(nil), r.Ops...)
	for i := range legacyOps {
		legacyOps[i].Basis = nil
	}
	legacyScope := r.Scope
	legacyScope.Format = 0
	sum := digest(hashed{Scope: legacyScope, Layout: r.Layout, Ops: legacyOps})
	w.exec(`ALTER TABLE tidy_revisions DISABLE TRIGGER USER`)
	w.exec(`UPDATE tidy_revisions SET scope = $1, ops = $2, sha256 = $3 WHERE rev = 1`, jsonb(legacyScope), jsonb(legacyOps), sum)
	old, err := w.store.GetRevision(ctx, w.sc, p.ID, 1)
	if err != nil || !old.ReviewOnly || !VerifyRevision(old) {
		t.Fatalf("%+v %v", old, err)
	}
}
