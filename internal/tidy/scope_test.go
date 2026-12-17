package tidy

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// A partner who may browse and plan on home, except Perso, must never learn what is in Perso from
// a plan: operations, trees, summaries, conflicts, events, revisions.
func TestAPlanNeverShowsWhatTheReaderCannotSee(t *testing.T) {
	w := household(t)
	ctx := context.Background()
	p, _ := w.plan(CreateRequest{})
	for _, g := range []db.NewGrant{
		{UserID: &w.partner, SourceID: w.home, Perms: []authz.Perm{authz.Browse, authz.Plan, authz.Approve}},
		{UserID: &w.partner, SourceID: w.home, Prefix: "Perso", Deny: true, Perms: authz.All},
	} {
		if _, err := w.d.AddGrant(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	partner := w.scopeOf(w.partner)

	rows, total, err := w.store.ListOps(ctx, partner, p.ID, OpFilter{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if total != 4 || len(rows) != 4 {
		t.Fatalf("total %d rows %d", total, len(rows))
	}
	for _, o := range rows {
		if strings.HasPrefix(o.SrcPath, "Perso") {
			t.Fatalf("a hidden operation is listed: %+v", o)
		}
		// Facturettes contends for Documents/Factures with the hidden Perso/Secret: the partner is not told which operation.
		for _, c := range o.Conflicts {
			if _, leaked := c.Detail["op_id"]; leaked && o.SrcPath == "Downloads/Facturettes" {
				t.Errorf("a conflict names an operation the reader cannot see: %+v", c)
			}
		}
	}
	hidden := w.op(p.ID, "Perso/Secret")
	if _, err := w.store.GetOp(ctx, partner, p.ID, hidden.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetOp on a hidden operation: %v", err)
	}
	if _, err := w.store.PatchOp(ctx, partner, w.partner, p.ID, hidden.ID, OpPatch{State: str(StateRejected)}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("PatchOp on a hidden operation: %v", err)
	}
	ov, err := w.store.Overview(ctx, partner, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if ov.Summary.Operations != 4 || ov.Summary.Skipped != nil || ov.Summary.Waiting != nil {
		t.Fatalf("the summary counts or reveals what is hidden: %+v", ov.Summary)
	}
	nodes, _ := w.store.Tree(ctx, partner, p.ID, "source", "")
	for _, n := range nodes {
		if n.Name == "Perso" {
			t.Fatal("the tree shows Perso")
		}
	}
	evs, _ := w.store.Events(ctx, partner, p.ID, 100)
	for _, e := range evs {
		if e.OpID == hidden.ID {
			t.Fatal("the event trail shows a hidden operation")
		}
	}
	// A bulk accept by the partner leaves the hidden operation alone.
	if _, err := w.store.Bulk(ctx, partner, w.partner, p.ID, BulkRequest{Action: "reject"}); err != nil {
		t.Fatal(err)
	}
	if o := w.op(p.ID, "Perso/Secret"); o.State != StateProposed {
		t.Fatalf("a bulk action reached a hidden operation: %+v", o)
	}
	// The owner still sees everything.
	if all, _, _ := w.store.ListOps(ctx, w.sc, p.ID, OpFilter{Limit: 100}); len(all) != 5 {
		t.Fatalf("%d", len(all))
	}
	// A revision of the owner is partial for the partner.
	if _, err := w.store.Bulk(ctx, w.sc, w.vincent, p.ID, BulkRequest{Action: "reopen"}); err != nil {
		t.Fatal(err)
	}
	acceptAll(t, w, p)
	if _, err := w.store.Approve(ctx, w.sc, w.vincent, p.ID, ApproveRequest{}); err != nil {
		t.Fatal(err)
	}
	rev, err := w.store.GetRevision(ctx, partner, p.ID, 1)
	if err != nil || !rev.Partial || len(rev.Ops) != 4 || VerifyRevision(rev) {
		t.Fatalf("%+v %v", rev, err)
	}
	for _, o := range rev.Ops {
		if strings.HasPrefix(o.SrcPath, "Perso") {
			t.Fatal("a revision leaks a hidden operation")
		}
	}
}

func TestPlanPermissions(t *testing.T) {
	w := household(t)
	ctx := context.Background()
	p, _ := w.plan(CreateRequest{})
	if _, err := w.d.AddGrant(ctx, db.NewGrant{UserID: &w.partner, SourceID: w.home, Perms: []authz.Perm{authz.Browse}}); err != nil {
		t.Fatal(err)
	}
	viewer := w.scopeOf(w.partner)
	if _, _, err := w.store.CreatePlan(ctx, viewer, w.partner, CreateRequest{Name: "mine"}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a viewer creates a plan: %v", err)
	}
	app := w.op(p.ID, "Downloads/myapp")
	if _, err := w.store.PatchOp(ctx, viewer, w.partner, p.ID, app.ID, OpPatch{State: str(StateAccepted)}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a viewer edits: %v", err)
	}
	if _, err := w.store.Regenerate(ctx, viewer, w.partner, p.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a viewer regenerates: %v", err)
	}
	if res, err := w.store.Bulk(ctx, viewer, w.partner, p.ID, BulkRequest{Action: "reject"}); err != nil || res.Changed != 0 {
		t.Fatalf("a viewer's bulk changed something: %+v %v", res, err)
	}
	if err := w.store.UpdatePlan(ctx, viewer, p.ID, "x", ""); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a viewer archives: %v", err)
	}
	// Someone with no access to any source does not even know the plan exists.
	stranger, _ := w.d.CreateUser(ctx, "stranger")
	if _, err := w.store.Overview(ctx, w.scopeOf(stranger), p.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("%v", err)
	}
	if plans, _ := w.store.ListPlans(ctx, w.scopeOf(stranger)); len(plans) != 0 {
		t.Fatalf("%+v", plans)
	}
}
