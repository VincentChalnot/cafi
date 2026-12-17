package tidy

import (
	"context"
	"errors"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

func paperlessWorld(t *testing.T) *world {
	w := newWorld(t)
	w.category("Impôts", "impots")
	w.exec(`UPDATE theme_categories SET paperless = true WHERE canonical = 'Impôts'`)
	w.files(
		wfile{folder: "Documents/Impôts", name: "a.pdf", size: 100},
		wfile{folder: "Documents/Impôts", name: "b.pdf", size: 200},
		wfile{folder: "Secret/Impôts", name: "c.pdf", size: 300},
	)
	w.decide("Documents/Impôts", db.KindBlock, "impots", 0.9)
	w.decide("Secret/Impôts", db.KindBlock, "impots", 0.9)
	return w
}

func (w *world) hash(folder, name string) string {
	w.t.Helper()
	var h string
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT b.blake3 FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id WHERE fp.folder = $1 AND fp.filename = $2`, folder, name).Scan(&h); err != nil {
		w.t.Fatal(err)
	}
	return h
}

func TestPaperlessDecisionsNeedThePermissionsOfThePath(t *testing.T) {
	w := paperlessWorld(t)
	ctx := context.Background()
	for _, g := range []db.NewGrant{
		{UserID: &w.partner, SourceID: w.home, Prefix: "Documents", Perms: []authz.Perm{authz.Browse, authz.Content}},
		{UserID: &w.partner, SourceID: w.home, Prefix: "Secret", Perms: []authz.Perm{authz.Browse}},
	} {
		if _, err := w.d.AddGrant(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	partner := w.scopeOf(w.partner)
	a, c := w.hash("Documents/Impôts", "a.pdf"), w.hash("Secret/Impôts", "c.pdf")

	// The partner sees the candidates of the folder they may read the content of, not the other.
	cands, total, err := w.store.PaperlessCandidates(ctx, partner, "", "", nil, 0)
	if err != nil || total != 2 || len(cands) != 2 || cands[0].Folder != "Documents/Impôts" {
		t.Fatalf("%+v %d %v", cands, total, err)
	}
	// Without the plan permission nothing is sent (the whole request is refused, as nothing could be); "not administrative" needs only the content.
	if _, err := w.store.PaperlessDecide(ctx, partner, w.partner, PaperlessRequest{Action: db.PaperlessSend, Blake3s: []string{a}}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("%v", err)
	}
	res, err := w.store.PaperlessDecide(ctx, partner, w.partner, PaperlessRequest{Action: db.PaperlessNotAdmin, Blake3s: []string{a, c}})
	if err != nil || res.Decided != 1 || res.Skipped["not_found"] != 1 {
		t.Fatalf("a file they cannot read the content of does not exist for them: %+v %v", res, err)
	}
	// Plan on one folder only: the path they may plan on is the one used, and the others are said to be skipped.
	if _, err := w.d.AddGrant(ctx, db.NewGrant{UserID: &w.partner, SourceID: w.home, Prefix: "Elsewhere", Perms: []authz.Perm{authz.Browse, authz.Content, authz.Plan}}); err != nil {
		t.Fatal(err)
	}
	partner = w.scopeOf(w.partner)
	b := w.hash("Documents/Impôts", "b.pdf")
	res, err = w.store.PaperlessDecide(ctx, partner, w.partner, PaperlessRequest{Action: db.PaperlessSend, Blake3s: []string{b}})
	if err != nil || res.Decided != 0 || res.Skipped["no_plan_permission"] != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	// The owner sees all, and the partner's "not administrative" took the document out of everyone's list.
	_, total, _ = w.store.PaperlessCandidates(ctx, w.sc, "", "", nil, 0)
	if total != 2 {
		t.Fatalf("%d", total)
	}
}

func TestSentDocumentsAreAPlanLikeAnyOther(t *testing.T) {
	w := paperlessWorld(t)
	ctx := context.Background()
	res, err := w.store.PaperlessDecide(ctx, w.sc, w.vincent, PaperlessRequest{Action: db.PaperlessSend, Blake3s: []string{w.hash("Documents/Impôts", "a.pdf")}})
	if err != nil || res.Created != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	// The operation is reviewed and approved with the rest.
	ov, err := w.store.Overview(ctx, w.sc, res.PlanID)
	if err != nil || ov.Summary.ByKind[KindCopyPaperless][StateAccepted] != 1 || ov.Summary.Blocked != 0 {
		t.Fatalf("%+v %v", ov, err)
	}
	ap, err := w.store.Approve(ctx, w.sc, w.vincent, res.PlanID, ApproveRequest{})
	if err != nil || ap.Revision == nil || len(ap.Revision.Ops) != 1 {
		t.Fatalf("%+v %v", ap, err)
	}
	// A copy a plan quarantines is not offered: the content stays in its other path.
	w.exec(`INSERT INTO tidy_plans (name, scope, layout_hash, taxonomy_ver, created_by) VALUES ('q', '{"manual":true}', '', '', $1)`, w.vincent)
	w.exec(`INSERT INTO tidy_ops (plan_id, seq, kind, state, node_type, src_source_id, src_path, basis, rationale)
		SELECT currval(pg_get_serial_sequence('tidy_plans', 'id')), 0, 'delete_copy', 'accepted', 'file', $1, 'Documents/Impôts/b.pdf', '{}', '{}'`, w.home)
	cands, _, _ := w.store.PaperlessCandidates(ctx, w.sc, "", "", nil, 0)
	for _, c := range cands {
		if c.Filename == "b.pdf" {
			t.Fatalf("a quarantined copy is a candidate: %+v", c)
		}
	}
}
