package tidy

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/duplicates"
)

func dupWorld(t *testing.T) (*world, *duplicates.Store) {
	w := newWorld(t)
	for _, f := range []wfile{
		{"Documents/Factures", "facture.pdf", 5000, wMtime - 1000},
		{"Downloads", "facture.pdf", 5000, wMtime},
		{"Backup/2020/old", "facture (1).pdf", 5000, wMtime + 500},
	} {
		w.fileBlob(f, "dup-blob")
	}
	w.fileBlob(wfile{"Documents", "other.pdf", 10, 0}, "single")
	w.rebuild()
	dups := &duplicates.Store{Pool: w.d.Pool}
	buildClusters(t, w)
	return w, dups
}

func buildClusters(t *testing.T, w *world) {
	t.Helper()
	if _, err := duplicates.BuildClusters(context.Background(), w.d.Pool, duplicates.BuildOptions{}); err != nil {
		t.Fatal(err)
	}
}

func clusterOf(t *testing.T, w *world, dups *duplicates.Store, sc authz.Scope) int64 {
	t.Helper()
	rows, _, err := dups.Clusters(context.Background(), duplicates.ClusterFilter{Scope: sc, Limit: 10})
	if err != nil || len(rows) != 1 {
		t.Fatalf("clusters: %+v %v", rows, err)
	}
	return rows[0].ID
}

func TestKeepingTheLikelyOriginalQuarantinesTheOtherPaths(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	id := clusterOf(t, w, dups, w.sc)
	res, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil {
		t.Fatal(err)
	}
	if res.Created != 2 || res.Kind != "exact" || len(res.Kept) != 1 || res.Kept[0] != "home:Documents/Factures/facture.pdf" || res.PlanID == 0 {
		t.Fatalf("the oldest, shallowest path stays: %+v", res)
	}
	ops := w.ops(res.PlanID, OpFilter{})
	if len(ops) != 2 {
		t.Fatalf("%d operations", len(ops))
	}
	for _, o := range ops {
		if o.Kind != KindDeleteCopy || o.State != StateAccepted || o.NodeType != "file" || o.DstPath != nil || o.Blake3 == nil || len(o.Conflicts) != 0 {
			t.Errorf("%+v", o)
		}
		if o.Rationale["kept_path"] != "Documents/Factures/facture.pdf" || o.Rationale["cluster_id"] != float64(id) {
			t.Errorf("%+v", o.Rationale)
		}
		if o.SrcPath == "Documents/Factures/facture.pdf" {
			t.Error("the kept path is in the plan")
		}
	}
	// The same decision twice adds nothing; the review is stored once per decision and survives a rebuild.
	again, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil || again.Created != 0 || again.Skipped["already_planned"] != 2 {
		t.Fatalf("%+v %v", again, err)
	}
	buildClusters(t, w)
	newID := clusterOf(t, w, dups, w.sc)
	revs, err := w.store.Reviews(ctx, w.sc, dups, newID, 10)
	if err != nil || len(revs) != 1 || revs[0].Action != DedupKeep || revs[0].DecidedBy != "vincent" || revs[0].ClusterKey != res.ClusterKey {
		t.Fatalf("%+v %v", revs, err)
	}
	// It lands in the plan the person's decisions go to, which then shows in the approval.
	ap, err := w.store.Approve(ctx, w.sc, w.vincent, res.PlanID, ApproveRequest{})
	if err != nil || len(ap.Revision.Ops) != 2 {
		t.Fatalf("%+v %v", ap, err)
	}
	if !strings.Contains(string(RenderMarkdown(ap.Revision)), "Quarantine the duplicate `home:Downloads/facture.pdf`") {
		t.Fatalf("%s", RenderMarkdown(ap.Revision))
	}
}

func TestChoosingWhatToKeep(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	id := clusterOf(t, w, dups, w.sc)
	if _, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep, Keep: []string{"home:Nowhere/x.pdf"}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a path that is not a member: %v", err)
	}
	res, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep, Keep: []string{"home:Backup/2020/old/facture (1).pdf"}})
	if err != nil || res.Created != 2 {
		t.Fatalf("%+v %v", res, err)
	}
	for _, o := range w.ops(res.PlanID, OpFilter{}) {
		if o.SrcPath == "Backup/2020/old/facture (1).pdf" {
			t.Fatal("the chosen path is quarantined")
		}
	}
	// Keeping every path, or saying they are not duplicates, creates no operation.
	for _, action := range []string{DedupKeepAll, DedupNotDuplicates} {
		r, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: action})
		if err != nil || r.Created != 0 || r.PlanID != 0 {
			t.Fatalf("%s: %+v %v", action, r, err)
		}
	}
	revs, _ := w.store.Reviews(ctx, w.sc, dups, id, 10)
	if len(revs) != 1 || revs[0].Action != DedupNotDuplicates {
		t.Fatalf("the latest decision wins: %+v", revs)
	}
	if _, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: "delete"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("%v", err)
	}
}

func TestAClusterNeverLosesItsLastLivePath(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	id := clusterOf(t, w, dups, w.sc)
	res, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil {
		t.Fatal(err)
	}
	// Someone (a second decision with another kept path) would take the kept path as well.
	extra := insertDeleteCopy(t, w, res.PlanID, "Documents/Factures/facture.pdf", "Downloads/facture.pdf", "dup-blob")
	if err := w.store.recompute(ctx, res.PlanID); err != nil {
		t.Fatal(err)
	}
	blocked := 0
	for _, o := range w.ops(res.PlanID, OpFilter{}) {
		if hasCode(o.Conflicts, CodeKeptIsLastLive) {
			blocked++
		}
	}
	if blocked != 3 {
		t.Fatalf("with every path in the plan, %d operations are blocked, want 3 (op %d among them)", blocked, extra)
	}
	// And a blocked operation cannot be approved.
	if _, err := w.store.Approve(ctx, w.sc, w.vincent, res.PlanID, ApproveRequest{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("%v", err)
	}
}

func TestACopyInAProtectedTreeIsLeftAlone(t *testing.T) {
	w, dups := dupWorld(t)
	w.fileBlob(wfile{"Photos/2020", "facture.pdf", 5000, wMtime + 900}, "dup-blob")
	w.rebuild()
	buildClusters(t, w)
	id := clusterOf(t, w, dups, w.sc)
	res, err := w.store.ResolveCluster(context.Background(), w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil || res.Created != 2 || res.Skipped["protected"] != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	for _, o := range w.ops(res.PlanID, OpFilter{}) {
		if strings.HasPrefix(o.SrcPath, "Photos") {
			t.Fatal("a protected path is quarantined")
		}
	}
}

func TestDedupPermissionsAndVisibility(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	w.fileBlob(wfile{"Perso/Secret", "facture.pdf", 5000, wMtime - 5000}, "dup-blob")
	w.rebuild()
	buildClusters(t, w)
	for _, g := range []db.NewGrant{
		{UserID: &w.partner, SourceID: w.home, Perms: []authz.Perm{authz.Browse, authz.Plan}},
		{UserID: &w.partner, SourceID: w.home, Prefix: "Perso", Deny: true, Perms: authz.All},
	} {
		if _, err := w.d.AddGrant(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	partner := w.scopeOf(w.partner)
	id := clusterOf(t, w, dups, partner)
	if _, err := w.store.ResolveCluster(ctx, partner, w.partner, dups, id, ResolveRequest{Action: DedupKeep}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("deciding needs the decide permission: %v", err)
	}
	if _, err := w.d.AddGrant(ctx, db.NewGrant{UserID: &w.partner, SourceID: w.home, Perms: []authz.Perm{authz.Decide}}); err != nil {
		t.Fatal(err)
	}
	partner = w.scopeOf(w.partner)
	res, err := w.store.ResolveCluster(ctx, partner, w.partner, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil {
		t.Fatal(err)
	}
	// The oldest copy is the hidden one: the partner never keeps it nor quarantines it; their own oldest stays.
	if res.Created != 2 || res.Kept[0] != "home:Documents/Factures/facture.pdf" {
		t.Fatalf("%+v", res)
	}
	for _, o := range w.ops(res.PlanID, OpFilter{}) {
		if strings.HasPrefix(o.SrcPath, "Perso") {
			t.Fatalf("%+v", o)
		}
	}
	// Nor does a cluster the caller does not see exist for them.
	stranger, _ := w.d.CreateUser(ctx, "stranger")
	if _, err := w.store.ResolveCluster(ctx, w.scopeOf(stranger), stranger, dups, id, ResolveRequest{Action: DedupNotDuplicates}); err == nil {
		t.Fatal("a stranger decided a cluster")
	}
}

func TestNearClustersNeedAnExplicitChoice(t *testing.T) {
	vis := []copyPath{{Source: 1, Code: "home", Folder: "a", Filename: "x.jpg", Blake3: "b1", Mtime: 1}, {Source: 1, Code: "home", Folder: "b", Filename: "x.jpg", Blake3: "b2", Mtime: 2}}
	if _, err := chooseKept("near", nil, vis); !errors.Is(err, ErrInvalid) {
		t.Fatalf("%v", err)
	}
	kept, err := chooseKept("near", []string{"b2"}, vis)
	if err != nil || len(kept) != 1 || kept[0].Blake3 != "b2" {
		t.Fatalf("%+v %v", kept, err)
	}
	if _, err := chooseKept("near", []string{"b3"}, vis); !errors.Is(err, ErrInvalid) {
		t.Fatalf("%v", err)
	}
	if kept, err := chooseKept("exact", nil, vis); err != nil || fmt.Sprint(kept[0].Folder) != "a" {
		t.Fatalf("%+v %v", kept, err)
	}
}

func TestARefusedKeepDecisionLeavesNothingAccepted(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	id := clusterOf(t, w, dups, w.sc)
	first, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil {
		t.Fatal(err)
	}
	count := func(q string) int {
		var n int
		if err := w.d.Pool.QueryRow(ctx, q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	ops, reviews, events := count(`SELECT count(*) FROM tidy_ops`), count(`SELECT count(*) FROM dedup_reviews`), count(`SELECT count(*) FROM tidy_op_events`)
	// Contradicts the first decision: the path it keeps is quarantined by the first, the others by this one.
	_, err = w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep, PlanID: first.PlanID, Keep: []string{"home:Downloads/facture.pdf"}})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("a contradictory decision: %v", err)
	}
	if got := count(`SELECT count(*) FROM tidy_ops`); got != ops {
		t.Fatalf("operations %d -> %d: a refused decision left rows behind", ops, got)
	}
	if count(`SELECT count(*) FROM dedup_reviews`) != reviews || count(`SELECT count(*) FROM tidy_op_events`) != events {
		t.Fatal("a refused decision left a review or history behind")
	}
	// What the plan holds is still exactly the first decision and still approvable.
	res, err := w.store.Approve(ctx, w.sc, w.vincent, first.PlanID, ApproveRequest{})
	if err != nil || len(res.Revision.Ops) != 2 || len(res.Excluded) != 0 {
		t.Fatalf("%+v %v", res, err)
	}
	for _, o := range res.Revision.Ops {
		if o.SrcPath == "Documents/Factures/facture.pdf" {
			t.Fatalf("the exported revision quarantines the path the first decision kept")
		}
	}
}
