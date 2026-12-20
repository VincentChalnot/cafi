package tidy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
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

// A decision about a cluster concerns every copy: a credential that cannot see or cannot decide on all of
// them records nothing, whatever it holds elsewhere.
func TestDedupNeedsAuthorityOnEveryMember(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	w.fileBlob(wfile{"Perso/Secret", "facture.pdf", 5000, wMtime - 5000}, "dup-blob")
	w.rebuild()
	buildClusters(t, w)
	id := clusterOf(t, w, dups, w.sc)

	// No decide permission at all.
	reader := w.narrowed([]authz.Perm{authz.Browse, authz.Plan})
	if _, err := w.store.ResolveCluster(ctx, reader, w.vincent, dups, id, ResolveRequest{Action: DedupKeep}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("deciding needs the decide permission: %v", err)
	}
	// Decide on an unrelated subtree does not reach the copies.
	elsewhere := w.narrowedBy([]authz.Narrow{{SourceID: w.home, Perms: []authz.Perm{authz.Browse, authz.Plan}}, {SourceID: w.home, Prefix: "Misc", Perms: []authz.Perm{authz.Decide}}})
	for _, action := range []string{DedupKeepAll, DedupNotDuplicates, DedupKeep} {
		if _, err := w.store.ResolveCluster(ctx, elsewhere, w.vincent, dups, id, ResolveRequest{Action: action}); !errors.Is(err, ErrForbidden) {
			t.Fatalf("%s with decide on an unrelated folder: %v", action, err)
		}
	}
	// A copy the credential cannot see: it cannot settle for the whole cluster.
	blind := w.narrowed([]authz.Perm{authz.Browse, authz.Plan, authz.Decide}, "Perso")
	if _, err := w.store.ResolveCluster(ctx, blind, w.vincent, dups, id, ResolveRequest{Action: DedupNotDuplicates}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a cluster with a hidden member: %v", err)
	}
	// Removing a copy needs plan on it, not only decide.
	noPlan := w.narrowed([]authz.Perm{authz.Browse, authz.Decide})
	if _, err := w.store.ResolveCluster(ctx, noPlan, w.vincent, dups, id, ResolveRequest{Action: DedupKeep}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("keep without plan: %v", err)
	}
	if revs, _ := w.store.Reviews(ctx, w.sc, dups, 0, 10); len(revs) != 0 {
		t.Fatalf("a refused decision left a review: %+v", revs)
	}
	// With everything the owner decides; the hidden oldest copy stays.
	res, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil || res.Created != 3 || res.Kept[0] != "home:Perso/Secret/facture.pdf" {
		t.Fatalf("%+v %v", res, err)
	}
	// A stranger has no cluster to decide.
	stranger, _ := w.d.CreateUser(ctx, "stranger")
	if _, err := w.store.ResolveCluster(ctx, w.scopeOf(stranger), stranger, dups, id, ResolveRequest{Action: DedupNotDuplicates}); err == nil {
		t.Fatal("a stranger decided a cluster")
	}
	// A scope cannot act for someone else.
	if _, err := w.store.ResolveCluster(ctx, w.sc, w.partner, dups, id, ResolveRequest{Action: DedupNotDuplicates}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("deciding in another user's name: %v", err)
	}
}

// What a decision says about the kept copy must not reach a credential that cannot see it: the reviews, the
// operations, their events and the approved revision are withheld as a whole, and come back for the owner.
func TestAKeptCopyTheCredentialCannotSeeStaysOutOfEveryRecord(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	id := clusterOf(t, w, dups, w.sc)
	res, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil || res.Kept[0] != "home:Documents/Factures/facture.pdf" {
		t.Fatalf("%+v %v", res, err)
	}
	if _, err := w.store.Approve(ctx, w.sc, w.vincent, res.PlanID, ApproveRequest{}); err != nil {
		t.Fatal(err)
	}
	// The removed copies are visible, the kept one (Documents) is not.
	outside := w.narrowed([]authz.Perm{authz.Browse, authz.Plan}, "Documents")
	if revs, err := w.store.Reviews(ctx, outside, dups, 0, 10); err != nil || len(revs) != 0 {
		t.Fatalf("a review that names a copy the credential cannot see: %+v %v", revs, err)
	}
	if rows, total, err := w.store.ListOps(ctx, outside, res.PlanID, OpFilter{Limit: 10}); err != nil || len(rows) != 0 || total != 0 {
		t.Fatalf("operations that name the kept copy in their rationale: %d %d %v", len(rows), total, err)
	}
	if evs, err := w.store.Events(ctx, outside, res.PlanID, 100); err != nil || len(evs) != 0 {
		t.Fatalf("events of those operations: %+v %v", evs, err)
	}
	if revs, err := w.store.Revisions(ctx, outside, res.PlanID); err != nil || len(revs) != 0 {
		t.Fatalf("a revision whose operations name the kept copy: %+v %v", revs, err)
	}
	if _, err := w.store.GetRevision(ctx, outside, res.PlanID, 1); err == nil {
		t.Fatal("the revision is readable")
	}
	// The owner reads all of it.
	if revs, _ := w.store.Reviews(ctx, w.sc, dups, 0, 10); len(revs) != 1 {
		t.Fatalf("%+v", revs)
	}
	if rows, _, _ := w.store.ListOps(ctx, w.sc, res.PlanID, OpFilter{Limit: 10}); len(rows) != 2 {
		t.Fatalf("%d", len(rows))
	}
	if revs, _ := w.store.Revisions(ctx, w.sc, res.PlanID); len(revs) != 1 {
		t.Fatalf("%+v", revs)
	}
	// Once the credential sees the kept copy too, it reads them.
	wide := w.narrowed([]authz.Perm{authz.Browse, authz.Plan})
	if revs, _ := w.store.Reviews(ctx, wide, dups, 0, 10); len(revs) != 1 {
		t.Fatalf("%+v", revs)
	}
	if rows, _, _ := w.store.ListOps(ctx, wide, res.PlanID, OpFilter{Limit: 10}); len(rows) != 2 {
		t.Fatalf("%d", len(rows))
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

// A decision that contradicts operations a revision already carries is refused whole: before an approval a new
// decision replaces the old one (TestANewDecisionReplacesTheOldOne), after it the approved operations stand.
func TestARefusedKeepDecisionLeavesNothingAccepted(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	id := clusterOf(t, w, dups, w.sc)
	first, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil {
		t.Fatal(err)
	}
	res, err := w.store.Approve(ctx, w.sc, w.vincent, first.PlanID, ApproveRequest{})
	if err != nil || len(res.Revision.Ops) != 2 || len(res.Excluded) != 0 {
		t.Fatalf("%+v %v", res, err)
	}
	count := func(q string) int {
		var n int
		if err := w.d.Pool.QueryRow(ctx, q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	ops, reviews, events := count(`SELECT count(*) FROM tidy_ops`), count(`SELECT count(*) FROM dedup_reviews`), count(`SELECT count(*) FROM tidy_op_events`)
	// Contradicts the first decision: the path it keeps is quarantined by the approved revision.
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
	// What the revision holds is still exactly the first decision.
	for _, o := range res.Revision.Ops {
		if o.SrcPath == "Documents/Factures/facture.pdf" {
			t.Fatalf("the exported revision quarantines the path the first decision kept")
		}
	}
}

// The cluster lists and the cluster itself carry the caller's latest decision, whose key the SQL of the duplicates
// package computes the way ResolveCluster does (one digest, or the digest of the sorted set); the state filter and
// its total follow it, it survives a rebuild, and a credential that cannot see every location of it reads "none".
func TestClustersCarryTheCallersLatestDecision(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	// A near cluster of two blobs, built by hand: the decision on it is keyed by the digest of both BLAKE3s.
	w.fileBlob(wfile{"Photos", "a.jpg", 100, 0}, "near-a")
	w.fileBlob(wfile{"Photos2", "b.jpg", 100, 0}, "near-b")
	w.rebuild()
	var build int
	if err := w.d.Pool.QueryRow(ctx, `SELECT id FROM duplicate_builds WHERE owner_id = $1`, w.vincent).Scan(&build); err != nil {
		t.Fatal(err)
	}
	insertNear := func() int64 {
		var id int64
		if err := w.d.Pool.QueryRow(ctx, `INSERT INTO duplicate_clusters (build_id, kind, member_count, reclaimable_bytes, max_distance) VALUES ($1, 'near', 2, 100, 3) RETURNING id`, build).Scan(&id); err != nil {
			t.Fatal(err)
		}
		w.exec(`INSERT INTO duplicate_members (cluster_id, blob_id) SELECT $1, id FROM blobs WHERE blake3 IN ('near-a', 'near-b')`, id)
		return id
	}
	near := insertNear()

	list := func(sc authz.Scope, kind, state string) []duplicates.ClusterRow {
		t.Helper()
		rows, total, err := dups.Clusters(ctx, duplicates.ClusterFilter{Scope: sc, Kind: kind, State: state, Limit: 10})
		if err != nil || total != len(rows) {
			t.Fatalf("%s %s: %d rows, total %d, %v", kind, state, len(rows), total, err)
		}
		return rows
	}
	if rows := list(w.sc, "", ""); len(rows) != 2 || rows[0].Decision != nil || rows[1].Decision != nil {
		t.Fatalf("nothing decided yet: %+v", rows)
	}
	if len(list(w.sc, "", "unresolved")) != 2 || len(list(w.sc, "", "decided")) != 0 {
		t.Fatal("state filter before any decision")
	}

	exactID := clusterOfKind(t, dups, w.sc, "exact")
	res, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, exactID, ResolveRequest{Action: DedupKeep})
	if err != nil {
		t.Fatal(err)
	}
	nearRes, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, near, ResolveRequest{Action: DedupKeep, Keep: []string{"near-a"}})
	if err != nil {
		t.Fatal(err)
	}
	rows := list(w.sc, "", "decided")
	if len(rows) != 2 || len(list(w.sc, "", "unresolved")) != 0 {
		t.Fatalf("both are decided: %+v", rows)
	}
	for _, r := range rows {
		want := res
		if r.ID == near {
			want = nearRes
		}
		if r.Decision == nil || r.Decision.ReviewID != want.ReviewID || r.Decision.Action != DedupKeep || r.Decision.PlanID == nil || *r.Decision.PlanID != want.PlanID {
			t.Errorf("cluster %d (%s): %+v, want review %d in plan %d", r.ID, r.Kind, r.Decision, want.ReviewID, want.PlanID)
		}
	}
	// The latest decision wins, and says so on the cluster itself and on the blob's page.
	if _, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, exactID, ResolveRequest{Action: DedupNotDuplicates}); err != nil {
		t.Fatal(err)
	}
	if d, err := dups.Cluster(ctx, w.sc, exactID); err != nil || d.Decision == nil || d.Decision.Action != DedupNotDuplicates || d.Decision.PlanID != nil {
		t.Fatalf("detail: %+v %v", d.Decision, err)
	}
	bd, err := dups.ForBlob(ctx, w.sc, "dup-blob", 6, 10)
	if err != nil || len(bd.Clusters) != 1 || bd.Clusters[0].Decision == nil || bd.Clusters[0].Decision.Action != DedupNotDuplicates {
		t.Fatalf("blob page: %+v %v", bd, err)
	}
	// Paging counts what matches.
	one, total, err := dups.Clusters(ctx, duplicates.ClusterFilter{Scope: w.sc, State: "decided", Limit: 1, Offset: 1})
	if err != nil || total != 2 || len(one) != 1 {
		t.Fatalf("page of the decided: %d of %d %v", len(one), total, err)
	}

	// A rebuild gives the clusters new ids and keeps the decisions.
	buildClusters(t, w)
	if rows := list(w.sc, "exact", "decided"); len(rows) != 1 || rows[0].Decision.Action != DedupNotDuplicates {
		t.Fatalf("after a rebuild: %+v", rows)
	}
	// Nobody else's decision shows: a stranger has no cluster; a credential that cannot see the locations of the
	// decision reads it as undecided, never as an older one.
	stranger, _ := w.d.CreateUser(ctx, "stranger")
	if rows, total, _ := dups.Clusters(ctx, duplicates.ClusterFilter{Scope: w.scopeOf(stranger), Limit: 10}); len(rows) != 0 || total != 0 {
		t.Fatalf("stranger: %+v", rows)
	}
	outside := w.narrowed([]authz.Perm{authz.Browse, authz.Plan}, "Documents")
	if rows := list(outside, "exact", ""); len(rows) != 1 || rows[0].Decision != nil {
		t.Fatalf("a decision naming a folder the credential cannot see: %+v", rows)
	}
	if len(list(outside, "exact", "unresolved")) != 1 || len(list(outside, "exact", "decided")) != 0 {
		t.Fatal("state filter of the narrowed credential")
	}
}

func clusterOfKind(t *testing.T, dups *duplicates.Store, sc authz.Scope, kind string) int64 {
	t.Helper()
	rows, _, err := dups.Clusters(context.Background(), duplicates.ClusterFilter{Scope: sc, Kind: kind, Limit: 10})
	if err != nil || len(rows) != 1 {
		t.Fatalf("%s clusters: %+v %v", kind, rows, err)
	}
	return rows[0].ID
}

// The list of clusters reads the figures stored with the build while they hold (nothing changed in the sources since),
// and the live paths otherwise: both give the same list, and a path deleted after the build is never counted.
func TestClusterListIsTheSameFromStoredFiguresAndLivePaths(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	w.fileBlob(wfile{"Photos", "a.jpg", 100, 0}, "near-a")
	w.fileBlob(wfile{"Photos2", "b.jpg", 100, 0}, "near-b")
	w.fileBlob(wfile{"Other", "twin1.txt", 700, 0}, "twin")
	w.fileBlob(wfile{"Other", "twin2.txt", 700, 0}, "twin")
	w.rebuild()
	buildClusters(t, w)
	list := func(order string) ([]duplicates.ClusterRow, int) {
		t.Helper()
		rows, total, err := dups.Clusters(ctx, duplicates.ClusterFilter{Scope: w.sc, Order: order, Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		return rows, total
	}
	held, err := dups.StoredFiguresHold(ctx, w.sc, "")
	if err != nil || !held {
		t.Fatalf("figures stored right after a build must hold: %v %v", held, err)
	}
	for _, order := range []string{"reclaimable", "members"} {
		stored, totalStored := list(order)
		// A change of the paths since the build: the live paths are read.
		w.exec(`UPDATE sources SET index_changed_at = now() + interval '1 minute' WHERE id = $1`, w.home)
		if held, _ := dups.StoredFiguresHold(ctx, w.sc, ""); held {
			t.Fatal("stored figures were trusted after the sources changed")
		}
		live, totalLive := list(order)
		if asJSON(t, stored) != asJSON(t, live) || totalStored != totalLive || totalStored != 2 {
			t.Errorf("order %s: stored %+v (%d), live %+v (%d)", order, stored, totalStored, live, totalLive)
		}
		w.exec(`UPDATE sources SET index_changed_at = NULL WHERE id = $1`, w.home)
	}

	// A copy deleted after the build is not counted once the source says its paths changed.
	w.exec(`UPDATE file_paths SET deleted_at = now() WHERE filename = 'twin2.txt'`)
	w.exec(`UPDATE sources SET index_changed_at = now() + interval '1 minute' WHERE id = $1`, w.home)
	rows, total := list("members")
	if total != 1 || len(rows) != 1 || rows[0].MemberCount != 3 {
		t.Errorf("after a deletion: %+v (%d)", rows, total)
	}

	// A page past the end still says how many there are.
	_, total, err = dups.Clusters(ctx, duplicates.ClusterFilter{Scope: w.sc, Limit: 10, Offset: 50})
	if err != nil || total != 1 {
		t.Errorf("total of a page past the end: %d %v", total, err)
	}
	// Without a decision of their own nothing is decided; the state filters still answer.
	if rows, total, _ := dups.Clusters(ctx, duplicates.ClusterFilter{Scope: w.sc, State: "unresolved", Limit: 10}); len(rows) != 1 || total != 1 {
		t.Errorf("unresolved with no decision: %+v %d", rows, total)
	}
	if rows, total, _ := dups.Clusters(ctx, duplicates.ClusterFilter{Scope: w.sc, State: "decided", Limit: 10}); len(rows) != 0 || total != 0 {
		t.Errorf("decided with no decision: %+v %d", rows, total)
	}
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func opStates(w *world, planID int64) map[string]string {
	w.t.Helper()
	out := map[string]string{}
	for _, o := range w.ops(planID, OpFilter{}) {
		out[o.SrcPath] = o.State
	}
	return out
}

// A new decision on a cluster replaces the old one: the operations the old one created and the new one does not
// repeat are withdrawn (rejected, with a reason in their history), the repeated ones are untouched, and the
// cluster shows only the new decision.
func TestANewDecisionReplacesTheOldOne(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	id := clusterOf(t, w, dups, w.sc)
	first, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil || first.Created != 2 || first.Withdrawn != 0 {
		t.Fatalf("%+v %v", first, err)
	}
	// Keep another path: the operation on it goes, the one on the path that stays quarantined is kept as it is.
	second, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep, Keep: []string{"home:Backup/2020/old/facture (1).pdf"}})
	if err != nil || second.Created != 1 || second.Withdrawn != 1 || second.Skipped["already_planned"] != 1 {
		t.Fatalf("%+v %v", second, err)
	}
	st := opStates(w, first.PlanID)
	if st["Backup/2020/old/facture (1).pdf"] != StateRejected || st["Downloads/facture.pdf"] != StateAccepted || st["Documents/Factures/facture.pdf"] != StateAccepted || len(st) != 3 {
		t.Fatalf("operations after the second decision: %v", st)
	}
	var reason string
	if err := w.d.Pool.QueryRow(ctx, `SELECT e.patch->>'reason' FROM tidy_op_events e JOIN tidy_ops o ON o.id = e.op_id WHERE o.src_path = 'Backup/2020/old/facture (1).pdf' AND e.event = 'rejected'`).Scan(&reason); err != nil || reason != "decision_superseded" {
		t.Fatalf("history of the withdrawn operation: %q %v", reason, err)
	}
	// The same decision again changes nothing.
	again, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep, Keep: []string{"home:Backup/2020/old/facture (1).pdf"}})
	if err != nil || again.Created != 0 || again.Withdrawn != 0 || again.Skipped["already_planned"] != 2 {
		t.Fatalf("%+v %v", again, err)
	}
	// keep_all withdraws what is left; the cluster's decision is the latest one.
	all, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeepAll})
	if err != nil || all.Withdrawn != 2 {
		t.Fatalf("%+v %v", all, err)
	}
	for p, s := range opStates(w, first.PlanID) {
		if s != StateRejected {
			t.Errorf("%s is %s after keep_all", p, s)
		}
	}
	d, err := dups.Cluster(ctx, w.sc, id)
	if err != nil || d.Decision == nil || d.Decision.Action != DedupKeepAll {
		t.Fatalf("%+v %v", d.Decision, err)
	}
}

// Retracting takes the decision back: its operations are withdrawn, the cluster is unresolved again and in no
// list of decisions, and there is nothing left to retract.
func TestRetractingADecision(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	id := clusterOf(t, w, dups, w.sc)
	if _, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupRetract}); !errors.Is(err, ErrConflict) {
		t.Fatalf("nothing to retract: %v", err)
	}
	if _, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep, Keep: []string{"home:Downloads/facture.pdf"}}); err != nil {
		t.Fatal(err)
	}
	res, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupRetract})
	if err != nil || res.Withdrawn != 2 || res.Created != 0 || res.PlanID != 0 {
		t.Fatalf("%+v %v", res, err)
	}
	for p, s := range opStates(w, manualPlanOf(t, w)) {
		if s != StateRejected {
			t.Errorf("%s is %s after the retraction", p, s)
		}
	}
	rows, total, err := dups.Clusters(ctx, duplicates.ClusterFilter{Scope: w.sc, State: "unresolved", Limit: 10})
	if err != nil || total != 1 || len(rows) != 1 || rows[0].Decision != nil {
		t.Fatalf("unresolved again: %+v %d %v", rows, total, err)
	}
	if _, total, _ := dups.Clusters(ctx, duplicates.ClusterFilter{Scope: w.sc, State: "decided", Limit: 10}); total != 0 {
		t.Errorf("%d decided clusters after a retraction", total)
	}
	if revs, err := w.store.Reviews(ctx, w.sc, dups, 0, 10); err != nil || len(revs) != 0 {
		t.Fatalf("reviews: %+v %v", revs, err)
	}
	if _, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupRetract}); !errors.Is(err, ErrConflict) {
		t.Fatalf("retracting twice: %v", err)
	}
	// It can be decided again, and the history keeps every step.
	if r, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep}); err != nil || r.Created != 2 {
		t.Fatalf("%+v %v", r, err)
	}
	var n int
	if err := w.d.Pool.QueryRow(ctx, `SELECT count(*) FROM dedup_reviews WHERE action = 'retract'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("retractions on record: %d %v", n, err)
	}
}

func manualPlanOf(t *testing.T, w *world) int64 {
	t.Helper()
	var id int64
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT id FROM tidy_plans WHERE name = $1`, ManualPlanName).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// What an approved revision carries stays: it is immutable. A decision that would keep a path that revision
// quarantines is refused.
func TestApprovedOperationsSurviveANewDecision(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	id := clusterOf(t, w, dups, w.sc)
	first, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.store.Approve(ctx, w.sc, w.vincent, first.PlanID, ApproveRequest{Path: "Downloads"}); err != nil {
		t.Fatal(err)
	}
	// The operation on Downloads is in the revision; the one on Backup is not.
	if _, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupKeep, Keep: []string{"home:Downloads/facture.pdf"}}); !errors.Is(err, ErrConflict) {
		t.Fatalf("keeping a path an approved revision quarantines: %v", err)
	}
	res, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, id, ResolveRequest{Action: DedupRetract})
	if err != nil || res.Withdrawn != 1 || res.Approved != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	st := opStates(w, first.PlanID)
	if st["Downloads/facture.pdf"] != StateAccepted || st["Backup/2020/old/facture (1).pdf"] != StateRejected {
		t.Fatalf("%v", st)
	}
}
