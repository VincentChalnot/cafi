package tidy

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/duplicates"
)

// partnerHome gives the partner a source with the same code as vincent's, holding the same content under
// other names, and rebuilds the clusters of every owner.
func partnerHome(t *testing.T, w *world) (int, authz.Scope) {
	t.Helper()
	ctx := context.Background()
	src, err := w.d.CreateSource(ctx, w.partner, "home", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []wfile{{"Mine/a", "scan.pdf", 5000, wMtime + 10}, {"Mine/b", "scan copy.pdf", 5000, wMtime + 20}} {
		blob, err := w.d.UpsertBlob(ctx, src, "dup-blob", "application/pdf", f.size)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.d.UpsertFilePath(ctx, src, f.folder, f.name, blob, f.mtime); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.d.RebuildFolders(ctx, src); err != nil {
		t.Fatal(err)
	}
	buildClusters(t, w)
	return src, w.scopeOf(w.partner)
}

// Two owners with a source of the same code and the same content hash have separate clusters, decisions,
// plans and histories; nothing one does is visible to or undone by the other.
func TestOwnersHaveIndependentClustersDecisionsAndHistory(t *testing.T) {
	w, dups := dupWorld(t)
	ctx := context.Background()
	psrc, partner := partnerHome(t, w)

	vid, pid := clusterOf(t, w, dups, w.sc), clusterOf(t, w, dups, partner)
	if vid == pid {
		t.Fatal("two owners share a cluster")
	}
	for _, c := range []struct {
		sc   authz.Scope
		id   int64
		want int
	}{{w.sc, vid, 3}, {partner, pid, 2}} {
		paths, err := w.store.clusterPaths(ctx, c.sc, c.id)
		if err != nil || len(paths) != c.want {
			t.Fatalf("copies %+v %v, want %d", paths, err, c.want)
		}
	}
	// A cluster is not there for the other owner, not even by its number.
	if _, err := w.store.ResolveCluster(ctx, partner, w.partner, dups, vid, ResolveRequest{Action: DedupNotDuplicates}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("partner on vincent's cluster: %v", err)
	}
	if _, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, pid, ResolveRequest{Action: DedupNotDuplicates}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("vincent on partner's cluster: %v", err)
	}

	vres, err := w.store.ResolveCluster(ctx, w.sc, w.vincent, dups, vid, ResolveRequest{Action: DedupKeep})
	if err != nil || vres.Created != 2 {
		t.Fatalf("%+v %v", vres, err)
	}
	// The same digest is a different cluster key for nobody else's history: the partner has decided nothing.
	if revs, _ := w.store.Reviews(ctx, partner, dups, 0, 10); len(revs) != 0 {
		t.Fatalf("the partner reads vincent's history: %+v", revs)
	}
	pres, err := w.store.ResolveCluster(ctx, partner, w.partner, dups, pid, ResolveRequest{Action: DedupKeep})
	if err != nil || pres.Created != 1 || pres.PlanID == vres.PlanID || pres.Kept[0] != "home:Mine/a/scan.pdf" {
		t.Fatalf("%+v %v", pres, err)
	}
	for _, o := range w.ops(vres.PlanID, OpFilter{}) {
		if o.SrcSourceID == psrc {
			t.Fatalf("a partner's file is in vincent's plan: %+v", o)
		}
	}
	prows, _, err := w.store.ListOps(ctx, partner, pres.PlanID, OpFilter{Limit: 10})
	if err != nil || len(prows) != 1 || !strings.HasPrefix(prows[0].SrcPath, "Mine/b") {
		t.Fatalf("%+v %v", prows, err)
	}
	// Neither can read, list or touch the other's plan.
	if _, _, err := w.store.ListOps(ctx, partner, vres.PlanID, OpFilter{Limit: 10}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("partner on vincent's plan: %v", err)
	}
	if _, _, err := w.store.ListOps(ctx, w.sc, pres.PlanID, OpFilter{Limit: 10}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("vincent on partner's plan: %v", err)
	}
	if plans, _ := w.store.ListPlans(ctx, partner); len(plans) != 1 || plans[0].ID != pres.PlanID {
		t.Fatalf("%+v", plans)
	}
	// Each history shows one decision of its own; rebuilding every owner's clusters keeps both.
	buildClusters(t, w)
	for _, c := range []struct {
		sc  authz.Scope
		key string
	}{{w.sc, vres.ClusterKey}, {partner, pres.ClusterKey}} {
		revs, err := w.store.Reviews(ctx, c.sc, dups, 0, 10)
		if err != nil || len(revs) != 1 || revs[0].ClusterKey != c.key {
			t.Fatalf("%+v %v", revs, err)
		}
	}
	// A rebuild for one owner leaves the other's clusters in place.
	pid = clusterOf(t, w, dups, partner)
	if _, err := duplicates.BuildClusters(ctx, w.d.Pool, duplicates.BuildOptions{OwnerID: w.vincent}); err != nil {
		t.Fatal(err)
	}
	if got := clusterOf(t, w, dups, partner); got != pid {
		t.Fatalf("partner's cluster was rebuilt by vincent's build: %d != %d", got, pid)
	}
}
