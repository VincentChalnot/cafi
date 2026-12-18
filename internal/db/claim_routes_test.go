package db

import (
	"context"
	"testing"
)

// markFresh makes the folders of every source up to date with the index, as a
// finished rebuild does: the claims of a policy that skips projects need it.
func (e *claimEnv) markFresh() {
	e.t.Helper()
	if _, err := e.d.Pool.Exec(context.Background(), `UPDATE sources SET folders_built_at = clock_timestamp(), folders_generation = index_generation`); err != nil {
		e.t.Fatal(err)
	}
}

// flagFolder makes a folder a project (role) or a dependency directory, or an
// ordinary one again (role ""), and marks the folders of the source rebuilt.
func (e *claimEnv) flagFolder(source int, path, role string) {
	e.t.Helper()
	ctx := context.Background()
	if _, err := e.d.Pool.Exec(ctx, `
		INSERT INTO folders (source_id, path, name, depth, folder_count, direct_file_count, file_count, direct_size, total_size, project_role, project_confidence)
		VALUES ($1, $2, $2, 1, 0, 0, 0, 0, 0, nullif($3, ''), CASE WHEN $3 = '' THEN NULL ELSE 'high' END)
		ON CONFLICT (source_id, path) DO UPDATE SET project_role = EXCLUDED.project_role, project_confidence = EXCLUDED.project_confidence`, source, path, role); err != nil {
		e.t.Fatal(err)
	}
	e.markFresh()
}

func (e *claimEnv) route(blob int) (status string, route int, seq int64) {
	e.t.Helper()
	if err := e.d.Pool.QueryRow(context.Background(), `SELECT status, route, route_seq FROM index_queue WHERE blob_id = $1`, blob).Scan(&status, &route, &seq); err != nil {
		e.t.Fatal(err)
	}
	return
}

func (e *claimEnv) pull(pol ContentPolicy) *Claim {
	e.t.Helper()
	c, err := e.d.ClaimPull(context.Background(), "w", []int{e.remote}, pol, 1<<30)
	if err != nil {
		e.t.Fatal(err)
	}
	return c
}

func (e *claimEnv) sweep(pol ContentPolicy) (skipped, revived int64) {
	e.t.Helper()
	s, r, err := e.d.PolicySweep(context.Background(), pol)
	if err != nil {
		e.t.Fatal(err)
	}
	return s, r
}

// What the policy keeps out is skipped, never claimed, and claimable again once the
// folder is not a project any more (a new build of the folders is what tells).
func TestAFileOfAProjectIsSkippedAndComesBackWhenTheFolderStopsBeingOne(t *testing.T) {
	e := newClaimEnv(t)
	pol := ContentPolicy{SkipProjects: true}
	inside := e.blob("in-project", [2]any{e.remote, "proj/src"})
	outside := e.blob("elsewhere", [2]any{e.remote, "docs"})
	e.flagFolder(e.remote, "proj/src", "inside")

	if s, r := e.sweep(pol); s != 1 || r != 0 {
		t.Fatalf("sweep: %d skipped, %d revived", s, r)
	}
	if st, route, _ := e.route(inside); st != QueueSkipped || route != RouteNone {
		t.Errorf("the project file: %s, route %d", st, route)
	}
	if st, route, _ := e.route(outside); st != QueuePending || route != RouteRemote {
		t.Errorf("the other file: %s, route %d", st, route)
	}
	c := e.pull(pol)
	if c == nil || c.BlobID != outside {
		t.Fatalf("claimed %+v, want the file outside the project", c)
	}
	if next := e.pull(pol); next != nil {
		t.Fatalf("the project file was claimed: %+v", next)
	}
	// A second sweep with nothing changed does nothing.
	if s, r := e.sweep(pol); s != 0 || r != 0 {
		t.Errorf("second sweep: %d skipped, %d revived", s, r)
	}

	// The folder is not a project any more and the folders are rebuilt.
	e.flagFolder(e.remote, "proj/src", "")
	if s, r := e.sweep(pol); s != 0 || r != 1 {
		t.Fatalf("after the rebuild: %d skipped, %d revived", s, r)
	}
	if st, route, _ := e.route(inside); st != QueuePending || route != RouteRemote {
		t.Errorf("the revived file: %s, route %d", st, route)
	}
	if c := e.pull(pol); c == nil || c.BlobID != inside {
		t.Fatalf("claimed %+v, want the revived file", c)
	}
}

// A source whose folders are being rebuilt cannot be claimed from under a policy that
// needs them: whether a file is inside a project is not known.
func TestNothingIsClaimedWhileTheFoldersAreStale(t *testing.T) {
	e := newClaimEnv(t)
	pol := ContentPolicy{SkipProjects: true}
	blob := e.blob("h", [2]any{e.remote, "docs"})
	if c := e.pull(pol); c != nil {
		t.Fatalf("claimed %+v before the folders were built", c)
	}
	e.markFresh()
	c := e.pull(pol)
	if c == nil || c.BlobID != blob {
		t.Fatalf("claimed %+v once the folders are fresh", c)
	}
	// With no such policy the folders do not matter.
	if err := e.d.Release(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	if _, err := e.d.Pool.Exec(context.Background(), `UPDATE sources SET index_generation = index_generation + 1`); err != nil {
		t.Fatal(err)
	}
	if c := e.pull(pol); c != nil {
		t.Fatalf("claimed %+v after a path changed", c)
	}
	if c := e.pull(ContentPolicy{}); c == nil {
		t.Fatal("a policy that skips nothing waits for the folders")
	}
}

// The hint follows the paths: a blob first known through the remote source and then
// seen on a local disk is read from the disk, and goes back to the remote source
// when the local copy is deleted.
func TestTheRouteFollowsThePathsOfTheBlob(t *testing.T) {
	e := newClaimEnv(t)
	ctx := context.Background()
	pol := ContentPolicy{}
	blob := e.blob("h", [2]any{e.remote, "docs"})
	e.sweep(pol)
	if st, route, _ := e.route(blob); st != QueuePending || route != RouteRemote {
		t.Fatalf("remote only: %s, route %d", st, route)
	}
	if c, err := e.d.ClaimLocal(ctx, "w", pol); err != nil || c != nil {
		t.Fatalf("a local claim reached a remote-only blob: %+v %v", c, err)
	}

	if err := e.d.UpsertFilePath(ctx, e.local, "L", "f.txt", blob, 1); err != nil {
		t.Fatal(err)
	}
	// Nobody swept yet: the row is unclassified again, and a claim looks at it.
	_, route, seq := e.route(blob)
	if route != RouteUnclassified || seq == 0 {
		t.Fatalf("after a path appeared: route %d, seq %d", route, seq)
	}
	c, err := e.d.ClaimLocal(ctx, "w", pol)
	if err != nil || c == nil || c.BlobID != blob || c.Strategy != StrategyLocal {
		t.Fatalf("the local copy was not claimed: %+v %v", c, err)
	}
	if err := e.d.Release(ctx, c); err != nil {
		t.Fatal(err)
	}
	e.sweep(pol)
	if _, route, _ := e.route(blob); route != RouteLocal {
		t.Fatalf("route %d, want local", route)
	}
	if c := e.pull(pol); c != nil {
		t.Fatalf("a blob with a local copy was pulled: %+v", c)
	}

	if err := e.d.MarkFileDeleted(ctx, e.local, "L", "f.txt"); err != nil {
		t.Fatal(err)
	}
	e.sweep(pol)
	if _, route, _ := e.route(blob); route != RouteRemote {
		t.Fatalf("route %d, want remote again", route)
	}
	if c := e.pull(pol); c == nil || c.BlobID != blob {
		t.Fatalf("the remote copy was not claimed: %+v", c)
	}
}

// The order of the claims is the one the queue always had: priority, smaller first,
// then the oldest.
func TestClaimsGoByPriorityThenSizeThenAge(t *testing.T) {
	e := newClaimEnv(t)
	ctx := context.Background()
	mk := func(hash string, size int64, priority int, ageSeconds int) int {
		id, err := e.d.UpsertBlob(ctx, e.remote, hash, "text/plain", size)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.d.UpsertFilePath(ctx, e.remote, "d", hash+".txt", id, 1); err != nil {
			t.Fatal(err)
		}
		if err := e.d.EnqueueBlob(ctx, id, priority, QueuePending, "", false); err != nil {
			t.Fatal(err)
		}
		if _, err := e.d.Pool.Exec(ctx, `UPDATE index_queue SET created_at = now() - make_interval(secs => $2) WHERE blob_id = $1`, id, ageSeconds); err != nil {
			t.Fatal(err)
		}
		return id
	}
	big := mk("big", 900, 20, 10)
	smallLate := mk("small-late", 5, 20, 10)
	smallEarly := mk("small-early", 5, 20, 100)
	urgent := mk("urgent", 5000, 10, 1)
	e.sweep(ContentPolicy{})
	var got []int
	for {
		c := e.pull(ContentPolicy{})
		if c == nil {
			break
		}
		got = append(got, c.BlobID)
	}
	want := []int{urgent, smallEarly, smallLate, big}
	if len(got) != len(want) {
		t.Fatalf("claimed %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("claimed %v, want %v", got, want)
		}
	}
}

// The size the claims order by is the blob's, from the moment the row exists.
func TestTheQueueRowKeepsTheSizeOfItsBlob(t *testing.T) {
	e := newClaimEnv(t)
	ctx := context.Background()
	blob := e.blob("h", [2]any{e.remote, "d"})
	size := func() (n int64) {
		if err := e.d.Pool.QueryRow(ctx, `SELECT size FROM index_queue WHERE blob_id = $1`, blob).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return
	}
	if got := size(); got != 10 {
		t.Fatalf("size %d, want the blob's 10", got)
	}
	if _, err := e.d.Pool.Exec(ctx, `UPDATE blobs SET size = 77 WHERE id = $1`, blob); err != nil {
		t.Fatal(err)
	}
	if got := size(); got != 77 {
		t.Fatalf("size %d after the blob changed, want 77", got)
	}
}

// A row put back in the queue by someone who does not know its paths has to be
// looked at again.
func TestARequeuedRowIsClassifiedAgain(t *testing.T) {
	e := newClaimEnv(t)
	ctx := context.Background()
	blob := e.blob("h", [2]any{e.remote, "d"})
	e.sweep(ContentPolicy{})
	if _, err := e.d.Pool.Exec(ctx, `UPDATE index_queue SET status = 'done' WHERE blob_id = $1`, blob); err != nil {
		t.Fatal(err)
	}
	if err := e.d.EnqueuePreview(ctx, blob); err != nil {
		t.Fatal(err)
	}
	if st, route, _ := e.route(blob); st != QueuePending || route != RouteUnclassified {
		t.Fatalf("a finished row asked again: %s, route %d", st, route)
	}
}

// The folders are built by the real rebuild: a project marker makes the files of the
// folder skipped, and deleting it brings them back, with no help from the test.
func TestAMarkerFileDecidesWhetherItsFolderIsSkippedThroughTheRealRebuild(t *testing.T) {
	e := newClaimEnv(t)
	ctx := context.Background()
	pol := ContentPolicy{SkipProjects: true}
	add := func(hash, filename string) int {
		id, err := e.d.UpsertBlob(ctx, e.remote, hash, "text/plain", 10)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.d.UpsertFilePath(ctx, e.remote, "app", filename, id, 1); err != nil {
			t.Fatal(err)
		}
		if err := e.d.EnqueueBlob(ctx, id, 10, QueuePending, "", false); err != nil {
			t.Fatal(err)
		}
		return id
	}
	add("marker", "go.mod")
	code := add("code", "main.go")
	if _, err := e.d.RebuildFolders(ctx, e.remote); err != nil {
		t.Fatal(err)
	}
	var role *string
	if err := e.d.Pool.QueryRow(ctx, `SELECT project_role FROM folders WHERE source_id = $1 AND path = 'app'`, e.remote).Scan(&role); err != nil || role == nil {
		t.Fatalf("the folder was not detected as a project: %v %v", role, err)
	}
	e.sweep(pol)
	if st, route, _ := e.route(code); st != QueueSkipped || route != RouteNone {
		t.Fatalf("file of a project: %s, route %d", st, route)
	}

	if err := e.d.MarkFileDeleted(ctx, e.remote, "app", "go.mod"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.d.RebuildFolders(ctx, e.remote); err != nil {
		t.Fatal(err)
	}
	if _, r := e.sweep(pol); r != 1 {
		t.Fatalf("revived %d, want the file whose folder stopped being a project", r)
	}
	if c := e.pull(pol); c == nil || c.BlobID != code {
		t.Fatalf("claimed %+v after the project is gone", c)
	}
}
