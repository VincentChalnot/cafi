package db

import (
	"context"
	"testing"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

func TestPreviewOnlyRows(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, _ := d.CreateUser(ctx, "u")
	src, err := d.CreateSource(ctx, uid, "nas", StrategyRemote, nil)
	if err != nil {
		t.Fatal(err)
	}
	blob := func(name, mime string) int {
		id, err := d.UpsertBlob(ctx, src, name, mime, 100)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.UpsertFilePath(ctx, src, "D", name, id, 1); err != nil {
			t.Fatal(err)
		}
		return id
	}
	state := func(id int) (status string, only bool) {
		if err := d.Pool.QueryRow(ctx, `SELECT status, preview_only FROM index_queue WHERE blob_id = $1`, id).Scan(&status, &only); err != nil {
			t.Fatal(err)
		}
		return
	}
	done, busy, fresh, text := blob("a", "image/jpeg"), blob("b", "image/png"), blob("c", "application/pdf"), blob("d", "text/plain")
	for _, id := range []int{done, busy} {
		if err := d.EnqueueBlob(ctx, id, 10, QueuePending, "", false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE index_queue SET status = CASE WHEN blob_id=$1 THEN 'processing' ELSE 'done' END`, busy); err != nil {
		t.Fatal(err)
	}
	if err := d.EnqueueBlob(ctx, text, 10, QueueDone, "", false); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{done, busy, fresh} {
		if err := d.EnqueuePreview(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if st, only := state(done); st != QueuePending || !only {
		t.Errorf("a finished row goes back to pending as a preview-only row: %s %v", st, only)
	}
	if st, only := state(busy); st != QueueProcessing || only {
		t.Errorf("a row in progress is left alone: %s %v", st, only)
	}
	if st, only := state(fresh); st != QueuePending || !only {
		t.Errorf("a blob with no row gets one: %s %v", st, only)
	}
	// Retrying keeps the flag; finishing clears it, so the next ordinary reindex runs the processors.
	claim, err := d.ClaimPull(ctx, "worker", []int{src}, ContentPolicy{}, 1<<30)
	if err != nil || claim == nil || claim.BlobID != done {
		t.Fatalf("claim: %+v %v", claim, err)
	}
	if _, err := d.Retry(ctx, claim, 0, 5, ClassOther, "x"); err != nil {
		t.Fatal(err)
	}
	if _, only := state(done); !only {
		t.Error("a retry lost the flag")
	}
	claim, err = d.ClaimPull(ctx, "worker", []int{src}, ContentPolicy{}, 1<<30)
	if err != nil || claim == nil || claim.BlobID != done {
		t.Fatalf("claim: %+v %v", claim, err)
	}
	if err := d.MarkStaged(ctx, claim); err != nil {
		t.Fatal(err)
	}
	claim, err = d.ClaimStaged(ctx, "worker")
	if err != nil || claim == nil || claim.BlobID != done {
		t.Fatalf("claim: %+v %v", claim, err)
	}
	if err := d.MarkDone(ctx, claim); err != nil {
		t.Fatal(err)
	}
	if st, only := state(done); st != QueueDone || only {
		t.Errorf("%s %v", st, only)
	}
	// A claim says so.
	c, err := d.ClaimPull(ctx, "me", []int{src}, ContentPolicy{}, 1<<30)
	if err != nil || c == nil || !c.PreviewOnly {
		t.Fatalf("%+v %v", c, err)
	}
	// Candidates for the backfill: finished blobs of remote sources of a previewable type.
	cands, err := d.PreviewCandidates(ctx, []string{"image/", "application/pdf"}, 0, 10)
	if err != nil || len(cands) != 1 || cands[0].ID != done {
		t.Fatalf("%+v %v", cands, err)
	}
}
