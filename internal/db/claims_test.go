package db

import (
	"context"
	"errors"
	"testing"

	"github.com/VincentChalnot/cafi/internal/testdb"
)

type claimEnv struct {
	t      *testing.T
	d      *DB
	remote int
	local  int
}

func newClaimEnv(t *testing.T) *claimEnv {
	t.Helper()
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, _ := d.CreateUser(ctx, "u")
	remote, err := d.CreateSource(ctx, uid, "nas", StrategyRemote, nil)
	if err != nil {
		t.Fatal(err)
	}
	root := "/srv/home"
	local, err := d.CreateSource(ctx, uid, "home", StrategyLocal, &root)
	if err != nil {
		t.Fatal(err)
	}
	return &claimEnv{t: t, d: d, remote: remote, local: local}
}

// blob records a pending blob with one path per (source, folder) given.
func (e *claimEnv) blob(hash string, paths ...[2]any) int {
	e.t.Helper()
	ctx := context.Background()
	id, err := e.d.UpsertBlob(ctx, e.remote, hash, "text/plain", 10)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, p := range paths {
		if err := e.d.UpsertFilePath(ctx, p[0].(int), p[1].(string), "f.txt", id, 1); err != nil {
			e.t.Fatal(err)
		}
	}
	if err := e.d.EnqueueBlob(ctx, id, 10, QueuePending, "", false); err != nil {
		e.t.Fatal(err)
	}
	return id
}

// staged pulls the next blob of the remote source and leases it for processing.
func (e *claimEnv) staged() *Claim {
	e.t.Helper()
	ctx := context.Background()
	c, err := e.d.ClaimPull(ctx, "w", []int{e.remote}, ContentPolicy{}, 1<<30)
	if err != nil || c == nil {
		e.t.Fatalf("pull: %v %v", c, err)
	}
	if err := e.d.MarkStaged(ctx, c); err != nil {
		e.t.Fatal(err)
	}
	c, err = e.d.ClaimStaged(ctx, "w")
	if err != nil || c == nil {
		e.t.Fatalf("staged: %v %v", c, err)
	}
	return c
}

func (e *claimEnv) row(blob int) (status string, attempts int, lastErr string, only bool) {
	e.t.Helper()
	err := e.d.Pool.QueryRow(context.Background(),
		`SELECT status, attempts, coalesce(last_error, ''), preview_only FROM index_queue WHERE blob_id = $1`, blob).Scan(&status, &attempts, &lastErr, &only)
	if err != nil {
		e.t.Fatal(err)
	}
	return
}

func TestStaleWorkerCannotWriteOrSettleANewerClaim(t *testing.T) {
	e := newClaimEnv(t)
	ctx := context.Background()
	blob := e.blob("h1", [2]any{e.remote, "D"})
	a := e.staged()
	// A's lease expires and the row is claimed again.
	if _, err := e.d.Pool.Exec(ctx, `UPDATE index_queue SET locked_at = now() - interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	if n, err := e.d.ReclaimStale(ctx, 1, 5); err != nil || n != 1 {
		t.Fatalf("reclaim: %d %v", n, err)
	}
	b := e.staged()
	if a.ClaimID == b.ClaimID {
		t.Fatal("two leases share a claim id")
	}
	// B stores the real result.
	good := ProcessorResult{Code: "p", ConfigHash: "h", Status: "ok", Blocks: []Block{{Text: "B result"}}}
	if err := e.d.StoreClaimResult(ctx, b, good); err != nil {
		t.Fatal(err)
	}
	// Everything A does now is refused, whether it succeeded or failed.
	stale := ProcessorResult{Code: "p", ConfigHash: "h", Status: "ok", Blocks: []Block{{Text: "A stale"}}}
	_, retryErr := e.d.Retry(ctx, a, 0, 5, ClassOther, "x")
	for name, err := range map[string]error{
		"store":   e.d.StoreClaimResult(ctx, a, stale),
		"done":    e.d.MarkDone(ctx, a),
		"failed":  e.d.MarkFailed(ctx, a, ClassOther, "x"),
		"skipped": e.d.MarkSkipped(ctx, a, "too_large"),
		"retry":   retryErr,
		"release": e.d.Release(ctx, a),
		"await":   e.d.AwaitSource(ctx, a, "x"),
		"touch":   e.d.Touch(ctx, a),
		"error":   e.d.RecordError(ctx, a, "p", StepProcess, "x"),
		"run":     e.d.RecordRun(ctx, a, "p", "h", "failed", 0),
	} {
		if !errors.Is(err, ErrLostClaim) {
			t.Errorf("%s by a stale worker: %v", name, err)
		}
	}
	if st, attempts, _, _ := e.row(blob); st != QueueProcessing || attempts != 1 {
		t.Errorf("B's lease was disturbed: %s, %d attempts", st, attempts)
	}
	var texts []string
	rows, err := e.d.Pool.Query(ctx, `SELECT content FROM blob_content WHERE blob_id = $1`, blob)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		_ = rows.Scan(&s)
		texts = append(texts, s)
	}
	if len(texts) != 1 || texts[0] != "B result" {
		t.Errorf("content: %q", texts)
	}
	var nerr int
	_ = e.d.Pool.QueryRow(ctx, `SELECT count(*) FROM errors WHERE blob_id = $1`, blob).Scan(&nerr)
	if nerr != 0 {
		t.Errorf("a stale worker recorded %d errors", nerr)
	}
	if err := e.d.MarkDone(ctx, b); err != nil {
		t.Fatal(err)
	}
}

func TestAForbiddenLocalCopyDoesNotStrandTheRemoteOne(t *testing.T) {
	e := newClaimEnv(t)
	ctx := context.Background()
	blob := e.blob("h2", [2]any{e.local, "Proj"}, [2]any{e.remote, "Docs"})
	forbidden := ContentPolicy{SkipSources: []string{""}, SkipPrefixes: []string{"Proj"}}
	if c, err := e.d.ClaimLocal(ctx, "w", forbidden); err != nil || c != nil {
		t.Fatalf("the forbidden local copy was claimed: %v %v", c, err)
	}
	c, err := e.d.ClaimPull(ctx, "w", []int{e.remote}, forbidden, 1<<30)
	if err != nil || c == nil || c.BlobID != blob {
		t.Fatalf("the allowed remote copy was stranded: %v %v", c, err)
	}
	if err := e.d.Release(ctx, c); err != nil {
		t.Fatal(err)
	}
	// Once the local copy is allowed it has priority again: nothing is pulled twice.
	if c, err := e.d.ClaimPull(ctx, "w", []int{e.remote}, ContentPolicy{}, 1<<30); err != nil || c != nil {
		t.Fatalf("pulled a blob that can be read locally: %v %v", c, err)
	}
	if c, err := e.d.ClaimLocal(ctx, "w", ContentPolicy{}); err != nil || c == nil || c.BlobID != blob {
		t.Fatalf("local claim: %v %v", c, err)
	}
}

func TestPreviewBackfillKeepsTheExtractionFailure(t *testing.T) {
	ctx := context.Background()
	for name, settle := range map[string]func(*claimEnv, *Claim) error{
		"preview made": func(e *claimEnv, c *Claim) error { return e.d.MarkDone(ctx, c) },
		"preview failed": func(e *claimEnv, c *Claim) error {
			return e.d.MarkFailed(ctx, c, ClassOther, "preview: boom")
		},
		"preview attempts exhausted": func(e *claimEnv, c *Claim) error {
			failed, err := e.d.Retry(ctx, c, 0, 1, ClassOther, "preview: boom")
			if err == nil && !failed {
				t.Error("the retry limit was not reached")
			}
			return err
		},
		"blob left alone": func(e *claimEnv, c *Claim) error { return e.d.MarkSkipped(ctx, c, "too_large") },
	} {
		t.Run(name, func(t *testing.T) {
			e := newClaimEnv(t)
			blob := e.blob("h3", [2]any{e.remote, "D"})
			if _, err := e.d.Pool.Exec(ctx, `UPDATE index_queue SET status = 'failed', attempts = 3, last_error = 'pdftotext: exit 1'`); err != nil {
				t.Fatal(err)
			}
			if err := e.d.EnqueuePreview(ctx, blob); err != nil {
				t.Fatal(err)
			}
			if st, _, _, only := e.row(blob); st != QueuePending || !only {
				t.Fatalf("preview request: %s %v", st, only)
			}
			c := e.staged()
			if err := settle(e, c); err != nil {
				t.Fatal(err)
			}
			st, attempts, lastErr, only := e.row(blob)
			if st != QueueFailed || attempts != 3 || lastErr != "pdftotext: exit 1" || only {
				t.Errorf("extraction diagnosis lost: %s, %d attempts, %q, preview_only=%v", st, attempts, lastErr, only)
			}
			var reason *string
			_ = e.d.Pool.QueryRow(ctx, `SELECT reason FROM index_queue WHERE blob_id = $1`, blob).Scan(&reason)
			if reason != nil {
				t.Errorf("reason %q", *reason)
			}
		})
	}
}

func TestAPreviewRequestOnAFinishedExtractionStaysFinished(t *testing.T) {
	e := newClaimEnv(t)
	ctx := context.Background()
	blob := e.blob("h4", [2]any{e.remote, "D"})
	if _, err := e.d.Pool.Exec(ctx, `UPDATE index_queue SET status = 'done'`); err != nil {
		t.Fatal(err)
	}
	if err := e.d.EnqueuePreview(ctx, blob); err != nil {
		t.Fatal(err)
	}
	c := e.staged()
	if err := e.d.MarkDone(ctx, c); err != nil {
		t.Fatal(err)
	}
	if st, _, _, only := e.row(blob); st != QueueDone || only {
		t.Errorf("%s %v", st, only)
	}
}
