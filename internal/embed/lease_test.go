package embed

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

// gate stands for a slow embedding service: a request that reaches pass is
// reported on entered and held until the gate opens (or the client gives up).
type gate struct {
	entered chan int
	open    chan struct{}
	once    sync.Once
}

func newGate() *gate { return &gate{entered: make(chan int, 64), open: make(chan struct{})} }

func (g *gate) pass(n int, ctx context.Context) {
	g.entered <- n
	select {
	case <-g.open:
	case <-ctx.Done():
	}
}

func (g *gate) release() { g.once.Do(func() { close(g.open) }) }

func (g *gate) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(30 * time.Second):
		t.Fatal("the embedding request never arrived")
	}
}

// gatedService is a service of the stack whose requests go through before(n,
// ctx), n counting them from 1, to the fake embedding service.
func (s *stack) gatedService(before func(n int, ctx context.Context)) *Service {
	s.t.Helper()
	var n atomic.Int32
	fake := s.fake.Handler()
	return s.serviceAt(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		before(int(n.Add(1)), r.Context())
		fake.ServeHTTP(w, r)
	}))
}

// serviceAt is a service of the stack that talks to the handler instead of the fake.
func (s *stack) serviceAt(h http.Handler) *Service {
	s.t.Helper()
	ts := httptest.NewServer(h)
	s.t.Cleanup(ts.Close)
	cfg := s.cfg
	cfg.Endpoint = ts.URL
	return s.service(cfg)
}

type stepResult struct {
	n   int
	err error
}

func stepAsync(ctx context.Context, svc *Service) <-chan stepResult {
	out := make(chan stepResult, 1)
	go func() {
		n, err := svc.Step(ctx)
		out <- stepResult{n, err}
	}()
	return out
}

func waitStep(t *testing.T, out <-chan stepResult) stepResult {
	t.Helper()
	select {
	case r := <-out:
		return r
	case <-time.After(30 * time.Second):
		t.Fatal("Step did not return")
		return stepResult{}
	}
}

func (s *stack) eventually(what string, cond func() bool) {
	s.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			s.t.Fatalf("never happened: %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// backdate makes the lease of a row look like its worker has been silent for an hour.
func (s *stack) backdate(blob int) {
	s.t.Helper()
	if _, err := s.d.Pool.Exec(context.Background(), `UPDATE embed_queue SET locked_at = now() - interval '1 hour' WHERE blob_id = $1`, blob); err != nil {
		s.t.Fatal(err)
	}
}

// leaseAge is true when the lease of the row was renewed within the last minute.
func (s *stack) fresh(blob int) bool {
	return s.count(`SELECT count(*) FROM embed_queue WHERE blob_id = $1 AND locked_at > now() - interval '1 minute'`, blob) == 1
}

func (s *stack) vectorsOf(blob int) int {
	return s.count(`SELECT count(*) FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id WHERE c.blob_id = $1`, blob)
}

func (s *stack) claimedBy(blob int) (status, claim string) {
	s.t.Helper()
	var c *string
	if err := s.d.Pool.QueryRow(context.Background(), `SELECT status, claim_id FROM embed_queue WHERE blob_id = $1`, blob).Scan(&status, &c); err != nil {
		s.t.Fatal(err)
	}
	if c != nil {
		claim = *c
	}
	return
}

func TestRenewEmbedClaimsOnlyExtendsWhatIsStillOwned(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	owned := s.content("owned.txt", "plaintext", "x")
	reclaimed := s.content("reclaimed.txt", "plaintext", "x")
	taken := s.content("taken.txt", "plaintext", "x")
	settled := s.content("settled.txt", "plaintext", "x")
	first, err := s.d.ClaimEmbedBatch(ctx, "w", s.svc.Model.ID, 10)
	if err != nil || len(first) != 4 {
		t.Fatalf("claim: %v %v", first, err)
	}
	by := map[int]db.EmbedClaim{}
	for _, c := range first {
		by[c.BlobID] = c
	}

	// Two workers go silent: the sweep reclaims their rows. One row is claimed
	// again by another worker; the other waits.
	s.backdate(reclaimed)
	s.backdate(taken)
	if n, err := s.d.ReclaimStaleEmbeds(ctx, time.Minute); err != nil || n != 2 {
		t.Fatalf("reclaim: %d %v", n, err)
	}
	if _, err := s.d.Pool.Exec(ctx, `UPDATE embed_queue SET available_after = now() + interval '1 hour' WHERE blob_id = $1`, reclaimed); err != nil {
		t.Fatal(err)
	}
	second, err := s.d.ClaimEmbedBatch(ctx, "w2", s.svc.Model.ID, 10)
	if err != nil || len(second) != 1 || second[0].BlobID != taken {
		t.Fatalf("second claim: %v %v", second, err)
	}
	// One blob is finished by its worker.
	if err := s.d.StoreEmbeddings(ctx, by[settled], s.svc.Model.ID, s.vectors(settled)); err != nil {
		t.Fatal(err)
	}
	s.backdate(owned)
	s.backdate(taken)

	got, err := s.d.RenewEmbedClaims(ctx, []db.EmbedClaim{by[owned], by[reclaimed], by[taken], by[settled]})
	if err != nil {
		t.Fatal(err)
	}
	if got != 1 {
		t.Fatalf("renewed %d rows, want only the owned one", got)
	}
	if !s.fresh(owned) {
		t.Error("the owned lease was not extended")
	}
	if s.fresh(taken) {
		t.Error("a lease that now belongs to another claim was extended by the old claim")
	}
	if st, claim := s.claimedBy(taken); st != db.EmbedProcessing || claim != second[0].ClaimID {
		t.Errorf("the new claim was disturbed: %s %q", st, claim)
	}
	if st, claim := s.claimedBy(reclaimed); st != db.EmbedPending || claim != "" || s.count(`SELECT count(*) FROM embed_queue WHERE blob_id = $1 AND locked_at IS NOT NULL`, reclaimed) != 0 {
		t.Errorf("a reclaimed row was revived: %s %q", st, claim)
	}
	if st, _, _ := s.queue(settled); st != db.EmbedDone || s.fresh(settled) {
		t.Errorf("a settled row was touched: %s", st)
	}
	// The new owner can renew its own lease.
	if got, err := s.d.RenewEmbedClaims(ctx, second); err != nil || got != 1 || !s.fresh(taken) {
		t.Errorf("the current claim was not renewed: %d %v", got, err)
	}
}

func TestADeadWorkersRowsAreStillReclaimed(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	blob := s.content("a.txt", "plaintext", "texte")
	s.claimOne(blob) // the worker dies: nothing renews, nothing settles
	s.backdate(blob)
	if n, err := s.d.ReclaimStaleEmbeds(ctx, s.svc.Lease); err != nil || n != 1 {
		t.Fatalf("reclaim: %d %v", n, err)
	}
	if st, attempts, _ := s.queue(blob); st != db.EmbedPending || attempts != 0 {
		t.Errorf("after the reclaim: %s, %d attempts", st, attempts)
	}
	if s.run() != 1 || s.vectorsOf(blob) != 1 {
		t.Error("the reclaimed blob was not embedded by the next worker")
	}
}

// A batch whose work outlasts the lease keeps its rows: the sweep finds them
// fresh, and the vectors are stored.
func TestAWorkerThatOutlastsItsLeaseKeepsItsRows(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	g := newGate()
	blob := s.content("a.txt", "plaintext", "texte long à vectoriser")
	svc := s.gatedService(func(_ int, c context.Context) { g.pass(1, c) })
	t.Cleanup(g.release)
	svc.Lease = 6 * time.Millisecond // renewed every 2 ms

	out := stepAsync(ctx, svc)
	g.waitEntered(t) // the claim is held, the service is slow
	s.backdate(blob) // the work has now lasted more than the lease
	s.eventually("the lease is renewed while the worker is busy", func() bool { return s.fresh(blob) })
	if n, err := s.d.ReclaimStaleEmbeds(ctx, time.Minute); err != nil || n != 0 {
		t.Fatalf("the sweep took a live worker's row: %d %v", n, err)
	}
	g.release()
	if r := waitStep(t, out); r.err != nil || r.n != 1 {
		t.Fatalf("step: %+v", r)
	}
	if st, _, _ := s.queue(blob); st != db.EmbedDone || s.vectorsOf(blob) != 1 {
		t.Errorf("the work was lost: %s, %d vectors", st, s.vectorsOf(blob))
	}
}

// A worker whose claim was taken (while it renews its leases) stores nothing
// and leaves the new claim as it is.
func TestALostClaimStoresNothingAndLeavesTheNewClaim(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	g := newGate()
	blob := s.content("a.txt", "plaintext", "texte")
	svc := s.gatedService(func(_ int, c context.Context) { g.pass(1, c) })
	t.Cleanup(g.release)
	svc.Lease = 6 * time.Millisecond

	out := stepAsync(ctx, svc)
	g.waitEntered(t)
	// The row is reclaimed (restart, sweep) and another worker takes it.
	if _, err := s.d.ResetEmbedInFlight(ctx); err != nil {
		t.Fatal(err)
	}
	b := s.claimOne(blob)
	g.release()
	if r := waitStep(t, out); r.err != nil {
		t.Fatalf("step: %+v", r)
	}
	if st, claim := s.claimedBy(blob); st != db.EmbedProcessing || claim != b.ClaimID {
		t.Errorf("the new claim was overwritten: %s %q", st, claim)
	}
	if s.vectorsOf(blob) != 0 {
		t.Error("the lost worker stored vectors")
	}
}

// A blob is stored once all its chunks are embedded, not when the whole batch
// is: the done counter moves, and a long batch loses less.
func TestABlobIsStoredAsSoonAsItsChunksAreEmbedded(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	g := newGate()
	short := s.content("a.txt", "plaintext", "un court texte")
	long := s.content("b.txt", "plaintext", strings.Repeat("Une phrase de longueur fixe. ", 80))
	svc := s.gatedService(func(n int, c context.Context) {
		if n >= 2 {
			g.pass(n, c)
		}
	})
	t.Cleanup(g.release)

	out := stepAsync(ctx, svc)
	g.waitEntered(t) // the first request (the short blob and the first chunks of the long one) is answered
	if st, _, _ := s.queue(short); st != db.EmbedDone || s.vectorsOf(short) != 1 {
		t.Errorf("the finished blob waits for the batch: %s, %d vectors", st, s.vectorsOf(short))
	}
	if st, _, _ := s.queue(long); st != db.EmbedProcessing || s.vectorsOf(long) != 0 {
		t.Errorf("the unfinished blob is partially stored: %s, %d vectors", st, s.vectorsOf(long))
	}
	g.release()
	if r := waitStep(t, out); r.err != nil || r.n != 2 {
		t.Fatalf("step: %+v", r)
	}
	if st, _, _ := s.queue(long); st != db.EmbedDone || s.vectorsOf(long) < 4 {
		t.Errorf("the long blob: %s, %d vectors", st, s.vectorsOf(long))
	}
}

// What was stored stays stored when the service goes away later in the batch;
// the rest is released without counting an attempt.
func TestAnOutageKeepsTheFinishedBlobsAndReleasesTheRest(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	short := s.content("a.txt", "plaintext", "un court texte")
	long := s.content("b.txt", "plaintext", strings.Repeat("Une phrase de longueur fixe. ", 80))
	svc := s.gatedService(func(n int, _ context.Context) {
		if n == 2 {
			s.fake.SetAvailable(false)
		}
	})

	if _, err := svc.Step(ctx); err == nil || !Transient(err) {
		t.Fatalf("step: %v", err)
	}
	if st, _, _ := s.queue(short); st != db.EmbedDone || s.vectorsOf(short) != 1 {
		t.Errorf("a stored blob was undone: %s, %d vectors", st, s.vectorsOf(short))
	}
	if st, attempts, _ := s.queue(long); st != db.EmbedPending || attempts != 0 || s.vectorsOf(long) != 0 {
		t.Errorf("the unfinished blob: %s, %d attempts, %d vectors", st, attempts, s.vectorsOf(long))
	}
	s.fake.SetAvailable(true)
	if _, err := s.d.Pool.Exec(ctx, `UPDATE embed_queue SET available_after = now()`); err != nil {
		t.Fatal(err)
	}
	if n, err := svc.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("second pass: %d %v", n, err)
	}
	if st, _, _ := s.queue(long); st != db.EmbedDone || s.vectorsOf(long) < 4 || s.vectorsOf(short) != 1 {
		t.Errorf("after the outage: %s, %d vectors, short %d", st, s.vectorsOf(long), s.vectorsOf(short))
	}
}

// A cancelled worker releases what it holds and returns (Step waits for its
// renewals to stop).
func TestCancellingAStepReleasesItsRows(t *testing.T) {
	s := newStack(t)
	g := newGate()
	blob := s.content("a.txt", "plaintext", "texte")
	svc := s.gatedService(func(_ int, c context.Context) { g.pass(1, c) })
	t.Cleanup(g.release)
	svc.Lease = 6 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := stepAsync(ctx, svc)
	g.waitEntered(t)
	cancel()
	if r := waitStep(t, out); r.err == nil {
		t.Fatal("a cancelled step reported success")
	}
	if st, attempts, _ := s.queue(blob); st != db.EmbedPending || attempts != 0 {
		t.Errorf("after the cancellation: %s, %d attempts", st, attempts)
	}
}
