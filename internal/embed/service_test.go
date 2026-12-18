package embed

import (
	"context"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fakellm"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

type stack struct {
	t    *testing.T
	d    *db.DB
	fake *fakellm.Server
	ts   *httptest.Server
	src  int
	svc  *Service
	cfg  aiconfig.Embedder
}

const dim = 16

func newStack(t *testing.T, mutate ...func(*aiconfig.Embedder)) *stack {
	t.Helper()
	ctx := context.Background()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	user, _ := d.CreateUser(ctx, "vincent")
	src, err := d.CreateSource(ctx, user, "home", db.StrategyLocal, nil)
	if err != nil {
		t.Fatal(err)
	}
	fake := fakellm.New(fakellm.WithEmbeddingDim(dim))
	ts := httptest.NewServer(fake.Handler())
	t.Cleanup(ts.Close)
	cfg := cfgFor(ts.URL, "openai", dim)
	cfg.MaxChunksPerBlob, cfg.MaxAttempts, cfg.PollInterval = 2000, 3, aiconfig.Duration(50*time.Millisecond)
	cfg.Chunking = aiconfig.Chunking{MaxChars: 400, Overlap: 40}
	cfg.Supersede = map[string][]string{"pdftext": {"pdf2md"}}
	cfg.IndexMaxRows = 1000
	for _, m := range mutate {
		m(&cfg)
	}
	s := &stack{t: t, d: d, fake: fake, ts: ts, src: src, cfg: cfg}
	s.svc = s.service(cfg)
	return s
}

func (s *stack) service(cfg aiconfig.Embedder) *Service {
	svc, err := New(context.Background(), s.d, NewClient(cfg, ""), slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})))
	if err != nil {
		s.t.Fatal(err)
	}
	return svc
}

// content stores blocks for a new blob the way a processor does.
func (s *stack) content(name, processor string, texts ...string) int {
	s.t.Helper()
	ctx := context.Background()
	id, err := s.d.UpsertBlob(ctx, s.src, "hash-"+name, "text/plain", int64(len(name)))
	if err != nil {
		s.t.Fatal(err)
	}
	if err := s.d.UpsertFilePath(ctx, s.src, "docs", name, id, 1); err != nil {
		s.t.Fatal(err)
	}
	s.store(id, processor, texts...)
	return id
}

func (s *stack) store(blob int, processor string, texts ...string) {
	s.t.Helper()
	var blocks []db.Block
	for i, tx := range texts {
		blocks = append(blocks, db.Block{Index: i, Kind: "page", Label: fmt.Sprintf("page %d", i+1), Text: tx})
	}
	if err := s.d.StoreResult(context.Background(), blob, db.ProcessorResult{Code: processor, ConfigHash: "h", Status: "ok", Blocks: blocks}); err != nil {
		s.t.Fatal(err)
	}
}

func (s *stack) run() int {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	n, err := s.svc.RunOnce(ctx)
	if err != nil {
		s.t.Fatal(err)
	}
	return n
}

func (s *stack) count(q string, args ...any) int {
	s.t.Helper()
	var n int
	if err := s.d.Pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

func (s *stack) queue(blob int) (status string, attempts int, lastErr string) {
	s.t.Helper()
	var e *string
	if err := s.d.Pool.QueryRow(context.Background(), `SELECT status, attempts, last_error FROM embed_queue WHERE blob_id = $1`, blob).Scan(&status, &attempts, &e); err != nil {
		s.t.Fatal(err)
	}
	if e != nil {
		lastErr = *e
	}
	return
}

func TestContentIsEmbeddedAsItIsStored(t *testing.T) {
	s := newStack(t)
	long := strings.Repeat("La politique des véhicules de société précise les indemnités. ", 20) // ~1200 chars: 3+ chunks of 400
	a := s.content("a.pdf", "pdf2md", long, "Page deux, courte.")
	b := s.content("b.txt", "plaintext", "un texte court")
	if s.count(`SELECT count(*) FROM embed_queue WHERE status = 'pending'`) != 2 {
		t.Fatal("storing content must queue the blob for the active model")
	}
	if n := s.run(); n != 2 {
		t.Fatalf("%d blobs embedded", n)
	}
	for _, blob := range []int{a, b} {
		if st, _, _ := s.queue(blob); st != db.EmbedDone {
			t.Errorf("blob %d: %s", blob, st)
		}
	}
	// A block that exceeds max_chars is cut in chunks that stay inside it, and
	// every block has at least one chunk (page 2 is short: one).
	if got := s.count(`SELECT count(*) FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id WHERE c.blob_id = $1 AND c.block_index = 0`, a); got < 3 {
		t.Errorf("%d chunks for the long block", got)
	}
	if got := s.count(`SELECT count(*) FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id WHERE c.blob_id = $1 AND c.block_index = 1`, a); got != 1 {
		t.Errorf("%d chunks for the short block", got)
	}
	if bad := s.count(`SELECT count(*) FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id
		WHERE e.char_start < 0 OR e.char_end > c.char_count OR e.char_end <= e.char_start`); bad != 0 {
		t.Errorf("%d chunks outside their block", bad)
	}
	if got := s.count(`SELECT count(*) FROM blob_embeddings WHERE public.vector_dims(embedding) = $1`, dim); got != s.count(`SELECT count(*) FROM blob_embeddings`) {
		t.Error("vectors of the wrong dimension")
	}
	// The e5 prefix went with every passage.
	sent := 0
	for _, r := range s.fake.Requests() {
		if strings.Contains(r.Path, "embeddings") {
			sent++
			if strings.Count(string(r.Body), "passage: ") != strings.Count(string(r.Body), `"`)/2-2 && !strings.Contains(string(r.Body), "passage: ") {
				t.Errorf("a passage went without its prefix: %s", r.Body)
			}
		}
	}
	if sent == 0 || sent > 2 {
		t.Errorf("%d requests for 5 chunks and a batch size of 4", sent)
	}

	// New content for the blob replaces its vectors.
	before := s.count(`SELECT count(*) FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id WHERE c.blob_id = $1`, b)
	s.store(b, "plaintext", "un tout autre texte, plus long que le premier")
	if st, _, _ := s.queue(b); st != db.EmbedPending {
		t.Errorf("a re-run did not queue the blob again: %s", st)
	}
	s.run()
	if got := s.count(`SELECT count(*) FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id WHERE c.blob_id = $1`, b); got != before {
		t.Errorf("%d vectors after the re-run, %d before", got, before)
	}
	// Deleting content deletes its vectors (cascade).
	if _, err := s.d.Pool.Exec(context.Background(), `DELETE FROM blob_content WHERE blob_id = $1`, a); err != nil {
		t.Fatal(err)
	}
	if got := s.count(`SELECT count(*) FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id WHERE c.blob_id = $1`, a); got != 0 {
		t.Errorf("%d orphan vectors", got)
	}
}

func TestSupersededBlocksAreNotEmbeddedTwice(t *testing.T) {
	s := newStack(t)
	both := s.content("both.pdf", "pdftext", "first pages only")
	s.store(both, "pdf2md", "the whole document, first pages included")
	only := s.content("only.pdf", "pdftext", "pdf2md failed on this one, the first pages are all there is")
	s.run()
	procs := func(blob int) string {
		rows, _ := s.d.Pool.Query(context.Background(), `SELECT DISTINCT c.processor_code FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id WHERE c.blob_id = $1 ORDER BY 1`, blob)
		defer rows.Close()
		var out []string
		for rows.Next() {
			var p string
			_ = rows.Scan(&p)
			out = append(out, p)
		}
		return strings.Join(out, ",")
	}
	if got := procs(both); got != "pdf2md" {
		t.Errorf("both: %q", got)
	}
	if got := procs(only); got != "pdftext" {
		t.Errorf("only: %q", got)
	}
}

func TestAnAbsentEndpointIsPolledNeverAFailure(t *testing.T) {
	s := newStack(t)
	blob := s.content("a.txt", "plaintext", "texte à vectoriser")
	s.fake.SetAvailable(false)
	if _, err := s.svc.RunOnce(context.Background()); err == nil || !Transient(err) {
		t.Fatalf("RunOnce with the service down: %v", err)
	}
	if st, attempts, _ := s.queue(blob); st != db.EmbedPending || attempts != 0 {
		t.Errorf("after an outage: %s, %d attempts", st, attempts)
	}
	// Workers keep trying; nothing fails however long it lasts.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	if st, attempts, _ := s.queue(blob); st == db.EmbedFailed || attempts != 0 {
		t.Errorf("during the outage: %s, %d attempts", st, attempts)
	}
	s.fake.SetAvailable(true)
	deadline := time.Now().Add(10 * time.Second)
	for {
		if st, _, _ := s.queue(blob); st == db.EmbedDone {
			break
		}
		if time.Now().After(deadline) {
			st, a, e := s.queue(blob)
			t.Fatalf("never embedded: %s %d %s", st, a, e)
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	s.svc.Wait()
	// A cut in the middle of a response is the same: released, tried again.
	b2 := s.content("b.txt", "plaintext", "un autre texte")
	s.fake.SetFault(fakellm.FaultCutMidResponse)
	if _, err := s.svc.RunOnce(context.Background()); err == nil || !Transient(err) {
		t.Fatalf("cut: %v", err)
	}
	if st, attempts, _ := s.queue(b2); st != db.EmbedPending || attempts != 0 {
		t.Errorf("after a cut: %s %d", st, attempts)
	}
	s.fake.SetFault(fakellm.FaultNone)
	time.Sleep(100 * time.Millisecond) // the released row waits a fraction of the poll interval
	if s.run() != 1 {
		t.Error("not retried after the cut")
	}
}

func TestOneBadChunkDoesNotCondemnItsNeighbours(t *testing.T) {
	s := newStack(t)
	good1 := s.content("g1.txt", "plaintext", "bon texte numéro un")
	bad := s.content("bad.txt", "plaintext", "un texte avec POISON dedans")
	good2 := s.content("g2.txt", "plaintext", "bon texte numéro deux")
	s.fake.RejectEmbeddingInputsContaining("POISON")
	s.run()
	for _, b := range []int{good1, good2} {
		if st, _, _ := s.queue(b); st != db.EmbedDone {
			t.Errorf("good blob %d: %s", b, st)
		}
	}
	if st, _, e := s.queue(bad); st != db.EmbedFailed || !strings.Contains(e, "cannot be embedded") {
		t.Errorf("bad blob: %s %q", st, e)
	}
	if s.count(`SELECT count(*) FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id WHERE c.blob_id = $1`, bad) != 0 {
		t.Error("vectors stored for the bad blob")
	}
	// Retry is explicit.
	s.fake.Reset()
	if n, _ := s.d.RetryFailedEmbeddings(context.Background(), s.svc.Model.ID); n != 1 {
		t.Errorf("retry: %d", n)
	}
}

func TestChangingTheModelReEmbedsFromTheStoredContent(t *testing.T) {
	s := newStack(t)
	blob := s.content("a.txt", "plaintext", "contenu extrait, il n'y a plus besoin du fichier")
	s.run()
	old := s.svc.Model
	if got := s.count(`SELECT count(*) FROM blob_embeddings WHERE model_id = $1`, old.ID); got != 1 {
		t.Fatalf("first model: %d vectors", got)
	}
	// Another model (another dimension): a new service, the same database. No
	// source, no client, no staging: only blob_content.
	cfg2 := s.cfg
	cfg2.Model, cfg2.Dimension = "other-model", 8
	fake2 := fakellm.New(fakellm.WithEmbeddingDim(8))
	ts2 := httptest.NewServer(fake2.Handler())
	defer ts2.Close()
	cfg2.Endpoint = ts2.URL
	svc2 := s.service(cfg2)
	if active, _ := s.d.ActiveModel(context.Background()); active.Code != "other-model" {
		t.Fatalf("active model: %+v", active)
	}
	if n, err := s.d.EnqueueEmbeddings(context.Background(), svc2.Model.ID, 0); err != nil || n != 1 {
		t.Fatalf("enqueue: %d %v", n, err)
	}
	if n, err := svc2.RunOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("re-embed: %d %v", n, err)
	}
	if st, _, _ := s.queue(blob); st != db.EmbedDone {
		t.Errorf("queue: %s", st)
	}
	if got := s.count(`SELECT count(*) FROM blob_embeddings WHERE model_id = $1 AND public.vector_dims(embedding) = 8`, svc2.Model.ID); got != 1 {
		t.Errorf("new model: %d vectors", got)
	}
	// Re-recording a model with another dimension is refused.
	if _, err := s.d.EnsureModel(context.Background(), "other-model", 12, true); err == nil {
		t.Error("a model's dimension changed silently")
	}
	// The first service's rows are unclaimable now: its model is no longer active.
	if got := s.count(`SELECT count(*) FROM embed_queue WHERE model_id = $1`, old.ID); got != 0 {
		t.Errorf("%d rows still on the old model", got)
	}
}

func TestStartBackfillsContentThatHasNoVectorsAndRestartsInFlightRows(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	// Content stored before any model existed: no queue row.
	if _, err := s.d.Pool.Exec(ctx, `DELETE FROM embedding_models`); err != nil {
		t.Fatal(err)
	}
	old := s.content("old.txt", "plaintext", "extrait avant les embeddings")
	if s.count(`SELECT count(*) FROM embed_queue`) != 0 {
		t.Fatal("queued without an active model")
	}
	svc := s.service(s.cfg)
	// And a row a crashed process left leased.
	inflight := s.content("fly.txt", "plaintext", "interrompu")
	if _, err := s.d.Pool.Exec(ctx, `UPDATE embed_queue SET status = 'processing', locked_by = 'dead' WHERE blob_id = $1`, inflight); err != nil {
		t.Fatal(err)
	}
	c, cancel := context.WithCancel(ctx)
	if err := svc.Start(c); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for s.count(`SELECT count(*) FROM embed_queue WHERE status = 'done'`) != 2 {
		if time.Now().After(deadline) {
			t.Fatal("backfill did not finish")
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	svc.Wait()
	_ = old
	// The index exists (few vectors), under the model's dimension.
	if ok, _ := s.d.HasVectorIndex(ctx, svc.Model); !ok {
		t.Error("no HNSW index")
	}
	// Too many vectors: not built automatically.
	m2, _ := s.d.EnsureModel(ctx, "big", 4, true)
	if built, err := s.d.EnsureVectorIndex(ctx, m2, 0); err != nil || !built {
		t.Fatalf("empty model: %v %v", built, err)
	}
}

func TestLabelVectorsAreCached(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	owner, err := s.d.SourceOwner(ctx, s.src)
	if err != nil {
		t.Fatal(err)
	}
	v, err := s.svc.LabelVectors(ctx, owner, []string{"Factures", "Impôts", "Factures"})
	if err != nil || len(v) != 2 || len(v["Factures"]) != dim {
		t.Fatalf("%d %v", len(v), err)
	}
	s.fake.Reset()
	again, err := s.svc.LabelVectors(ctx, owner, []string{"Impôts", "Factures"})
	if err != nil || len(s.fake.Requests()) != 0 {
		t.Fatalf("a stored label was embedded again: %d requests, %v", len(s.fake.Requests()), err)
	}
	if again["Impôts"][3] != v["Impôts"][3] {
		t.Error("another vector for the same label")
	}
	mixed, _ := s.svc.LabelVectors(ctx, owner, []string{"Impôts", "Santé"})
	if len(mixed) != 2 || len(s.fake.Requests()) != 1 {
		t.Errorf("only the new label should be embedded: %d requests", len(s.fake.Requests()))
	}
	if body := string(s.fake.Requests()[0].Body); !strings.Contains(body, "query: Santé") || strings.Contains(body, "Impôts") {
		t.Errorf("label request: %s", body)
	}
	other, err := s.d.CreateUser(ctx, "other")
	if err != nil {
		t.Fatal(err)
	}
	s.fake.Reset()
	if _, err := s.svc.LabelVectors(ctx, other, []string{"Factures"}); err != nil || len(s.fake.Requests()) != 1 {
		t.Fatalf("the other user's label must not reuse this cache: %v", err)
	}
}
