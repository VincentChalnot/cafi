package embed

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/db"
)

// Service embeds the extracted content of blobs in the background. It uses the
// same mechanics as content indexation: a durable queue (embed_queue), leases
// that survive restarts, retries with backoff, and workers that need neither an
// online client nor the original file.
type Service struct {
	DB     *db.DB
	Client *Client
	Model  *db.EmbedModel
	Log    *slog.Logger
	// Lease is how long a claimed row may go unrenewed (default 15 minutes). A
	// Step renews the leases it still holds every Lease/3 while it works, so a
	// batch that outlasts Lease is not taken from under it; only a worker that
	// died or hung stops renewing and is reclaimed.
	Lease time.Duration

	cfg  aiconfig.Embedder
	seen struct {
		sync.Mutex
		known bool
		up    bool
		at    time.Time
	}
	instance string
	wake     chan struct{}
	wg       sync.WaitGroup
}

// New records the configured model, makes it the active one, and returns the
// service. It does not start anything.
func New(ctx context.Context, database *db.DB, client *Client, log *slog.Logger) (*Service, error) {
	cfg := client.Config()
	m, err := database.EnsureModel(ctx, cfg.Model, cfg.Dimension, cfg.NormalizeOn())
	if err != nil {
		return nil, err
	}
	if err := database.ActivateModel(ctx, m.ID); err != nil {
		return nil, err
	}
	m.Active = true
	if log == nil {
		log = slog.Default()
	}
	var id [4]byte
	_, _ = rand.Read(id[:])
	host, _ := os.Hostname()
	return &Service{DB: database, Client: client, Model: m, Log: log, Lease: 15 * time.Minute, cfg: cfg,
		instance: fmt.Sprintf("embed-%s-%d-%s", host, os.Getpid(), hex.EncodeToString(id[:])), wake: make(chan struct{}, 1)}, nil
}

// Wake tells the workers there may be something to do.
func (s *Service) Wake() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Start resets what a previous process left in flight, queues the content that
// has no vectors yet, makes sure the HNSW index exists (unless there are too
// many vectors to build it at startup), and launches the workers.
func (s *Service) Start(ctx context.Context) error {
	if n, err := s.DB.ResetEmbedInFlight(ctx); err != nil {
		return err
	} else if n > 0 {
		s.Log.Info("embedding rows in flight at the last stop restarted", "rows", n)
	}
	n, err := s.DB.EnqueueEmbeddings(ctx, s.Model.ID, 0)
	if err != nil {
		return fmt.Errorf("queueing content to embed: %w", err)
	}
	if n > 0 {
		s.Log.Info("content queued for embedding", "blobs", n, "model", s.Model.Code)
	}
	if built, err := s.DB.EnsureVectorIndex(ctx, s.Model, s.cfg.IndexMaxRows); err != nil {
		return fmt.Errorf("building the vector index: %w", err)
	} else if built {
		s.Log.Info("vector index built", "model", s.Model.Code)
	} else if ok, _ := s.DB.HasVectorIndex(ctx, s.Model); !ok {
		s.Log.Warn("no vector index yet: semantic search scans every vector; run `cafi-server embed index` once the backfill is done", "model", s.Model.Code)
	}
	for i := 0; i < s.cfg.Concurrency; i++ {
		s.wg.Add(1)
		go s.worker(ctx)
	}
	s.wg.Add(1)
	go func() { defer s.wg.Done(); s.sweep(ctx) }()
	return nil
}

// Wait blocks until the workers have stopped (after ctx is cancelled).
func (s *Service) Wait() { s.wg.Wait() }

func (s *Service) sweep(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := s.DB.ReclaimStaleEmbeds(ctx, s.Lease); err != nil {
				s.Log.Warn("reclaiming stale embedding leases", "error", err)
			} else if n > 0 {
				s.Log.Warn("reclaimed embedding rows whose worker disappeared", "rows", n)
			}
		}
	}
}

func (s *Service) worker(ctx context.Context) {
	defer s.wg.Done()
	for ctx.Err() == nil {
		n, err := s.Step(ctx)
		switch {
		case err != nil && Transient(err):
			// The service is not there: poll it, never fail a blob for that.
			s.Log.Warn("the embedding service is unavailable, trying again later", "error", err, "poll", time.Duration(s.cfg.PollInterval))
			sleep(ctx, time.Duration(s.cfg.PollInterval))
		case err != nil:
			s.Log.Error("embedding", "error", err)
			sleep(ctx, 5*time.Second)
		case n == 0:
			select {
			case <-ctx.Done():
			case <-s.wake:
			case <-time.After(3 * time.Second):
			}
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// RunOnce embeds, in this goroutine, everything that is queued and claimable,
// until nothing is left: what `cafi-server embed` and the tests use. A service
// that is not there is an error (nothing is lost: the rows are released).
func (s *Service) RunOnce(ctx context.Context) (blobs int, err error) {
	for ctx.Err() == nil {
		n, err := s.Step(ctx)
		if err != nil {
			return blobs, err
		}
		if n == 0 {
			return blobs, nil
		}
		blobs += n
	}
	return blobs, ctx.Err()
}

type item struct {
	blob      int
	contentID int64
	chunk     int
	span      Span
	text      string
}

// Step claims a batch of blobs, embeds their chunks and stores the vectors.
// It returns the number of blobs claimed (0: nothing to do). A transient error
// (the service is down) releases the rows without counting an attempt.
//
// A blob is stored, in its own transaction, as soon as all its chunks have
// their vectors, not when the whole batch is done: a long batch loses at most
// the blobs it has not finished, and the queue's done counter moves while it
// works. While Step works, the leases of its claims are renewed (keepLeases).
// When it stops early, only the blobs not stored yet are given back: the
// release and the failure are conditional on the claim, which a stored blob no
// longer has.
func (s *Service) Step(ctx context.Context) (int, error) {
	claims, err := s.DB.ClaimEmbedBatch(ctx, s.instance, s.Model.ID, s.cfg.BatchSize)
	if err != nil || len(claims) == 0 {
		return 0, err
	}
	bg := context.WithoutCancel(ctx)
	defer s.keepLeases(ctx, claims)()
	blocks, err := s.DB.BlocksToEmbed(ctx, db.EmbedBlobIDs(claims), s.cfg.Supersede)
	if err != nil {
		_ = s.DB.ReleaseEmbed(bg, claims, 0)
		return 0, err
	}
	perBlob := map[int]int{} // chunks to embed, then chunks left to embed
	var items []item
	for _, b := range blocks {
		runes := []rune(b.Text)
		for i, sp := range Chunks(b.Text, s.cfg.Chunking.MaxChars, s.cfg.Chunking.Overlap) {
			if perBlob[b.BlobID] >= s.cfg.MaxChunksPerBlob {
				s.Log.Warn("a blob has more chunks than max_chunks_per_blob: the rest is not embedded", "blob", b.BlobID, "max", s.cfg.MaxChunksPerBlob)
				break
			}
			perBlob[b.BlobID]++
			items = append(items, item{blob: b.BlobID, contentID: b.ID, chunk: i, span: sp, text: Slice(runes, sp)})
		}
	}

	claimOf := make(map[int]db.EmbedClaim, len(claims))
	for _, c := range claims {
		claimOf[c.BlobID] = c
	}
	bad := map[int]string{}              // blob -> why it cannot be embedded
	byBlob := map[int][]db.ChunkVector{} // vectors of the blobs not stored yet
	// settle records the outcome of a blob whose chunks are all embedded.
	settle := func(c db.EmbedClaim) {
		chunks := byBlob[c.BlobID]
		delete(byBlob, c.BlobID)
		if why, ok := bad[c.BlobID]; ok {
			s.Log.Warn("a blob cannot be embedded", "blob", c.BlobID, "why", why)
			if err := s.DB.HardFailEmbed(bg, c, db.ClassRejectedInput, why); err != nil {
				s.Log.Warn("recording an embedding failure", "blob", c.BlobID, "error", err)
			}
			return
		}
		err := s.DB.StoreEmbeddings(bg, c, s.Model.ID, chunks)
		switch {
		case err == nil:
		case errors.Is(err, db.ErrLostEmbedClaim):
			s.Log.Info("the content changed while embedding: the vectors are not stored, the blob is embedded again", "blob", c.BlobID)
		default:
			s.Log.Warn("storing embeddings", "blob", c.BlobID, "error", err)
			if _, ferr := s.DB.FailEmbed(bg, c, time.Minute, s.cfg.MaxAttempts, db.ClassStorageError, err.Error()); ferr != nil && !errors.Is(ferr, db.ErrLostEmbedClaim) {
				s.Log.Warn("recording an embedding failure", "blob", c.BlobID, "error", ferr)
			}
		}
	}
	for _, c := range claims {
		if perBlob[c.BlobID] == 0 { // no chunk to embed
			settle(c)
		}
	}

	for from := 0; from < len(items); from += s.cfg.BatchSize {
		part := items[from:min(from+s.cfg.BatchSize, len(items))]
		texts := make([]string, len(part))
		for i, it := range part {
			texts[i] = it.text
		}
		vecs, failed, err := s.embedIsolating(ctx, texts)
		var dim *DimensionError
		if ctx.Err() == nil { // a shutdown is not the service's doing
			s.noteService(ctx, err == nil || errors.As(err, &dim)) // an answer of the wrong size is still an answer
		}
		if err != nil {
			// Not the blobs' fault: give back those not stored yet, to be tried later.
			if errors.As(err, &dim) {
				for _, c := range claims {
					_ = s.DB.HardFailEmbed(bg, c, db.ClassServiceError, err.Error())
				}
			} else {
				_ = s.DB.ReleaseEmbed(bg, claims, time.Duration(s.cfg.PollInterval)/4)
			}
			return 0, err
		}
		for i, it := range part {
			if failed[i] != "" {
				bad[it.blob] = failed[i]
			} else {
				byBlob[it.blob] = append(byBlob[it.blob], db.ChunkVector{ContentID: it.contentID, Chunk: it.chunk, Start: it.span.Start, End: it.span.End, Vec: vecs[i]})
			}
			if perBlob[it.blob]--; perBlob[it.blob] == 0 {
				settle(claimOf[it.blob])
			}
		}
	}
	return len(claims), nil
}

// serviceNoteEvery is how often the state of the service is written when it has not changed.
const serviceNoteEvery = time.Minute

// noteService records whether the service answered the batch just sent, for the dashboard. It costs no request: the
// outcome of the work is the signal. The state is written when it changes and then at most once a minute.
func (s *Service) noteService(ctx context.Context, up bool) {
	s.seen.Lock()
	skip := s.seen.known && s.seen.up == up && time.Since(s.seen.at) < serviceNoteEvery
	if !skip {
		s.seen.known, s.seen.up, s.seen.at = true, up, time.Now()
	}
	s.seen.Unlock()
	if skip {
		return
	}
	msg := ""
	if !up {
		msg = "embedding service unavailable"
	}
	if err := s.DB.SetEmbeddingServiceState(context.WithoutCancel(ctx), up, s.cfg.Model, aiconfig.PublicEndpoint(s.cfg.Endpoint), msg); err != nil {
		s.Log.Warn("embedding: cannot record the state of the embedding service", "error", err)
	}
}

// keepLeases renews the leases of the claims while the caller works, so that a
// batch that outlasts the lease is not reclaimed by the sweep while its worker
// is alive. It renews every Lease/3, never right away: a batch that finishes
// sooner costs no write. The renewal only touches rows that are still
// processing under the very claim, so a blob already stored, or reclaimed and
// claimed again, is left alone. A worker that died stops renewing and the
// sweep reclaims its rows as before. The returned function stops the renewals
// and waits for them.
func (s *Service) keepLeases(ctx context.Context, claims []db.EmbedClaim) (stop func()) {
	lease := s.Lease
	if lease <= 0 {
		lease = 15 * time.Minute
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(lease / 3)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if _, err := s.DB.RenewEmbedClaims(ctx, claims); err != nil && ctx.Err() == nil {
					s.Log.Warn("renewing embedding leases (tried again at the next period)", "error", err, "rows", len(claims))
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}

// embedIsolating embeds a batch; when the service rejects it as a whole (one
// input it cannot take), it halves the batch until the culprit is alone, so one
// bad chunk does not condemn its neighbours. failed[i] explains a rejected text.
func (s *Service) embedIsolating(ctx context.Context, texts []string) (vecs [][]float32, failed map[int]string, err error) {
	vecs = make([][]float32, len(texts))
	failed = map[int]string{}
	var rec func(lo, hi int) error
	rec = func(lo, hi int) error {
		v, err := s.Client.Passages(ctx, texts[lo:hi])
		switch {
		case err == nil:
			copy(vecs[lo:hi], v)
			return nil
		case Rejected(err) && hi-lo == 1:
			failed[lo] = err.Error()
			return nil
		case Rejected(err):
			mid := (lo + hi) / 2
			if err := rec(lo, mid); err != nil {
				return err
			}
			return rec(mid, hi)
		}
		return err
	}
	if err := rec(0, len(texts)); err != nil {
		return nil, nil, err
	}
	return vecs, failed, nil
}

// ActiveModel is the model whose vectors queries are compared with.
func (s *Service) ActiveModel() *db.EmbedModel { return s.Model }

// QueryVector embeds a search query.
func (s *Service) QueryVector(ctx context.Context, q string) ([]float32, error) {
	return s.Client.Query(ctx, q)
}

// LabelVectors returns the vectors of theme labels, embedding (and storing)
// the ones not seen before: C7 groups labels by meaning with them.
func (s *Service) LabelVectors(ctx context.Context, ownerID int, labels []string) (map[string][]float32, error) {
	have, err := s.DB.LabelEmbeddings(ctx, ownerID, s.Model.ID, labels)
	if err != nil {
		return nil, err
	}
	var missing []string
	for _, l := range labels {
		if _, ok := have[l]; !ok {
			missing = append(missing, l)
			have[l] = nil // dedupe
		}
	}
	for from := 0; from < len(missing); from += s.cfg.BatchSize {
		part := missing[from:min(from+s.cfg.BatchSize, len(missing))]
		vecs, err := s.Client.Labels(ctx, part)
		if err != nil {
			return nil, err
		}
		if err := s.DB.UpsertLabelEmbeddings(ctx, ownerID, s.Model.ID, part, vecs); err != nil {
			return nil, err
		}
		for i, l := range part {
			have[l] = vecs[i]
		}
	}
	return have, nil
}
