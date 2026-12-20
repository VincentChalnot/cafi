package db

import (
	"context"
	"errors"
	"fmt"
	"github.com/VincentChalnot/cafi/internal/authz"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// EmbedModel is a row of embedding_models.
type EmbedModel struct {
	ID         int
	Code       string
	Dimension  int
	Normalized bool
	Active     bool
}

// Embed queue statuses.
const (
	EmbedPending    = "pending"
	EmbedProcessing = "processing"
	EmbedDone       = "done"
	EmbedFailed     = "failed"
)

// VecText formats a vector as pgvector text ("[0.1,0.2]"), castable to halfvec.
func VecText(v []float32) string {
	var b strings.Builder
	b.Grow(len(v) * 9)
	b.WriteByte('[')
	for i, x := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(x), 'g', 7, 32))
	}
	b.WriteByte(']')
	return b.String()
}

// EnsureModel records a model (creating it) and returns it. A model's dimension
// never changes: the same code with another dimension is a configuration
// mistake, reported rather than silently re-interpreted.
func (d *DB) EnsureModel(ctx context.Context, code string, dimension int, normalized bool) (*EmbedModel, error) {
	var m EmbedModel
	err := d.Pool.QueryRow(ctx, `
		INSERT INTO embedding_models (code, dimension, normalized) VALUES ($1, $2, $3)
		ON CONFLICT (code) DO UPDATE SET normalized = EXCLUDED.normalized
		RETURNING id, code, dimension, normalized, active`, code, dimension, normalized).
		Scan(&m.ID, &m.Code, &m.Dimension, &m.Normalized, &m.Active)
	if err != nil {
		return nil, err
	}
	if m.Dimension != dimension {
		return nil, fmt.Errorf("model %q was recorded with %d dimensions, the configuration says %d: a model's dimension cannot change, give the new configuration a new model code", code, m.Dimension, dimension)
	}
	return &m, nil
}

// ActivateModel makes the model the only active one.
func (d *DB) ActivateModel(ctx context.Context, id int) error {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `UPDATE embedding_models SET active = false WHERE active AND id <> $1`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE embedding_models SET active = true WHERE id = $1`, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ActiveModel returns the active model, or nil.
func (d *DB) ActiveModel(ctx context.Context) (*EmbedModel, error) {
	var m EmbedModel
	err := d.Pool.QueryRow(ctx, `SELECT id, code, dimension, normalized, active FROM embedding_models WHERE active`).
		Scan(&m.ID, &m.Code, &m.Dimension, &m.Normalized, &m.Active)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &m, err
}

// indexName is the HNSW index of a model.
func indexName(modelID int) string { return fmt.Sprintf("blob_embeddings_hnsw_m%d", modelID) }

// VectorCast is the expression the HNSW index of a model is built on, and that
// queries must repeat to use it.
func VectorCast(dimension int) string { return fmt.Sprintf("public.halfvec(%d)", dimension) }

// EnsureVectorIndex builds the HNSW index of a model if it does not exist: a
// partial index on the cast to the model's dimension. Building takes the table
// for writes and is slow on millions of vectors (raise maintenance_work_mem):
// maxRows > 0 refuses to build it automatically beyond that many vectors, and
// reports built = false so the caller can ask the administrator to run
// `cafi-server embed index`.
func (d *DB) EnsureVectorIndex(ctx context.Context, m *EmbedModel, maxRows int64) (built bool, err error) {
	var exists bool
	if err := d.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = current_schema() AND indexname = $1)`, indexName(m.ID)).Scan(&exists); err != nil {
		return false, err
	}
	if exists {
		return false, nil
	}
	if maxRows > 0 {
		var n int64
		if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM blob_embeddings WHERE model_id = $1`, m.ID).Scan(&n); err != nil {
			return false, err
		}
		if n > maxRows {
			return false, nil
		}
	}
	_, err = d.Pool.Exec(ctx, fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON blob_embeddings
		USING hnsw ((embedding::%s) public.halfvec_cosine_ops) WITH (m = 16, ef_construction = 64) WHERE model_id = %d`,
		indexName(m.ID), VectorCast(m.Dimension), m.ID))
	return err == nil, err
}

// HasVectorIndex reports whether the HNSW index of a model exists.
func (d *DB) HasVectorIndex(ctx context.Context, m *EmbedModel) (bool, error) {
	var ok bool
	err := d.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = current_schema() AND indexname = $1)`, indexName(m.ID)).Scan(&ok)
	return ok, err
}

// supersedeCond excludes the blocks of a processor when the blob also has
// content from the processors that supersede it (the first pages of a PDF are
// not embedded again when its whole text is). alias is the blob_content alias.
func supersedeCond(supersede map[string][]string, a *sqlArgs, alias string) string {
	if len(supersede) == 0 {
		return "true"
	}
	var by, over []string
	for p, others := range supersede {
		for _, o := range others {
			by, over = append(by, p), append(over, o)
		}
	}
	return fmt.Sprintf(`NOT EXISTS (SELECT 1 FROM unnest(%s::text[], %s::text[]) AS sp(code, other)
		WHERE sp.code = %s.processor_code AND EXISTS (SELECT 1 FROM blob_content o WHERE o.blob_id = %s.blob_id AND o.processor_code = sp.other))`,
		a.add(by), a.add(over), alias, alias)
}

// embedCandidates is the single selection of work for a model: the blobs that
// have extracted content and are either not queued or queued for another model
// (a model change re-embeds the corpus from blob_content: no client, no
// original). It is bounded once, whatever the mix of new and old-model rows.
const embedCandidates = `
	SELECT b.id FROM blobs b LEFT JOIN embed_queue q ON q.blob_id = b.id
	 WHERE EXISTS (SELECT 1 FROM blob_content c WHERE c.blob_id = b.id)
	   AND (q.blob_id IS NULL OR q.model_id <> $1)
	 ORDER BY b.id LIMIT $2`

// limitArg maps "0 = all" to a bound Postgres accepts.
func limitArg(limit int) *int {
	if limit > 0 {
		return &limit
	}
	return nil
}

// EnqueueEmbeddings queues the blobs that have extracted content but are not
// queued for the model, replacing the rows of another model. limit bounds the
// total number queued (0 = all). It returns the number of rows queued.
func (d *DB) EnqueueEmbeddings(ctx context.Context, modelID, limit int) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		INSERT INTO embed_queue (blob_id, model_id)
		SELECT id, $1 FROM (`+embedCandidates+`) cand
		ON CONFLICT (blob_id) DO UPDATE SET model_id = EXCLUDED.model_id, status = 'pending', attempts = 0,
		       available_after = now(), locked_by = NULL, claim_id = NULL, locked_at = NULL, last_error = NULL, error_class = NULL, updated_at = now()
		 WHERE embed_queue.model_id <> EXCLUDED.model_id`, modelID, limitArg(limit))
	return tag.RowsAffected(), err
}

// CountEmbeddingCandidates is what EnqueueEmbeddings would queue, without
// changing anything. modelID 0 stands for a model that is not recorded yet.
func (d *DB) CountEmbeddingCandidates(ctx context.Context, modelID, limit int) (n int64, err error) {
	err = d.Pool.QueryRow(ctx, `SELECT count(*) FROM (`+embedCandidates+`) cand`, modelID, limitArg(limit)).Scan(&n)
	return n, err
}

// FindModel returns a recorded model by code without activating or creating
// anything, or nil.
func (d *DB) FindModel(ctx context.Context, code string) (*EmbedModel, error) {
	var m EmbedModel
	err := d.Pool.QueryRow(ctx, `SELECT id, code, dimension, normalized, active FROM embedding_models WHERE code = $1`, code).
		Scan(&m.ID, &m.Code, &m.Dimension, &m.Normalized, &m.Active)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &m, err
}

// RetryFailedEmbeddings puts the failed rows of the model back to pending.
func (d *DB) RetryFailedEmbeddings(ctx context.Context, modelID int) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE embed_queue SET status = 'pending', attempts = 0, available_after = now(), last_error = NULL, error_class = NULL, updated_at = now()
		 WHERE status = 'failed' AND model_id = $1`, modelID)
	return tag.RowsAffected(), err
}

// EmbedClaim is one leased embed_queue row. ClaimID is unique to this lease:
// an instance identifier names a process, not an attempt, so every write of a
// worker is conditional on it.
type EmbedClaim struct {
	BlobID  int
	ClaimID string
}

// ErrLostEmbedClaim means the row was re-queued, reclaimed or failed since the
// worker leased it: whatever it computed is stale and must not be stored.
var ErrLostEmbedClaim = errors.New("embedding worker no longer owns this claim")

// ClaimEmbedBatch leases up to n pending blobs of the model.
func (d *DB) ClaimEmbedBatch(ctx context.Context, instance string, modelID, n int) ([]EmbedClaim, error) {
	rows, err := d.Pool.Query(ctx, `
		UPDATE embed_queue SET status = 'processing', locked_by = $1, claim_id = gen_random_uuid()::text, locked_at = now(), updated_at = now()
		 WHERE blob_id IN (SELECT blob_id FROM embed_queue
		                    WHERE status = 'pending' AND model_id = $2 AND available_after <= now()
		                    ORDER BY created_at, blob_id
		                      FOR UPDATE SKIP LOCKED LIMIT $3)
		RETURNING blob_id, claim_id`, instance, modelID, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var claims []EmbedClaim
	for rows.Next() {
		var c EmbedClaim
		if err := rows.Scan(&c.BlobID, &c.ClaimID); err != nil {
			return nil, err
		}
		claims = append(claims, c)
	}
	return claims, rows.Err()
}

// EmbedBlobIDs lists the blobs of the claims.
func EmbedBlobIDs(claims []EmbedClaim) []int {
	ids := make([]int, len(claims))
	for i, c := range claims {
		ids[i] = c.BlobID
	}
	return ids
}

// ContentBlock is a stored block of text to embed.
type ContentBlock struct {
	ID        int64
	BlobID    int
	Processor string
	Index     int
	Text      string
}

// BlocksToEmbed returns the blocks of the blobs, minus the superseded ones.
func (d *DB) BlocksToEmbed(ctx context.Context, blobIDs []int, supersede map[string][]string) ([]ContentBlock, error) {
	var a sqlArgs
	ids := a.add(blobIDs)
	rows, err := d.Pool.Query(ctx, `
		SELECT c.id, c.blob_id, c.processor_code, c.block_index, c.content FROM blob_content c
		 WHERE c.blob_id = ANY(`+ids+`) AND `+supersedeCond(supersede, &a, "c")+`
		 ORDER BY c.blob_id, c.processor_code, c.block_index`, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ContentBlock
	for rows.Next() {
		var b ContentBlock
		if err := rows.Scan(&b.ID, &b.BlobID, &b.Processor, &b.Index, &b.Text); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// ChunkVector is one embedded chunk to store.
type ChunkVector struct {
	ContentID int64
	Chunk     int
	Start     int
	End       int
	Vec       []float32
}

// StoreEmbeddings replaces the vectors of a blob for the model and marks its
// queue row done, in one transaction. The row is locked and verified to still
// belong to the claim before any vector changes: a worker whose row was
// re-queued (new text arrived) or reclaimed gets ErrLostEmbedClaim and stores
// nothing. Vectors of blocks that no longer exist went with them (ON DELETE
// CASCADE).
func (d *DB) StoreEmbeddings(ctx context.Context, c EmbedClaim, modelID int, chunks []ChunkVector) error {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var owned bool
	err = tx.QueryRow(ctx, `
		SELECT true FROM embed_queue WHERE blob_id = $1 AND claim_id = $2 AND model_id = $3 AND status = 'processing' FOR UPDATE`,
		c.BlobID, c.ClaimID, modelID).Scan(&owned)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLostEmbedClaim
	}
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM blob_embeddings e USING blob_content c
		 WHERE e.content_id = c.id AND c.blob_id = $1 AND e.model_id = $2`, c.BlobID, modelID); err != nil {
		return err
	}
	const page = 500
	for i := 0; i < len(chunks); i += page {
		part := chunks[i:min(i+page, len(chunks))]
		cids, idx, starts, ends, vecs := make([]int64, len(part)), make([]int32, len(part)), make([]int32, len(part)), make([]int32, len(part)), make([]string, len(part))
		for j, c := range part {
			cids[j], idx[j], starts[j], ends[j], vecs[j] = c.ContentID, int32(c.Chunk), int32(c.Start), int32(c.End), VecText(c.Vec)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO blob_embeddings (content_id, model_id, chunk_index, char_start, char_end, embedding)
			SELECT u.cid, $1, u.idx, u.s, u.e, u.v::public.halfvec
			  FROM unnest($2::bigint[], $3::int[], $4::int[], $5::int[], $6::text[]) AS u(cid, idx, s, e, v)`,
			modelID, cids, idx, starts, ends, vecs); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE embed_queue SET status = 'done', locked_by = NULL, claim_id = NULL, locked_at = NULL, last_error = NULL, error_class = NULL, updated_at = now()
		 WHERE blob_id = $1 AND claim_id = $2`, c.BlobID, c.ClaimID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// settleEmbed applies one update to the rows still owned by the claims.
func (d *DB) settleEmbed(ctx context.Context, claims []EmbedClaim, set string, args ...any) (int64, error) {
	if len(claims) == 0 {
		return 0, nil
	}
	ids, keys := make([]int, len(claims)), make([]string, len(claims))
	for i, c := range claims {
		ids[i], keys[i] = c.BlobID, c.ClaimID
	}
	n := len(args)
	tag, err := d.Pool.Exec(ctx, fmt.Sprintf(`
		UPDATE embed_queue q SET %s, locked_by = NULL, claim_id = NULL, locked_at = NULL, updated_at = now()
		  FROM unnest($%d::int[], $%d::text[]) AS c(blob_id, claim_id)
		 WHERE q.blob_id = c.blob_id AND q.claim_id = c.claim_id AND q.status = 'processing'`, set, n+1, n+2),
		append(args, ids, keys)...)
	return tag.RowsAffected(), err
}

// ReleaseEmbed gives rows back to pending untouched (an interrupted worker, an
// endpoint that is not there): no attempt is counted, and they are not claimed
// again before delay. Rows no longer owned by the claims are left alone.
func (d *DB) ReleaseEmbed(ctx context.Context, claims []EmbedClaim, delay time.Duration) error {
	_, err := d.settleEmbed(ctx, claims, `status = 'pending', available_after = now() + make_interval(secs => $1)`, delay.Seconds())
	return err
}

// FailEmbed records a failure of one blob: retried after delay while attempts
// remain, then failed. A claim that was lost returns ErrLostEmbedClaim.
func (d *DB) FailEmbed(ctx context.Context, c EmbedClaim, delay time.Duration, maxAttempts int, class, msg string) (failed bool, err error) {
	var status string
	err = d.Pool.QueryRow(ctx, `
		UPDATE embed_queue SET attempts = attempts + 1, last_error = $3, error_class = $6, locked_by = NULL, claim_id = NULL, locked_at = NULL, updated_at = now(),
		       available_after = now() + make_interval(secs => $2),
		       status = CASE WHEN attempts + 1 >= $4 THEN 'failed' ELSE 'pending' END
		 WHERE blob_id = $1 AND claim_id = $5 AND status = 'processing' RETURNING status`,
		c.BlobID, delay.Seconds(), strings.ToValidUTF8(msg, ""), maxAttempts, c.ClaimID, class).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrLostEmbedClaim
	}
	return status == EmbedFailed, err
}

// HardFailEmbed fails a blob at once (an input the model will never accept).
func (d *DB) HardFailEmbed(ctx context.Context, c EmbedClaim, class, msg string) error {
	n, err := d.settleEmbed(ctx, []EmbedClaim{c}, `status = 'failed', last_error = $1, error_class = $2`, strings.ToValidUTF8(msg, ""), class)
	if err == nil && n != 1 {
		return ErrLostEmbedClaim
	}
	return err
}

// RenewEmbedClaims extends the lease of the rows still owned by the claims and
// returns how many it renewed. A row is renewed only while it is processing
// under the very claim_id: one that was reclaimed (claim cleared), claimed
// again (another claim_id), re-queued, settled or failed is left untouched, so
// a lease can never be revived for a worker that no longer owns it.
func (d *DB) RenewEmbedClaims(ctx context.Context, claims []EmbedClaim) (int64, error) {
	if len(claims) == 0 {
		return 0, nil
	}
	ids, keys := make([]int, len(claims)), make([]string, len(claims))
	for i, c := range claims {
		ids[i], keys[i] = c.BlobID, c.ClaimID
	}
	tag, err := d.Pool.Exec(ctx, `
		UPDATE embed_queue q SET locked_at = now()
		  FROM unnest($1::int[], $2::text[]) AS c(blob_id, claim_id)
		 WHERE q.blob_id = c.blob_id AND q.claim_id = c.claim_id AND q.status = 'processing'`, ids, keys)
	return tag.RowsAffected(), err
}

// ReclaimStaleEmbeds puts back to pending the rows whose lease expired (not
// renewed by RenewEmbedClaims for that long: the worker died or hung).
func (d *DB) ReclaimStaleEmbeds(ctx context.Context, lease time.Duration) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE embed_queue SET status = 'pending', locked_by = NULL, claim_id = NULL, locked_at = NULL, updated_at = now()
		 WHERE status = 'processing' AND locked_at < now() - make_interval(secs => $1)`, lease.Seconds())
	return tag.RowsAffected(), err
}

// ResetEmbedInFlight runs at startup: whatever was leased by the previous
// process starts over (one server per database).
func (d *DB) ResetEmbedInFlight(ctx context.Context) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE embed_queue SET status = 'pending', locked_by = NULL, claim_id = NULL, locked_at = NULL, updated_at = now()
		 WHERE status = 'processing'`)
	return tag.RowsAffected(), err
}

// EmbedStats are the figures of the embed queue of a model.
type EmbedStats struct {
	Queue    map[string]int64
	Vectors  int64
	Activity QueueActivity
}

// EmbedStats returns the embed queue by status for a model, whether it moves, and the number of
// vectors, over the blobs the scope shows: counters of other people's files are not a
// user's to see.
func (d *DB) EmbedStats(ctx context.Context, sc authz.Scope, modelID int) (EmbedStats, error) {
	return d.embedStats(ctx, sc, modelID, false)
}

// EmbedCountsAll is the queue by status and the vector count for the operator (the CLI), over everything.
func (d *DB) EmbedCountsAll(ctx context.Context, modelID int) (queue map[string]int64, vectors int64, err error) {
	st, err := d.embedStats(ctx, authz.Scope{}, modelID, true)
	return st.Queue, st.Vectors, err
}

func (d *DB) embedStats(ctx context.Context, sc authz.Scope, modelID int, global bool) (EmbedStats, error) {
	st := EmbedStats{Queue: map[string]int64{}}
	var a sqlArgs
	model := a.add(modelID)
	visible := "TRUE"
	if !global {
		visible = `EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL AND ` + sc.Cond(authz.Browse, a.add, "fp.source_id", "fp.folder") + `)`
	}
	rows, err := d.Pool.Query(ctx, `SELECT q.status, count(*), max(q.updated_at), min(q.created_at) FROM embed_queue q JOIN blobs b ON b.id = q.blob_id WHERE q.model_id = `+model+` AND `+visible+` GROUP BY 1`, a.vals...)
	if err != nil {
		return st, err
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		var n int64
		var updated, created time.Time
		if err := rows.Scan(&s, &n, &updated, &created); err != nil {
			return st, err
		}
		st.Queue[s] = n
		st.Activity.note(s, updated, created)
	}
	if err := rows.Err(); err != nil {
		return st, err
	}
	rows.Close()
	err = d.Pool.QueryRow(ctx, `SELECT count(*) FROM blob_embeddings e JOIN blob_content c ON c.id = e.content_id JOIN blobs b ON b.id = c.blob_id
		WHERE e.model_id = `+model+` AND `+visible, a.vals...).Scan(&st.Vectors)
	return st, err
}

// UpsertLabelEmbeddings stores the vectors of theme labels for a model.
func (d *DB) UpsertLabelEmbeddings(ctx context.Context, ownerID, modelID int, labels []string, vecs [][]float32) error {
	if len(labels) != len(vecs) {
		return fmt.Errorf("%d labels, %d vectors", len(labels), len(vecs))
	}
	texts := make([]string, len(vecs))
	for i, v := range vecs {
		texts[i] = VecText(v)
	}
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO label_embeddings (owner_id, model_id, label, embedding)
		SELECT $4, $1, u.l, u.v::public.halfvec FROM unnest($2::text[], $3::text[]) AS u(l, v)
		ON CONFLICT (owner_id, model_id, label) DO UPDATE SET embedding = EXCLUDED.embedding`, modelID, labels, texts, ownerID)
	return err
}

// LabelEmbeddings returns the stored vectors of the labels (missing ones are
// absent from the map).
func (d *DB) LabelEmbeddings(ctx context.Context, ownerID, modelID int, labels []string) (map[string][]float32, error) {
	rows, err := d.Pool.Query(ctx, `SELECT label, embedding::real[] FROM label_embeddings WHERE owner_id = $3 AND model_id = $1 AND label = ANY($2)`, modelID, labels, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]float32{}
	for rows.Next() {
		var l string
		var v []float32
		if err := rows.Scan(&l, &v); err != nil {
			return nil, err
		}
		out[l] = v
	}
	return out, rows.Err()
}
