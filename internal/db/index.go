package db

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Queue statuses (see migration 00005).
const (
	QueuePending        = "pending"
	QueueAwaitingSource = "awaiting_source"
	QueueStaging        = "staging"
	QueueStaged         = "staged"
	QueueProcessing     = "processing"
	QueueDone           = "done"
	QueueFailed         = "failed"
	QueueSkipped        = "skipped"
)

// Reasons of a skipped row.
const (
	SkipNoProcessor = "no_processor"
	SkipNoPath      = "no_path"
	SkipPolicy      = "policy"
)

// Source strategies.
const (
	StrategyLocal  = 1
	StrategyRemote = 2
)

// Steps of the errors table.
const (
	StepAcquire = 1
	StepProcess = 2
	StepPersist = 3
	StepVerify  = 4
)

// ContentPolicy is what content indexation leaves alone.
type ContentPolicy struct {
	// SkipProjects ignores the files that are inside a detected project, and
	// those in a dependency directory (vendor, node_modules…), which holds other
	// people's code whether or not a project encloses it.
	SkipProjects bool
	// SkipPaths are folder prefixes (SkipSources[i] is the source code, "" for
	// any) whose files are ignored, e.g. the Immich-managed Photos tree.
	SkipSources  []string
	SkipPrefixes []string
}

// foldersFresh is the condition on sources s: the folders are up to date with the
// index, so whether a file is inside a project is known.
const foldersFresh = `(s.folders_built_at IS NOT NULL AND s.index_generation = s.folders_generation)`

// sourceCond is the part of a claim's condition that depends on the source alone,
// for the sources that can be claimed from right now. A claim looks at no queue row
// when no source satisfies it (typically: the folders of the only source are being
// rebuilt), instead of finding every row's paths unusable one after the other.
func (p ContentPolicy) sourceCond(base string) string {
	if p.SkipProjects {
		return base + " AND " + foldersFresh
	}
	return base
}

// pathCond is the SQL condition for "this live path of the blob may be indexed",
// on file_paths fp and sources s. With fresh, a claim also requires the folders
// of the source to be up to date: whether a file is inside a project is only
// known once they are, and a blob must not be pulled in the meantime.
func (p ContentPolicy) pathCond(a *sqlArgs, fresh bool) string {
	return p.pathCondAs(a, fresh, "fp", "s")
}

// pathCondAs is pathCond for a path and a source known under other aliases.
func (p ContentPolicy) pathCondAs(a *sqlArgs, fresh bool, fp, s string) string {
	conds := []string{fp + ".deleted_at IS NULL"}
	if p.SkipProjects && fresh {
		conds = append(conds, strings.ReplaceAll(foldersFresh, "s.", s+"."))
	}
	if p.SkipProjects {
		conds = append(conds, fmt.Sprintf(`NOT EXISTS (SELECT 1 FROM folders f WHERE f.source_id = %[1]s.source_id AND f.path = %[1]s.folder AND (f.project_role IS NOT NULL OR f.dependency_dir IS NOT NULL))`, fp))
	}
	if len(p.SkipPrefixes) > 0 {
		conds = append(conds, fmt.Sprintf(`NOT EXISTS (SELECT 1 FROM unnest(%s::text[], %s::text[]) AS sk(code, pfx)
			WHERE (sk.code = '' OR sk.code = %s.code) AND (%[4]s.folder = sk.pfx OR left(%[4]s.folder, length(sk.pfx) + 1) = sk.pfx || '/'))`,
			a.add(p.SkipSources), a.add(p.SkipPrefixes), s, fp))
	}
	return strings.Join(conds, " AND ")
}

// Claim is a queue row a worker (or a sync session) has leased.
type Claim struct {
	ClaimID  string
	StageID  string
	BlobID   int
	Blake3   string
	Mime     string
	Size     int64
	Attempts int
	Priority int
	// PreviewOnly: the row exists to make previews; the processors are not run.
	PreviewOnly bool
	// The path through which the blob is reached.
	SourceID   int
	SourceCode string
	Strategy   int
	SourcePath string
	Folder     string
	Filename   string
	Mtime      int64
}

const claimReturning = `
	RETURNING q.claim_id, coalesce(c.stage_id, ''), q.blob_id, q.attempts, q.priority, q.preview_only, b.blake3, coalesce(b.mime_type, ''), b.size,
	          coalesce(c.source_id, 0), coalesce(c.code, ''), coalesce(c.strategy, 0), coalesce(c.spath, ''),
	          coalesce(c.folder, ''), coalesce(c.filename, ''), coalesce(c.mtime, 0)`

func scanClaim(row pgx.Row) (*Claim, error) {
	var c Claim
	err := row.Scan(&c.ClaimID, &c.StageID, &c.BlobID, &c.Attempts, &c.Priority, &c.PreviewOnly, &c.Blake3, &c.Mime, &c.Size,
		&c.SourceID, &c.SourceCode, &c.Strategy, &c.SourcePath, &c.Folder, &c.Filename, &c.Mtime)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

// Routes of a queue row (migration 00090): a hint of where a claim finds its
// paths, kept by PolicySweep and by the triggers that see a path change. Every
// claim still checks the exact eligibility of the paths it reaches.
const (
	RouteRemote       = -1 // indexable only through a source the server pulls from
	RouteUnclassified = 0  // not looked at yet, or a path changed since
	RouteLocal        = 1  // has an indexable path on a local source
	RouteNone         = 9  // nothing indexable: the row is skipped
)

// reach says which sources a claim may go through right now.
type reach struct {
	cond string
	args []any
}

// claim leases the best queue row satisfying qCond, reached through a live
// path satisfying pathCond. Order: priority, then smaller first, then oldest:
// the order of the partial index the qCond selects (index_queue_claim_*_idx), so
// the scan stops at the first row that can be claimed.
func (d *DB) claim(ctx context.Context, a *sqlArgs, qCond, pathCond, newStatus, instance string, via reach) (*Claim, error) {
	var usable bool
	if err := d.Pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM sources s WHERE "+via.cond+")", via.args...).Scan(&usable); err != nil || !usable {
		return nil, err
	}
	status, inst := a.add(newStatus), a.add(instance)
	sql := fmt.Sprintf(`
		WITH c AS (
		  SELECT q.blob_id, q.claim_id AS stage_id, p.source_id, p.code, p.strategy, p.spath, p.folder, p.filename, p.mtime
		    FROM index_queue q
		    JOIN LATERAL (
		      SELECT fp.source_id, s.code, s.strategy, s.path AS spath, fp.folder, fp.filename, fp.mtime
		        FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		       WHERE fp.blob_id = q.blob_id AND %s
		       ORDER BY fp.id LIMIT 1) p ON true
		   WHERE %s
		   ORDER BY q.priority, q.size, q.created_at, q.blob_id
		     FOR UPDATE OF q SKIP LOCKED
		   LIMIT 1)
		UPDATE index_queue q SET status = %s, locked_by = %s, claim_id = %s, locked_at = now(), updated_at = now()
		  FROM c JOIN blobs b ON b.id = c.blob_id
		 WHERE q.blob_id = c.blob_id %s`, pathCond, qCond, status, inst, a.add(rand.Text()), claimReturning)
	return scanClaim(d.Pool.QueryRow(ctx, sql, a.vals...))
}

// ClaimLocal leases a pending blob reachable through a local source: the
// worker reads it from disk.
func (d *DB) ClaimLocal(ctx context.Context, instance string, pol ContentPolicy) (*Claim, error) {
	var a sqlArgs
	pathCond := "s.strategy = 1 AND s.path IS NOT NULL AND " + pol.pathCond(&a, true)
	via := reach{cond: pol.sourceCond("s.strategy = 1 AND s.path IS NOT NULL")}
	return d.claim(ctx, &a, "q.status = 'pending' AND q.route >= 0 AND q.available_after <= now()", pathCond, QueueProcessing, instance, via)
}

// ClaimPull leases a blob to pull from one of the given remote sources, for a
// sync session: pending or awaiting a source, not larger than maxSize, and with
// no eligible local path (a usable local copy is read from disk, not pulled).
func (d *DB) ClaimPull(ctx context.Context, instance string, sourceIDs []int, pol ContentPolicy, maxSize int64) (*Claim, error) {
	var a sqlArgs
	ids := a.add(sourceIDs)
	pathCond := "s.strategy = 2 AND fp.source_id = ANY(" + ids + ") AND " + pol.pathCond(&a, true)
	// The local copy is looked for through the row's paths, after the queue order has picked the row: the
	// condition is part of the path lookup, so that no plan evaluates it for the whole queue first.
	pathCond += fmt.Sprintf(` AND NOT EXISTS (SELECT 1 FROM file_paths lp JOIN sources ls ON ls.id = lp.source_id
		                 WHERE lp.blob_id = q.blob_id AND ls.strategy = 1 AND ls.path IS NOT NULL AND %s)`,
		pol.pathCondAs(&a, true, "lp", "ls"))
	qCond := fmt.Sprintf(`q.status IN ('pending', 'awaiting_source') AND q.route <= 0 AND q.available_after <= now() AND q.size <= %s`, a.add(maxSize))
	via := reach{cond: pol.sourceCond("s.strategy = 2 AND s.id = ANY($1)"), args: []any{sourceIDs}}
	return d.claim(ctx, &a, qCond, pathCond, QueueStaging, instance, via)
}

// ClaimStaged leases a blob whose bytes are staged, for the processors.
func (d *DB) ClaimStaged(ctx context.Context, instance string) (*Claim, error) {
	sql := `
		WITH c AS (
		  SELECT q.blob_id, q.claim_id AS stage_id, p.source_id, p.code, p.strategy, p.spath, p.folder, p.filename, p.mtime
		    FROM index_queue q
		    LEFT JOIN LATERAL (
		      SELECT fp.source_id, s.code, s.strategy, s.path AS spath, fp.folder, fp.filename, fp.mtime
		        FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		       WHERE fp.blob_id = q.blob_id AND fp.deleted_at IS NULL
		       ORDER BY fp.id LIMIT 1) p ON true
		   WHERE q.status = 'staged'
		   ORDER BY q.priority, q.created_at
		     FOR UPDATE OF q SKIP LOCKED
		   LIMIT 1)
		UPDATE index_queue q SET status = 'processing', locked_by = $1, claim_id = $2, locked_at = now(), updated_at = now()
		  FROM c JOIN blobs b ON b.id = c.blob_id
		 WHERE q.blob_id = c.blob_id ` + claimReturning
	return scanClaim(d.Pool.QueryRow(ctx, sql, instance, rand.Text()))
}

// FilenameOf returns the file name of any live path of the blob ("" if none).
func (d *DB) FilenameOf(ctx context.Context, blobID int) (string, error) {
	var name string
	err := d.Pool.QueryRow(ctx, `SELECT filename FROM file_paths WHERE blob_id = $1 AND deleted_at IS NULL ORDER BY id LIMIT 1`, blobID).Scan(&name)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return name, err
}

// ErrLostClaim means a competing claim or reset invalidated this worker.
var ErrLostClaim = errors.New("worker no longer owns this claim")

func (d *DB) settleClaim(ctx context.Context, c *Claim, change string, args ...any) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE index_queue SET locked_by = NULL, locked_at = NULL, updated_at = now(), `+change+`
	 WHERE blob_id = $1 AND claim_id = $2 AND status IN ('processing','staging')`, append([]any{c.BlobID, c.ClaimID}, args...)...)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrLostClaim
	}
	return err
}

// MarkStaged preserves the upload key for the next processing claim.
func (d *DB) MarkStaged(ctx context.Context, c *Claim) error {
	return d.settleClaim(ctx, c, `status = 'staged', last_error = NULL, error_class = NULL`)
}

func (d *DB) MarkDone(ctx context.Context, c *Claim) error {
	return d.settleClaim(ctx, c, `status='done',last_error = NULL,error_class = NULL,preview_only=false`)
}

func (d *DB) MarkSkipped(ctx context.Context, c *Claim, reason string) error {
	return d.settleClaim(ctx, c, `status='skipped',reason=$3,preview_only=false`, reason)
}

// MarkFailed fails the row at once, with the class of the failure (a Class constant). attempts is not charged: the
// failure is final at the first try (a processor failed on these bytes; a path was refused), not a retry that ran out.
func (d *DB) MarkFailed(ctx context.Context, c *Claim, class, msg string) error {
	return d.settleClaim(ctx, c, `status='failed',last_error=$3,error_class=$4,preview_only=false`, msg, class)
}

// Retry puts a row back to pending after a delay, or fails it once it has used its attempts.
func (d *DB) Retry(ctx context.Context, c *Claim, delay time.Duration, maxAttempts int, class, msg string) (bool, error) {
	var status string
	err := d.Pool.QueryRow(ctx, `UPDATE index_queue SET attempts = attempts + 1, last_error = $3, error_class = $6, locked_by = NULL, locked_at = NULL, updated_at = now(),
		available_after = now() + make_interval(secs => $2),
		status = CASE WHEN attempts + 1 >= $4 THEN 'failed' ELSE 'pending' END
		WHERE blob_id = $1 AND claim_id = $5 AND status IN ('processing','staging') RETURNING status`, c.BlobID, delay.Seconds(), msg, maxAttempts, c.ClaimID, class).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrLostClaim
	}
	return status == QueueFailed, err
}

func (d *DB) AwaitSource(ctx context.Context, c *Claim, msg string) error {
	return d.settleClaim(ctx, c, `status='awaiting_source', last_error=$3`, msg)
}

// DeferClaim yields capacity to another worker without charging a retry.
func (d *DB) DeferClaim(ctx context.Context, c *Claim, delay time.Duration) error {
	return d.settleClaim(ctx, c, `status='pending',available_after=now()+make_interval(secs => $3)`, delay.Seconds())
}

// WakeAwaiting makes the rows awaiting a source pending again, for the blobs
// held by these sources: called when a client of those sources connects.
func (d *DB) WakeAwaiting(ctx context.Context, sourceIDs []int) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE index_queue q SET status = 'pending', available_after = now(), updated_at = now()
		 WHERE q.status = 'awaiting_source'
		   AND EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = q.blob_id AND fp.deleted_at IS NULL AND fp.source_id = ANY($1))`, sourceIDs)
	return tag.RowsAffected(), err
}

// Touch renews a lease.
func (d *DB) Touch(ctx context.Context, c *Claim) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE index_queue SET locked_at = now() WHERE blob_id = $1 AND claim_id = $2 AND status IN ('processing','staging')`, c.BlobID, c.ClaimID)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrLostClaim
	}
	return err
}

// ReclaimStale puts back to pending the rows whose lease is older than lease
// (a worker that died mid-job), counting the attempt; rows out of attempts
// fail. Staged rows are not leased and not touched.
func (d *DB) ReclaimStale(ctx context.Context, lease time.Duration, maxAttempts int) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE index_queue SET attempts = attempts + 1, locked_by = NULL, locked_at = NULL, updated_at = now(),
		       last_error = 'lease expired (the worker died or hung)', error_class = 'lease_expired',
		       status = CASE WHEN attempts + 1 >= $2 THEN 'failed' ELSE 'pending' END
		 WHERE status IN ('staging', 'processing') AND locked_at < now() - make_interval(secs => $1)`, lease.Seconds(), maxAttempts)
	return tag.RowsAffected(), err
}

// ResetInFlight runs at startup, once the staging directory has been emptied:
// everything that was being pulled, was staged or was running starts over. A
// row that was processing counts an attempt: a blob that crashes the server
// must not do it forever.
func (d *DB) ResetInFlight(ctx context.Context, maxAttempts int) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE index_queue SET locked_by = NULL, locked_at = NULL, updated_at = now(),
		       attempts = attempts + (status = 'processing')::int,
		       last_error = CASE WHEN status = 'processing' THEN 'interrupted by a restart' ELSE last_error END,
		       error_class = CASE WHEN status = 'processing' THEN 'interrupted' ELSE error_class END,
		       status = CASE WHEN status = 'processing' AND attempts + 1 >= $1 THEN 'failed' ELSE 'pending' END
		 WHERE status IN ('staging', 'staged', 'processing')`, maxAttempts)
	return tag.RowsAffected(), err
}

// sweepChunk is how many queue rows one statement of the sweep classifies.
const sweepChunk = 20000

// inSweepScope is the queue rows the content policy decides about: waiting ones,
// and those skipped by the policy itself (not for lack of a processor).
const inSweepScope = `(q.status IN ('pending', 'awaiting_source') OR (q.status = 'skipped' AND q.reason IN ('policy', 'no_path')))`

// fingerprint identifies the policy in the state PolicySweep records.
func (p ContentPolicy) fingerprint() string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%t\x00%q\x00%q", p.SkipProjects, p.SkipSources, p.SkipPrefixes)
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// PolicySweep applies the content policy to the queue and records where each row
// is reached (index_queue.route): pending and awaiting rows with no indexable path
// are skipped (no_path when every path is deleted, policy when what remains is in
// a project or a skipped subtree), skipped rows that regained an indexable path are
// pending again, and the others learn whether a local source or only a remote one
// reaches them, which is what the claims read instead of looking at every row.
//
// Only the rows whose paths or folders changed since they were classified are looked
// at (the triggers of migration 00090 reset them: a path that appears, moves or goes,
// a folder that becomes or stops being a project or a dependency directory), unless the
// policy or the configuration of a source (strategy, path, retirement) changed:
// then every row is classified again.
func (d *DB) PolicySweep(ctx context.Context, pol ContentPolicy) (skipped, revived int64, err error) {
	var stamp, stored string
	if err := d.Pool.QueryRow(ctx, `
		SELECT md5($1::text || coalesce((SELECT string_agg(id::text || ':' || strategy::text || ':' || coalesce(path, '') || ':' ||
		                                         (retired_at IS NOT NULL)::text, ',' ORDER BY id) FROM sources), ''))`,
		pol.fingerprint()).Scan(&stamp); err != nil {
		return 0, 0, err
	}
	if err := d.Pool.QueryRow(ctx, `SELECT stamp FROM queue_policy_state`).Scan(&stored); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, err
	}
	full := stored != stamp
	for after := 0; ; {
		n, last, s, r, err := d.classify(ctx, pol, after, full)
		if err != nil {
			return skipped, revived, err
		}
		skipped, revived = skipped+s, revived+r
		if n < sweepChunk {
			break
		}
		after = last
	}
	if full {
		_, err = d.Pool.Exec(ctx, `INSERT INTO queue_policy_state (stamp) VALUES ($1) ON CONFLICT (id) DO UPDATE SET stamp = EXCLUDED.stamp`, stamp)
	}
	return skipped, revived, err
}

// classify decides the rows of the scope with blob id above after, at most
// sweepChunk of them (all, or the ones not classified), and returns how many it
// looked at, the last blob id, and how many it skipped and revived. A row whose
// paths changed while the chunk was read keeps its invalidation: route_seq tells.
func (d *DB) classify(ctx context.Context, pol ContentPolicy, after int, all bool) (n, last int, skipped, revived int64, err error) {
	var a sqlArgs
	afterArg, limit := a.add(after), a.add(sweepChunk)
	scope := inSweepScope
	if !all {
		scope = "q.route = 0 AND " + inSweepScope
	}
	rows, err := d.Pool.Query(ctx, fmt.Sprintf(`
		WITH cand AS (
		  SELECT q.blob_id, q.status AS old_status, q.route_seq
		    FROM index_queue q WHERE q.blob_id > %s AND %s ORDER BY q.blob_id LIMIT %s),
		cls AS (
		  SELECT c.blob_id, c.old_status, c.route_seq, l.live,
		         CASE WHEN e.eligible = 0 THEN 9 WHEN e.has_local THEN 1 ELSE -1 END AS new_route,
		         CASE WHEN e.eligible = 0 THEN 'skipped' WHEN c.old_status = 'skipped' THEN 'pending' ELSE c.old_status END AS new_status
		    FROM cand c
		    CROSS JOIN LATERAL (
		      SELECT count(*) AS eligible, coalesce(bool_or(s.strategy = 1 AND s.path IS NOT NULL), false) AS has_local
		        FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		       WHERE fp.blob_id = c.blob_id AND %s) e
		    CROSS JOIN LATERAL (
		      SELECT EXISTS (SELECT 1 FROM file_paths x WHERE x.blob_id = c.blob_id AND x.deleted_at IS NULL) AS live) l),
		changed AS (
		  UPDATE index_queue q SET route = cls.new_route, status = cls.new_status,
		         reason = CASE WHEN cls.new_status = cls.old_status THEN q.reason
		                       WHEN cls.new_status = 'skipped' THEN CASE WHEN cls.live THEN 'policy' ELSE 'no_path' END END,
		         available_after = CASE WHEN cls.old_status = 'skipped' AND cls.new_status = 'pending' THEN now() ELSE q.available_after END,
		         updated_at = CASE WHEN cls.new_status <> cls.old_status THEN now() ELSE q.updated_at END
		   FROM cls
		  WHERE q.blob_id = cls.blob_id AND q.route_seq = cls.route_seq AND q.status = cls.old_status
		    AND (q.route <> cls.new_route OR q.status <> cls.new_status)
		  RETURNING cls.old_status, cls.new_status)
		SELECT (SELECT count(*) FROM cand), (SELECT coalesce(max(blob_id), 0) FROM cand),
		       count(*) FILTER (WHERE old_status <> 'skipped' AND new_status = 'skipped'),
		       count(*) FILTER (WHERE old_status = 'skipped' AND new_status = 'pending')
		  FROM changed`, afterArg, scope, limit, pol.pathCond(&a, false)), a.vals...)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	defer rows.Close()
	if rows.Next() {
		err = rows.Scan(&n, &last, &skipped, &revived)
	}
	if err == nil {
		err = rows.Err()
	}
	return n, last, skipped, revived, err
}

// EnqueueBlob adds a blob to the queue. An existing row is left alone: the
// content of a blob never changes, so a blob already queued or done is not
// queued again.
func (d *DB) EnqueueBlob(ctx context.Context, blobID, priority int, status, reason string, previewOnly bool) error {
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO index_queue (blob_id, status, priority, reason, preview_only) VALUES ($1, $2, $3, nullif($4, ''), $5)
		ON CONFLICT (blob_id) DO NOTHING`, blobID, status, priority, reason, previewOnly)
	return err
}

// EnqueuePreview asks for the previews of a blob to be made the next time its bytes can be read: a row that is
// finished goes back to pending as a preview-only row (the extraction is not run again), a blob with no row
// gets one, a row in progress is left alone. It is how a preview that does not exist yet for a file of a remote
// source gets pulled at the next session of its client.
func (d *DB) EnqueuePreview(ctx context.Context, blobID int) error {
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO index_queue (blob_id, status, priority, preview_only) VALUES ($1, 'pending', 20, true)
		ON CONFLICT (blob_id) DO UPDATE SET status = 'pending', preview_only = true, priority = least(index_queue.priority, 20),
		       extraction_attempts = CASE WHEN index_queue.status='failed' THEN index_queue.attempts END,
		       extraction_error = CASE WHEN index_queue.status='failed' THEN index_queue.last_error END,
		       attempts = 0, reason = NULL, last_error = NULL, error_class = NULL, available_after = now(), locked_by = NULL, locked_at = NULL, updated_at = now()
		 WHERE index_queue.status IN ('done', 'skipped', 'failed')`, blobID)
	return err
}

// PreviewCandidate is a finished blob of a type previews are made of, held by a remote source.
type PreviewCandidate struct {
	ID     int
	Blake3 string
	Mime   string
}

// PreviewCandidates pages through the blobs whose extraction is over, that have a live path in a remote source
// and a MIME type in the given patterns (exact types, or prefixes ending in "/"): the ones that may still lack
// their previews.
func (d *DB) PreviewCandidates(ctx context.Context, mimes []string, after, limit int) ([]PreviewCandidate, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT b.id, b.blake3, coalesce(b.mime_type, '')
		  FROM blobs b JOIN index_queue q ON q.blob_id = b.id
		 WHERE b.id > $1 AND q.status IN ('done', 'skipped', 'failed')
		   AND EXISTS (SELECT 1 FROM unnest($3::text[]) m WHERE b.mime_type = m OR (right(m, 1) = '/' AND left(b.mime_type, length(m)) = m))
		   AND EXISTS (SELECT 1 FROM file_paths fp JOIN sources s ON s.id = fp.source_id WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL AND s.strategy = 2)
		 ORDER BY b.id LIMIT $2`, after, limit, mimes)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PreviewCandidate
	for rows.Next() {
		var c PreviewCandidate
		if err := rows.Scan(&c.ID, &c.Blake3, &c.Mime); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// BlobRef is what the enqueuer needs to decide about a blob.
type BlobRef struct {
	ID       int
	Mime     string
	Size     int64
	Filename string
}

// UnqueuedBlobs returns up to limit blobs with an id above after that have no
// queue row (blobs recorded before content indexation existed), with the file
// name of one of their paths.
func (d *DB) UnqueuedBlobs(ctx context.Context, after, limit int) ([]BlobRef, error) {
	return d.blobRefs(ctx, `NOT EXISTS (SELECT 1 FROM index_queue q WHERE q.blob_id = b.id)`, after, limit)
}

// SkippedNoProcessor returns blobs skipped for lack of a matching processor,
// to be matched again against a changed configuration.
func (d *DB) SkippedNoProcessor(ctx context.Context, after, limit int) ([]BlobRef, error) {
	return d.blobRefs(ctx, `EXISTS (SELECT 1 FROM index_queue q WHERE q.blob_id = b.id AND q.status = 'skipped' AND q.reason = 'no_processor')`, after, limit)
}

func (d *DB) blobRefs(ctx context.Context, cond string, after, limit int) ([]BlobRef, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT b.id, coalesce(b.mime_type, ''), b.size,
		       coalesce((SELECT filename FROM file_paths fp WHERE fp.blob_id = b.id ORDER BY fp.deleted_at NULLS FIRST, fp.id LIMIT 1), '')
		  FROM blobs b WHERE b.id > $1 AND `+cond+` ORDER BY b.id LIMIT $2`, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BlobRef
	for rows.Next() {
		var r BlobRef
		if err := rows.Scan(&r.ID, &r.Mime, &r.Size, &r.Filename); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Requeue changes a row skipped for lack of a processor: it now has one.
func (d *DB) Requeue(ctx context.Context, blobID, priority int, previewOnly bool) error {
	_, err := d.Pool.Exec(ctx, `
		UPDATE index_queue SET status = 'pending', reason = NULL, priority = $2, preview_only = $3, attempts = 0, available_after = now(), updated_at = now()
		 WHERE blob_id = $1 AND status = 'skipped' AND reason = 'no_processor'`, blobID, priority, previewOnly)
	return err
}

// QueueCounts returns the number of rows by status.
func (d *DB) QueueCounts(ctx context.Context) (map[string]int64, error) {
	rows, err := d.Pool.Query(ctx, `SELECT status, count(*) FROM index_queue GROUP BY 1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var s string
		var n int64
		if err := rows.Scan(&s, &n); err != nil {
			return nil, err
		}
		out[s] = n
	}
	return out, rows.Err()
}

// Block is a unit of extracted text to store.
type Block struct {
	Index int
	Kind  string
	Label string
	Text  string
}

// MetaValue is a metadata value to store.
type MetaValue struct {
	Key   string
	Value string
	Num   *float64
	TS    *time.Time
}

// ProcessorResult is what one processor produced for one blob.
type ProcessorResult struct {
	Code       string
	ConfigHash string
	Status     string // ok | failed | skipped
	Duration   time.Duration
	Blocks     []Block
	Metadata   []MetaValue
}

// StoreResult records externally supplied results (e.g. client probes).
func (d *DB) StoreResult(ctx context.Context, blobID int, r ProcessorResult) error {
	return d.storeResult(ctx, blobID, "", r)
}

// StoreClaimResult checks the specific worker lease before any derived writes.
func (d *DB) StoreClaimResult(ctx context.Context, c *Claim, r ProcessorResult) error {
	if c.ClaimID == "" {
		return ErrLostClaim
	}
	return d.storeResult(ctx, c.BlobID, c.ClaimID, r)
}

func (d *DB) storeResult(ctx context.Context, blobID int, claimID string, r ProcessorResult) error {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if claimID != "" {
		var owned bool
		err := tx.QueryRow(ctx, `SELECT true FROM index_queue WHERE blob_id=$1 AND claim_id=$2 AND status='processing' FOR UPDATE`, blobID, claimID).Scan(&owned)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrLostClaim
		}
		if err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `DELETE FROM blob_content WHERE blob_id = $1 AND processor_code = $2`, blobID, r.Code); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM blob_metadata WHERE blob_id = $1 AND processor_code = $2`, blobID, r.Code); err != nil {
		return err
	}
	batch := &pgx.Batch{}
	for _, b := range r.Blocks {
		batch.Queue(`INSERT INTO blob_content (blob_id, processor_code, block_index, block_kind, block_label, content, char_count)
			VALUES ($1, $2, $3, $4, nullif($5, ''), $6, char_length($6))`, blobID, r.Code, b.Index, b.Kind, b.Label, b.Text)
	}
	for _, m := range r.Metadata {
		batch.Queue(`INSERT INTO blob_metadata (blob_id, processor_code, code, value, value_num, value_ts)
			VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (blob_id, processor_code, code) DO UPDATE
			SET value = EXCLUDED.value, value_num = EXCLUDED.value_num, value_ts = EXCLUDED.value_ts`,
			blobID, r.Code, m.Key, m.Value, m.Num, m.TS)
	}
	if batch.Len() > 0 {
		br := tx.SendBatch(ctx, batch)
		for range batch.Len() {
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				return err
			}
		}
		if err := br.Close(); err != nil {
			return err
		}
	}
	// New text to embed: queue the blob for the active model (a re-run replaces
	// the vectors of what changed).
	if len(r.Blocks) > 0 {
		if _, err := tx.Exec(ctx, `
			INSERT INTO embed_queue (blob_id, model_id) SELECT $1, id FROM embedding_models WHERE active
			ON CONFLICT (blob_id) DO UPDATE SET model_id = EXCLUDED.model_id, status = 'pending', attempts = 0,
			       available_after = now(), locked_by = NULL, claim_id = NULL, locked_at = NULL, last_error = NULL, error_class = NULL, updated_at = now()`, blobID); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO processor_runs (blob_id, processor_code, config_hash, status, duration_ms)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (blob_id, processor_code) DO UPDATE
		SET config_hash = EXCLUDED.config_hash, status = EXCLUDED.status, duration_ms = EXCLUDED.duration_ms, ran_at = now()`,
		blobID, r.Code, r.ConfigHash, r.Status, int(r.Duration.Milliseconds())); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// RecordError appends to the errors table.
func (d *DB) RecordError(ctx context.Context, c *Claim, processor string, step int, msg string) error {
	if len(msg) > 8192 {
		msg = msg[:8192]
	}
	tag, err := d.Pool.Exec(ctx, `INSERT INTO errors (blob_id, processor, step, message)
		SELECT blob_id,nullif($2,''),$3,$4 FROM index_queue WHERE blob_id=$1 AND claim_id=$5 AND status IN ('processing','staging') FOR UPDATE`,
		c.BlobID, processor, step, strings.ToValidUTF8(msg, ""), c.ClaimID)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrLostClaim
	}
	return err
}

// ContentChars is the number of characters of text the given processors
// ("*": any) stored for the blob.
func (d *DB) ContentChars(ctx context.Context, blobID int, codes []string) (int, error) {
	var n int
	var err error
	if len(codes) == 1 && codes[0] == "*" {
		err = d.Pool.QueryRow(ctx, `SELECT coalesce(sum(char_count), 0)::int FROM blob_content WHERE blob_id = $1`, blobID).Scan(&n)
	} else {
		err = d.Pool.QueryRow(ctx, `SELECT coalesce(sum(char_count), 0)::int FROM blob_content WHERE blob_id = $1 AND processor_code = ANY($2)`, blobID, codes).Scan(&n)
	}
	return n, err
}

// HasMetadata reports whether the blob has metadata whose key starts with one
// of the prefixes.
func (d *DB) HasMetadata(ctx context.Context, blobID int, prefixes []string) (bool, error) {
	var ok bool
	err := d.Pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM blob_metadata m, unnest($2::text[]) p
		                WHERE m.blob_id = $1 AND left(m.code, length(p)) = p)`, blobID, prefixes).Scan(&ok)
	return ok, err
}

// StaleProcessors counts, per processor, the blobs whose results were computed
// with another configuration than the current one.
func (d *DB) StaleProcessors(ctx context.Context, hashes map[string]string) (map[string]int64, error) {
	codes, hs := make([]string, 0, len(hashes)), make([]string, 0, len(hashes))
	for c, h := range hashes {
		codes, hs = append(codes, c), append(hs, h)
	}
	rows, err := d.Pool.Query(ctx, `
		SELECT r.processor_code, count(*) FROM processor_runs r
		  JOIN unnest($1::text[], $2::text[]) AS cur(code, hash) ON cur.code = r.processor_code
		 WHERE r.config_hash <> cur.hash GROUP BY 1`, codes, hs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var c string
		var n int64
		if err := rows.Scan(&c, &n); err != nil {
			return nil, err
		}
		out[c] = n
	}
	return out, rows.Err()
}

// Reindex puts back to pending the blobs that ran a processor, so that every
// processor runs again on them (the processor's own results are replaced).
// onlyStale restricts it to the blobs whose run used another configuration
// than hash. With dryRun it only counts. This is explicit and never
// automatic: for remote sources it means pulling every matching blob again.
func (d *DB) Reindex(ctx context.Context, code, hash string, onlyStale, dryRun bool) (int64, error) {
	cond := `r.processor_code = $1`
	args := []any{code}
	if onlyStale {
		cond += ` AND r.config_hash <> $2`
		args = append(args, hash)
	}
	if dryRun {
		var n int64
		err := d.Pool.QueryRow(ctx, `SELECT count(DISTINCT r.blob_id) FROM processor_runs r WHERE `+cond, args...).Scan(&n)
		return n, err
	}
	tag, err := d.Pool.Exec(ctx, `
		UPDATE index_queue q SET status = 'pending', attempts = 0, reason = NULL, last_error = NULL, error_class = NULL,
		       available_after = now(), locked_by = NULL, locked_at = NULL, updated_at = now()
		 WHERE q.status IN ('done', 'failed', 'skipped')
		   AND q.blob_id IN (SELECT r.blob_id FROM processor_runs r WHERE `+cond+`)`, args...)
	return tag.RowsAffected(), err
}

// Release gives a row back to pending, untouched (no attempt counted): the
// worker or session holding it was interrupted, not the blob at fault.
func (d *DB) Release(ctx context.Context, c *Claim) error {
	return d.DeferClaim(ctx, c, 0)
}

// WakeLocalAwaiting makes pending again the rows awaiting a source whose
// blob has a path on a local source and that were parked more than olderThan
// ago: a disk that was not mounted may be now.
func (d *DB) WakeLocalAwaiting(ctx context.Context, olderThan time.Duration) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE index_queue q SET status = 'pending', available_after = now(), updated_at = now()
		 WHERE q.status = 'awaiting_source' AND q.updated_at < now() - make_interval(secs => $1)
		   AND EXISTS (SELECT 1 FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		                WHERE fp.blob_id = q.blob_id AND fp.deleted_at IS NULL AND s.strategy = 1)`, olderThan.Seconds())
	return tag.RowsAffected(), err
}

// RecordRun records that a processor ran (or was skipped, or failed) without
// touching what it stored before.
func (d *DB) RecordRun(ctx context.Context, c *Claim, code, hash, status string, dur time.Duration) error {
	tag, err := d.Pool.Exec(ctx, `
		INSERT INTO processor_runs (blob_id, processor_code, config_hash, status, duration_ms)
		SELECT blob_id,$2,$3,$4,$5 FROM index_queue WHERE blob_id=$1 AND claim_id=$6 AND status='processing' FOR UPDATE
		ON CONFLICT (blob_id, processor_code) DO UPDATE
		SET config_hash = EXCLUDED.config_hash, status = EXCLUDED.status, duration_ms = EXCLUDED.duration_ms, ran_at = now()`,
		c.BlobID, code, hash, status, int(dur.Milliseconds()), c.ClaimID)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrLostClaim
	}
	return err
}

// SourceStrategies returns the strategy of each of the sources.
// LocalSourceRoot is the root directory of a source the server reads from its
// own disk; ok is false for any other source (remote, retired, unknown).
func (d *DB) LocalSourceRoot(ctx context.Context, id int) (root string, ok bool, err error) {
	var p *string
	err = d.Pool.QueryRow(ctx, `SELECT path FROM sources WHERE id = $1 AND strategy = $2 AND retired_at IS NULL`, id, StrategyLocal).Scan(&p)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && (p == nil || *p == "")) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return *p, true, nil
}

func (d *DB) SourceStrategies(ctx context.Context, ids []int) (map[int]int, error) {
	rows, err := d.Pool.Query(ctx, `SELECT id, strategy FROM sources WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int]int{}
	for rows.Next() {
		var id, strategy int
		if err := rows.Scan(&id, &strategy); err != nil {
			return nil, err
		}
		out[id] = strategy
	}
	return out, rows.Err()
}
