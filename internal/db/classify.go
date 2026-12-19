package db

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/VincentChalnot/cafi/internal/authz"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Decision kinds and sources (see migration 00007).
const (
	KindProject  = "project"
	KindBlock    = "thematic_block"
	KindMixed    = "mixed"
	KindFile     = "file"
	KindUnknown  = "unknown"
	SrcMarker    = "marker"
	SrcLLM       = "llm"
	SrcHuman     = "human"
	NodeFolder   = "folder"
	NodeFileNode = "file"
)

// Decision is a row of decisions.
type Decision struct {
	ID             int64
	SourceID       int
	NodeType       string
	Path           string
	Kind           string
	Theme          string
	Confidence     float64
	Reasons        []string
	Source         string
	NeedsReview    bool
	PromptVersion  string
	Model          string
	InputHash      string
	SummaryVersion int
	Note           string
	CreatedAt      time.Time
	// DecidedBy is the author of a human decision (nil for markers and models);
	// BatchID groups the decisions of one bulk action.
	DecidedBy *int
	BatchID   *int64
}

const decisionColumns = `id, source_id, node_type, path, kind, theme, confidence::float8, reasons, source, needs_review, prompt_version, model, input_hash, summary_version, note, created_at, decided_by, batch_id`

func scanDecision(row pgx.Row) (*Decision, error) {
	var d Decision
	var reasons []byte
	if err := row.Scan(&d.ID, &d.SourceID, &d.NodeType, &d.Path, &d.Kind, &d.Theme, &d.Confidence, &reasons, &d.Source, &d.NeedsReview,
		&d.PromptVersion, &d.Model, &d.InputHash, &d.SummaryVersion, &d.Note, &d.CreatedAt, &d.DecidedBy, &d.BatchID); err != nil {
		return nil, err
	}
	_ = json.Unmarshal(reasons, &d.Reasons)
	return &d, nil
}

// InsertDecision appends a decision. A non-human verdict with the same node,
// source, prompt, model and input already on record is not added again (the
// work is idempotent): inserted is false and the existing id is returned. A
// "to review" mark (kind unknown) is not a verdict and never conflicts.
func (d Queries) InsertDecision(ctx context.Context, x Decision) (id int64, inserted bool, err error) {
	reasons, _ := json.Marshal(nonNilStrings(x.Reasons))
	err = d.Conn.QueryRow(ctx, `
		INSERT INTO decisions (source_id, node_type, path, kind, theme, confidence, reasons, source, needs_review, prompt_version, model, input_hash, summary_version, note, decided_by, batch_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
		ON CONFLICT (source_id, node_type, path, source, prompt_version, model, input_hash) WHERE source <> 'human' AND kind <> 'unknown' DO NOTHING
		RETURNING id`, x.SourceID, x.NodeType, x.Path, x.Kind, x.Theme, x.Confidence, reasons, x.Source, x.NeedsReview,
		x.PromptVersion, x.Model, x.InputHash, x.SummaryVersion, x.Note, x.DecidedBy, x.BatchID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		err = d.Conn.QueryRow(ctx, `SELECT id FROM decisions WHERE source_id = $1 AND node_type = $2 AND path = $3 AND source = $4
			AND prompt_version = $5 AND model = $6 AND input_hash = $7 AND kind <> 'unknown'`, x.SourceID, x.NodeType, x.Path, x.Source, x.PromptVersion, x.Model, x.InputHash).Scan(&id)
		return id, false, err
	}
	return id, err == nil, err
}

func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// CurrentDecision returns the effective decision of a node (nil if none): a
// human one beats anything, otherwise the latest.
func (d Queries) CurrentDecision(ctx context.Context, sourceID int, nodeType, path string) (*Decision, error) {
	x, err := scanDecision(d.Conn.QueryRow(ctx, `SELECT `+decisionColumns+` FROM current_decisions WHERE source_id = $1 AND node_type = $2 AND path = $3`, sourceID, nodeType, path))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return x, err
}

// LLMDecisionFor returns the model decision of a node made with exactly this
// prompt, model and input (nil if none): asking again would give the same
// answer, so the work is skipped. A decision that was only a "to review" mark
// (kind unknown) does not count: it is worth trying again.
func (d *DB) LLMDecisionFor(ctx context.Context, sourceID int, nodeType, path, promptVersion, model, inputHash string) (*Decision, error) {
	x, err := scanDecision(d.Pool.QueryRow(ctx, `SELECT `+decisionColumns+` FROM decisions WHERE source_id = $1 AND node_type = $2 AND path = $3 AND source = 'llm'
		AND prompt_version = $4 AND model = $5 AND input_hash = $6 AND kind <> 'unknown'`, sourceID, nodeType, path, promptVersion, model, inputHash))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return x, err
}

// ChildDecisions returns the effective decisions of the direct sub-folders of a
// folder (those that have been decided), by path.
func (d *DB) ChildDecisions(ctx context.Context, f *Folder, limit int) ([]Decision, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT `+prefixed("c", decisionColumns)+` FROM folders ch JOIN current_decisions c
		    ON c.source_id = ch.source_id AND c.node_type = 'folder' AND c.path = ch.path
		 WHERE ch.parent_id = $1 AND (ch.project_role IS NULL OR ch.project_role = 'root') AND ch.dependency_dir IS NULL
		 ORDER BY ch.file_count DESC, ch.path COLLATE "C" LIMIT $2`, f.ID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Decision
	for rows.Next() {
		x, err := scanDecision(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *x)
	}
	return out, rows.Err()
}

func prefixed(alias, cols string) string {
	parts := strings.Split(cols, ",")
	for i, p := range parts {
		parts[i] = alias + "." + strings.TrimSpace(p)
	}
	return strings.Join(parts, ", ")
}

// FolderOf returns a folder by source and path.
func (d *DB) FolderOf(ctx context.Context, sourceID int, path string) (*Folder, error) {
	f, err := scanFolder(d.Pool.QueryRow(ctx, `SELECT `+folderColumns+` `+folderFrom+` WHERE f.source_id = $1 AND f.path = $2 AND s.retired_at IS NULL`, sourceID, path))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return f, err
}

// DependencyUse is what the dependency directories of one name hold below a
// folder: how many there are and the figures of their files, nothing else.
type DependencyUse struct {
	Name  string
	Dirs  int
	Files int64
	Size  int64
	Mimes map[string]int64
}

// DependencyUses returns, by name, the outermost dependency directories
// (vendor, node_modules…) strictly below a folder, with the number and the
// size of the files in them. A summary mentions them by name and count only.
// It reads the whole owner's inventory: for the model, never for a caller.
func (d *DB) DependencyUses(ctx context.Context, f *Folder) ([]DependencyUse, error) {
	return d.dependencyUses(ctx, nil, f)
}

// VisibleDependencyUses is DependencyUses as the scope sees it: a dependency
// directory the scope hides is absent, and the hidden subtrees inside a visible
// one are taken off its figures, so the result subtracts cleanly from the folder
// figures the scope already sees.
func (d *DB) VisibleDependencyUses(ctx context.Context, sc authz.Scope, f *Folder) ([]DependencyUse, error) {
	return d.dependencyUses(ctx, &sc, f)
}

func (d *DB) dependencyUses(ctx context.Context, sc *authz.Scope, f *Folder) ([]DependencyUse, error) {
	a := sqlArgs{}
	where := ""
	if sc != nil {
		where = " AND " + sc.Cond(authz.Browse, a.add, "ch.source_id", "ch.path")
	}
	rows, err := d.Pool.Query(ctx, `
		SELECT ch.id, ch.source_id, ch.path, ch.dependency_dir, ch.file_count, ch.total_size, ch.mime_counts
		  FROM folders ch
		 WHERE ch.source_id = `+a.add(f.SourceID)+` AND ch.dependency_dir IS NOT NULL
		   AND (`+a.add(f.Path)+` = '' OR left(ch.path, length(`+a.add(f.Path)+`) + 1) = `+a.add(f.Path)+` || '/')
		   AND NOT EXISTS (SELECT 1 FROM folders p WHERE p.id = ch.parent_id AND p.dependency_dir IS NOT NULL)`+where, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var deps []Folder
	var names []string
	for rows.Next() {
		var dep Folder
		var name string
		if err := rows.Scan(&dep.ID, &dep.SourceID, &dep.Path, &name, &dep.FileCount, &dep.TotalSize, &dep.MimeCounts); err != nil {
			return nil, err
		}
		deps = append(deps, dep)
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	if sc != nil {
		if err := d.adjustFolders(ctx, *sc, deps); err != nil {
			return nil, err
		}
	}
	by := map[string]*DependencyUse{}
	var order []string
	for i, dep := range deps {
		u := by[names[i]]
		if u == nil {
			u = &DependencyUse{Name: names[i], Mimes: map[string]int64{}}
			by[names[i]] = u
			order = append(order, names[i])
		}
		u.Dirs++
		u.Files += dep.FileCount
		u.Size += dep.TotalSize
		for m, n := range dep.MimeCounts {
			u.Mimes[m] += n
		}
	}
	sort.Strings(order)
	out := make([]DependencyUse, 0, len(order))
	for _, n := range order {
		out = append(out, *by[n])
	}
	return out, nil
}

// Excerpt is the beginning of the extracted text of a file.
type Excerpt struct {
	Filename string
	Text     string
}

// FolderExcerpts returns short excerpts of the extracted text of up to n files
// directly in the folder: one per extension, the files with the most text
// first, each cut to chars characters with whitespace collapsed.
func (d *DB) FolderExcerpts(ctx context.Context, f *Folder, n, chars int) ([]Excerpt, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT filename, left(regexp_replace(content, '\s+', ' ', 'g'), $4) FROM (
		  SELECT DISTINCT ON (lower(substring(fp.filename from '\.[^.]*$')))
		         fp.filename, c.content, c.char_count
		    FROM file_paths fp JOIN blob_content c ON c.blob_id = fp.blob_id
		   WHERE fp.source_id = $1 AND fp.folder = $2 AND fp.deleted_at IS NULL AND c.char_count >= 40
		   ORDER BY lower(substring(fp.filename from '\.[^.]*$')), c.char_count DESC, fp.filename COLLATE "C", c.processor_code, c.block_index) best
		 ORDER BY char_count DESC, filename COLLATE "C" LIMIT $3`, f.SourceID, f.Path, n, chars)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Excerpt
	for rows.Next() {
		var e Excerpt
		if err := rows.Scan(&e.Filename, &e.Text); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// SampleFile is a file name with what the sampler needs.
type SampleFile struct {
	Filename string
	Size     int64
	Mime     string
	Mtime    int64
}

// FolderFileList returns every file directly in a folder (name, size, MIME,
// mtime), by name: the input of the summary's sampler.
func (d *DB) FolderFileList(ctx context.Context, f *Folder, limit int) ([]SampleFile, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT fp.filename, b.size, coalesce(b.mime_type, ''), fp.mtime
		  FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id
		 WHERE fp.source_id = $1 AND fp.folder = $2 AND fp.deleted_at IS NULL
		 ORDER BY fp.filename COLLATE "C", fp.id LIMIT $3`, f.SourceID, f.Path, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SampleFile
	for rows.Next() {
		var s SampleFile
		if err := rows.Scan(&s.Filename, &s.Size, &s.Mime, &s.Mtime); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// FileExcerpts returns, for the given files of a folder, the beginning of their
// extracted text (empty when there is none), keyed by file name.
func (d *DB) FileExcerpts(ctx context.Context, f *Folder, names []string, chars int) (map[string]string, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT DISTINCT ON (fp.filename) fp.filename, left(regexp_replace(c.content, '\s+', ' ', 'g'), $4)
		  FROM file_paths fp JOIN blob_content c ON c.blob_id = fp.blob_id
		 WHERE fp.source_id = $1 AND fp.folder = $2 AND fp.deleted_at IS NULL AND fp.filename = ANY($3) AND c.char_count >= 20
		 ORDER BY fp.filename, c.char_count DESC, c.processor_code, c.block_index`, f.SourceID, f.Path, names, chars)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var n, t string
		if err := rows.Scan(&n, &t); err != nil {
			return nil, err
		}
		out[n] = t
	}
	return out, rows.Err()
}

// ---- the queue -------------------------------------------------------------

// Classify queue statuses.
const (
	ClassifyPending    = "pending"
	ClassifyProcessing = "processing"
	ClassifyDone       = "done"
	ClassifySkipped    = "skipped"
	ClassifyFailed     = "failed"
)

// EnqueueClassification queues the folders of a source (under prefix, "" for
// all) that are worth a classification: they hold files, and they are not
// inside or beside a project (a project is classified as a whole, from its
// root). Folders already done are queued again only with force (the model is
// still not asked again for an input, prompt and model it already answered:
// see LLMDecisionFor). It returns the number of folders queued.
func (d *DB) EnqueueClassification(ctx context.Context, sourceID int, prefix string, force bool) (int64, error) {
	return d.enqueueClassification(ctx, sourceID, prefix, force, "TRUE", nil)
}

// EnqueueClassificationFor is EnqueueClassification for a user: only the folders the
// scope lets them decide on are queued, so the count is theirs.
func (d *DB) EnqueueClassificationFor(ctx context.Context, sc authz.Scope, sourceID int, prefix string, force bool) (int64, error) {
	var a sqlArgs
	a.vals = []any{sourceID, prefix, force}
	return d.enqueueClassification(ctx, sourceID, prefix, force, sc.Cond(authz.Decide, a.add, "f.source_id", "f.path"), a.vals[3:])
}

func (d *DB) enqueueClassification(ctx context.Context, sourceID int, prefix string, force bool, cond string, extra []any) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		INSERT INTO classify_queue (source_id, path, depth)
		SELECT f.source_id, f.path, f.depth FROM folders f
		 WHERE f.source_id = $1 AND f.file_count > 0 AND (f.project_role IS NULL OR f.project_role = 'root') AND f.dependency_dir IS NULL
		   AND ($2 = '' OR f.path = $2 OR left(f.path, length($2) + 1) = $2 || '/') AND `+cond+`
		ON CONFLICT (source_id, path) DO UPDATE SET
		   status = CASE WHEN classify_queue.status IN ('processing') THEN classify_queue.status ELSE 'pending' END,
		   attempts = 0, available_after = now(),
		   depth = EXCLUDED.depth, last_error = NULL, updated_at = now()
		 WHERE $3 OR classify_queue.status IN ('failed', 'skipped')`, append([]any{sourceID, prefix, force}, extra...)...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// ClassifyClaim is a folder leased for classification.
type ClassifyClaim struct {
	OwnerID  int
	SourceID int
	Path     string
	Depth    int
	Attempts int
}

// ClaimClassification leases the next folder: priority first, then the deepest
// (children before their parents), and only when no folder below it is still
// waiting or being worked on: no direct child (depth + 1, same source, parent
// path equal to its own path) pending, delayed or processing. The parent of a
// path is compared by equality, not by prefix, so the anti join is hashed on
// (source, depth, parent) instead of testing every pair of one depth (D271).
func (d *DB) ClaimClassification(ctx context.Context, instance string) (*ClassifyClaim, error) {
	var c ClassifyClaim
	err := d.Pool.QueryRow(ctx, `
		UPDATE classify_queue AS job SET status = 'processing', locked_by = $1, locked_at = now(), updated_at = now()
		  FROM (
		   SELECT q.source_id, q.path, s.user_id FROM classify_queue q JOIN sources s ON s.id = q.source_id
		    WHERE s.retired_at IS NULL AND q.status = 'pending' AND q.available_after <= now()
		      AND NOT EXISTS (SELECT 1 FROM classify_queue c
		                       WHERE c.source_id = q.source_id AND c.depth = q.depth + 1 AND c.status IN ('pending', 'processing')
		                         AND CASE WHEN strpos(c.path, '/') = 0 THEN ''
		                                  ELSE left(c.path, length(c.path) - strpos(reverse(c.path), '/')) END = q.path)
		    ORDER BY q.priority, q.depth DESC, q.path COLLATE "C"
		      FOR UPDATE OF q SKIP LOCKED LIMIT 1) AS chosen
		 WHERE job.source_id = chosen.source_id AND job.path = chosen.path
		RETURNING chosen.user_id, job.source_id, job.path, job.depth, job.attempts`, instance).Scan(&c.OwnerID, &c.SourceID, &c.Path, &c.Depth, &c.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &c, err
}

// FinishClassification ends a queue row.
func (d *DB) FinishClassification(ctx context.Context, sourceID int, path, status, msg string) error {
	_, err := d.Pool.Exec(ctx, `
		UPDATE classify_queue SET status = $3, last_error = nullif($4, ''), locked_by = NULL, locked_at = NULL, updated_at = now()
		 WHERE source_id = $1 AND path = $2`, sourceID, path, status, msg)
	return err
}

// ReleaseClassification puts a row back to pending without counting an
// attempt (the endpoint was not there, the worker was interrupted), not to be
// claimed again before delay.
func (d *DB) ReleaseClassification(ctx context.Context, sourceID int, path string, delay time.Duration) error {
	_, err := d.Pool.Exec(ctx, `
		UPDATE classify_queue SET status = 'pending', locked_by = NULL, locked_at = NULL, updated_at = now(),
		       available_after = now() + make_interval(secs => $3)
		 WHERE source_id = $1 AND path = $2 AND status = 'processing'`, sourceID, path, delay.Seconds())
	return err
}

// RetryClassification counts an attempt after an unusable answer and puts the
// row back, or fails it when attempts are spent.
func (d *DB) RetryClassification(ctx context.Context, sourceID int, path string, delay time.Duration, maxAttempts int, msg string) (failed bool, err error) {
	var st string
	err = d.Pool.QueryRow(ctx, `
		UPDATE classify_queue SET attempts = attempts + 1, last_error = $3, locked_by = NULL, locked_at = NULL, updated_at = now(),
		       available_after = now() + make_interval(secs => $4),
		       status = CASE WHEN attempts + 1 >= $5 THEN 'failed' ELSE 'pending' END
		 WHERE source_id = $1 AND path = $2 RETURNING status`, sourceID, path, strings.ToValidUTF8(msg, ""), delay.Seconds(), maxAttempts).Scan(&st)
	return st == ClassifyFailed, err
}

// ReclaimStaleClassifications puts back the rows whose lease expired.
func (d *DB) ReclaimStaleClassifications(ctx context.Context, lease time.Duration) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE classify_queue SET status = 'pending', locked_by = NULL, locked_at = NULL, updated_at = now()
		 WHERE status = 'processing' AND locked_at < now() - make_interval(secs => $1)`, lease.Seconds())
	return tag.RowsAffected(), err
}

// ResetClassificationsInFlight runs at startup (one server per database).
func (d *DB) ResetClassificationsInFlight(ctx context.Context) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `UPDATE classify_queue SET status = 'pending', locked_by = NULL, locked_at = NULL, updated_at = now() WHERE status = 'processing'`)
	return tag.RowsAffected(), err
}

// PrioritizeSubtree sets the priority of the queued folders at or under prefix
// (lower goes first) and returns how many.
func (d *DB) PrioritizeSubtree(ctx context.Context, sourceID int, prefix string, priority int) (int64, error) {
	return d.prioritizeSubtree(ctx, sourceID, prefix, priority, "TRUE", nil)
}

// PrioritizeSubtreeFor is PrioritizeSubtree for a user: only the folders the scope
// lets them decide on.
func (d *DB) PrioritizeSubtreeFor(ctx context.Context, sc authz.Scope, sourceID int, prefix string, priority int) (int64, error) {
	var a sqlArgs
	a.vals = []any{sourceID, prefix, priority}
	cond := sc.Cond(authz.Decide, a.add, "source_id", "path")
	return d.prioritizeSubtree(ctx, sourceID, prefix, priority, cond, a.vals[3:])
}

func (d *DB) prioritizeSubtree(ctx context.Context, sourceID int, prefix string, priority int, cond string, extra []any) (int64, error) {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE classify_queue SET priority = $3, updated_at = now()
		 WHERE source_id = $1 AND ($2 = '' OR path = $2 OR left(path, length($2) + 1) = $2 || '/') AND `+cond, append([]any{sourceID, prefix, priority}, extra...)...)
	return tag.RowsAffected(), err
}

// ClassifyCounts returns the queue by status.
func (d *DB) ClassifyCounts(ctx context.Context) (map[string]int64, error) {
	rows, err := d.Pool.Query(ctx, `SELECT status, count(*) FROM classify_queue GROUP BY 1`)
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

// ---- coherence -------------------------------------------------------------

// Coherence is a row of coherence.
type Coherence struct {
	SourceID          int
	Path              string
	Score             float64
	ThemeShare        *float64
	DateScore         *float64
	PrefixScore       *float64
	ChildrenDecided   int
	Candidate         bool
	SameThemeChildren bool
	Disagreement      *string
	ComputedAt        time.Time
}

// UpsertCoherence stores the score of a folder.
func (d *DB) UpsertCoherence(ctx context.Context, c Coherence) error {
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO coherence (source_id, path, score, theme_share, date_score, prefix_score, children_decided, candidate, same_theme_children, disagreement)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (source_id, path) DO UPDATE SET score = EXCLUDED.score, theme_share = EXCLUDED.theme_share, date_score = EXCLUDED.date_score,
		  prefix_score = EXCLUDED.prefix_score, children_decided = EXCLUDED.children_decided, candidate = EXCLUDED.candidate,
		  same_theme_children = EXCLUDED.same_theme_children, disagreement = EXCLUDED.disagreement, computed_at = now()`,
		c.SourceID, c.Path, c.Score, c.ThemeShare, c.DateScore, c.PrefixScore, c.ChildrenDecided, c.Candidate, c.SameThemeChildren, c.Disagreement)
	return err
}

// GetCoherence returns the score of a folder (nil if none).
func (d *DB) GetCoherence(ctx context.Context, sourceID int, path string) (*Coherence, error) {
	var c Coherence
	err := d.Pool.QueryRow(ctx, `SELECT source_id, path, score::float8, theme_share::float8, date_score::float8, prefix_score::float8, children_decided, candidate, same_theme_children, disagreement, computed_at
		FROM coherence WHERE source_id = $1 AND path = $2`, sourceID, path).
		Scan(&c.SourceID, &c.Path, &c.Score, &c.ThemeShare, &c.DateScore, &c.PrefixScore, &c.ChildrenDecided, &c.Candidate, &c.SameThemeChildren, &c.Disagreement, &c.ComputedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &c, err
}

// ---- few-shot --------------------------------------------------------------

// SaveSignature stores the embedding of the folder signature of a human
// decision, for the few-shot lookup.
func (d Queries) SaveSignature(ctx context.Context, decisionID int64, modelID int, signature string, vec []float32) error {
	_, err := d.Conn.Exec(ctx, `
		INSERT INTO decision_signatures (decision_id, model_id, signature, embedding) VALUES ($1, $2, $3, $4::public.halfvec)
		ON CONFLICT (decision_id) DO UPDATE SET model_id = EXCLUDED.model_id, signature = EXCLUDED.signature, embedding = EXCLUDED.embedding`,
		decisionID, modelID, signature, VecText(vec))
	return err
}

// NearestHumanDecisions returns the effective human decisions whose folder
// signature is closest to the vector (cosine), with their signatures, nearest
// first, never the node itself.
func (d *DB) NearestHumanDecisions(ctx context.Context, m *EmbedModel, vec []float32, exceptSource int, exceptPath string, limit int) ([]Decision, []string, error) {
	cast := VectorCast(m.Dimension)
	rows, err := d.Pool.Query(ctx, `
		SELECT `+prefixed("c", decisionColumns)+`, s.signature
		  FROM current_decisions c JOIN decision_signatures s ON s.decision_id = c.id
		  JOIN sources src ON src.id = c.source_id
		 WHERE src.user_id = (SELECT user_id FROM sources WHERE id = $3 AND retired_at IS NULL) AND src.retired_at IS NULL
		   AND c.source = 'human' AND s.model_id = $1 AND c.node_type = 'folder' AND NOT (c.source_id = $3 AND c.path = $4)
		 ORDER BY s.embedding::`+cast+` OPERATOR(public.<=>) $2::text::`+cast+`, c.id DESC LIMIT $5`, m.ID, VecText(vec), exceptSource, exceptPath, limit)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var ds []Decision
	var sigs []string
	for rows.Next() {
		var x Decision
		var reasons []byte
		var sig string
		if err := rows.Scan(&x.ID, &x.SourceID, &x.NodeType, &x.Path, &x.Kind, &x.Theme, &x.Confidence, &reasons, &x.Source, &x.NeedsReview,
			&x.PromptVersion, &x.Model, &x.InputHash, &x.SummaryVersion, &x.Note, &x.CreatedAt, &x.DecidedBy, &x.BatchID, &sig); err != nil {
			return nil, nil, err
		}
		_ = json.Unmarshal(reasons, &x.Reasons)
		ds = append(ds, x)
		sigs = append(sigs, sig)
	}
	return ds, sigs, rows.Err()
}

// HumanDecisions returns the effective human decisions of folders, most recent
// first: the few-shot fallback when there are no signatures to compare.
func (d *DB) HumanDecisions(ctx context.Context, exceptSource int, exceptPath string, limit int) ([]Decision, error) {
	rows, err := d.Pool.Query(ctx, `SELECT `+prefixed("c", decisionColumns)+` FROM current_decisions c JOIN sources src ON src.id = c.source_id
		 WHERE src.user_id = (SELECT user_id FROM sources WHERE id = $1 AND retired_at IS NULL) AND src.retired_at IS NULL
		   AND c.source = 'human' AND c.node_type = 'folder' AND NOT (c.source_id = $1 AND c.path = $2)
		 ORDER BY c.id DESC LIMIT $3`, exceptSource, exceptPath, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Decision
	for rows.Next() {
		x, err := scanDecision(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *x)
	}
	return out, rows.Err()
}

// ---- comparing prompts -------------------------------------------------------

// DecisionPair is the latest LLM decision of a node under two prompt versions.
type DecisionPair struct {
	SourceID int
	Path     string
	A, B     *Decision
}

// LatestByPrompt returns, for the folders at or under prefix, the latest LLM
// decision made with each prompt version.
func (d *DB) LatestByPrompt(ctx context.Context, sourceID int, prefix, promptVersion string) (map[string]Decision, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT DISTINCT ON (path) `+decisionColumns+` FROM decisions
		 WHERE source_id = $1 AND node_type = 'folder' AND source = 'llm' AND prompt_version = $3
		   AND ($2 = '' OR path = $2 OR left(path, length($2) + 1) = $2 || '/')
		 ORDER BY path, id DESC`, sourceID, prefix, promptVersion)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]Decision{}
	for rows.Next() {
		x, err := scanDecision(rows)
		if err != nil {
			return nil, err
		}
		out[x.Path] = *x
	}
	return out, rows.Err()
}

// PromptVersions lists the prompt versions that have decisions, with counts.
func (d *DB) PromptVersions(ctx context.Context, sourceID int) (map[string]int64, error) {
	rows, err := d.Pool.Query(ctx, `SELECT prompt_version, count(*) FROM decisions WHERE source_id = $1 AND source = 'llm' GROUP BY 1`, sourceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var v string
		var n int64
		if err := rows.Scan(&v, &n); err != nil {
			return nil, err
		}
		out[v] = n
	}
	return out, rows.Err()
}

// ---- taxonomy -----------------------------------------------------------------

// ThemeUse is a theme label as the decisions use it.
type ThemeUse struct {
	Display string
	Uses    int64
}

// ThemeUses returns the distinct theme labels of the effective decisions of
// folders (not rejected review placeholders), with the number of folders that
// carry each, by label as written. Folders that are no longer worth a verdict
// (they are now inside a project or a dependency directory, after a change of
// the marker table) do not count: their old decisions are history.
func (d *DB) ThemeUses(ctx context.Context, ownerID int) ([]ThemeUse, error) {
	return d.themeUses(ctx, ownerID, "TRUE", nil)
}

// VisibleThemeUses is ThemeUses over the folders a scope shows: the counts a user
// is told about count what they can see.
func (d *DB) VisibleThemeUses(ctx context.Context, sc authz.Scope) ([]ThemeUse, error) {
	var a sqlArgs
	cond := sc.Cond(authz.Browse, a.add, "f.source_id", "f.path")
	return d.themeUses(ctx, sc.UserID, cond, a.vals)
}

func (d *DB) themeUses(ctx context.Context, ownerID int, cond string, args []any) ([]ThemeUse, error) {
	a := sqlArgs{vals: args}
	rows, err := d.Pool.Query(ctx, `
		SELECT cd.theme, count(*) FROM current_decisions cd
		  JOIN folders f ON f.source_id = cd.source_id AND f.path = cd.path
		  JOIN sources s ON s.id = f.source_id
		 WHERE cd.node_type = 'folder' AND cd.theme <> '' AND cd.kind IN ('project', 'thematic_block', 'mixed')
		   AND (f.project_role IS NULL OR f.project_role = 'root') AND f.dependency_dir IS NULL
		   AND s.user_id = `+a.add(ownerID)+` AND s.retired_at IS NULL AND `+cond+`
		 GROUP BY cd.theme ORDER BY count(*) DESC, cd.theme`, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ThemeUse
	for rows.Next() {
		var t ThemeUse
		if err := rows.Scan(&t.Display, &t.Uses); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// Vocabulary returns the canonical names of the validated categories: the
// themes the model is told to prefer.
func (d *DB) Vocabulary(ctx context.Context, ownerID int) ([]string, error) {
	rows, err := d.Pool.Query(ctx, `SELECT canonical FROM theme_categories WHERE owner_id = $1 AND status = 'validated' ORDER BY canonical`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
