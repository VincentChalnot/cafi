package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/jackc/pgx/v5"
)

// Review filters: the lists a human goes through to settle the classification.
const (
	ReviewUnclassified  = "unclassified"   // worth a verdict, none yet
	ReviewLowConfidence = "low_confidence" // a model or marker verdict under the confidence threshold
	ReviewDisagreement  = "disagreement"   // the coherence score and the model disagree
	ReviewNeedsReview   = "needs_review"   // marked to review (unusable answers, weak markers, vs markers)
	ReviewCandidates    = "candidates"     // the score says thematic_block and the verdict is not
	ReviewAll           = "all"            // every folder worth a verdict
)

// ReviewFilter selects folders to review.
type ReviewFilter struct {
	Source        string // source code, "" for every source the scope shows
	Path          string // this folder and below
	Filter        string
	MaxConfidence float64 // for low_confidence
	Kind          string  // optional: only this kind of effective decision
	// ByTheme keeps the folders whose effective decision carries one of Themes (the theme as written, exactly).
	// Empty Themes with ByTheme set matches nothing.
	ByTheme bool
	Themes  []string
}

// conditions builds the WHERE clause of a filter: folders worth a verdict in the
// sources the scope shows (a folder whose only files are in a hidden subtree has
// none), and whatever the filter adds. The human-decided are out of every list
// but "all" and "unclassified" (which cannot hold them).
func (f ReviewFilter) conditions(sc authz.Scope, a *sqlArgs) (string, error) {
	w := sc.Cond(authz.Browse, a.add, "f.source_id", "f.path") + ` AND ` + visCol(sc, a, "f", "file_count") + ` > 0 AND (f.project_role IS NULL OR f.project_role = 'root') AND f.dependency_dir IS NULL`
	if f.Source != "" {
		w += ` AND s.code = ` + a.add(f.Source)
	}
	if f.Path != "" {
		p := a.add(f.Path)
		w += ` AND (f.path = ` + p + ` OR left(f.path, length(` + p + `) + 1) = ` + p + ` || '/')`
	}
	if f.Kind != "" {
		w += ` AND cd.kind = ` + a.add(f.Kind)
	}
	if f.ByTheme {
		themes := f.Themes
		if themes == nil {
			themes = []string{}
		}
		w += ` AND cd.theme = ANY(` + a.add(themes) + `)`
	}
	switch f.Filter {
	case ReviewAll, "":
	case ReviewUnclassified:
		w += ` AND cd.id IS NULL`
	case ReviewLowConfidence:
		max := f.MaxConfidence
		if max <= 0 {
			max = 0.6
		}
		w += ` AND cd.source <> 'human' AND cd.confidence < ` + a.add(max)
	case ReviewDisagreement:
		w += ` AND cd.source <> 'human' AND co.disagreement IS NOT NULL`
	case ReviewNeedsReview:
		w += ` AND cd.needs_review`
	case ReviewCandidates:
		w += ` AND cd.source <> 'human' AND co.candidate AND (cd.id IS NULL OR cd.kind <> 'thematic_block')`
	default:
		return "", fmt.Errorf("unknown review filter %q", f.Filter)
	}
	return w, nil
}

// ListReview returns a page of the folders matching the filter (the least
// confident first for low_confidence, otherwise the biggest first) and the total.
func (d *DB) ListReview(ctx context.Context, sc authz.Scope, f ReviewFilter, limit, offset int) ([]Folder, int64, error) {
	var a sqlArgs
	w, err := f.conditions(sc, &a)
	if err != nil {
		return nil, 0, err
	}
	order := visCol(sc, &a, "f", "file_count") + ` DESC, f.path COLLATE "C", f.id`
	if f.Filter == ReviewLowConfidence {
		order = `cd.confidence, ` + order
	}
	var total int64
	if f.Kind == "" && !f.ByTheme && (f.Filter == "" || f.Filter == ReviewAll) {
		// Nothing in the filter reads a decision: count the folders, pick the page, and only then look up the
		// decisions of the page (D291).
		if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM folders f JOIN sources s ON s.id = f.source_id WHERE `+w, a.vals...).Scan(&total); err != nil {
			return nil, 0, err
		}
		rows, err := d.Pool.Query(ctx, `SELECT `+folderColumns+` FROM (SELECT f.* FROM folders f JOIN sources s ON s.id = f.source_id WHERE `+w+
			` ORDER BY `+order+` LIMIT `+a.add(limit)+` OFFSET `+a.add(offset)+`) f
		  JOIN sources s ON s.id = f.source_id `+FolderDecisionLateral+`
		  LEFT JOIN coherence co ON co.source_id = f.source_id AND co.path = f.path
		 ORDER BY `+order, a.vals...)
		if err != nil {
			return nil, 0, err
		}
		out, err := d.collectFolders(ctx, sc, rows)
		return out, total, err
	}
	with := withDecisions(sc, &a)
	if err := d.Pool.QueryRow(ctx, with+`SELECT count(*) `+folderFromSet+` WHERE `+w, a.vals...).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := d.Pool.Query(ctx, with+`SELECT `+folderColumns+` `+folderFromSet+` WHERE `+w+
		` ORDER BY `+order+` LIMIT `+a.add(limit)+` OFFSET `+a.add(offset), a.vals...)
	if err != nil {
		return nil, 0, err
	}
	out, err := d.collectFolders(ctx, sc, rows)
	return out, total, err
}

// ReviewCounts counts the folders of each review filter under the scope of f
// (its Filter and Kind are ignored).
func (d *DB) ReviewCounts(ctx context.Context, sc authz.Scope, f ReviewFilter, maxConfidence float64) (map[string]int64, error) {
	f.Filter, f.Kind = "", ""
	var a sqlArgs
	w, err := f.conditions(sc, &a)
	if err != nil {
		return nil, err
	}
	var all, un, low, dis, rev, cand int64
	err = d.Pool.QueryRow(ctx, withDecisions(sc, &a)+`
		SELECT count(*),
		       count(*) FILTER (WHERE cd.id IS NULL),
		       count(*) FILTER (WHERE cd.source <> 'human' AND cd.confidence < `+a.add(maxConfidence)+`),
		       count(*) FILTER (WHERE cd.source <> 'human' AND co.disagreement IS NOT NULL),
		       count(*) FILTER (WHERE cd.needs_review),
		       count(*) FILTER (WHERE cd.source <> 'human' AND co.candidate AND (cd.id IS NULL OR cd.kind <> 'thematic_block'))
		  `+folderFromSet+` WHERE `+w, a.vals...).Scan(&all, &un, &low, &dis, &rev, &cand)
	return map[string]int64{ReviewAll: all, ReviewUnclassified: un, ReviewLowConfidence: low, ReviewDisagreement: dis, ReviewNeedsReview: rev, ReviewCandidates: cand}, err
}

// Decisions returns the decisions on a node, newest first.
func (d *DB) Decisions(ctx context.Context, sc authz.Scope, sourceID int, nodeType, path string, limit int) ([]Decision, error) {
	if !sc.Can(authz.Browse, sourceID, nodeFolderPath(nodeType, path)) {
		return nil, nil
	}
	rows, err := d.Pool.Query(ctx, `SELECT `+decisionColumns+` FROM decisions WHERE source_id = $1 AND node_type = $2 AND path = $3 ORDER BY id DESC LIMIT $4`,
		sourceID, nodeType, path, limit)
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

// FileDecisions returns the effective decisions of the files directly in a
// folder (a mixed folder's files), by name.
func (d *DB) FileDecisions(ctx context.Context, sc authz.Scope, sourceID int, folder string, limit int) ([]Decision, error) {
	if !sc.Can(authz.Browse, sourceID, folder) {
		return nil, nil
	}
	prefix := folder
	if prefix != "" {
		prefix += "/"
	}
	rows, err := d.Pool.Query(ctx, `SELECT `+decisionColumns+` FROM current_decisions
		WHERE source_id = $1 AND node_type = 'file' AND left(path, length($2)) = $2 AND position('/' in substr(path, length($2) + 1)) = 0
		ORDER BY path COLLATE "C" LIMIT $3`, sourceID, prefix, limit)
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

// ClassifyQueueRow is a folder's place in the classification queue.
type ClassifyQueueRow struct {
	Status         string
	Attempts       int
	Priority       int
	AvailableAfter time.Time
	LastError      *string
}

// ClassifyQueueFor returns the queue row of a folder (nil if it is not queued).
func (d *DB) ClassifyQueueFor(ctx context.Context, sc authz.Scope, sourceID int, path string) (*ClassifyQueueRow, error) {
	if !sc.Can(authz.Browse, sourceID, path) {
		return nil, nil
	}
	var q ClassifyQueueRow
	err := d.Pool.QueryRow(ctx, `SELECT status, attempts, priority, available_after, last_error FROM classify_queue WHERE source_id = $1 AND path = $2`, sourceID, path).
		Scan(&q.Status, &q.Attempts, &q.Priority, &q.AvailableAfter, &q.LastError)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &q, err
}

// DescendantsForExport lists the folders at or under root down to maxDepth
// levels below it, by path (parents before children), at most limit+1 of them
// so the caller can tell the list was cut.
func (d *DB) DescendantsForExport(ctx context.Context, sc authz.Scope, root *Folder, maxDepth, limit int) ([]Folder, error) {
	var a sqlArgs
	rows, err := d.Pool.Query(ctx, `SELECT `+folderColumns+` `+folderFrom+`
		 WHERE f.source_id = `+a.add(root.SourceID)+` AND f.depth <= `+a.add(root.Depth+maxDepth)+` AND (`+a.add(root.Path)+` = '' OR f.path = `+a.add(root.Path)+` OR left(f.path, length(`+a.add(root.Path)+`) + 1) = `+a.add(root.Path)+` || '/')
		   AND `+sc.Cond(authz.Browse, a.add, "f.source_id", "f.path")+`
		 ORDER BY f.path COLLATE "C" LIMIT `+a.add(limit+1), a.vals...)
	if err != nil {
		return nil, err
	}
	return d.collectFolders(ctx, sc, rows)
}

// LLMState is what the model endpoint was last seen doing.
type LLMState struct {
	State     string
	Since     time.Time
	LastOKAt  *time.Time
	LastError *string
	Model     *string
	Endpoint  *string
	UpdatedAt time.Time
}

// SetLLMState records that the endpoint answered (up) or did not (down) while
// working for an owner. Since moves only when the state changes.
func (d *DB) SetLLMState(ctx context.Context, ownerID int, up bool, model, endpoint, errMsg string) error {
	state := "down"
	if up {
		state = "up"
	}
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO llm_state (owner_id, state, last_ok_at, last_error, model, endpoint)
		VALUES ($5, $1, CASE WHEN $1 = 'up' THEN now() END, nullif($4, ''), nullif($2, ''), nullif($3, ''))
		ON CONFLICT (owner_id) DO UPDATE SET
		   since = CASE WHEN llm_state.state = EXCLUDED.state THEN llm_state.since ELSE now() END,
		   state = EXCLUDED.state,
		   last_ok_at = CASE WHEN EXCLUDED.state = 'up' THEN now() ELSE llm_state.last_ok_at END,
		   last_error = EXCLUDED.last_error,
		   model = coalesce(EXCLUDED.model, llm_state.model),
		   endpoint = coalesce(EXCLUDED.endpoint, llm_state.endpoint),
		   updated_at = now()`, state, model, endpoint, errMsg, ownerID)
	return err
}

// GetLLMState returns the last state recorded for an owner's work (nil if no
// worker ever ran for them).
func (d *DB) GetLLMState(ctx context.Context, ownerID int) (*LLMState, error) {
	var s LLMState
	err := d.Pool.QueryRow(ctx, `SELECT state, since, last_ok_at, last_error, model, endpoint, updated_at FROM llm_state WHERE owner_id = $1`, ownerID).
		Scan(&s.State, &s.Since, &s.LastOKAt, &s.LastError, &s.Model, &s.Endpoint, &s.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &s, err
}

// ClassificationProgress is the state of the classification of the sources a scope shows.
type ClassificationProgress struct {
	// Eligible folders are those worth a verdict (files, not inside a project).
	Eligible     int64
	Decided      int64
	ByKind       map[string]int64
	BySource     map[string]int64
	NeedsReview  int64
	Candidates   int64
	Disagreement int64
	Files        int64 // file decisions
	Prompts      map[string]int64
	Queue        map[string]int64
	// Activity says whether the classification queue moves.
	Activity QueueActivity
}

// ClassificationProgress computes the classification dashboard of the sources a
// scope shows (source "" for all). Every figure counts visible folders only.
func (d *DB) ClassificationProgress(ctx context.Context, sc authz.Scope, source string) (*ClassificationProgress, error) {
	p := &ClassificationProgress{ByKind: map[string]int64{}, BySource: map[string]int64{}, Prompts: map[string]int64{}, Queue: map[string]int64{}}
	var a sqlArgs
	err := d.Pool.QueryRow(ctx, withDecisions(sc, &a)+`
		SELECT count(*), count(cd.id),
		       count(*) FILTER (WHERE cd.needs_review),
		       count(*) FILTER (WHERE cd.source <> 'human' AND co.candidate AND (cd.id IS NULL OR cd.kind <> 'thematic_block')),
		       count(*) FILTER (WHERE cd.source <> 'human' AND co.disagreement IS NOT NULL)
		  `+folderFromSet+` WHERE `+sc.Cond(authz.Browse, a.add, "f.source_id", "f.path")+` AND (`+a.add(source)+` = '' OR s.code = `+a.add(source)+`) AND `+visCol(sc, &a, "f", "file_count")+` > 0 AND (f.project_role IS NULL OR f.project_role = 'root') AND f.dependency_dir IS NULL`,
		a.vals...).Scan(&p.Eligible, &p.Decided, &p.NeedsReview, &p.Candidates, &p.Disagreement)
	if err != nil {
		return nil, err
	}
	var b sqlArgs
	rows, err := d.Pool.Query(ctx, withDecisions(sc, &b)+`
		SELECT cd.kind, cd.source, count(*) `+folderFromSet+`
		 WHERE `+sc.Cond(authz.Browse, b.add, "f.source_id", "f.path")+` AND (`+b.add(source)+` = '' OR s.code = `+b.add(source)+`) AND cd.id IS NOT NULL GROUP BY 1, 2`, b.vals...)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var k, src string
		var n int64
		if err := rows.Scan(&k, &src, &n); err != nil {
			rows.Close()
			return nil, err
		}
		p.ByKind[k] += n
		p.BySource[src] += n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var c sqlArgs
	if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM current_decisions c JOIN sources s ON s.id = c.source_id
		 WHERE c.node_type = 'file' AND `+sc.Cond(authz.Browse, c.add, "c.source_id", nodeFolder("c.path", "c.node_type"))+` AND (`+c.add(source)+` = '' OR s.code = `+c.add(source)+`)`, c.vals...).Scan(&p.Files); err != nil {
		return nil, err
	}
	var e sqlArgs
	pr, err := d.Pool.Query(ctx, `SELECT dd.prompt_version, count(*) FROM decisions dd JOIN sources s ON s.id = dd.source_id
		 WHERE dd.source = 'llm' AND dd.node_type = 'folder' AND dd.kind <> 'unknown' AND `+sc.Cond(authz.Browse, e.add, "dd.source_id", "dd.path")+` AND (`+e.add(source)+` = '' OR s.code = `+e.add(source)+`) GROUP BY 1 ORDER BY 2 DESC`, e.vals...)
	if err != nil {
		return nil, err
	}
	for pr.Next() {
		var v string
		var n int64
		if err := pr.Scan(&v, &n); err != nil {
			pr.Close()
			return nil, err
		}
		p.Prompts[v] = n
	}
	pr.Close()
	if err := pr.Err(); err != nil {
		return nil, err
	}
	var g sqlArgs
	qr, err := d.Pool.Query(ctx, `SELECT q.status, count(*), max(q.updated_at), min(q.created_at) FROM classify_queue q JOIN sources s ON s.id = q.source_id
		 WHERE `+sc.Cond(authz.Browse, g.add, "q.source_id", "q.path")+` AND (`+g.add(source)+` = '' OR s.code = `+g.add(source)+`) GROUP BY 1`, g.vals...)
	if err != nil {
		return nil, err
	}
	defer qr.Close()
	for qr.Next() {
		var st string
		var n int64
		var updated, created time.Time
		if err := qr.Scan(&st, &n, &updated, &created); err != nil {
			return nil, err
		}
		p.Queue[st] = n
		p.Activity.note(st, updated, created)
	}
	return p, qr.Err()
}

// DecisionReasons returns the reasons (and the note of a human decision) of the
// given decisions.
func (d *DB) DecisionReasons(ctx context.Context, sc authz.Scope, ids []int64) (map[int64][]string, error) {
	out := map[int64][]string{}
	if len(ids) == 0 {
		return out, nil
	}
	var a sqlArgs
	rows, err := d.Pool.Query(ctx, `SELECT id, reasons, note FROM decisions WHERE id = ANY(`+a.add(ids)+`) AND `+
		sc.Cond(authz.Browse, a.add, "source_id", nodeFolder("path", "node_type")), a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var raw []byte
		var note string
		if err := rows.Scan(&id, &raw, &note); err != nil {
			return nil, err
		}
		var rs []string
		_ = json.Unmarshal(raw, &rs)
		if len(rs) == 0 && note != "" {
			rs = []string{note}
		}
		out[id] = rs
	}
	return out, rows.Err()
}

// CountFolders counts the folders the scope shows (source "" for all sources).
func (d *DB) CountFolders(ctx context.Context, sc authz.Scope, source string) (int64, error) {
	var n int64
	var a sqlArgs
	err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM folders f JOIN sources s ON s.id = f.source_id
		 WHERE `+sc.Cond(authz.Browse, a.add, "f.source_id", "f.path")+` AND (`+a.add(source)+` = '' OR s.code = `+a.add(source)+`)`, a.vals...).Scan(&n)
	return n, err
}

// nodeFolderPath is the folder of a decision node: a folder itself, a file's folder.
func nodeFolderPath(nodeType, path string) string {
	if nodeType == NodeFolder {
		return path
	}
	if i := strings.LastIndex(path, "/"); i >= 0 {
		return path[:i]
	}
	return ""
}
