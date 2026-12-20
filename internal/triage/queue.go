package triage

import (
	"context"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// QueueFilter selects and pages the queue.
type QueueFilter struct {
	Scope  authz.Scope
	UserID int
	Source string // source code, "" for all
	Path   string // folder prefix
	Kind   string // verdict kind
	// MinBytes hides the long tail.
	MinBytes int64
	// Recheck: only the decisions a person made whose folder changed a lot since.
	Recheck bool
	// All ignores the person's own skips (they go behind the others otherwise).
	All    bool
	Limit  int
	Cursor string
}

// Item is a card in its light form.
type Item struct {
	FolderID    int64    `json:"folder_id"`
	Source      string   `json:"source"`
	Path        string   `json:"path"`
	Bytes       int64    `json:"bytes"`
	Files       int64    `json:"files"`
	Kind        *string  `json:"kind"`
	Theme       *string  `json:"theme"`
	Confidence  *float64 `json:"confidence"`
	DecidedBy   *string  `json:"decision_source"`
	Uncertainty float64  `json:"uncertainty"`
	Impact      float64  `json:"impact"`
	Flags       []string `json:"flags"`
	Skipped     bool     `json:"skipped"`
}

// Page is a page of the queue with its total.
type Page struct {
	Items []Item `json:"items"`
	// Total is the number of cards in the queue under the filter (not just this page).
	Total int `json:"total"`
	// Next is the cursor of the following page; empty at the end.
	Next string `json:"next_cursor"`
}

// candidateSQL is the CTE chain that ranks the cards visible to the scope: eligible folders, not covered by a
// human verdict above them, with the bytes that are really in question and their uncertainty.
func (s *Store) candidateSQL(a *sqlArgs, sc authz.Scope, userID int, srcIDs []int, f QueueFilter, extra string) string {
	vis := func(alias string) string { return sc.Cond(authz.Browse, a.add, alias+".source_id", alias+".path") }
	parentVisible := sc.Cond(authz.Browse, a.add, "f.source_id", `regexp_replace(f.path, '/?[^/]*$', '')`)
	skips := s.skipSQL(a)
	srcs := a.add(srcIDs)
	q := `
WITH hd AS MATERIALIZED (
    SELECT c.source_id, c.path FROM folder_current_decisions c JOIN decisions d ON d.id = c.decision_id
     WHERE d.source = 'human' AND d.kind IN ('thematic_block', 'project') AND c.source_id = ANY(` + srcs + `)
), hdtop AS MATERIALIZED (
    SELECT h.source_id, h.path FROM hd h
     WHERE NOT EXISTS (SELECT 1 FROM hd o WHERE o.source_id = h.source_id AND o.path <> h.path AND (o.path = '' OR left(h.path, length(o.path) + 1) = o.path || '/'))
), imm AS MATERIALIZED (
    SELECT DISTINCT im.source_id, i.folder FROM imported_files i JOIN imports im ON im.id = i.import_id
     WHERE im.kind = 'immich' AND im.source_id = ANY(` + srcs + `)
), ` + db.FolderDecisionsCTE(srcs) + `, ex AS MATERIALIZED (
    -- What is not in question below a folder: dependency directories, subtrees a person already decided as a
    -- whole, and the hidden ones (so a hidden size never moves the rank of a visible folder).
    SELECT f.source_id, f.path, f.total_size, f.file_count FROM folders f
     WHERE f.source_id = ANY(` + srcs + `) AND f.path <> '' AND (
              (f.dependency_dir IS NOT NULL AND ` + vis("f") + ` AND NOT EXISTS (SELECT 1 FROM folders p WHERE p.id = f.parent_id AND p.dependency_dir IS NOT NULL))
           OR EXISTS (SELECT 1 FROM hdtop h WHERE h.source_id = f.source_id AND h.path = f.path)
           OR (f.dependency_dir IS NULL AND NOT ` + vis("f") + ` AND ` + parentVisible + `))
       AND NOT EXISTS (SELECT 1 FROM hdtop h WHERE h.source_id = f.source_id AND h.path <> f.path AND (h.path = '' OR left(f.path, length(h.path) + 1) = h.path || '/'))
), cand AS (
    SELECT f.id, f.source_id, s.code, f.path, f.file_count - coalesce(x.fc, 0) AS file_count, cd.kind, cd.theme, cd.confidence, cd.source AS dsource, cd.needs_review, cd.review_reason, co.disagreement,
           f.total_size - coalesce(x.sz, 0) AS bytes,
           CASE WHEN cd.id IS NULL THEN 1.0
                WHEN cd.source = 'human' THEN 0.5
                ELSE least(1.0, (1 - cd.confidence) + (CASE WHEN cd.needs_review THEN 0.2 ELSE 0 END) + (CASE WHEN co.disagreement IS NOT NULL THEN 0.2 ELSE 0 END)) END AS uncertainty,
           (k.user_id IS NOT NULL) AS skipped
      FROM folders f JOIN sources s ON s.id = f.source_id
      ` + db.FolderDecisionsJoin + `
      LEFT JOIN coherence co ON co.source_id = f.source_id AND co.path = f.path
      LEFT JOIN LATERAL (SELECT sum(e.total_size) AS sz, sum(e.file_count) AS fc FROM ex e
                          WHERE e.source_id = f.source_id AND e.path COLLATE "C" >= f.path || '/' AND e.path COLLATE "C" < f.path || '0') x ON true
      LEFT JOIN triage_skips k ON k.user_id = ` + a.add(userID) + ` AND k.source_id = f.source_id AND k.path = f.path
     WHERE f.source_id = ANY(` + srcs + `) AND ` + vis("f") + `
       AND f.path <> '' AND f.file_count > 0 AND f.dependency_dir IS NULL
       AND coalesce(f.project_role, '') NOT IN ('inside', 'subproject')
       AND (cd.source IS DISTINCT FROM 'human' OR cd.review_reason IS NOT NULL)
       AND NOT EXISTS (SELECT 1 FROM hd h WHERE h.source_id = f.source_id AND h.path <> f.path AND (h.path = '' OR left(f.path, length(h.path) + 1) = h.path || '/'))
       AND NOT EXISTS (SELECT 1 FROM imm WHERE imm.source_id = f.source_id AND (imm.folder = f.path OR left(imm.folder, length(f.path) + 1) = f.path || '/' OR left(f.path, length(imm.folder) + 1) = imm.folder || '/'))` + skips
	if f.Path != "" {
		p := a.add(strings.Trim(f.Path, "/"))
		q += ` AND (f.path = ` + p + ` OR left(f.path, length(` + p + `) + 1) = ` + p + ` || '/')`
	}
	if f.Kind != "" {
		q += ` AND cd.kind = ` + a.add(f.Kind)
	}
	if f.Recheck {
		q += ` AND cd.source = 'human'`
	}
	q += extra + `
)`
	return q
}

func (s *Store) sourceIDs(ctx context.Context, sc authz.Scope, code string) ([]int, error) {
	var codes []string
	if code != "" {
		codes = []string{code}
	}
	ids, missing, err := s.DB.SourceIDsByCode(ctx, sc, codes)
	if err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		return nil, invalid("unknown source %q", code)
	}
	return ids, nil
}

// Queue returns a page of the cards the caller may decide, most valuable first: bytes times uncertainty.
// A card the person skipped goes behind the others; one decided leaves the queue, so the cursor (which
// names the last card seen) never shows it twice.
func (s *Store) Queue(ctx context.Context, f QueueFilter) (*Page, error) {
	if f.Kind != "" && f.Kind != "project" && f.Kind != "thematic_block" && f.Kind != "mixed" && f.Kind != "unknown" {
		return nil, invalid("kind must be project, thematic_block, mixed or unknown")
	}
	if f.Limit <= 0 || f.Limit > 200 {
		f.Limit = 50
	}
	cur, err := decodeCursor(f.Cursor)
	if err != nil {
		return nil, err
	}
	ids, err := s.sourceIDs(ctx, f.Scope, f.Source)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return &Page{Items: []Item{}}, nil
	}
	var a sqlArgs
	with := s.candidateSQL(&a, f.Scope, f.UserID, ids, f, "")
	skipExpr := "(r.skipped AND NOT " + a.add(f.All) + ")"
	where := "WHERE r.bytes >= " + a.add(f.MinBytes)
	if cur != nil {
		sk, im, fl, cc, cp := a.add(cur.Skipped), a.add(cur.Impact), a.add(cur.Files), a.add(cur.Source), a.add(cur.Path)
		where += ` AND (` + skipExpr + ` > ` + sk + `
		    OR (` + skipExpr + ` = ` + sk + ` AND (r.impact < ` + im + `
		       OR (r.impact = ` + im + ` AND (r.file_count < ` + fl + ` OR (r.file_count = ` + fl + ` AND (r.code, r.path COLLATE "C") > (` + cc + `, ` + cp + `)))))))`
	}
	rows, err := s.Pool.Query(ctx, with+`
, ranked AS (
    SELECT cand.*, greatest(cand.bytes, 0)::float8 * cand.uncertainty AS impact FROM cand
), r AS (
    SELECT ranked.*, count(*) FILTER (WHERE bytes >= `+a.add(f.MinBytes)+`) OVER () AS total FROM ranked
)
SELECT r.id, r.code, r.path, r.bytes, r.file_count, r.kind, r.theme, r.confidence, r.dsource, r.uncertainty, r.impact, r.needs_review, r.review_reason, r.disagreement, `+skipExpr+`, r.total
  FROM r `+where+`
 ORDER BY `+skipExpr+`, r.impact DESC, r.file_count DESC, r.code, r.path COLLATE "C"
 LIMIT `+a.add(f.Limit+1), a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	page := &Page{Items: []Item{}}
	for rows.Next() {
		var it Item
		var review, disagreement *string
		var needs *bool
		var total int
		if err := rows.Scan(&it.FolderID, &it.Source, &it.Path, &it.Bytes, &it.Files, &it.Kind, &it.Theme, &it.Confidence, &it.DecidedBy, &it.Uncertainty, &it.Impact, &needs, &review, &disagreement, &it.Skipped, &total); err != nil {
			return nil, err
		}
		page.Total = total
		if it.Confidence != nil {
			c := round3(*it.Confidence)
			it.Confidence = &c
		}
		it.Flags = []string{}
		if it.Kind == nil {
			it.Flags = append(it.Flags, "unclassified")
		}
		if needs != nil && *needs {
			it.Flags = append(it.Flags, "needs_review")
		}
		if review != nil {
			it.Flags = append(it.Flags, *review)
		}
		if disagreement != nil {
			it.Flags = append(it.Flags, "disagreement")
		}
		page.Items = append(page.Items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(page.Items) > f.Limit {
		page.Items = page.Items[:f.Limit]
		last := page.Items[len(page.Items)-1]
		page.Next = cursor{Skipped: last.Skipped && !f.All, Impact: last.Impact, Files: last.Files, Source: last.Source, Path: last.Path}.encode()
	}
	return page, nil
}

// inQueue counts the cards at or below prefix of a source in the queue (not the person's skips: all of them).
func (s *Store) inQueue(ctx context.Context, sc authz.Scope, sourceID int, prefix string) (int, error) {
	var a sqlArgs
	with := s.candidateSQL(&a, sc, 0, []int{sourceID}, QueueFilter{Path: prefix}, "")
	var n int
	err := s.Pool.QueryRow(ctx, with+` SELECT count(*) FROM cand`, a.vals...).Scan(&n)
	return n, err
}

// skipSQL is the condition that leaves out the subtrees another tool manages (the processors' skip_paths),
// on folder f of source s.
func (s *Store) skipSQL(a *sqlArgs) string {
	out := ""
	for _, e := range s.SkipPaths {
		src, pfx, _ := strings.Cut(e, ":")
		pfx = strings.Trim(pfx, "/")
		if pfx == "" {
			continue
		}
		p, c := a.add(pfx), a.add(src)
		out += ` AND NOT ((` + c + ` = '*' OR s.code = ` + c + `) AND (f.path = ` + p + ` OR left(f.path, length(` + p + `) + 1) = ` + p + ` || '/' OR left(` + p + `, length(f.path) + 1) = f.path || '/'))`
	}
	return out
}
