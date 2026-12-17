package db

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/jackc/pgx/v5"
)

// Search limits (spec 02 §4.5, §5.4).
const (
	// SearchTotalCap bounds the exact count: beyond it Total is a lower bound.
	SearchTotalCap = 10000
	// FacetWindow is the number of best-ranked blobs facets are computed over.
	FacetWindow = 1000
	// MaxSearchTerms bounds the terms of a query.
	MaxSearchTerms = 10
)

// SearchParams is a filename/browse search over a user's sources.
type SearchParams struct {
	Q            string
	Sources      []string // codes; empty = all of the user's sources
	MimePrefixes []string
	PathPrefix   string // relative folder path, "" = no restriction
	SizeMin      *int64
	SizeMax      *int64
	MtimeFrom    *int64 // Unix seconds
	MtimeTo      *int64
	HasContent   *bool
	Facets       []string // mime_type, source, mtime_year
	MaxPaths     int
	Limit        int
	Offset       int
	Timeout      time.Duration
}

// SearchHit is one blob of the result page.
type SearchHit struct {
	Blake3     string
	Size       int64
	MimeType   *string
	Score      float64
	Paths      []BlobPath
	PathCount  int
	HasContent bool
}

// FacetValue is one bucket of a facet.
type FacetValue struct {
	Value string
	Count int64
}

// SearchResult is the outcome of Search.
type SearchResult struct {
	Total             int64
	TotalIsEstimate   bool // Total is a lower bound (capped at SearchTotalCap)
	Hits              []SearchHit
	Facets            map[string][]FacetValue
	FacetsApproximate bool // computed over the best FacetWindow blobs only
	Fuzzy             bool // no exact match: terms were matched with one typo allowed
}

// SearchTerms splits a user query into searchable terms (letters and digits),
// deduplicated and capped.
func SearchTerms(q string) []string {
	seen := map[string]bool{}
	var out []string
	for _, t := range strings.FieldsFunc(strings.ToLower(q), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
		if !seen[t] && len(out) < MaxSearchTerms {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out
}

type sqlArgs struct{ vals []any }

func (a *sqlArgs) add(v any) string {
	a.vals = append(a.vals, v)
	return fmt.Sprintf("$%d", len(a.vals))
}

func likeEscape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

// searchScope is what one search may read: the sources it names (all the
// visible ones by default), and the scope inside them.
type searchScope struct {
	ids []int
	sc  authz.Scope
}

// cond is the SQL condition "this path is in a searched source and visible for p".
func (ss searchScope) cond(p authz.Perm, a *sqlArgs, src, path string) string {
	return src + " = ANY(" + a.add(ss.ids) + ") AND " + ss.sc.Cond(p, a.add, src, path)
}

// SourceIDsByCode resolves source codes among the sources the scope shows (all of
// them when codes is empty). Unknown codes, and codes of sources the scope does not
// show, are reported in missing: a hidden source is indistinguishable from an absent
// one. When two shown sources share a code the caller's own is meant.
func (d Queries) SourceIDsByCode(ctx context.Context, sc authz.Scope, codes []string) (ids []int, missing []string, err error) {
	var a sqlArgs
	rows, err := d.Conn.Query(ctx, `SELECT id, code FROM sources s WHERE `+sc.SourceCond(authz.Browse, a.add, "s.id")+
		` ORDER BY (s.user_id = `+a.add(sc.UserID)+`) DESC, id`, a.vals...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	byCode := map[string]int{}
	var all []int
	for rows.Next() {
		var id int
		var code string
		if err := rows.Scan(&id, &code); err != nil {
			return nil, nil, err
		}
		if _, dup := byCode[code]; !dup {
			byCode[code] = id
		}
		all = append(all, id)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if len(codes) == 0 {
		return all, nil, nil
	}
	for _, c := range codes {
		if id, ok := byCode[c]; ok {
			ids = append(ids, id)
		} else {
			missing = append(missing, c)
		}
	}
	return ids, missing, nil
}

// buildCTE returns the "hits"/"best" CTEs for a search. fuzzy allows one typo
// in terms of four letters or more.
func buildCTE(p SearchParams, ss searchScope, terms []string, fuzzy bool, a *sqlArgs) string {
	var where []string
	where = append(where, "fp.deleted_at IS NULL", ss.cond(authz.Browse, a, "fp.source_id", "fp.folder"))
	for _, t := range terms {
		var m string
		if fuzzy && len([]rune(t)) >= 4 && !strings.ContainsFunc(t, unicode.IsDigit) { // typos in words, never in numbers
			ph := a.add(t)
			m = "pdb.match(" + ph + "::text, distance => 1)"
		} else {
			m = "pdb.match(" + a.add(t) + "::text)"
		}
		where = append(where, "(fp.filename @@@ "+m+" OR fp.folder @@@ "+m+")")
	}
	if len(p.MimePrefixes) > 0 {
		pats := make([]string, len(p.MimePrefixes))
		for i, m := range p.MimePrefixes {
			pats[i] = likeEscape(m) + "%"
		}
		where = append(where, "b.mime_type LIKE ANY("+a.add(pats)+")")
	}
	if p.PathPrefix != "" {
		eq := a.add(p.PathPrefix)
		like := a.add(likeEscape(p.PathPrefix) + "/%")
		where = append(where, "(fp.folder = "+eq+" OR fp.folder LIKE "+like+")")
	}
	if p.SizeMin != nil {
		where = append(where, "b.size >= "+a.add(*p.SizeMin))
	}
	if p.SizeMax != nil {
		where = append(where, "b.size <= "+a.add(*p.SizeMax))
	}
	if p.MtimeFrom != nil {
		where = append(where, "fp.mtime >= "+a.add(*p.MtimeFrom))
	}
	if p.MtimeTo != nil {
		where = append(where, "fp.mtime < "+a.add(*p.MtimeTo))
	}
	if p.HasContent != nil {
		not := ""
		if !*p.HasContent {
			not = "NOT "
		}
		where = append(where, not+"EXISTS (SELECT 1 FROM blob_content bc WHERE bc.blob_id = b.id)")
	}
	score := "0::float8"
	if len(terms) > 0 {
		score = "pdb.score(fp.id)::float8"
	}
	// The best path of every blob. With terms, a hash aggregate is much cheaper
	// than sorting every match; browsing (no terms, every path matches) sorts
	// once and keeps the newest path.
	best := `best AS MATERIALIZED (
	  SELECT blob_id, max(score) AS score, max(mtime) AS mtime,
	         (array_agg(path_id ORDER BY score DESC, mtime DESC, path_id))[1] AS path_id
	    FROM hits GROUP BY blob_id
	)`
	if len(terms) == 0 {
		best = `best AS MATERIALIZED (
	  SELECT DISTINCT ON (blob_id) blob_id, path_id, score, mtime
	    FROM hits ORDER BY blob_id, mtime DESC, path_id
	)`
	}
	return `WITH hits AS (
	  SELECT fp.id AS path_id, fp.blob_id, ` + score + ` AS score, fp.mtime
	    FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id
	   WHERE ` + strings.Join(where, "\n	     AND ") + `
	), ` + best
}

func orderClause(terms []string) string {
	if len(terms) > 0 {
		return "score DESC, blob_id"
	}
	return "mtime DESC, blob_id"
}

// Search runs a filename (or, without terms, browse) search and returns blobs,
// not paths: each blob once, with its best-matching paths.
func (d *DB) Search(ctx context.Context, sc authz.Scope, p SearchParams) (*SearchResult, error) {
	sourceIDs, missing, err := d.SourceIDsByCode(ctx, sc, p.Sources)
	if err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		return nil, &UnknownSourcesError{Codes: missing}
	}
	terms := SearchTerms(p.Q)
	ss := searchScope{ids: sourceIDs, sc: sc}

	res, err := d.searchOnce(ctx, ss, p, terms, false)
	if err != nil {
		return nil, err
	}
	// The fallback depends on the exact search alone, so every page of one query
	// is answered by the same search (a page past the end still reports the total).
	if res.Total == 0 && len(terms) > 0 {
		fuzzy, err := d.searchOnce(ctx, ss, p, terms, true)
		if err != nil {
			return nil, err
		}
		if fuzzy.Total > 0 {
			return fuzzy, nil
		}
	}
	return res, nil
}

// UnknownSourcesError reports source codes that do not exist for the user.
type UnknownSourcesError struct{ Codes []string }

func (e *UnknownSourcesError) Error() string {
	return "unknown source(s): " + strings.Join(e.Codes, ", ")
}

func (d *DB) searchOnce(ctx context.Context, ss searchScope, p SearchParams, terms []string, fuzzy bool) (*SearchResult, error) {
	tx, err := d.Pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if p.Timeout > 0 {
		if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", p.Timeout.Milliseconds())); err != nil {
			return nil, err
		}
	}
	// Grouping a few hundred thousand matches must not spill to disk.
	if _, err := tx.Exec(ctx, "SET LOCAL work_mem = '64MB'"); err != nil {
		return nil, err
	}
	res := &SearchResult{Fuzzy: fuzzy, Facets: map[string][]FacetValue{}}
	order := orderClause(terms)

	// The page and the (capped) total come from one pass over the matches: the
	// best path of every blob is computed once (best is materialised).
	var a sqlArgs
	cte := buildCTE(p, ss, terms, fuzzy, &a)
	lim, off := a.add(p.Limit), a.add(p.Offset)
	rows, err := tx.Query(ctx, cte+` SELECT best.blob_id, best.path_id, best.score,
	       (SELECT count(*) FROM (SELECT 1 FROM best LIMIT `+fmt.Sprint(SearchTotalCap+1)+`) c) AS total
	  FROM best ORDER BY `+order+` LIMIT `+lim+` OFFSET `+off, a.vals...)
	if err != nil {
		return nil, err
	}
	var blobIDs, bestPathIDs []int64
	scores := map[int64]float64{}
	var total int64
	for rows.Next() {
		var blobID, pathID int64
		var score float64
		if err := rows.Scan(&blobID, &pathID, &score, &total); err != nil {
			rows.Close()
			return nil, err
		}
		blobIDs, bestPathIDs = append(blobIDs, blobID), append(bestPathIDs, pathID)
		scores[blobID] = score
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(blobIDs) == 0 && p.Offset > 0 {
		// A page past the end: the total is still wanted.
		var b sqlArgs
		c := buildCTE(p, ss, terms, fuzzy, &b)
		if err := tx.QueryRow(ctx, c+` SELECT count(*) FROM (SELECT 1 FROM best LIMIT `+fmt.Sprint(SearchTotalCap+1)+`) t`, b.vals...).Scan(&total); err != nil {
			return nil, err
		}
	}
	res.Total = total
	if total > SearchTotalCap {
		res.Total, res.TotalIsEstimate = SearchTotalCap, true
	}
	if len(blobIDs) == 0 {
		return res, nil
	}

	hits, err := hydrateHits(ctx, tx, blobIDs, bestPathIDs, scores, ss, p.MaxPaths)
	if err != nil {
		return nil, err
	}
	for _, id := range blobIDs {
		res.Hits = append(res.Hits, *hits[id])
	}

	if len(p.Facets) > 0 {
		if err := facets(ctx, tx, p, ss, terms, fuzzy, order, res); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// facets computes the requested facets over the FacetWindow best blobs.
func facets(ctx context.Context, tx pgx.Tx, p SearchParams, ss searchScope, terms []string, fuzzy bool, order string, res *SearchResult) error {
	var a sqlArgs
	cte := buildCTE(p, ss, terms, fuzzy, &a)
	var parts []string
	for _, f := range p.Facets {
		switch f {
		case "mime_type":
			parts = append(parts, `SELECT 'mime_type' AS facet, coalesce(b.mime_type, '') AS value, count(*) AS n
			  FROM win JOIN blobs b ON b.id = win.blob_id GROUP BY 2`)
		case "source":
			parts = append(parts, `SELECT 'source', s.code, count(*)
			  FROM win JOIN file_paths fp ON fp.id = win.path_id JOIN sources s ON s.id = fp.source_id GROUP BY 2`)
		case "mtime_year":
			parts = append(parts, `SELECT 'mtime_year', extract(year FROM to_timestamp(win.mtime) AT TIME ZONE 'UTC')::int::text, count(*)
			  FROM win GROUP BY 2`)
		}
	}
	if len(parts) == 0 {
		return nil
	}
	q := cte + `, win AS (SELECT blob_id, path_id, mtime FROM best ORDER BY ` + order + ` LIMIT ` + fmt.Sprint(FacetWindow) + `)
	  SELECT facet, value, n FROM (` + strings.Join(parts, " UNION ALL ") + `) f ORDER BY facet, n DESC, value`
	rows, err := tx.Query(ctx, q, a.vals...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var facet, value string
		var n int64
		if err := rows.Scan(&facet, &value, &n); err != nil {
			return err
		}
		res.Facets[facet] = append(res.Facets[facet], FacetValue{Value: value, Count: n})
	}
	res.FacetsApproximate = res.Total > FacetWindow
	return rows.Err()
}

// hydrateHits loads the blobs, their best paths and whether they have content,
// for the blobs of a result page. bestPathIDs (optional, parallel to blobIDs)
// puts the path that matched first.
func hydrateHits(ctx context.Context, tx pgx.Tx, blobIDs, bestPathIDs []int64, scores map[int64]float64, ss searchScope, maxPaths int) (map[int64]*SearchHit, error) {
	hits := make(map[int64]*SearchHit, len(blobIDs))
	brows, err := tx.Query(ctx, `SELECT id, blake3, size, mime_type FROM blobs WHERE id = ANY($1)`, blobIDs)
	if err != nil {
		return nil, err
	}
	for brows.Next() {
		var id int64
		h := &SearchHit{}
		if err := brows.Scan(&id, &h.Blake3, &h.Size, &h.MimeType); err != nil {
			brows.Close()
			return nil, err
		}
		h.Score = scores[id]
		hits[id] = h
	}
	brows.Close()
	if err := brows.Err(); err != nil {
		return nil, err
	}

	if maxPaths <= 0 {
		maxPaths = 5
	}
	var pa sqlArgs
	pBlobs, pBest := pa.add(blobIDs), pa.add(bestPathIDs)
	pCond := ss.cond(authz.Browse, &pa, "fp.source_id", "fp.folder")
	prows, err := tx.Query(ctx,
		`SELECT blob_id, code, folder, filename, mtime, cnt, version_id, source_id, owner FROM (
		   SELECT fp.blob_id, s.code, fp.folder, fp.filename, fp.mtime, fp.version_id::text AS version_id, s.id AS source_id, (SELECT username FROM users WHERE id = s.user_id) AS owner,
		          row_number() OVER (PARTITION BY fp.blob_id ORDER BY (fp.id = ANY(`+pBest+`)) DESC, fp.mtime DESC, fp.id) AS rn,
		          count(*) OVER (PARTITION BY fp.blob_id) AS cnt
		     FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		    WHERE fp.blob_id = ANY(`+pBlobs+`) AND fp.deleted_at IS NULL AND `+pCond+`) x
		  WHERE rn <= `+pa.add(maxPaths)+` ORDER BY blob_id, rn`, pa.vals...)
	if err != nil {
		return nil, err
	}
	for prows.Next() {
		var blobID int64
		var bp BlobPath
		var cnt int
		if err := prows.Scan(&blobID, &bp.Source, &bp.Folder, &bp.Filename, &bp.Mtime, &cnt, &bp.FileID, &bp.SourceID, &bp.Owner); err != nil {
			prows.Close()
			return nil, err
		}
		bp.Access = "owner"
		h := hits[blobID]
		h.Paths = append(h.Paths, bp)
		h.PathCount = cnt
	}
	prows.Close()
	if err := prows.Err(); err != nil {
		return nil, err
	}

	crows, err := tx.Query(ctx, `SELECT DISTINCT blob_id FROM blob_content WHERE blob_id = ANY($1)`, blobIDs)
	if err != nil {
		return nil, err
	}
	for crows.Next() {
		var id int64
		if err := crows.Scan(&id); err != nil {
			crows.Close()
			return nil, err
		}
		hits[id].HasContent = true
	}
	crows.Close()
	if err := crows.Err(); err != nil {
		return nil, err
	}
	return hits, nil
}
