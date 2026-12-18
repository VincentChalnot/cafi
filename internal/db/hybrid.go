package db

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/jackc/pgx/v5"
)

// Retrieval arms of a fused search (spec 06 §5.1).
const (
	ArmFilename = "filename"
	ArmContent  = "content"
	ArmSemantic = "semantic"
)

// Weights are the fusion weights of the arms and the RRF constant.
type Weights struct {
	Filename, Content, Semantic float64
	RRFK                        int
}

// FusedParams is a search over several arms. The filters are those of
// SearchParams (Limit/Offset page the fused list).
type FusedParams struct {
	SearchParams
	Arms []string
	// K is the number of candidates each arm returns.
	K       int
	Weights Weights
	// QueryVec and Model drive the semantic arm.
	QueryVec []float32
	Model    *EmbedModel
}

// Highlight is a block (or chunk of a block) that made a blob match.
type Highlight struct {
	Processor string
	Kind      string
	Index     int
	Start     int
	End       int
	Snippet   string
	Arm       string
	contentID int64
	dist      float64
}

// FusedHit is a blob of a fused result.
type FusedHit struct {
	SearchHit
	MatchedOn  []string
	Highlights []Highlight
}

// FusedResult is the outcome of SearchFused.
type FusedResult struct {
	Total           int64
	TotalIsEstimate bool
	Hits            []FusedHit
	Facets          map[string][]FacetValue
	Fuzzy           bool
}

type armRow struct {
	blob int64
	hl   *Highlight
}

// eligibleCond restricts rows of blobs b (and, through EXISTS, their paths) to
// what the filters allow.
func (p SearchParams) eligibleCond(ss searchScope, perm authz.Perm, a *sqlArgs) string {
	conds := []string{"EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL AND " + ss.cond(perm, a, "fp.source_id", "fp.folder") + p.pathFilters(a) + ")"}
	if len(p.MimePrefixes) > 0 {
		pats := make([]string, len(p.MimePrefixes))
		for i, m := range p.MimePrefixes {
			pats[i] = likeEscape(m) + "%"
		}
		conds = append(conds, "b.mime_type LIKE ANY("+a.add(pats)+")")
	}
	if p.SizeMin != nil {
		conds = append(conds, "b.size >= "+a.add(*p.SizeMin))
	}
	if p.SizeMax != nil {
		conds = append(conds, "b.size <= "+a.add(*p.SizeMax))
	}
	return strings.Join(conds, " AND ")
}

// pathFilters are the conditions of the filters that apply to one path (fp), each
// preceded by AND.
func (p SearchParams) pathFilters(a *sqlArgs) string {
	var s string
	if p.PathPrefix != "" {
		eq := a.add(p.PathPrefix)
		like := a.add(likeEscape(p.PathPrefix) + "/%")
		s += " AND (fp.folder = " + eq + " OR fp.folder LIKE " + like + ")"
	}
	if p.MtimeFrom != nil {
		s += " AND fp.mtime >= " + a.add(*p.MtimeFrom)
	}
	if p.MtimeTo != nil {
		s += " AND fp.mtime < " + a.add(*p.MtimeTo)
	}
	return s
}

// noContent is true when the filters ask for blobs without extracted content:
// the content and semantic arms rank blocks and chunks of extracted content, so
// they cannot match any (has_content=true is satisfied by every row they read).
func (p SearchParams) noContent() bool { return p.HasContent != nil && !*p.HasContent }

// armWindowMax bounds the blocks or chunks one arm reads to find K distinct blobs.
const armWindowMax = 20000

// distinctWindow reads the ranked blocks (or chunks) of an arm until they hold k
// distinct blobs, so that one long document cannot crowd the others out of the
// first 3·k rows. run(limit) returns the best limit rows. The window grows
// geometrically up to armWindowMax; truncated says the cap was reached with
// fewer than k blobs and more rows to read: the arm's list may be incomplete.
func distinctWindow(k int, run func(limit int) ([]armRow, error)) (rows []armRow, truncated bool, err error) {
	limit := k * 3
	for {
		if rows, err = run(limit); err != nil {
			return nil, false, err
		}
		if len(rows) < limit {
			return rows, false, nil // every matching row was read
		}
		distinct := map[int64]bool{}
		for _, r := range rows {
			distinct[r.blob] = true
		}
		if len(distinct) >= k {
			return rows, false, nil
		}
		if limit >= armWindowMax {
			return rows, true, nil
		}
		limit = min(limit*4, armWindowMax)
	}
}

// exactFilenames returns the candidate blobs one of whose live, visible paths
// is named exactly like the query (whole file name, case-insensitive).
func exactFilenames(ctx context.Context, tx pgx.Tx, p SearchParams, ss searchScope, blobs []int64) (map[int64]bool, error) {
	name := strings.TrimSpace(p.Q)
	if name == "" || len(blobs) == 0 {
		return nil, nil
	}
	a := sqlArgs{vals: []any{blobs, name}}
	rows, err := tx.Query(ctx, `SELECT DISTINCT fp.blob_id FROM file_paths fp
		 WHERE fp.blob_id = ANY($1) AND fp.deleted_at IS NULL AND lower(fp.filename) = lower($2) AND `+
		ss.cond(authz.Browse, &a, "fp.source_id", "fp.folder")+p.pathFilters(&a), a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]bool{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = true
	}
	return out, rows.Err()
}

func (p SearchParams) filtered() bool {
	return len(p.Sources) > 0 || len(p.MimePrefixes) > 0 || p.PathPrefix != "" || p.SizeMin != nil || p.SizeMax != nil || p.MtimeFrom != nil || p.MtimeTo != nil
}

// ExactScanBelow is the number of candidate chunks under which a filtered
// semantic search scans them exactly instead of through the HNSW index, which
// applies filters after the scan and can return fewer than K rows (spec 06 §5.1).
// A variable so tests can force the index path.
var ExactScanBelow = 20000

// SearchFused runs the requested arms with the same filters, fuses them with
// reciprocal rank fusion and aggregates to blobs.
func (d *DB) SearchFused(ctx context.Context, sc authz.Scope, p FusedParams) (*FusedResult, error) {
	sourceIDs, missing, err := d.SourceIDsByCode(ctx, sc, p.Sources)
	if err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		return nil, &UnknownSourcesError{Codes: missing}
	}
	ss := searchScope{ids: sourceIDs, sc: sc}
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
	if _, err := tx.Exec(ctx, "SET LOCAL work_mem = '64MB'"); err != nil {
		return nil, err
	}
	terms := SearchTerms(p.Q)
	res := &FusedResult{Facets: map[string][]FacetValue{}}

	type ranked struct {
		blobs []int64
		hl    map[int64][]*Highlight
		full  bool // returned K blobs, or an incomplete window: more may exist
	}
	armResults := map[string]*ranked{}
	for _, arm := range p.Arms {
		r := &ranked{hl: map[int64][]*Highlight{}}
		var rows []armRow
		truncated := false
		switch {
		case arm != ArmFilename && p.noContent():
			// Contradictory with the filter: no block or chunk can belong to a blob without content.
		case arm == ArmFilename:
			var a sqlArgs
			cte := buildCTE(p.SearchParams, ss, terms, false, &a)
			rs, err := tx.Query(ctx, cte+fmt.Sprintf(` SELECT blob_id FROM best ORDER BY score DESC, blob_id LIMIT %d`, p.K), a.vals...)
			if err != nil {
				return nil, err
			}
			for rs.Next() {
				var id int64
				if err := rs.Scan(&id); err != nil {
					rs.Close()
					return nil, err
				}
				rows = append(rows, armRow{blob: id})
			}
			rs.Close()
			if err := rs.Err(); err != nil {
				return nil, err
			}
		case arm == ArmContent:
			if rows, truncated, err = d.contentArm(ctx, tx, p, ss, terms); err != nil {
				return nil, err
			}
		case arm == ArmSemantic:
			if rows, truncated, err = d.semanticArm(ctx, tx, p, ss); err != nil {
				return nil, err
			}
		}
		seen := map[int64]bool{}
		for _, row := range rows {
			if !seen[row.blob] {
				if len(r.blobs) >= p.K {
					continue
				}
				seen[row.blob] = true
				r.blobs = append(r.blobs, row.blob)
			}
			if row.hl != nil && len(r.hl[row.blob]) < 3 {
				r.hl[row.blob] = append(r.hl[row.blob], row.hl)
			}
		}
		r.full = len(r.blobs) >= p.K || truncated
		armResults[arm] = r
	}
	// An exact filename match is what the user typed: it goes before anything the
	// fusion scores, whatever the other arms found.
	var exact map[int64]bool
	if fn := armResults[ArmFilename]; fn != nil {
		if exact, err = exactFilenames(ctx, tx, p.SearchParams, ss, fn.blobs); err != nil {
			return nil, err
		}
	}

	// Reciprocal rank fusion: no calibration between BM25 scores and cosine
	// distances. Exact filename matches are placed first (below), then the fused order.
	weight := map[string]float64{ArmFilename: p.Weights.Filename, ArmContent: p.Weights.Content, ArmSemantic: p.Weights.Semantic}
	score := map[int64]float64{}
	matched := map[int64][]string{}
	var order []int64
	for _, arm := range p.Arms {
		for rank, id := range armResults[arm].blobs {
			if _, ok := score[id]; !ok {
				order = append(order, id)
			}
			score[id] += weight[arm] / float64(p.Weights.RRFK+rank+1)
			matched[id] = append(matched[id], arm)
		}
		if armResults[arm].full {
			res.TotalIsEstimate = true
		}
	}
	hasArm := func(id int64, arm string) bool {
		for _, a := range matched[id] {
			if a == arm {
				return true
			}
		}
		return false
	}
	sort.SliceStable(order, func(i, j int) bool {
		a, b := order[i], order[j]
		if exact[a] != exact[b] {
			return exact[a]
		}
		if math.Abs(score[a]-score[b]) > 1e-12 {
			return score[a] > score[b]
		}
		// A tie: an exact filename match is what the user typed, it goes first.
		if fa, fb := hasArm(a, ArmFilename), hasArm(b, ArmFilename); fa != fb {
			return fa
		}
		return a < b
	})
	res.Total = int64(len(order))
	lo := min(p.Offset, len(order))
	hi := min(p.Offset+p.Limit, len(order))
	page := order[lo:hi]
	if len(page) == 0 {
		return res, nil
	}

	scores := map[int64]float64{}
	for _, id := range page {
		scores[id] = score[id]
	}
	hits, err := hydrateHits(ctx, tx, page, nil, scores, ss, p.MaxPaths)
	if err != nil {
		return nil, err
	}
	// Highlights: best three blocks over the arms, the semantic ones first.
	var toRender []*Highlight
	for _, id := range page {
		fh := FusedHit{SearchHit: *hits[id], MatchedOn: matched[id]}
		for _, arm := range []string{ArmSemantic, ArmContent} {
			r := armResults[arm]
			if r == nil {
				continue
			}
			for _, h := range r.hl[id] {
				if len(fh.Highlights) >= 3 {
					break
				}
				fh.Highlights = append(fh.Highlights, *h)
			}
		}
		res.Hits = append(res.Hits, fh)
	}
	for i := range res.Hits {
		for j := range res.Hits[i].Highlights {
			toRender = append(toRender, &res.Hits[i].Highlights[j])
		}
	}
	if err := fillSnippets(ctx, tx, toRender, terms); err != nil {
		return nil, err
	}
	if len(p.Facets) > 0 {
		if err := fusedFacets(ctx, tx, order, p.Facets, ss, res); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// contentArm is BM25 over blob_content: blocks matching any term (the ranking
// decides what a natural-language query keeps), best blocks first.
func (d *DB) contentArm(ctx context.Context, tx pgx.Tx, p FusedParams, ss searchScope, terms []string) ([]armRow, bool, error) {
	if len(terms) == 0 {
		return nil, false, nil
	}
	var a sqlArgs
	var match []string
	for _, t := range terms {
		match = append(match, "bc.content @@@ pdb.match("+a.add(t)+"::text)")
	}
	query := fmt.Sprintf(`
		SELECT bc.id, bc.blob_id, bc.processor_code, bc.block_kind, bc.block_index
		  FROM blob_content bc JOIN blobs b ON b.id = bc.blob_id
		 WHERE (%s) AND %s
		 ORDER BY pdb.score(bc.id) DESC, bc.id LIMIT `, strings.Join(match, " OR "), p.eligibleCond(ss, authz.Content, &a))
	return distinctWindow(p.K, func(limit int) ([]armRow, error) {
		rows, err := tx.Query(ctx, query+fmt.Sprint(limit), a.vals...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []armRow
		for rows.Next() {
			var h Highlight
			var blob int64
			if err := rows.Scan(&h.contentID, &blob, &h.Processor, &h.Kind, &h.Index); err != nil {
				return nil, err
			}
			h.Arm = ArmContent
			out = append(out, armRow{blob: blob, hl: &h})
		}
		return out, rows.Err()
	})
}

// semanticArm is nearest neighbours of the query vector over the chunks of the
// active model. A filtered query would lose rows to the filter applied after
// an HNSW scan: iterative scans keep scanning until K rows pass, and when the
// filter leaves few candidates they are scanned exactly instead.
func (d *DB) semanticArm(ctx context.Context, tx pgx.Tx, p FusedParams, ss searchScope) ([]armRow, bool, error) {
	if p.Model == nil || len(p.QueryVec) != p.Model.Dimension {
		return nil, false, fmt.Errorf("semantic search needs a query vector of the model's %d dimensions", func() int {
			if p.Model == nil {
				return 0
			}
			return p.Model.Dimension
		}())
	}
	cast := VectorCast(p.Model.Dimension)
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL hnsw.ef_search = %d", max(100, p.K*2))); err != nil {
		return nil, false, err
	}
	if _, err := tx.Exec(ctx, "SET LOCAL hnsw.iterative_scan = relaxed_order"); err != nil {
		return nil, false, err
	}
	if _, err := tx.Exec(ctx, "SET LOCAL hnsw.max_scan_tuples = 200000"); err != nil {
		return nil, false, err
	}
	var a sqlArgs
	model := a.add(p.Model.ID)
	where := "be.model_id = " + model + " AND " + p.eligibleCond(ss, authz.Content, &a)
	if p.filtered() {
		var n int
		if err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM (SELECT 1 FROM blob_embeddings be JOIN blob_content bc ON bc.id = be.content_id JOIN blobs b ON b.id = bc.blob_id
			WHERE %s LIMIT %d) c`, where, ExactScanBelow+1), a.vals...).Scan(&n); err != nil {
			return nil, false, err
		}
		if n <= ExactScanBelow {
			if _, err := tx.Exec(ctx, "SET LOCAL enable_indexscan = off"); err != nil {
				return nil, false, err
			}
		}
	}
	vec := a.add(VecText(p.QueryVec))
	dist := fmt.Sprintf("be.embedding::%s OPERATOR(public.<=>) %s::%s", cast, vec, cast)
	query := fmt.Sprintf(`
		SELECT bc.id, bc.blob_id, bc.processor_code, bc.block_kind, bc.block_index, be.char_start, be.char_end, %s AS dist
		  FROM blob_embeddings be JOIN blob_content bc ON bc.id = be.content_id JOIN blobs b ON b.id = bc.blob_id
		 WHERE %s
		 ORDER BY %s LIMIT `, dist, where, dist)
	return distinctWindow(p.K, func(limit int) ([]armRow, error) {
		rows, err := tx.Query(ctx, query+fmt.Sprint(limit), a.vals...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []armRow
		for rows.Next() {
			var h Highlight
			var blob int64
			if err := rows.Scan(&h.contentID, &blob, &h.Processor, &h.Kind, &h.Index, &h.Start, &h.End, &h.dist); err != nil {
				return nil, err
			}
			h.Arm = ArmSemantic
			out = append(out, armRow{blob: blob, hl: &h})
		}
		return out, rows.Err()
	})
}

// fillSnippets sets what the highlights show, cutting it in SQL so whole blocks
// are not shipped: the chunk itself for a semantic highlight (its character
// range is known), a window of 200 characters around the first matching term
// for a content one, with the terms marked.
func fillSnippets(ctx context.Context, tx pgx.Tx, hls []*Highlight, terms []string) error {
	if len(hls) == 0 {
		return nil
	}
	if terms == nil {
		terms = []string{}
	}
	n := len(hls)
	ks, cids, sem, starts, lens := make([]int32, n), make([]int64, n), make([]bool, n), make([]int32, n), make([]int32, n)
	for i, h := range hls {
		ks[i], cids[i], sem[i] = int32(i), h.contentID, h.Arm == ArmSemantic
		starts[i], lens[i] = int32(h.Start+1), int32(min(h.End-h.Start, 300))
	}
	rows, err := tx.Query(ctx, `
		SELECT u.k, w.pos, substr(c.content, w.pos, CASE WHEN u.sem THEN u.l ELSE 200 END)
		  FROM unnest($1::int[], $2::bigint[], $3::bool[], $4::int[], $5::int[]) AS u(k, cid, sem, s, l)
		  JOIN blob_content c ON c.id = u.cid
		  CROSS JOIN LATERAL (SELECT CASE WHEN u.sem THEN u.s
		        ELSE greatest(coalesce((SELECT min(nullif(position(t IN lower(c.content)), 0)) FROM unnest($6::text[]) t), 1) - 60, 1) END AS pos) w`,
		ks, cids, sem, starts, lens, terms)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var k, pos int
		var text string
		if err := rows.Scan(&k, &pos, &text); err != nil {
			return err
		}
		h := hls[k]
		if h.Arm == ArmSemantic {
			h.Snippet = text
			continue
		}
		h.Start, h.End = pos-1, pos-1+utf8.RuneCountInString(text)
		h.Snippet = markTerms(text, terms)
	}
	return rows.Err()
}

// markTerms wraps the occurrences of the terms in <mark>.
func markTerms(text string, terms []string) string {
	lower := strings.ToLower(text)
	if len([]rune(lower)) != len([]rune(text)) {
		return text // case folding changed the length: no safe offsets
	}
	r, lr := []rune(text), []rune(lower)
	marked := make([]bool, len(r))
	for _, t := range terms {
		tr := []rune(t)
		if len(tr) == 0 {
			continue
		}
		for i := 0; i+len(tr) <= len(lr); i++ {
			if string(lr[i:i+len(tr)]) == t {
				for j := i; j < i+len(tr); j++ {
					marked[j] = true
				}
			}
		}
	}
	var b strings.Builder
	in := false
	for i, ch := range r {
		if marked[i] && !in {
			b.WriteString("<mark>")
			in = true
		} else if !marked[i] && in {
			b.WriteString("</mark>")
			in = false
		}
		b.WriteRune(ch)
	}
	if in {
		b.WriteString("</mark>")
	}
	return b.String()
}

// fusedFacets counts the facets over the fused candidate window.
func fusedFacets(ctx context.Context, tx pgx.Tx, window []int64, facets []string, ss searchScope, res *FusedResult) error {
	for _, f := range facets {
		var q string
		switch f {
		case "mime_type":
			q = `SELECT coalesce(b.mime_type, ''), count(*) FROM blobs b WHERE b.id = ANY($1) GROUP BY 1 ORDER BY 2 DESC, 1`
		case "source":
			q = `SELECT s.code, count(DISTINCT fp.blob_id) FROM file_paths fp JOIN sources s ON s.id = fp.source_id
			      WHERE fp.blob_id = ANY($1) AND fp.deleted_at IS NULL AND %s GROUP BY 1 ORDER BY 2 DESC, 1`
		case "mtime_year":
			q = `SELECT extract(year FROM to_timestamp(m.mtime) AT TIME ZONE 'UTC')::int::text, count(*)
			       FROM (SELECT max(fp.mtime) AS mtime FROM file_paths fp WHERE fp.blob_id = ANY($1) AND fp.deleted_at IS NULL AND %s GROUP BY fp.blob_id) m
			      GROUP BY 1 ORDER BY 2 DESC, 1`
		default:
			continue
		}
		var rows pgx.Rows
		var err error
		if f == "mime_type" {
			rows, err = tx.Query(ctx, q, window)
		} else {
			a := sqlArgs{vals: []any{window}}
			rows, err = tx.Query(ctx, fmt.Sprintf(q, ss.cond(authz.Browse, &a, "fp.source_id", "fp.folder")), a.vals...)
		}
		if err != nil {
			return err
		}
		for rows.Next() {
			var v FacetValue
			if err := rows.Scan(&v.Value, &v.Count); err != nil {
				rows.Close()
				return err
			}
			res.Facets[f] = append(res.Facets[f], v)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return nil
}
