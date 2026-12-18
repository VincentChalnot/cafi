package db

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
)

// SharedSearchParams is a search over the files other people shared with the
// user. The filename arm sees every received file but only its name, size, type
// and date; the content arm only the files received with content access. No hash,
// private path or embedding is ever read, and the semantic arm is not offered:
// vectors are the owner's.
type SharedSearchParams struct {
	Q            string
	SpaceID      string // "" = every received space
	Arms         []string
	K            int
	Weights      Weights
	MimePrefixes []string
	SizeMin      *int64
	SizeMax      *int64
	MtimeFrom    *int64
	MtimeTo      *int64
	Limit        int
	Offset       int
	Timeout      time.Duration
}

// SharedHit is one received file. Highlights are only ever set for content access.
type SharedHit struct {
	SpaceFile
	Score      float64
	MatchedOn  []string
	Highlights []Highlight
}

// SharedSearchResult is a page of received files.
type SharedSearchResult struct {
	Total           int64
	TotalIsEstimate bool
	Hits            []SharedHit
	Fuzzy           bool
}

// SearchShared runs the filename and content arms over the received files and
// fuses them like SearchFused. A file reachable through several spaces appears
// once, with the most generous access.
func (d *DB) SearchShared(ctx context.Context, userID int, p SharedSearchParams) (*SharedSearchResult, error) {
	terms := SearchTerms(p.Q)
	res, err := d.searchSharedOnce(ctx, userID, p, terms, false)
	if err != nil {
		return nil, err
	}
	if res.Total == 0 && len(terms) > 0 && p.Offset == 0 && slices.Contains(p.Arms, ArmFilename) {
		if fuzzy, err := d.searchSharedOnce(ctx, userID, p, terms, true); err != nil {
			return nil, err
		} else if fuzzy.Total > 0 {
			return fuzzy, nil
		}
	}
	return res, nil
}

func (p SharedSearchParams) filters(a *sqlArgs) []string {
	var w []string
	if p.SpaceID != "" {
		w = append(w, "sf.space_id = "+a.add(p.SpaceID))
	}
	if len(p.MimePrefixes) > 0 {
		pats := make([]string, len(p.MimePrefixes))
		for i, m := range p.MimePrefixes {
			pats[i] = likeEscape(m) + "%"
		}
		w = append(w, "b.mime_type LIKE ANY("+a.add(pats)+")")
	}
	if p.SizeMin != nil {
		w = append(w, "b.size >= "+a.add(*p.SizeMin))
	}
	if p.SizeMax != nil {
		w = append(w, "b.size <= "+a.add(*p.SizeMax))
	}
	if p.MtimeFrom != nil {
		w = append(w, "fp.mtime >= "+a.add(*p.MtimeFrom))
	}
	if p.MtimeTo != nil {
		w = append(w, "fp.mtime < "+a.add(*p.MtimeTo))
	}
	return w
}

const sharedCols = `sf.version_id::text, sf.folder, sf.filename, b.size, b.mime_type, fp.mtime, sf.owner, sf.space_id::text, sf.access`

func scanSharedFile(rows pgx.Rows, extra ...any) (SpaceFile, error) {
	var f SpaceFile
	err := rows.Scan(append([]any{&f.FileID, &f.Folder, &f.Filename, &f.Size, &f.MimeType, &f.Mtime, &f.Owner, &f.SpaceID, &f.Access}, extra...)...)
	return f, err
}

func (d *DB) searchSharedOnce(ctx context.Context, userID int, p SharedSearchParams, terms []string, fuzzy bool) (*SharedSearchResult, error) {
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
	if p.K <= 0 {
		p.K = 200
	}
	if p.Weights.RRFK == 0 {
		p.Weights = Weights{Filename: 1, Content: 1, Semantic: 1, RRFK: 60}
	}
	type entry struct {
		file  SpaceFile
		hl    []*Highlight
		score float64
		arms  []string
		// order is the first arm rank, for ties.
		order int
	}
	byID := map[string]*entry{}
	var ids []string
	touch := func(f SpaceFile) *entry {
		e := byID[f.FileID]
		if e == nil {
			e = &entry{file: f, order: len(ids)}
			byID[f.FileID] = e
			ids = append(ids, f.FileID)
		}
		return e
	}
	weights := map[string]float64{ArmFilename: p.Weights.Filename, ArmContent: p.Weights.Content}
	estimate := false
	for _, arm := range p.Arms {
		var ranked []string
		switch arm {
		case ArmFilename:
			var a sqlArgs
			where := append([]string{"sf.user_id = " + a.add(userID)}, p.filters(&a)...)
			if p.SpaceID == "" {
				where = append(where, "sf.access <> 'owner'") // the owner's own files are searched as personal ones
			}
			for _, t := range terms {
				ph := a.add(t)
				m := "pdb.match(" + ph + "::text)"
				if fuzzy && len([]rune(t)) >= 4 && !strings.ContainsFunc(t, unicode.IsDigit) { // typos in words, never in numbers
					m = "pdb.match(" + ph + "::text, distance => 1)"
				}
				where = append(where, "fp.filename @@@ "+m)
			}
			rows, err := tx.Query(ctx, `SELECT `+sharedCols+` FROM space_files sf JOIN file_paths fp ON fp.id = sf.id JOIN blobs b ON b.id = sf.blob_id
				WHERE `+strings.Join(where, " AND ")+` ORDER BY fp.mtime DESC, sf.version_id, (sf.access = 'content') DESC, sf.space_id LIMIT `+fmt.Sprint(p.K*2), a.vals...)
			if err != nil {
				return nil, err
			}
			seen := map[string]bool{}
			for rows.Next() {
				f, err := scanSharedFile(rows)
				if err != nil {
					rows.Close()
					return nil, err
				}
				if seen[f.FileID] || len(ranked) >= p.K {
					continue
				}
				seen[f.FileID] = true
				touch(f)
				ranked = append(ranked, f.FileID)
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return nil, err
			}
		case ArmContent:
			if len(terms) == 0 {
				continue
			}
			var a sqlArgs
			var match []string
			for _, t := range terms {
				match = append(match, "bc.content @@@ pdb.match("+a.add(t)+"::text)")
			}
			where := append([]string{"sf.user_id = " + a.add(userID), "sf.access IN ('content', 'owner')", "(" + strings.Join(match, " OR ") + ")"}, p.filters(&a)...)
			rows, err := tx.Query(ctx, `SELECT `+sharedCols+`, bc.id, bc.processor_code, bc.block_kind, bc.block_index
				FROM blob_content bc JOIN space_files sf ON sf.blob_id = bc.blob_id JOIN file_paths fp ON fp.id = sf.id JOIN blobs b ON b.id = bc.blob_id
				WHERE `+strings.Join(where, " AND ")+` ORDER BY pdb.score(bc.id) DESC, bc.id LIMIT `+fmt.Sprint(p.K*3), a.vals...)
			if err != nil {
				return nil, err
			}
			seen := map[string]bool{}
			for rows.Next() {
				var h Highlight
				f, err := scanSharedFile(rows, &h.contentID, &h.Processor, &h.Kind, &h.Index)
				if err != nil {
					rows.Close()
					return nil, err
				}
				h.Arm = ArmContent
				e := touch(f)
				if len(e.hl) < 3 {
					e.hl = append(e.hl, &h)
				}
				if !seen[f.FileID] && len(ranked) < p.K {
					seen[f.FileID] = true
					ranked = append(ranked, f.FileID)
				}
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return nil, err
			}
		}
		estimate = estimate || len(ranked) >= p.K
		for rank, id := range ranked {
			e := byID[id]
			e.score += weights[arm] / float64(p.Weights.RRFK+rank+1)
			e.arms = append(e.arms, arm)
		}
	}
	sort.SliceStable(ids, func(i, j int) bool {
		a, b := byID[ids[i]], byID[ids[j]]
		if math.Abs(a.score-b.score) > 1e-12 {
			return a.score > b.score
		}
		return a.order < b.order
	})
	res := &SharedSearchResult{Fuzzy: fuzzy, Total: int64(len(ids)), TotalIsEstimate: estimate}
	lo, hi := min(p.Offset, len(ids)), min(p.Offset+p.Limit, len(ids))
	var toRender []*Highlight
	for _, id := range ids[lo:hi] {
		e := byID[id]
		h := SharedHit{SpaceFile: e.file, Score: e.score, MatchedOn: e.arms}
		for _, hl := range e.hl {
			h.Highlights = append(h.Highlights, *hl)
		}
		res.Hits = append(res.Hits, h)
	}
	for i := range res.Hits {
		for j := range res.Hits[i].Highlights {
			toRender = append(toRender, &res.Hits[i].Highlights[j])
		}
	}
	if err := fillSnippets(ctx, tx, toRender, terms); err != nil {
		return nil, err
	}
	return res, nil
}
