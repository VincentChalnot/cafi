package tidy

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// PaperlessPlanName is the manual plan that holds the copy_to_paperless operations.
const PaperlessPlanName = "Paperless"

// maxPaperlessBatch bounds a decision on named documents.
const maxPaperlessBatch = 200

// protectedPrefixes are the subtrees that are never the source of an operation, for the given sources.
func (s *Store) protectedPrefixes(ctx context.Context, ids []int) ([]db.SourcePrefix, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id, code FROM sources WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	codes := map[int]string{}
	for rows.Next() {
		var id int
		var code string
		if err := rows.Scan(&id, &code); err != nil {
			rows.Close()
			return nil, err
		}
		codes[id] = code
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var out []db.SourcePrefix
	for _, p := range append(append([]string(nil), s.Layout.Protected...), s.Protected...) {
		src, pfx, _ := strings.Cut(p, ":")
		for id, code := range codes {
			if src == "*" || src == code {
				out = append(out, db.SourcePrefix{SourceID: id, Prefix: strings.Trim(pfx, "/")})
			}
		}
	}
	for id := range codes {
		folders, err := s.DB.ImmichFolders(ctx, id)
		if err != nil {
			return nil, err
		}
		for _, f := range folders {
			out = append(out, db.SourcePrefix{SourceID: id, Prefix: strings.Trim(f, "/")})
		}
	}
	return out, nil
}

// PaperlessCandidates lists the documents of the folders whose verdict falls in a category flagged for Paperless, one per content,
// that nobody settled yet (spec 10 §D): outside projects, Photos and Immich's subtrees, and not a copy a plan quarantines.
func (s *Store) PaperlessCandidates(ctx context.Context, sc authz.Scope, source, folder string, after *db.PaperlessCursor, limit int) ([]db.PaperlessCandidate, int, error) {
	verdicts, err := s.DB.PaperlessVerdicts(ctx, sc)
	if err != nil {
		return nil, 0, err
	}
	tax, _, err := s.DB.TidyTaxonomy(ctx)
	if err != nil {
		return nil, 0, err
	}
	var folders []db.PaperlessFolder
	seen := map[int]bool{}
	var ids []int
	for _, v := range verdicts {
		c, ok := resolveCategory(tax, v.Theme)
		if !ok || !c.Validated || !c.Paperless {
			continue
		}
		folders = append(folders, db.PaperlessFolder{SourceID: v.SourceID, FolderID: v.FolderID, Path: v.Path, Category: c.Canonical, Theme: v.Theme, Confidence: v.Confidence})
		if !seen[v.SourceID] {
			seen[v.SourceID] = true
			ids = append(ids, v.SourceID)
		}
	}
	if len(folders) == 0 {
		return nil, 0, nil
	}
	excl, err := s.protectedPrefixes(ctx, ids)
	if err != nil {
		return nil, 0, err
	}
	return s.DB.PaperlessCandidates(ctx, db.PaperlessFilter{Scope: sc, Folders: folders, Excluded: excl, Source: source, Path: folder, After: after, Limit: limit})
}

// Suggest is the informational title and tags of a document: nothing Paperless interprets.
func Suggest(filename, category string) (title string, tags []string) {
	title = strings.TrimSuffix(filename, path.Ext(filename))
	title = strings.TrimSpace(strings.NewReplacer("_", " ", "-", " ").Replace(title))
	if title == "" {
		title = filename
	}
	tags = []string{}
	if category != "" {
		tags = append(tags, strings.ToLower(category))
	}
	return title, tags
}

// PaperlessRequest is a decision on documents: named by content, or all the candidates of a folder.
type PaperlessRequest struct {
	Action  string   `json:"action"`
	Blake3s []string `json:"blake3s"`
	// FolderID: every candidate in the folder and below; Expected is the number the person confirmed.
	FolderID int64 `json:"folder_id"`
	Expected *int  `json:"expected"`
}

// PaperlessResult is what a decision did.
type PaperlessResult struct {
	Action  string         `json:"action"`
	Decided int            `json:"decided"`
	Created int            `json:"operations_created"`
	PlanID  int64          `json:"plan_id,omitempty"`
	Skipped map[string]int `json:"skipped"`
}

type paperlessTarget struct {
	db.PaperlessPath
	category, theme string
}

// PaperlessDecide sends documents to Paperless (a copy_to_paperless operation, accepted, in the caller's "Paperless" plan: nothing is
// copied here) or says they are not administrative documents (remembered per content). Saying it again changes nothing; the latest word
// wins, and "not administrative" withdraws an operation that was not executed. A document that is a duplicate of another is sent once: the decision is
// on the content. Documents named by their content are sent whatever their folder's verdict; the protected subtrees are never sent.
func (s *Store) PaperlessDecide(ctx context.Context, sc authz.Scope, userID int, req PaperlessRequest) (*PaperlessResult, error) {
	switch req.Action {
	case db.PaperlessSend, db.PaperlessNotAdmin:
	default:
		return nil, invalid("action must be send or not_admin")
	}
	if (len(req.Blake3s) == 0) == (req.FolderID == 0) {
		return nil, invalid("give blake3s or folder_id")
	}
	if len(req.Blake3s) > maxPaperlessBatch {
		return nil, invalid("at most %d documents at a time", maxPaperlessBatch)
	}
	if !sc.CanSomewhere(authz.Content) || (req.Action == db.PaperlessSend && !sc.CanSomewhere(authz.Plan)) {
		return nil, fmt.Errorf("%w: this needs the content and plan permissions", ErrForbidden)
	}
	res := &PaperlessResult{Action: req.Action, Skipped: map[string]int{}}
	var targets []paperlessTarget
	if req.FolderID != 0 {
		f, err := s.DB.GetFolderByID(ctx, sc, req.FolderID)
		if err != nil {
			if errors.Is(err, db.ErrNotFound) {
				return nil, ErrNotFound
			}
			return nil, err
		}
		if req.Expected == nil {
			return nil, invalid("expected is required with folder_id: the number of documents the person confirmed")
		}
		cands, total, err := s.PaperlessCandidates(ctx, sc, f.SourceCode, f.Path, nil, 0)
		if err != nil {
			return nil, err
		}
		if total != *req.Expected {
			return nil, fmt.Errorf("%w: the folder now holds %d candidate documents, not %d", ErrConflict, total, *req.Expected)
		}
		for _, c := range cands {
			targets = append(targets, paperlessTarget{PaperlessPath: db.PaperlessPath{BlobID: c.BlobID, Blake3: c.Blake3, Mime: c.Mime, Size: c.Size, SourceID: c.SourceID,
				SourceCode: c.SourceCode, Folder: c.Folder, Filename: c.Filename}, category: c.Category, theme: c.Theme})
		}
	} else {
		paths, err := s.DB.PaperlessPaths(ctx, sc, req.Blake3s)
		if err != nil {
			return nil, err
		}
		var ids []int
		codes := map[int]string{}
		for _, ps := range paths {
			for _, p := range ps {
				ids, codes[p.SourceID] = append(ids, p.SourceID), p.SourceCode
			}
		}
		prot, err := s.protectedFunc(ctx, s.DB.Queries, ids, codes)
		if err != nil {
			return nil, err
		}
		done := map[string]bool{}
		for _, h := range req.Blake3s {
			if done[h] {
				continue
			}
			done[h] = true
			var pick *db.PaperlessPath
			protected := false
			for i, p := range paths[h] {
				switch {
				case prot(p.SourceCode, p.Folder):
					protected = true
				case req.Action == db.PaperlessSend && !sc.Can(authz.Plan, p.SourceID, p.Folder):
				default:
					pick = &paths[h][i]
				}
				if pick != nil {
					break
				}
			}
			switch {
			case pick != nil:
				targets = append(targets, paperlessTarget{PaperlessPath: *pick})
			case protected:
				res.Skipped["protected"]++
			case len(paths[h]) == 0:
				res.Skipped["not_found"]++
			default:
				res.Skipped["no_plan_permission"]++
			}
		}
	}
	if len(targets) == 0 {
		return res, nil
	}
	current, err := s.DB.PaperlessDecisions(ctx, hashesOf(targets))
	if err != nil {
		return nil, err
	}
	var planID int64
	if req.Action == db.PaperlessSend {
		if planID, err = s.manualPlan(ctx, sc, userID, PaperlessPlanName); err != nil {
			return nil, err
		}
		res.PlanID = planID
	}
	touched := map[int64]bool{}
	for _, t := range targets {
		if c, ok := current[t.Blake3]; ok && c.Action == req.Action {
			res.Skipped["already_"+req.Action]++
			continue
		}
		plans, created, err := s.paperlessOne(ctx, userID, req.Action, planID, t)
		if err != nil {
			return nil, err
		}
		for _, p := range plans {
			touched[p] = true
		}
		res.Decided++
		if created {
			res.Created++
		}
	}
	for p := range touched {
		if err := s.recompute(ctx, p); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func hashesOf(ts []paperlessTarget) []string {
	out := make([]string, 0, len(ts))
	for _, t := range ts {
		out = append(out, t.Blake3)
	}
	return out
}

// paperlessOne records the decision on one content and makes or withdraws its operation.
func (s *Store) paperlessOne(ctx context.Context, userID int, action string, planID int64, t paperlessTarget) (plans []int64, created bool, err error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var opID *int64
	switch action {
	case db.PaperlessSend:
		title, tags := Suggest(t.Filename, t.category)
		rat := map[string]any{"title": title, "tags": tags, "filename": t.Filename, "mime": t.Mime}
		if t.category != "" {
			rat["category"], rat["theme"] = t.category, t.theme
		}
		src := join(t.Folder, t.Filename)
		var id int64
		err := tx.QueryRow(ctx, `
			INSERT INTO tidy_ops (plan_id, seq, kind, state, node_type, src_source_id, src_path, blake3, basis, rationale, impact_bytes, impact_files, state_by, state_at)
			VALUES ($1, 0, 'copy_to_paperless', 'accepted', 'file', $2, $3, $4, $5, $6, $7, 1, $8, now())
			ON CONFLICT (plan_id, kind, src_source_id, src_path) WHERE state <> 'rejected' DO NOTHING RETURNING id`,
			planID, t.SourceID, src, t.Blake3, jsonb(Basis{Blake3: t.Blake3}), jsonb(rat), t.Size, userID).Scan(&id)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			// An operation for this very path is already there: the decision points at it.
			if err := tx.QueryRow(ctx, `SELECT id FROM tidy_ops WHERE plan_id = $1 AND kind = 'copy_to_paperless' AND src_source_id = $2 AND src_path = $3 AND state <> 'rejected'`,
				planID, t.SourceID, src).Scan(&id); err != nil {
				return nil, false, err
			}
		case err != nil:
			return nil, false, err
		default:
			if err := event(ctx, tx, id, userID, "proposed", "", StateAccepted, map[string]any{"paperless": true}, nil); err != nil {
				return nil, false, err
			}
			created = true
		}
		opID = &id
		plans = append(plans, planID)
	default:
		rows, err := tx.Query(ctx, `
			UPDATE tidy_ops o SET state = 'rejected', state_by = $2, state_at = now()
			 FROM (SELECT id, state FROM tidy_ops WHERE kind = 'copy_to_paperless' AND blake3 = $1 AND state IN ('proposed', 'accepted', 'edited') FOR UPDATE) old
			 WHERE o.id = old.id RETURNING o.id, o.plan_id, old.state`, t.Blake3, userID)
		if err != nil {
			return nil, false, err
		}
		type wd struct {
			id, plan int64
			from     string
		}
		var withdrawn []wd
		for rows.Next() {
			var w wd
			if err := rows.Scan(&w.id, &w.plan, &w.from); err != nil {
				rows.Close()
				return nil, false, err
			}
			withdrawn = append(withdrawn, w)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, false, err
		}
		for _, w := range withdrawn {
			if err := event(ctx, tx, w.id, userID, "rejected", w.from, StateRejected, map[string]any{"reason": "not_an_administrative_document"}, nil); err != nil {
				return nil, false, err
			}
			plans = append(plans, w.plan)
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO paperless_decisions (blob_id, action, op_id, decided_by) VALUES ($1, $2, $3, $4)`, t.BlobID, action, opID, userID); err != nil {
		return nil, false, err
	}
	return plans, created, tx.Commit(ctx)
}
