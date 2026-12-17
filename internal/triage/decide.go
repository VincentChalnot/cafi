package triage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
)

// Action is one decision on a card.
type Action struct {
	ExpectedDecisionID int64  `json:"expected_decision_id"`
	FolderID           int64  `json:"folder_id"`
	Action             string `json:"action"` // accept | correct
	Kind               string `json:"kind"`
	Theme              string `json:"theme"`
	Note               string `json:"note"`
}

// DecideRequest is a batch of decisions.
type DecideRequest struct {
	Actions []Action `json:"actions"`
	// ApplyToSimilarOf names the card (one of Actions) whose verdict goes to ApplyTo: folders that must be among
	// what the similar-siblings list of that card shows.
	ApplyToSimilarOf int64   `json:"apply_to_similar_of"`
	ApplyTo          []int64 `json:"apply_to"`
}

// Decided is a decision recorded.
type Decided struct {
	FolderID   int64  `json:"folder_id"`
	DecisionID int64  `json:"decision_id"`
	Action     string `json:"action"`
	Kind       string `json:"kind"`
	Theme      string `json:"theme"`
}

// DecideResult is what a batch did.
type DecideResult struct {
	BatchID   int64     `json:"batch_id"`
	Decisions []Decided `json:"decisions"`
	// Covered counts the cards that left the queue because a parent was decided.
	Covered int `json:"covered"`
}

type planned struct {
	correction *classify.Correction
	// expected is the decision the person reviewed (0: the recorded verdict does not depend on the
	// current one); it is checked again once the folder is locked.
	expected int64
	f        *db.Folder
	action   string
	kind     string
	theme    string
	note     string
}

const maxActions = 200

// Decide records human decisions as one batch: validated as a whole first (nothing is written if one is
// refused), then written one decision per folder with the author and the batch id. The queue shrinks by
// the folders and by the cards they cover.
func (s *Store) Decide(ctx context.Context, sc authz.Scope, userID int, req DecideRequest) (*DecideResult, error) {
	if len(req.Actions) == 0 || len(req.Actions)+len(req.ApplyTo) > maxActions {
		return nil, invalid("give between 1 and %d decisions", maxActions)
	}
	seen := map[int64]bool{}
	var plan []planned
	var byID = map[int64]*planned{}
	for _, x := range req.Actions {
		if seen[x.FolderID] {
			return nil, invalid("folder %d appears twice", x.FolderID)
		}
		seen[x.FolderID] = true
		p, err := s.plan(ctx, sc, x)
		if err != nil {
			return nil, err
		}
		plan = append(plan, *p)
	}
	for i := range plan {
		byID[plan[i].f.ID] = &plan[i]
	}
	if len(req.ApplyTo) > 0 {
		src := byID[req.ApplyToSimilarOf]
		if src == nil {
			return nil, invalid("apply_to_similar_of must name one of the folders decided in this request")
		}
		sims, err := s.Similar(ctx, sc, userID, src.f)
		if err != nil {
			return nil, err
		}
		ok := map[int64]bool{}
		for _, x := range sims {
			ok[x.FolderID] = true
		}
		for _, id := range req.ApplyTo {
			if !ok[id] {
				return nil, invalid("folder %d is not among the similar siblings of folder %d", id, req.ApplyToSimilarOf)
			}
			if seen[id] {
				return nil, invalid("folder %d appears twice", id)
			}
			seen[id] = true
			f, err := s.DB.GetFolderByID(ctx, sc, id)
			if err != nil {
				return nil, fmt.Errorf("%w: folder %d", ErrNotFound, id)
			}
			if !sc.Can(authz.Decide, f.SourceID, f.Path) {
				return nil, fmt.Errorf("%w: you do not have the decide permission on folder %d", ErrForbidden, id)
			}
			plan = append(plan, planned{f: f, action: "bulk", kind: src.kind, theme: src.theme, note: "bulk from " + src.f.SourceCode + ":" + src.f.Path})
		}
	}

	ids := make([]int64, len(plan))
	for i := range plan {
		p := &plan[i]
		ids[i] = p.f.ID
		correction, err := s.Curator.PrepareCorrection(ctx, userID, p.f.SourceID, db.NodeFolder, p.f.Path, p.kind, p.theme, p.note)
		if err != nil {
			return nil, err
		}
		p.correction = correction
	}
	sources, err := s.sourceIDs(ctx, sc, "")
	if err != nil {
		return nil, err
	}
	batch, err := s.DB.NextBatchID(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Serialize overlapping submissions in a stable order. Re-read the effective
	// decision *after* waiting; an earlier batch may just have committed.
	tag, err := tx.Exec(ctx, `SELECT id FROM folders WHERE id=ANY($1) ORDER BY id FOR UPDATE`, ids)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != int64(len(ids)) {
		return nil, ErrNotFound
	}
	q := db.Queries{Conn: tx}
	for _, p := range plan {
		current, err := q.CurrentDecision(ctx, p.f.SourceID, db.NodeFolder, p.f.Path)
		if err != nil {
			return nil, err
		}
		if p.expected != 0 && (current == nil || current.ID != p.expected) {
			return nil, staleCard(p.f.ID)
		}
	}
	before, inQueue, err := s.queueSize(ctx, tx, sc, userID, sources, ids)
	if err != nil {
		return nil, err
	}
	res := &DecideResult{BatchID: batch, Decisions: make([]Decided, 0, len(plan))}
	for _, p := range plan {
		id, err := p.correction.Record(ctx, q, &batch)
		if err != nil {
			return nil, fmt.Errorf("recording decision on folder %d: %w", p.f.ID, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO triage_actions (decision_id, batch_id, user_id, action) VALUES ($1, $2, $3, $4)`, id, batch, userID, p.action); err != nil {
			return nil, err
		}
		res.Decisions = append(res.Decisions, Decided{FolderID: p.f.ID, DecisionID: id, Action: p.action, Kind: p.kind, Theme: p.theme})
	}
	after, _, err := s.queueSize(ctx, tx, sc, userID, sources, nil)
	if err != nil {
		return nil, err
	}
	res.Covered = max(before-after-inQueue, 0)
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return res, nil
}

func staleCard(id int64) error { return &StaleCardError{FolderID: id} }

// plan resolves one action to the verdict it records, refusing what cannot be recorded.
func (s *Store) plan(ctx context.Context, sc authz.Scope, x Action) (*planned, error) {
	f, err := s.DB.GetFolderByID(ctx, sc, x.FolderID)
	if errors.Is(err, db.ErrNotFound) {
		return nil, fmt.Errorf("%w: folder %d", ErrNotFound, x.FolderID)
	}
	if err != nil {
		return nil, err
	}
	if !sc.Can(authz.Decide, f.SourceID, f.Path) {
		return nil, fmt.Errorf("%w: you do not have the decide permission on folder %d", ErrForbidden, x.FolderID)
	}
	note := strings.TrimSpace(x.Note)
	theme := strings.TrimSpace(x.Theme)
	if len(theme) > 80 || len(note) > 1000 {
		return nil, invalid("theme is limited to 80 characters and note to 1000")
	}
	p := &planned{f: f, action: x.Action, note: note}
	cur := f.Class
	switch x.Action {
	case "accept":
		if x.ExpectedDecisionID <= 0 {
			return nil, invalid("accept requires the decision_id shown on the card as expected_decision_id")
		}
		if cur == nil {
			return nil, fmt.Errorf("%w (folder %d)", ErrNothingToAccept, x.FolderID)
		}
		if cur.DecisionID != x.ExpectedDecisionID {
			return nil, staleCard(f.ID)
		}
		if cur.Kind == db.KindUnknown {
			return nil, fmt.Errorf("%w (folder %d)", ErrNothingToAccept, x.FolderID)
		}
		if cur.Source == db.SrcHuman {
			open, err := s.DB.HasOpenFlag(ctx, f.SourceID, f.Path)
			if err != nil {
				return nil, err
			}
			if !open {
				return nil, fmt.Errorf("%w (folder %d: a person decided it already)", ErrNothingToAccept, x.FolderID)
			}
		}
		if x.Kind != "" || theme != "" {
			return nil, invalid("accept takes the verdict as shown: use correct to change it (folder %d)", x.FolderID)
		}
		p.kind, p.theme = cur.Kind, cur.Theme
		p.expected = x.ExpectedDecisionID
		if p.note == "" {
			p.note = "accepted in triage"
		}
	case "correct":
		p.kind, p.theme = x.Kind, theme
		// What the person left out is the reviewed verdict's: it must be the one still in force.
		if x.Kind == "" || theme == "" && x.Kind != db.KindMixed || x.ExpectedDecisionID != 0 {
			if x.ExpectedDecisionID <= 0 {
				return nil, invalid("a correction that keeps part of the verdict needs the decision_id shown on the card as expected_decision_id (folder %d)", x.FolderID)
			}
			if cur == nil || cur.DecisionID != x.ExpectedDecisionID {
				return nil, staleCard(f.ID)
			}
			p.expected = x.ExpectedDecisionID
		}
		if cur != nil && cur.Kind != db.KindUnknown {
			if p.kind == "" {
				p.kind = cur.Kind
			}
			if p.theme == "" && p.kind != db.KindMixed {
				p.theme = cur.Theme
			}
		}
	default:
		return nil, invalid("action must be accept or correct (folder %d)", x.FolderID)
	}
	switch p.kind {
	case db.KindProject, db.KindBlock:
		if p.theme == "" {
			return nil, invalid("a %s needs a theme (folder %d)", p.kind, x.FolderID)
		}
	case db.KindMixed:
		p.theme = ""
	default:
		return nil, invalid("kind must be project, thematic_block or mixed (folder %d)", x.FolderID)
	}
	return p, nil
}

func (s *Store) queueSize(ctx context.Context, tx pgx.Tx, sc authz.Scope, userID int, sources []int, ids []int64) (int, int, error) {
	var a sqlArgs
	with := s.candidateSQL(&a, sc, userID, sources, QueueFilter{}, "")
	var n, selected int
	err := tx.QueryRow(ctx, with+` SELECT count(*), count(*) FILTER (WHERE id=ANY(`+a.add(ids)+`)) FROM cand`, a.vals...).Scan(&n, &selected)
	return n, selected, err
}

// UndoBatch undoes the decisions of a batch that are still the effective ones; a node decided again since
// is left alone (and reported).
func (s *Store) UndoBatch(ctx context.Context, sc authz.Scope, userID int, batch int64) (*db.BatchUndoReport, error) {
	rep, err := s.DB.UndoBatch(ctx, sc, batch, userID)
	if errors.Is(err, db.ErrNotFound) {
		return nil, ErrNotFound
	}
	return rep, err
}

// Skip puts a card behind the others in the person's own queue; it is not a decision.
func (s *Store) Skip(ctx context.Context, sc authz.Scope, userID int, folderID int64, skip bool) error {
	f, err := s.DB.GetFolderByID(ctx, sc, folderID)
	if err != nil {
		return ErrNotFound
	}
	if skip {
		_, err = s.Pool.Exec(ctx, `INSERT INTO triage_skips (user_id, source_id, path) VALUES ($1, $2, $3) ON CONFLICT (user_id, source_id, path) DO UPDATE SET skipped_at = now()`, userID, f.SourceID, f.Path)
		return err
	}
	_, err = s.Pool.Exec(ctx, `DELETE FROM triage_skips WHERE user_id = $1 AND source_id = $2 AND path = $3`, userID, f.SourceID, f.Path)
	return err
}
