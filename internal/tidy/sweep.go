package tidy

import (
	"context"
	"fmt"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// Sweep flags, for one plan, the operations whose basis no longer matches (spec 09 §7). It is
// one set-based statement: cheap enough to run whenever a plan is looked at.
func (s *Store) Sweep(ctx context.Context, planID int64) (int, error) {
	var owner int
	if err := s.Pool.QueryRow(ctx, `SELECT created_by FROM tidy_plans WHERE id = $1 AND NOT quarantined`, planID).Scan(&owner); err != nil {
		return 0, err
	}
	_, ver, err := s.DB.TidyTaxonomy(ctx, owner)
	if err != nil {
		return 0, err
	}
	return s.DB.MarkTidyStale(ctx, planID, s.Layout.Fingerprint(), ver)
}

// SweepAll sweeps every plan that is not archived and recomputes their conflicts (the index moved:
// a target may now exist). It is what runs after the folders are rebuilt and periodically; the
// number of operations that became stale is returned.
func (s *Store) SweepAll(ctx context.Context) (int, error) {
	var n int
	rows, err := s.Pool.Query(ctx, `SELECT id FROM tidy_plans WHERE NOT quarantined AND status <> 'archived' ORDER BY id`)
	if err != nil {
		return n, err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return n, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return n, err
	}
	for _, id := range ids {
		marked, err := s.Sweep(ctx, id)
		if err != nil {
			return n, fmt.Errorf("plan %d: %w", id, err)
		}
		n += marked
		if err := s.recompute(ctx, id); err != nil {
			return n, fmt.Errorf("plan %d: %w", id, err)
		}
	}
	return n, nil
}

// RefreshResult reports a refresh.
type RefreshResult struct {
	// Revalidated were stale only because the rules were edited and still give the same answer.
	Revalidated int `json:"revalidated"`
	// Reproposed are back to proposed with their new basis, for the person to look at again.
	Reproposed int `json:"reproposed"`
	// Unresolved cannot be refreshed: nothing proposes them any more (the folder is gone, the verdict
	// changed to one that is not placed). Reject them.
	Unresolved int `json:"unresolved"`
}

// Refresh re-bases the stale operations of a subtree: silently when the proposer still wants exactly
// that, otherwise back to proposed with the new basis (an edit of the person's is dropped, and kept in
// the history). Operations that no longer have a proposal stay stale.
func (s *Store) Refresh(ctx context.Context, sc authz.Scope, userID int, planID int64, f OpFilter) (*RefreshResult, error) {
	p, err := s.loadPlan(ctx, sc, planID)
	if err != nil {
		return nil, err
	}
	stale := true
	f.Stale = &stale
	f.States = []string{StateProposed, StateAccepted, StateEdited}
	var a sqlArgs
	w, err := f.where(sc, authz.Plan, &a, planID)
	if err != nil {
		return nil, err
	}
	in, err := s.loadPlanFacts(ctx, p)
	if err != nil {
		return nil, err
	}
	batch, err := s.nextBatch(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := s.beginPlan(ctx, planID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	ops, err := queryOpsTx(ctx, tx, `SELECT `+opColumns+` `+opFrom+` WHERE `+w+` ORDER BY o.seq, o.id`, a.vals...)
	if err != nil {
		return nil, err
	}
	res := &RefreshResult{}
	if len(ops) == 0 {
		return res, nil
	}
	prop := map[string]Proposal{}
	for _, pr := range Propose(in).Proposals {
		prop[fmt.Sprint(pr.Kind, "|", pr.SourceID, "|", pr.SrcPath)] = pr
	}
	for _, o := range ops {
		pr, ok := prop[fmt.Sprint(o.Kind, "|", o.SrcSourceID, "|", o.SrcPath)]
		if !ok {
			res.Unresolved++
			continue
		}
		before := snap(&o)
		if o.Basis.SameFacts(pr.Basis) && o.DstPath != nil && (*o.DstPath == pr.DstPath || o.ProposedDstPath != nil) {
			if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET stale_at = NULL, stale_reason = NULL, basis = $2 WHERE id = $1`, o.ID, jsonb(pr.Basis)); err != nil {
				return nil, err
			}
			if err := event(ctx, tx, o.ID, userID, "revalidated", o.State, o.State, map[string]any{"was": deref(o.StaleReason)}, &batch); err != nil {
				return nil, err
			}
			res.Revalidated++
		} else {
			if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET stale_at = NULL, stale_reason = NULL, state = 'proposed', state_by = $2, state_at = now(), batch_id = $3,
				dst_path = $4, dst_source_id = $5, proposed_dst_path = NULL, basis = $6, rationale = $7, impact_bytes = $8, impact_files = $9, uncertainty = $10 WHERE id = $1`,
				o.ID, userID, batch, pr.DstPath, pr.SourceID, jsonb(pr.Basis), jsonb(pr.Rationale), pr.Bytes, pr.Files, pr.Uncertain); err != nil {
				return nil, err
			}
			if err := event(ctx, tx, o.ID, userID, "refreshed", o.State, StateProposed, map[string]any{"was": deref(o.StaleReason), "before": before, "target": pr.DstPath}, &batch); err != nil {
				return nil, err
			}
			res.Reproposed++
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE tidy_plans SET generation = generation + 1, updated_at = now() WHERE id = $1`, planID); err != nil {
		return nil, err
	}
	return res, s.publish(ctx, tx, planID)
}
