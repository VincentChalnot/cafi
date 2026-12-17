package tidy

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// ArchivePlanName is the manual plan that holds the archive operations of projects marked archived when no plan the
// person has covers them.
const ArchivePlanName = "Archive"

// Archive outcomes.
const (
	ArchiveProposed  = "proposed"  // a new archive_project operation
	ArchiveExisting  = "existing"  // one was already waiting
	ArchiveWithdrawn = "withdrawn" // the state changed: the operation that was not applied is rejected
	ArchiveNone      = "none"      // nothing to do, or nothing can be proposed (Reason)
)

// ArchiveOutcome is what marking a project archived (or no longer) did to the plans.
type ArchiveOutcome struct {
	Action string `json:"action"`
	PlanID int64  `json:"plan_id,omitempty"`
	OpID   int64  `json:"operation_id,omitempty"`
	// Reason says why an archived project has no operation: no_plan_permission, or the proposer's reason for leaving the
	// folder alone (needs_review, no_decision, mixed, protected, no_archive_rule…).
	Reason string `json:"reason,omitempty"`
}

// SyncArchive makes the plans agree with a project's catalogue state: marked archived, it gets an archive_project
// operation in the user's plan that covers it, or in their "Archive" plan; no longer archived, the operation that was
// not applied is withdrawn. The person decides afterwards, as for any operation: nothing is moved here.
func (s *Store) SyncArchive(ctx context.Context, sc authz.Scope, userID int, f *db.Folder, archived bool) (*ArchiveOutcome, error) {
	live, err := s.liveArchiveOps(ctx, f.SourceID, f.Path)
	if err != nil {
		return nil, err
	}
	if !archived {
		out := &ArchiveOutcome{Action: ArchiveNone}
		for _, o := range live {
			if err := s.withdraw(ctx, o, userID); err != nil {
				return nil, err
			}
			out.Action, out.PlanID, out.OpID = ArchiveWithdrawn, o.PlanID, o.ID
		}
		return out, nil
	}
	if len(live) > 0 {
		return &ArchiveOutcome{Action: ArchiveExisting, PlanID: live[0].PlanID, OpID: live[0].ID}, nil
	}
	if !sc.Can(authz.Plan, f.SourceID, f.Path) {
		return &ArchiveOutcome{Action: ArchiveNone, Reason: "no_plan_permission"}, nil
	}
	// The proposer, on this folder alone, with the person's word as input.
	plan := &Plan{Scope: Scope{SourceIDs: []int{f.SourceID}, Sources: []string{f.SourceCode}, PathPrefix: f.Path}}
	in, err := s.loadPlanFacts(ctx, plan)
	if err != nil {
		return nil, err
	}
	in.Archived = map[string]bool{key(f.SourceCode, f.Path): true}
	var only []db.TidyNode
	for _, n := range in.Nodes {
		if n.SourceCode == f.SourceCode && n.Path == f.Path {
			only = append(only, n)
		}
	}
	in.Nodes = only
	res := Propose(in)
	var pr *Proposal
	for i := range res.Proposals {
		if res.Proposals[i].Kind == KindArchiveProject {
			pr = &res.Proposals[i]
		}
	}
	if pr == nil {
		reason := "no_archive_rule"
		if len(res.Proposals) == 0 {
			reason = "not_proposable"
			for _, k := range sortedKeys(res.Skipped) {
				reason = k
				break
			}
		}
		return &ArchiveOutcome{Action: ArchiveNone, Reason: reason}, nil
	}
	pr.Rationale["marked_archived"] = true
	planID, err := s.planCovering(ctx, sc, userID, f)
	if err != nil {
		return nil, err
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT 1 FROM tidy_plans WHERE id = $1 FOR UPDATE`, planID); err != nil {
		return nil, err
	}
	if err := insertProposal(ctx, tx, planID, *pr, "marked archived in the project catalogue", userID); err != nil {
		return nil, err
	}
	var opID int64
	if err := tx.QueryRow(ctx, `SELECT id FROM tidy_ops WHERE plan_id = $1 AND kind = $2 AND src_source_id = $3 AND src_path = $4 AND state <> 'rejected'`,
		planID, KindArchiveProject, f.SourceID, f.Path).Scan(&opID); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	if err := s.recompute(ctx, planID); err != nil {
		return nil, err
	}
	return &ArchiveOutcome{Action: ArchiveProposed, PlanID: planID, OpID: opID}, nil
}

type liveOp struct{ ID, PlanID int64 }

// liveArchiveOps are the archive operations of a project that are still open, in plans that are not archived.
func (s *Store) liveArchiveOps(ctx context.Context, sourceID int, path string) ([]liveOp, error) {
	rows, err := s.Pool.Query(ctx, `SELECT o.id, o.plan_id FROM tidy_ops o JOIN tidy_plans p ON p.id = o.plan_id
		 WHERE o.kind = $1 AND o.src_source_id = $2 AND o.src_path = $3 AND o.state IN ('proposed', 'accepted', 'edited') AND p.status <> 'archived'
		 ORDER BY o.id`, KindArchiveProject, sourceID, path)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []liveOp
	for rows.Next() {
		var o liveOp
		if err := rows.Scan(&o.ID, &o.PlanID); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// withdraw rejects an archive operation that was not executed because the project is no longer archived.
func (s *Store) withdraw(ctx context.Context, o liveOp, userID int) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var from string
	if err := tx.QueryRow(ctx, `UPDATE tidy_ops o SET state = 'rejected', state_by = $2, state_at = now()
		 FROM (SELECT id, state FROM tidy_ops WHERE id = $1 AND state IN ('proposed', 'accepted', 'edited') FOR UPDATE) old
		 WHERE o.id = old.id RETURNING old.state`, o.ID, userID).Scan(&from); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	}
	if err := event(ctx, tx, o.ID, userID, "rejected", from, StateRejected, map[string]any{"reason": "project_state_changed"}, nil); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return s.recompute(ctx, o.PlanID)
}

// planCovering is the plan the archive operation goes to: the person's latest open, proposer-managed plan whose scope holds
// the project, else their "Archive" plan.
func (s *Store) planCovering(ctx context.Context, sc authz.Scope, userID int, f *db.Folder) (int64, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id, scope FROM tidy_plans WHERE created_by = $1 AND status <> 'archived' AND NOT (scope @> '{"manual": true}') ORDER BY id DESC`, userID)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			return 0, err
		}
		var sco Scope
		if json.Unmarshal(raw, &sco) == nil && sco.covers(f.SourceID, f.Path, db.KindProject) {
			rows.Close()
			return id, nil
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	rows.Close()
	return s.manualPlan(ctx, sc, userID, ArchivePlanName)
}

func (sc Scope) covers(sourceID int, path, kind string) bool {
	in := false
	for _, id := range sc.SourceIDs {
		in = in || id == sourceID
	}
	if !in {
		return false
	}
	if p := sc.PathPrefix; p != "" && path != p && !strings.HasPrefix(path, p+"/") {
		return false
	}
	if len(sc.Kinds) == 0 {
		return true
	}
	for _, k := range sc.Kinds {
		if k == kind {
			return true
		}
	}
	return false
}
