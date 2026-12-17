package tidy

import (
	"context"
	"sort"

	"github.com/VincentChalnot/cafi/internal/db"
)

// active are the states an operation takes part in conflict detection and ordering in.
const activeStates = `('proposed', 'accepted', 'edited')`

func (s *Store) opViews(ctx context.Context, planID int64) ([]OpRow, []OpView, error) {
	rows, err := s.queryOps(ctx, `SELECT `+opColumns+` `+opFrom+` WHERE o.plan_id = $1 AND o.state IN `+activeStates+` ORDER BY o.id`, planID)
	if err != nil {
		return nil, nil, err
	}
	views := make([]OpView, 0, len(rows))
	for _, o := range rows {
		v := OpView{ID: o.ID, Kind: o.Kind, NodeType: o.NodeType, SrcSource: o.SrcSourceID, SrcPath: o.SrcPath}
		if o.DstPath != nil {
			v.DstPath = *o.DstPath
			v.DstSource = o.SrcSourceID
			if o.DstSourceID != nil {
				v.DstSource = *o.DstSourceID
			}
		}
		if o.Blake3 != nil {
			v.Blake3 = *o.Blake3
		}
		if k, ok := o.Rationale["kept_path"].(string); ok {
			v.Kept = k
		}
		if k, ok := o.Rationale["kept_blake3"].(string); ok {
			v.KeptBlob = k
		}
		views = append(views, v)
	}
	return rows, views, nil
}

// recompute refreshes the conflicts, the order and the dependencies of the active operations of a
// plan, and flags an operation that was accepted and met a new blocking conflict as stale.
func (s *Store) recompute(ctx context.Context, planID int64) error {
	rows, views, err := s.opViews(ctx, planID)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	sourceIDs := map[int]bool{}
	for _, v := range views {
		sourceIDs[v.SrcSource] = true
		if v.DstPath != "" {
			sourceIDs[v.DstSource] = true
		}
	}
	var ids []int
	for id := range sourceIDs {
		ids = append(ids, id)
	}
	facts, err := s.newFacts(ctx, ids)
	if err != nil {
		return err
	}
	// A disputed decision blocks what rests on it.
	for i, o := range rows {
		if did, ok := o.Rationale["decision_id"]; ok && did != nil && o.NodeType == "folder" {
			disputed, err := s.DB.HasConflict(ctx, o.SrcSourceID, db.NodeFolder, o.SrcPath)
			if err != nil {
				return err
			}
			views[i].Disputed = disputed
		}
	}
	conflicts := DetectConflicts(s.Layout, views, facts)
	if facts.err != nil {
		return facts.err
	}
	order, deps := orderOps(rows)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, o := range rows {
		cs := conflicts[o.ID]
		if cs == nil {
			cs = []Conflict{}
		}
		if string(jsonb(cs)) != string(jsonb(orEmpty(o.Conflicts))) || order[o.ID] != o.Seq {
			if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET conflicts = $2, seq = $3, depends_on = $4 WHERE id = $1`, o.ID, jsonb(cs), order[o.ID], deps[o.ID]); err != nil {
				return err
			}
		} else if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET depends_on = $2 WHERE id = $1 AND depends_on IS DISTINCT FROM $2`, o.ID, deps[o.ID]); err != nil {
			return err
		}
		// A person's yes does not survive a blocking conflict that appeared since.
		if (o.State == StateAccepted || o.State == StateEdited) && Blocking(cs) && !Blocking(o.Conflicts) && o.StaleAt == nil {
			if err := markStale(ctx, tx, &o, "dst_conflict"); err != nil {
				return err
			}
		}
	}
	return tx.Commit(ctx)
}

func orEmpty(cs []Conflict) []Conflict {
	if cs == nil {
		return []Conflict{}
	}
	return cs
}

// orderOps numbers the active operations in the order an executor would apply them: folder
// moves by depth (a parent is created implicitly by the move to it), then merges, then copies
// to quarantine; and records what each depends on.
func orderOps(rows []OpRow) (map[int64]int, map[int64][]int64) {
	rank := func(o OpRow) int {
		switch o.Kind {
		case KindMoveFolder, KindArchiveProject, KindMoveFile:
			return 0
		case KindMergeFolders:
			return 1
		}
		return 2
	}
	sorted := append([]OpRow(nil), rows...)
	sort.SliceStable(sorted, func(i, j int) bool {
		a, b := sorted[i], sorted[j]
		if rank(a) != rank(b) {
			return rank(a) < rank(b)
		}
		if a.SrcSourceID != b.SrcSourceID {
			return a.SrcSourceID < b.SrcSourceID
		}
		da, db := depth(a.SrcPath), depth(b.SrcPath)
		if da != db {
			return da < db
		}
		return a.SrcPath < b.SrcPath
	})
	order := map[int64]int{}
	for i, o := range sorted {
		order[o.ID] = i + 1
	}
	deps := map[int64][]int64{}
	for _, o := range rows {
		deps[o.ID] = []int64{}
		for _, m := range rows {
			if m.ID == o.ID {
				continue
			}
			switch {
			case o.Kind == KindDeleteCopy:
				if k, ok := o.Rationale["kept_path"].(string); ok && rank(m) == 0 && m.SrcSourceID == o.SrcSourceID && under(m.SrcPath, k) {
					deps[o.ID] = append(deps[o.ID], m.ID)
				}
			case o.Kind == KindMergeFolders && o.DstPath != nil:
				if rank(m) == 0 && m.DstPath != nil && *m.DstPath == *o.DstPath {
					deps[o.ID] = append(deps[o.ID], m.ID)
				}
			}
		}
	}
	return order, deps
}

func depth(p string) int {
	if p == "" {
		return 0
	}
	n := 1
	for _, c := range p {
		if c == '/' {
			n++
		}
	}
	return n
}
