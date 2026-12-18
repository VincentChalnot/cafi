package tidy

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// OpFilter selects operations. Path is a prefix on the source side (Side "source", the default) or the
// target side ("target").
type OpFilter struct {
	States        []string
	Kinds         []string
	Path          string
	Side          string
	Conflict      string // "", "blocking", "any", "none"
	Stale         *bool
	MinConfidence *float64
	Order         string // "", "-impact", "path", "confidence"
	Limit, Offset int
}

func (f OpFilter) where(sc authz.Scope, perm authz.Perm, a *sqlArgs, planID int64) (string, error) {
	w := "o.plan_id = " + a.add(planID) + " AND " + visibleOps(sc, perm, a)
	if len(f.States) > 0 {
		w += " AND o.state = ANY(" + a.add(f.States) + ")"
	}
	if len(f.Kinds) > 0 {
		w += " AND o.kind = ANY(" + a.add(f.Kinds) + ")"
	}
	if p := strings.Trim(f.Path, "/"); p != "" {
		col := "o.src_path"
		if f.Side == "target" {
			col = "o.dst_path"
		}
		w += " AND (" + col + " = " + a.add(p) + " OR left(" + col + ", length(" + a.add(p) + ") + 1) = " + a.add(p) + " || '/')"
	}
	switch f.Conflict {
	case "":
	case "blocking":
		w += ` AND o.conflicts @> '[{"severity":"blocking"}]'`
	case "any":
		w += ` AND o.conflicts <> '[]'`
	case "none":
		w += ` AND o.conflicts = '[]'`
	default:
		return "", invalid("conflict must be blocking, any or none")
	}
	if f.Stale != nil {
		if *f.Stale {
			w += " AND o.stale_at IS NOT NULL"
		} else {
			w += " AND o.stale_at IS NULL"
		}
	}
	if f.MinConfidence != nil {
		w += " AND o.uncertainty <= " + a.add(1-*f.MinConfidence+1e-6) // uncertainty is a REAL
	}
	return w, nil
}

// ListOps returns the operations of a plan the caller may see, with their total.
func (s *Store) ListOps(ctx context.Context, sc authz.Scope, planID int64, f OpFilter) ([]OpRow, int, error) {
	if _, err := s.loadPlan(ctx, sc, planID); err != nil {
		return nil, 0, err
	}
	var a sqlArgs
	w, err := f.where(sc, authz.Browse, &a, planID)
	if err != nil {
		return nil, 0, err
	}
	var total int
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM tidy_ops o WHERE `+w, a.vals...).Scan(&total); err != nil {
		return nil, 0, err
	}
	order := "o.seq, o.id"
	switch f.Order {
	case "", "seq":
	case "-impact":
		order = "o.impact_bytes DESC, o.id"
	case "path":
		order = `o.src_path COLLATE "C", o.id`
	case "confidence":
		order = "o.uncertainty, o.id"
	default:
		return nil, 0, invalid("order must be -impact, path or confidence")
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.queryOps(ctx, `SELECT `+opColumns+` `+opFrom+` WHERE `+w+` ORDER BY `+order+` LIMIT `+a.add(limit)+` OFFSET `+a.add(f.Offset), a.vals...)
	if err != nil {
		return nil, 0, err
	}
	return rows, total, s.maskConflicts(ctx, sc, planID, rows)
}

// maskConflicts removes from the conflict details what points at something the caller cannot see: the
// path of an existing sibling, another operation.
func (s *Store) maskConflicts(ctx context.Context, sc authz.Scope, planID int64, ops []OpRow) error {
	var refs []int64
	for _, o := range ops {
		for _, c := range o.Conflicts {
			if id, ok := c.Detail["op_id"].(float64); ok {
				refs = append(refs, int64(id))
			}
		}
	}
	visible := map[int64]bool{}
	if len(refs) > 0 {
		var a sqlArgs
		rows, err := s.Pool.Query(ctx, `SELECT o.id FROM tidy_ops o WHERE o.plan_id = `+a.add(planID)+` AND o.id = ANY(`+a.add(refs)+`) AND `+visibleOps(sc, authz.Browse, &a), a.vals...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			visible[id] = true
		}
		rows.Close()
	}
	for i := range ops {
		for j := range ops[i].Conflicts {
			c := &ops[i].Conflicts[j]
			if id, ok := c.Detail["op_id"].(float64); ok && !visible[int64(id)] {
				delete(c.Detail, "op_id")
			}
			if p, ok := c.Detail["path"].(string); ok && c.Code == CodeDstCaseCollision && !sc.Can(authz.Browse, ops[i].SrcSourceID, parent(p)) {
				delete(c.Detail, "path")
			}
		}
	}
	return nil
}

// OpDetail is an operation with its history.
type OpDetail struct {
	OpRow
	Events []EventRow
}

// EventRow is a row of tidy_op_events.
type EventRow struct {
	ID       int64
	OpID     int64
	At       string
	User     *string
	Event    string
	From, To *string
	Patch    map[string]any
	BatchID  *int64
}

// GetOp returns one operation of a plan with its events.
func (s *Store) GetOp(ctx context.Context, sc authz.Scope, planID, opID int64) (*OpDetail, error) {
	rows, total, err := s.ListOps(ctx, sc, planID, OpFilter{Limit: 1000000})
	_ = total
	if err != nil {
		return nil, err
	}
	var found *OpRow
	for i := range rows {
		if rows[i].ID == opID {
			found = &rows[i]
		}
	}
	if found == nil {
		return nil, ErrNotFound
	}
	evs, err := s.events(ctx, `WHERE e.op_id = $1 ORDER BY e.id`, opID)
	if err != nil {
		return nil, err
	}
	return &OpDetail{OpRow: *found, Events: evs}, nil
}

func (s *Store) events(ctx context.Context, where string, args ...any) ([]EventRow, error) {
	rows, err := s.Pool.Query(ctx, `SELECT e.id, e.op_id, to_char(e.at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), u.username, e.event, e.from_state, e.to_state, e.patch, e.batch_id
		FROM tidy_op_events e LEFT JOIN users u ON u.id = e.user_id `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []EventRow
	for rows.Next() {
		var e EventRow
		var patch []byte
		if err := rows.Scan(&e.ID, &e.OpID, &e.At, &e.User, &e.Event, &e.From, &e.To, &patch, &e.BatchID); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(patch, &e.Patch)
		out = append(out, e)
	}
	return out, rows.Err()
}

// Events returns the audit trail of a plan (the events of the operations the caller sees), newest first.
func (s *Store) Events(ctx context.Context, sc authz.Scope, planID int64, limit int) ([]EventRow, error) {
	if _, err := s.loadPlan(ctx, sc, planID); err != nil {
		return nil, err
	}
	var a sqlArgs
	return s.events(ctx, `JOIN tidy_ops o ON o.id = e.op_id WHERE o.plan_id = `+a.add(planID)+` AND `+visibleOps(sc, authz.Browse, &a)+` ORDER BY e.id DESC LIMIT `+a.add(limit), a.vals...)
}

// Summary is the overview of a plan, over the operations the caller sees.
type Summary struct {
	ByKind          map[string]map[string]int `json:"by_kind"` // kind -> state -> count
	BytesToMove     int64                     `json:"bytes_to_move"`
	BytesQuarantine int64                     `json:"bytes_to_quarantine"`
	Blocked         int                       `json:"blocked"`
	Stale           int                       `json:"stale"`
	Operations      int                       `json:"operations"`
	// Skipped and Waiting come from the last proposer run over the whole scope; they are given only to
	// someone who sees all of it (they would count folders the caller may not see).
	Skipped map[string]int `json:"skipped,omitempty"`
	Waiting *int           `json:"waiting_for_a_validated_theme,omitempty"`
}

// PlanOverview is a plan with its summary.
type PlanOverview struct {
	Plan
	Summary Summary
}

// Overview returns a plan and its summary.
func (s *Store) Overview(ctx context.Context, sc authz.Scope, planID int64) (*PlanOverview, error) {
	if _, err := s.loadPlan(ctx, sc, planID); err != nil {
		return nil, err
	}
	// Freshness is checked when a plan is looked at (cheap, set-based): staleness is not a thing to poll.
	if _, err := s.Sweep(ctx, planID); err != nil {
		return nil, err
	}
	p, err := s.loadPlan(ctx, sc, planID)
	if err != nil {
		return nil, err
	}
	return s.overview(ctx, sc, p)
}

func (s *Store) overview(ctx context.Context, sc authz.Scope, p *Plan) (*PlanOverview, error) {
	var a sqlArgs
	rows, err := s.Pool.Query(ctx, `SELECT o.kind, o.state, count(*),
		       coalesce(sum(o.impact_bytes), 0)::bigint,
		       count(*) FILTER (WHERE o.state IN `+activeStates+` AND o.conflicts @> '[{"severity":"blocking"}]'),
		       count(*) FILTER (WHERE o.state IN `+activeStates+` AND o.stale_at IS NOT NULL)
		  FROM tidy_ops o WHERE o.plan_id = `+a.add(p.ID)+` AND `+visibleOps(sc, authz.Browse, &a)+` GROUP BY 1, 2`, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	sum := Summary{ByKind: map[string]map[string]int{}}
	for rows.Next() {
		var kind, state string
		var n, bytes int64
		var blocked, stale int
		if err := rows.Scan(&kind, &state, &n, &bytes, &blocked, &stale); err != nil {
			return nil, err
		}
		if sum.ByKind[kind] == nil {
			sum.ByKind[kind] = map[string]int{}
		}
		sum.ByKind[kind][state] = int(n)
		sum.Operations += int(n)
		sum.Blocked += blocked
		sum.Stale += stale
		if state != StateRejected {
			if kind == KindDeleteCopy {
				sum.BytesQuarantine += bytes
			} else {
				sum.BytesToMove += bytes
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	full := true
	for _, id := range p.Scope.SourceIDs {
		if !sc.Full(authz.Browse, id) {
			full = false
		}
	}
	if full {
		if sk, ok := p.Summary["skipped"].(map[string]any); ok {
			sum.Skipped = map[string]int{}
			for k, v := range sk {
				if f, ok := v.(float64); ok {
					sum.Skipped[k] = int(f)
				}
			}
		}
		if w, ok := p.Summary["waiting_for_a_validated_theme"].(float64); ok {
			n := int(w)
			sum.Waiting = &n
		}
	}
	p.Summary = nil
	return &PlanOverview{Plan: *p, Summary: sum}, nil
}

// ListPlans returns the plans the caller may see.
func (s *Store) ListPlans(ctx context.Context, sc authz.Scope) ([]PlanOverview, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+planColumns+` FROM tidy_plans p JOIN users u ON u.id = p.created_by
		WHERE p.created_by = $1 AND NOT p.quarantined ORDER BY p.id DESC`, sc.UserID)
	if err != nil {
		return nil, err
	}
	var plans []*Plan
	for rows.Next() {
		p, err := scanPlan(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		plans = append(plans, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var out []PlanOverview
	for _, p := range plans {
		if !p.readable(sc) {
			continue
		}
		o, err := s.overview(ctx, sc, p)
		if err != nil {
			return nil, err
		}
		out = append(out, *o)
	}
	return out, nil
}

// Regenerate reruns the proposer and a staleness sweep (spec 09 §4.2). It needs the plan permission on
// the scope of the plan.
func (s *Store) Regenerate(ctx context.Context, sc authz.Scope, userID int, planID int64) (*Change, error) {
	p, err := s.loadPlan(ctx, sc, planID)
	if err != nil {
		return nil, err
	}
	for _, id := range p.Scope.SourceIDs {
		if !sc.Can(authz.Plan, id, p.Scope.PathPrefix) {
			return nil, fmt.Errorf("%w: you do not have the plan permission on the whole scope of this plan", ErrForbidden)
		}
	}
	ch, err := s.generate(ctx, planID, userID)
	if err != nil {
		return nil, err
	}
	n, err := s.Sweep(ctx, planID)
	ch.Stale += n
	return ch, err
}

// ---- changing an operation -------------------------------------------------------------

// OpPatch is a change a person makes to an operation.
type OpPatch struct {
	State     *string // accepted, rejected, proposed
	DstPath   *string
	Collision *string // suffix, merge, ask, skip
	Note      *string
}

// PatchResult is what a change did.
type PatchResult struct {
	Op *OpRow
	// AcceptRefused is why the state was not changed to accepted (an edit was applied all the same).
	AcceptRefused string
}

type opSnapshot struct {
	State    string  `json:"state"`
	Kind     string  `json:"kind"`
	Dst      *string `json:"dst_path"`
	Proposed *string `json:"proposed_dst_path"`
	Note     string  `json:"note"`
}

func snap(o *OpRow) opSnapshot {
	return opSnapshot{State: o.State, Kind: o.Kind, Dst: o.DstPath, Proposed: o.ProposedDstPath, Note: o.Note}
}

func (s *Store) loadEditable(ctx context.Context, tx pgx.Tx, sc authz.Scope, planID, opID int64) (*OpRow, error) {
	var a sqlArgs
	rows, err := queryOpsTx(ctx, tx, `SELECT `+opColumns+` `+opFrom+` WHERE o.id = `+a.add(opID)+` AND o.plan_id = `+a.add(planID)+` AND `+visibleOps(sc, authz.Browse, &a)+` FOR UPDATE OF o`, a.vals...)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}
	o := rows[0]
	if !sc.Can(authz.Plan, o.SrcSourceID, opFolderOf(o)) {
		return nil, fmt.Errorf("%w: you do not have the plan permission on this folder", ErrForbidden)
	}
	return &o, nil
}

func opFolderOf(o OpRow) string {
	if o.NodeType == "folder" {
		return o.SrcPath
	}
	return parent(o.SrcPath)
}

// PatchOp changes an operation: accept, reject or reopen it, edit its target, choose a way out of a
// collision. Accepting needs the operation to be neither stale nor blocked; an edit is applied and its
// conflicts returned even when the accept is refused.
func (s *Store) PatchOp(ctx context.Context, sc authz.Scope, userID int, planID, opID int64, patch OpPatch) (*PatchResult, error) {
	if _, err := s.loadPlan(ctx, sc, planID); err != nil {
		return nil, err
	}
	want := ""
	if patch.State != nil {
		want = *patch.State
		switch want {
		case StateAccepted, StateRejected, StateProposed:
		default:
			return nil, invalid("state must be accepted, rejected or proposed")
		}
	}
	// Edit, validate and optionally accept without releasing the plan lock.
	tx, err := s.beginPlan(ctx, planID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	o, err := s.loadEditable(ctx, tx, sc, planID, opID)
	if err != nil {
		return nil, err
	}
	switch o.State {
	case "applied", "failed", "undone":
		return nil, fmt.Errorf("%w: the operation was executed", ErrConflict)
	}
	before := snap(o)
	if o.Kind == KindDeleteCopy && (patch.DstPath != nil || patch.Collision != nil) {
		return nil, invalid("a copy to quarantine has no target to edit")
	}
	newDst, newKind, rationale := o.DstPath, o.Kind, o.Rationale
	if patch.DstPath != nil {
		d, err := ValidateTarget(*patch.DstPath)
		if err != nil {
			return nil, invalid("%v", err)
		}
		newDst = &d
	}
	if patch.Collision != nil {
		facts, err := s.newFacts(ctx, db.Queries{Conn: tx}, []int{o.SrcSourceID})
		if err != nil {
			return nil, err
		}
		taken, err := s.takenTargets(ctx, tx, planID, o.ID)
		if err != nil {
			return nil, err
		}
		switch *patch.Collision {
		case CollisionSuffix:
			if newDst == nil {
				return nil, invalid("there is no target to suffix")
			}
			d := freeName(*newDst, facts, o.SrcSourceID, taken)
			newDst = &d
		case CollisionMerge:
			if o.NodeType != "folder" || newDst == nil || !facts.Exists(o.SrcSourceID, *newDst) {
				return nil, invalid("a merge needs a folder moved onto an existing folder")
			}
			newKind = KindMergeFolders
			rationale = withKey(rationale, "collision", CollisionMerge)
		case CollisionAsk, "skip":
			rationale = withKey(rationale, "collision", *patch.Collision)
		default:
			return nil, invalid("collision must be suffix, merge, ask or skip")
		}
		if facts.err != nil {
			return nil, facts.err
		}
	}
	proposed := o.ProposedDstPath
	if newDst != nil && (o.DstPath == nil || *o.DstPath != *newDst) && proposed == nil && o.DstPath != nil {
		old := *o.DstPath
		proposed = &old
	}
	note := o.Note
	if patch.Note != nil {
		note = strings.TrimSpace(*patch.Note)
		if len(note) > 1000 {
			return nil, invalid("the note is limited to 1000 characters")
		}
	}
	state := o.State
	switch want {
	case StateRejected, StateProposed:
		state = want
	}
	if newKind != o.Kind || (newDst != nil && (o.DstPath == nil || *o.DstPath != *newDst)) || state != o.State || note != o.Note || !sameRationale(rationale, o.Rationale) {
		if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET kind = $2, dst_path = $3, proposed_dst_path = $4, rationale = $5, state = $6, note = $7, state_by = $8, state_at = now() WHERE id = $1`,
			o.ID, newKind, newDst, proposed, jsonb(rationale), state, note, userID); err != nil {
			if strings.Contains(err.Error(), "tidy_ops_key") {
				return nil, fmt.Errorf("%w: another operation already covers that folder", ErrConflict)
			}
			return nil, err
		}
		o.Kind, o.DstPath, o.ProposedDstPath, o.Rationale, o.State, o.Note = newKind, newDst, proposed, rationale, state, note
		if err := event(ctx, tx, o.ID, userID, eventName(before, snap(o), want), before.State, o.State, map[string]any{"before": before, "after": snap(o)}, nil); err != nil {
			return nil, err
		}
	}
	if err := s.recomputeTx(ctx, tx, planID); err != nil {
		return nil, err
	}
	// Refusing acceptance still returns the validated edit.
	res := &PatchResult{}
	if want == StateAccepted {
		refused, err := accept(ctx, tx, planID, opID, userID, nil)
		if err != nil {
			return nil, err
		}
		res.AcceptRefused = refused
	}
	out, err := queryOpsTx(ctx, tx, `SELECT `+opColumns+` `+opFrom+` WHERE o.id = $1`, opID)
	if err != nil || len(out) == 0 {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	res.Op = &out[0]
	return res, s.maskConflicts(ctx, sc, planID, out)
}

func eventName(before, after opSnapshot, want string) string {
	switch {
	case after.State == StateRejected && before.State != StateRejected:
		return "rejected"
	case after.State == StateProposed && before.State != StateProposed:
		return "reopened"
	case before.Dst != nil && after.Dst != nil && *before.Dst != *after.Dst:
		return "edited"
	case before.Kind != after.Kind:
		return "merge"
	}
	return "updated"
}

func withKey(m map[string]any, k string, v any) map[string]any {
	out := map[string]any{}
	for a, b := range m {
		out[a] = b
	}
	out[k] = v
	return out
}

func sameRationale(a, b map[string]any) bool { return string(jsonb(a)) == string(jsonb(b)) }

// accept moves an operation to accepted (or edited when its target is the person's), unless it is stale
// or blocked; the reason is returned when it is refused.
func accept(ctx context.Context, tx pgx.Tx, planID, opID int64, userID int, batch *int64) (string, error) {
	rows, err := queryOpsTx(ctx, tx, `SELECT `+opColumns+` `+opFrom+` WHERE o.id = $1 AND o.plan_id = $2 FOR UPDATE OF o`, opID, planID)
	if err != nil || len(rows) == 0 {
		return "", err
	}
	o := rows[0]
	switch {
	case o.StaleAt != nil:
		return "stale", nil
	case Blocking(o.Conflicts):
		return "blocked", nil
	case o.State == StateAccepted || o.State == StateEdited:
		return "", nil
	}
	before := snap(&o)
	to := StateAccepted
	if o.ProposedDstPath != nil {
		to = StateEdited
	}
	if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET state = $2, state_by = $3, state_at = now(), batch_id = $4 WHERE id = $1`, o.ID, to, userID, batch); err != nil {
		return "", err
	}
	o.State = to
	if err := event(ctx, tx, o.ID, userID, "accepted", before.State, to, map[string]any{"before": before, "after": snap(&o)}, batch); err != nil {
		return "", err
	}
	return "", nil
}

// takenTargets are the targets of the plan's other active operations, folded, and the folded names
// that exist, so a suffix never lands on one of them.
func (s *Store) takenTargets(ctx context.Context, tx pgx.Tx, planID, except int64) (map[string]bool, error) {
	rows, err := tx.Query(ctx, `SELECT dst_source_id, dst_path FROM tidy_ops WHERE plan_id = $1 AND id <> $2 AND dst_path IS NOT NULL AND state IN `+activeStates, planID, except)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var src int
		var p string
		if err := rows.Scan(&src, &p); err != nil {
			return nil, err
		}
		out[fmt.Sprint(src, ":", FoldKey(p))] = true
	}
	return out, rows.Err()
}

// freeName returns the target, or the first "name (2)", "name (3)"… that exists nowhere.
func freeName(dst string, f Facts, source int, taken map[string]bool) string {
	ok := func(p string) bool {
		if taken[fmt.Sprint(source, ":", FoldKey(p))] || f.Exists(source, p) {
			return false
		}
		for _, sib := range f.Siblings(source, parent(p)) {
			if FoldKey(sib) == FoldKey(base(p)) {
				return false
			}
		}
		return true
	}
	if ok(dst) {
		return dst
	}
	for i := 2; i < 1000; i++ {
		cand := fmt.Sprintf("%s (%d)", dst, i)
		if ok(cand) {
			return cand
		}
	}
	return dst
}

// ---- bulk actions ----------------------------------------------------------------------

// BulkRequest applies an action to every operation matching a filter.
type BulkRequest struct {
	Filter OpFilter
	Action string // accept, reject, reopen, suffix
}

// BulkResult reports a bulk action.
type BulkResult struct {
	BatchID int64          `json:"batch_id"`
	Changed int            `json:"changed"`
	Skipped map[string]int `json:"skipped"`
}

// Bulk applies an action to a subtree of the plan, under one batch id that Undo reverses. Accepting
// leaves alone what is blocked, stale or outside the caller's plan permission, and says how many.
func (s *Store) Bulk(ctx context.Context, sc authz.Scope, userID int, planID int64, req BulkRequest) (*BulkResult, error) {
	switch req.Action {
	case "accept", "reject", "reopen", "suffix":
	default:
		return nil, invalid("action must be accept, reject, reopen or suffix")
	}
	if _, err := s.loadPlan(ctx, sc, planID); err != nil {
		return nil, err
	}
	var a sqlArgs
	w, err := req.Filter.where(sc, authz.Plan, &a, planID)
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
	rows, err := queryOpsTx(ctx, tx, `SELECT `+opColumns+` `+opFrom+` WHERE `+w+` AND o.state IN ('proposed', 'accepted', 'edited', 'rejected') ORDER BY o.seq, o.id`, a.vals...)
	if err != nil {
		return nil, err
	}
	res := &BulkResult{BatchID: batch, Skipped: map[string]int{}}
	for _, o := range rows {
		switch req.Action {
		case "accept":
			if o.State == StateAccepted || o.State == StateEdited {
				res.Skipped["already_accepted"]++
				continue
			}
			why, err := accept(ctx, tx, planID, o.ID, userID, &batch)
			if err != nil {
				return nil, err
			}
			if why != "" {
				res.Skipped[why]++
				continue
			}
			res.Changed++
		case "reject", "reopen":
			to := StateRejected
			if req.Action == "reopen" {
				to = StateProposed
			}
			if o.State == to {
				continue
			}
			if err := setState(ctx, tx, o, to, userID, batch); err != nil {
				if err == ErrConflict {
					res.Skipped["another_operation_covers_it"]++
					continue
				}
				return nil, err
			}
			res.Changed++
		case "suffix":
			if !hasCode(o.Conflicts, CodeDstExists) && !hasCode(o.Conflicts, CodeDstTakenByOp) && !hasCode(o.Conflicts, CodeDstCaseCollision) {
				continue
			}
			if err := s.suffix(ctx, tx, planID, o, userID, batch); err != nil {
				return nil, err
			}
			res.Changed++
		}
	}
	if err := s.publish(ctx, tx, planID); err != nil {
		return nil, err
	}
	return res, nil
}

func hasCode(cs []Conflict, code string) bool {
	for _, c := range cs {
		if c.Code == code {
			return true
		}
	}
	return false
}

func (s *Store) nextBatch(ctx context.Context) (int64, error) {
	var id int64
	err := s.Pool.QueryRow(ctx, `SELECT nextval('tidy_batches')`).Scan(&id)
	return id, err
}

func setState(ctx context.Context, parent pgx.Tx, o OpRow, to string, userID int, batch int64) error {
	tx, err := parent.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	before := snap(&o)
	if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET state = $2, state_by = $3, state_at = now(), batch_id = $4 WHERE id = $1`, o.ID, to, userID, batch); err != nil {
		if strings.Contains(err.Error(), "tidy_ops_key") {
			return ErrConflict
		}
		return err
	}
	o.State = to
	ev := "rejected"
	if to == StateProposed {
		ev = "reopened"
	}
	if err := event(ctx, tx, o.ID, userID, ev, before.State, to, map[string]any{"before": before, "after": snap(&o)}, &batch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) suffix(ctx context.Context, tx pgx.Tx, planID int64, o OpRow, userID int, batch int64) error {
	if o.DstPath == nil {
		return nil
	}
	facts, err := s.newFacts(ctx, db.Queries{Conn: tx}, []int{o.SrcSourceID})
	if err != nil {
		return err
	}
	taken, err := s.takenTargets(ctx, tx, planID, o.ID)
	if err != nil {
		return err
	}
	dst := freeName(*o.DstPath, facts, o.SrcSourceID, taken)
	if facts.err != nil {
		return facts.err
	}
	before := snap(&o)
	proposed := o.ProposedDstPath
	if proposed == nil {
		old := *o.DstPath
		proposed = &old
	}
	state := o.State
	if state == StateAccepted {
		state = StateEdited
	}
	if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET dst_path = $2, proposed_dst_path = $3, state = $4, state_by = $5, state_at = now(), batch_id = $6 WHERE id = $1`,
		o.ID, dst, proposed, state, userID, batch); err != nil {
		return err
	}
	o.DstPath, o.ProposedDstPath, o.State = &dst, proposed, state
	if err := event(ctx, tx, o.ID, userID, "edited", before.State, state, map[string]any{"before": before, "after": snap(&o), "collision": CollisionSuffix}, &batch); err != nil {
		return err
	}
	return nil
}

// UndoBatch reverses a bulk action: every operation it changed that nobody touched since goes back to
// exactly what it was; the others are counted and left alone.
func (s *Store) UndoBatch(ctx context.Context, sc authz.Scope, userID int, planID, batch int64) (restored, left int, err error) {
	if _, err := s.loadPlan(ctx, sc, planID); err != nil {
		return 0, 0, err
	}
	var a sqlArgs
	evs, err := s.events(ctx, `JOIN tidy_ops o ON o.id = e.op_id WHERE e.batch_id = `+a.add(batch)+` AND o.plan_id = `+a.add(planID)+` AND e.event <> 'undone' AND `+visibleOps(sc, authz.Plan, &a)+` ORDER BY e.id DESC`, a.vals...)
	if err != nil {
		return 0, 0, err
	}
	if len(evs) == 0 {
		return 0, 0, ErrNotFound
	}
	parent, err := s.beginPlan(ctx, planID)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = parent.Rollback(ctx) }()
	seen := map[int64]bool{}
	for _, e := range evs { // newest first: the first event of an operation is the last thing the batch did to it
		if seen[e.OpID] {
			continue
		}
		seen[e.OpID] = true
		var before, after opSnapshot
		if b, ok := e.Patch["before"]; ok {
			_ = json.Unmarshal(jsonb(b), &before)
		}
		if af, ok := e.Patch["after"]; ok {
			_ = json.Unmarshal(jsonb(af), &after)
		}
		tx, err := parent.Begin(ctx)
		if err != nil {
			return 0, 0, err
		}
		rows, err := queryOpsTx(ctx, tx, `SELECT `+opColumns+` `+opFrom+` WHERE o.id = $1 FOR UPDATE OF o`, e.OpID)
		if err != nil || len(rows) == 0 {
			_ = tx.Rollback(ctx)
			return 0, 0, err
		}
		o := rows[0]
		if string(jsonb(snap(&o))) != string(jsonb(after)) {
			_ = tx.Rollback(ctx)
			left++
			continue
		}
		if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET state = $2, kind = $3, dst_path = $4, proposed_dst_path = $5, note = $6, state_by = $7, state_at = now(), batch_id = NULL WHERE id = $1`,
			o.ID, before.State, before.Kind, before.Dst, before.Proposed, before.Note, userID); err != nil {
			_ = tx.Rollback(ctx)
			if strings.Contains(err.Error(), "tidy_ops_key") {
				left++
				continue
			}
			return 0, 0, err
		}
		if err := event(ctx, tx, o.ID, userID, "undone", o.State, before.State, map[string]any{"before": snap(&o), "after": before, "undoes_batch": batch}, nil); err != nil {
			_ = tx.Rollback(ctx)
			return 0, 0, err
		}
		if err := tx.Commit(ctx); err != nil {
			return 0, 0, err
		}
		restored++
	}
	return restored, left, s.publish(ctx, parent, planID)
}

// ---- trees -------------------------------------------------------------------------------

// TreeNode is one node of the before (source) or after (target) tree of a plan.
type TreeNode struct {
	Name     string         `json:"name"`
	Path     string         `json:"path"`
	Ops      int            `json:"ops"`
	ByState  map[string]int `json:"by_state"`
	Blocked  int            `json:"blocked"`
	Stale    int            `json:"stale"`
	Bytes    int64          `json:"bytes"`
	Files    int            `json:"files"`
	Leaf     bool           `json:"leaf"`
	Children int            `json:"children"`
}

// Tree lists one level of the tree of sources or targets below path, with the operations each node
// holds (those at or below it).
func (s *Store) Tree(ctx context.Context, sc authz.Scope, planID int64, side, path string) ([]TreeNode, error) {
	if side != "source" && side != "target" {
		return nil, invalid("side must be source or target")
	}
	if _, err := s.loadPlan(ctx, sc, planID); err != nil {
		return nil, err
	}
	path = strings.Trim(path, "/")
	col := "o.src_path"
	if side == "target" {
		col = "o.dst_path"
	}
	var a sqlArgs
	q := `SELECT ` + col + `, o.state, o.impact_bytes, o.impact_files, o.conflicts @> '[{"severity":"blocking"}]', o.stale_at IS NOT NULL
	        FROM tidy_ops o WHERE o.plan_id = ` + a.add(planID) + ` AND ` + col + ` IS NOT NULL AND o.state <> 'rejected' AND ` + visibleOps(sc, authz.Browse, &a)
	if path != "" {
		q += ` AND left(` + col + `, length(` + a.add(path) + `) + 1) = ` + a.add(path) + ` || '/'`
	}
	rows, err := s.Pool.Query(ctx, q, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	nodes := map[string]*TreeNode{}
	deeper := map[string]map[string]bool{}
	for rows.Next() {
		var p, state string
		var bytes int64
		var files int
		var blocked, stale bool
		if err := rows.Scan(&p, &state, &bytes, &files, &blocked, &stale); err != nil {
			return nil, err
		}
		rel := strings.TrimPrefix(strings.TrimPrefix(p, path), "/")
		seg, rest, more := strings.Cut(rel, "/")
		n := nodes[seg]
		if n == nil {
			n = &TreeNode{Name: seg, Path: join(path, seg), ByState: map[string]int{}}
			nodes[seg] = n
			deeper[seg] = map[string]bool{}
		}
		n.Ops++
		n.ByState[state]++
		n.Bytes += bytes
		n.Files += files
		if blocked {
			n.Blocked++
		}
		if stale {
			n.Stale++
		}
		if more {
			deeper[seg][strings.SplitN(rest, "/", 2)[0]] = true
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]TreeNode, 0, len(nodes))
	for seg, n := range nodes {
		n.Children = len(deeper[seg])
		n.Leaf = n.Children == 0
		out = append(out, *n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// UpdatePlan renames a plan or archives it (an archived plan is no longer swept nor proposed into). It
// needs the plan permission on the plan's scope.
func (s *Store) UpdatePlan(ctx context.Context, sc authz.Scope, planID int64, name, status string) error {
	p, err := s.loadPlan(ctx, sc, planID)
	if err != nil {
		return err
	}
	for _, id := range p.Scope.SourceIDs {
		if !sc.Can(authz.Plan, id, p.Scope.PathPrefix) {
			return fmt.Errorf("%w: you do not have the plan permission on the scope of this plan", ErrForbidden)
		}
	}
	name = strings.TrimSpace(name)
	switch status {
	case "", StatusDraft, StatusReviewing, StatusArchived:
	default:
		return invalid("status must be draft, reviewing or archived")
	}
	if name == "" && status == "" {
		return invalid("give a name or a status")
	}
	if len(name) > 120 {
		return invalid("a plan needs a name of 1 to 120 characters")
	}
	_, err = s.Pool.Exec(ctx, `UPDATE tidy_plans SET name = coalesce(nullif($2, ''), name), status = coalesce(nullif($3, ''), status), updated_at = now() WHERE id = $1`, planID, name, status)
	return err
}
