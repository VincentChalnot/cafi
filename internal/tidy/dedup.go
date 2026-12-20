package tidy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/duplicates"
)

// Dedup actions.
const (
	DedupKeep          = "keep"
	DedupKeepAll       = "keep_all"
	DedupNotDuplicates = "not_duplicates"
	// DedupRetract takes back the caller's decision: its operations that no revision carries are withdrawn and the
	// cluster is unresolved again.
	DedupRetract = "retract"
)

// ManualPlanName is the plan that holds the operations people create one by one (resolved duplicate
// clusters), when they do not name a plan.
const ManualPlanName = "Duplicates"

// ResolveRequest is the decision on a duplicate cluster (spec 10 §B).
type ResolveRequest struct {
	Action string
	// Keep lists what stays: BLAKE3s (near clusters) or paths "<source>:<folder>/<filename>" (exact
	// ones). Exact clusters default to the oldest, shallowest path; near clusters need an explicit choice.
	Keep   []string
	PlanID int64
}

// ResolveResult reports a decision.
type ResolveResult struct {
	ReviewID   int64  `json:"review_id"`
	ClusterKey string `json:"cluster_key"`
	Kind       string `json:"kind"`
	Action     string `json:"action"`
	PlanID     int64  `json:"plan_id,omitempty"`
	Created    int    `json:"operations_created"`
	// Withdrawn counts the operations of the caller's earlier decision on this cluster that this one replaced or
	// took back (rejected, with the reason in their history). Approved counts those a revision carries, which
	// stay: an approved revision is immutable (spec 09 §6.3).
	Withdrawn int            `json:"operations_withdrawn"`
	Approved  int            `json:"operations_approved"`
	Skipped   map[string]int `json:"skipped"`
	Kept      []string       `json:"kept"`
}

// Paths come from a single owner, sorted by digest. Never compute a key
// from only a visible subset of an otherwise larger cluster.
func clusterKey(paths []copyPath) string {
	var hs []string
	for _, c := range paths {
		if len(hs) == 0 || hs[len(hs)-1] != c.Blake3 {
			hs = append(hs, c.Blake3)
		}
	}
	if len(hs) == 1 {
		return hs[0]
	}
	return digestStrings(hs)
}

type duplicateLocation struct {
	Source int    `json:"source_id"`
	Folder string `json:"folder"`
}

func locations(paths []copyPath) []duplicateLocation {
	seen := map[duplicateLocation]bool{}
	out := []duplicateLocation{}
	for _, c := range paths {
		loc := duplicateLocation{c.Source, c.Folder}
		if !seen[loc] {
			out = append(out, loc)
			seen[loc] = true
		}
	}
	return out
}

func digestStrings(hs []string) string {
	sum := sha256.Sum256([]byte(strings.Join(hs, ",")))
	return hex.EncodeToString(sum[:])
}

type copyPath struct {
	Source   int
	Code     string
	Folder   string
	Filename string
	Mtime    int64
	Blake3   string
	Size     int64
}

func (c copyPath) path() string { return join(c.Folder, c.Filename) }

func (s *Store) clusterPaths(ctx context.Context, sc authz.Scope, clusterID int64) ([]copyPath, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT DISTINCT fp.source_id, s.code, fp.folder, fp.filename, fp.mtime, b.blake3, b.size
		  FROM duplicate_members m JOIN blobs b ON b.id = m.blob_id
		  JOIN file_paths fp ON fp.blob_id = m.blob_id AND fp.deleted_at IS NULL
		  JOIN sources s ON s.id = fp.source_id
		 WHERE m.cluster_id = $1 AND b.owner_id = $2 AND s.user_id = $2 AND s.retired_at IS NULL
		   AND (m.file_path_id IS NULL OR fp.id = m.file_path_id)
		 ORDER BY b.blake3, fp.mtime, fp.source_id, fp.folder, fp.filename`, clusterID, sc.UserID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []copyPath
	for rows.Next() {
		var c copyPath
		if err := rows.Scan(&c.Source, &c.Code, &c.Folder, &c.Filename, &c.Mtime, &c.Blake3, &c.Size); err != nil {
			return nil, err
		}
		if !sc.Can(authz.Browse, c.Source, c.Folder) {
			return nil, ErrNotFound
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) < 2 {
		return nil, ErrNotFound
	}
	return out, nil
}

// ResolveCluster records a person's decision on a duplicate cluster. "keep" creates one accepted
// delete_copy operation (a move to quarantine, never a deletion) for every path that does not stay, in
// the plan; at least one live path of the kept content always stays (checked here and again when
// conflicts are computed). The decision survives rebuilds of the clusters.
func (s *Store) ResolveCluster(ctx context.Context, sc authz.Scope, userID int, dups *duplicates.Store, clusterID int64, req ResolveRequest) (*ResolveResult, error) {
	switch req.Action {
	case DedupKeep, DedupKeepAll, DedupNotDuplicates, DedupRetract:
	default:
		return nil, invalid("action must be keep, keep_all, not_duplicates or retract")
	}
	if userID != sc.UserID || !sc.CanSomewhere(authz.Decide) {
		return nil, fmt.Errorf("%w: resolving a duplicate cluster needs the decide permission", ErrForbidden)
	}
	detail, err := dups.Cluster(ctx, sc, clusterID)
	if err != nil {
		if errors.Is(err, duplicates.ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	all, err := s.clusterPaths(ctx, sc, clusterID)
	if err != nil {
		return nil, err
	}
	for _, c := range all {
		if !sc.Can(authz.Decide, c.Source, c.Folder) {
			return nil, fmt.Errorf("%w: resolving a cluster requires decide on every member", ErrForbidden)
		}
	}
	key := clusterKey(all)
	res := &ResolveResult{ClusterKey: key, Kind: detail.Kind, Action: req.Action, Skipped: map[string]int{}, Kept: []string{}}
	var remove []copyPath
	var keptBlobs []string
	var keptKeys []string // "<source id>:<path>" of what stays
	var keptRef *copyPath
	var keptLocations []byte
	if req.Action == DedupKeep {
		if detail.Kind == "visual" {
			return nil, invalid("visual duplicates are handled by Immich: this cluster is read-only here")
		}
		kept, err := chooseKept(detail.Kind, req.Keep, all)
		if err != nil {
			return nil, err
		}
		keptLocations = jsonb(locations(kept))
		keepSet := map[string]bool{}
		for _, c := range kept {
			keepSet[fmt.Sprint(c.Source, ":", c.path())] = true
			keptKeys = append(keptKeys, fmt.Sprint(c.Source, ":", c.path()))
			res.Kept = append(res.Kept, c.Code+":"+c.path())
			keptBlobs = append(keptBlobs, c.Blake3)
		}
		first := kept[0]
		keptRef = &first
		keptBlob := map[string]bool{}
		for _, b := range keptBlobs {
			keptBlob[b] = true
		}
		for _, c := range all {
			switch {
			case keepSet[fmt.Sprint(c.Source, ":", c.path())]:
			case detail.Kind == "exact" || !keptBlob[c.Blake3]:
				if !sc.Can(authz.Plan, c.Source, c.Folder) {
					return nil, fmt.Errorf("%w: removing a copy requires plan on its location", ErrForbidden)
				}
				remove = append(remove, c)
			}
		}
	} else if len(req.Keep) > 0 {
		return nil, invalid("keep is only valid for a keep decision")
	}
	// One commit publishes the reviewed choice, its operations and their validation.
	var planID int64
	if req.Action == DedupKeep && req.PlanID != 0 {
		if _, err := s.loadPlan(ctx, sc, req.PlanID); err != nil {
			return nil, err
		}
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if req.Action == DedupKeep {
		planID = req.PlanID
		if planID == 0 {
			planID, err = s.manualPlanTx(ctx, tx, sc, userID, ManualPlanName)
			if err != nil {
				return nil, err
			}
		}
		var status string
		if err := tx.QueryRow(ctx, `SELECT status FROM tidy_plans WHERE id=$1 FOR UPDATE`, planID).Scan(&status); err != nil {
			return nil, err
		}
		if status == StatusArchived {
			return nil, fmt.Errorf("%w: the plan is archived", ErrConflict)
		}
		res.PlanID = planID
		prot, err := s.protectedFunc(ctx, db.Queries{Conn: tx}, sourceIDsOf(all), s.codeMap(all))
		if err != nil {
			return nil, err
		}
		// The earlier decision on this cluster is replaced: its operations that this one does not repeat are
		// withdrawn (the repeated ones stay, so deciding the same twice changes nothing).
		desired := map[string]bool{}
		for _, c := range remove {
			desired[fmt.Sprint(planID, ":", c.Source, ":", c.path())] = true
		}
		approved, err := s.withdrawDecisionOps(ctx, tx, userID, key, clusterID, desired, res, "decision_superseded")
		if err != nil {
			return nil, err
		}
		for _, k := range keptKeys {
			if approved[k] {
				return nil, fmt.Errorf("%w: a path to keep is quarantined by an operation an approved revision carries; that revision is immutable", ErrConflict)
			}
		}
		for _, c := range remove {
			switch {
			case prot(c.Code, c.Folder):
				res.Skipped["protected"]++
				continue
			}
			rat := map[string]any{"cluster_id": clusterID, "cluster_key": key, "kind": detail.Kind, "kept_path": keptRef.path(), "kept_source": keptRef.Code, "kept_blake3": keptRef.Blake3, "bytes_freed": c.Size}
			basis := Basis{Blake3: c.Blake3, Kept: res.Kept}
			var id int64
			err := tx.QueryRow(ctx, `
				INSERT INTO tidy_ops (plan_id, seq, kind, state, node_type, src_source_id, src_path, blake3, basis, rationale, impact_bytes, impact_files, state_by, state_at, duplicate_locations)
				VALUES ($1, 0, 'delete_copy', 'accepted', 'file', $2, $3, $4, $5, $6, $7, 1, $8, now(), $9)
				ON CONFLICT (plan_id, kind, src_source_id, src_path) WHERE state <> 'rejected' DO NOTHING RETURNING id`,
				planID, c.Source, c.path(), c.Blake3, jsonb(basis), jsonb(rat), c.Size, userID, keptLocations).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				res.Skipped["already_planned"]++
				continue
			}
			if err != nil {
				return nil, err
			}
			if err := event(ctx, tx, id, userID, "proposed", "", StateAccepted, map[string]any{"cluster_id": clusterID, "kept": res.Kept}, nil); err != nil {
				return nil, err
			}
			res.Created++
		}
		if err := s.recomputeTx(ctx, tx, planID); err != nil {
			return nil, err
		}
		// The second check: an operation whose kept content has no live path left is blocked; none may stay accepted.
		var risky int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM tidy_ops WHERE plan_id = $1 AND kind = 'delete_copy' AND state IN `+activeStates+` AND conflicts @> '[{"code":"kept_is_last_live"}]' AND rationale->>'cluster_id' = $2`, planID, fmt.Sprint(clusterID)).Scan(&risky); err != nil {
			return nil, err
		}
		if risky > 0 {
			return nil, fmt.Errorf("%w: the decision would leave a cluster member with no live path; nothing was kept in the plan as accepted", ErrConflict)
		}
	}
	if req.Action != DedupKeep {
		if req.Action == DedupRetract {
			var last string
			err := tx.QueryRow(ctx, `SELECT action FROM dedup_reviews WHERE decided_by = $1 AND cluster_key = $2 ORDER BY id DESC LIMIT 1`, userID, key).Scan(&last)
			if errors.Is(err, pgx.ErrNoRows) || (err == nil && last == DedupRetract) {
				return nil, fmt.Errorf("%w: there is no decision on this cluster to retract", ErrConflict)
			}
			if err != nil {
				return nil, err
			}
		}
		if _, err := s.withdrawDecisionOps(ctx, tx, userID, key, clusterID, nil, res, "decision_superseded"); err != nil {
			return nil, err
		}
	}
	var pid *int64
	if planID != 0 {
		pid = &planID
	}
	if err := tx.QueryRow(ctx, `INSERT INTO dedup_reviews (cluster_key, kind, action, keep, plan_id, decided_by, locations) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id`,
		key, detail.Kind, req.Action, jsonb(res.Kept), pid, userID, jsonb(locations(all))).Scan(&res.ReviewID); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return res, nil
}

// withdrawDecisionOps rejects the active delete_copy operations of the caller's earlier decision on the cluster
// (found by its key, which survives rebuilds) that no revision carries and that desired, the "<plan>:<source>:<path>"
// of the operations the new decision wants, does not name; each gets a "rejected" event with the reason. The ones an
// approved revision carries stay and are counted in res.Approved; their "<source>:<path>" are returned. Plans other
// than the one the decision writes to are recomputed here.
func (s *Store) withdrawDecisionOps(ctx context.Context, tx pgx.Tx, userID int, key string, clusterID int64, desired map[string]bool, res *ResolveResult, reason string) (map[string]bool, error) {
	approved := map[string]bool{}
	const mine = ` FROM tidy_ops o JOIN tidy_plans p ON p.id = o.plan_id
	  WHERE o.kind = 'delete_copy' AND o.state IN ` + activeStates + ` AND o.rationale->>'cluster_key' = $1 AND p.created_by = $2 AND NOT p.quarantined`
	prows, err := tx.Query(ctx, `SELECT DISTINCT o.plan_id`+mine+` ORDER BY o.plan_id`, key, userID)
	if err != nil {
		return nil, err
	}
	var plans []int64
	for prows.Next() {
		var id int64
		if err := prows.Scan(&id); err != nil {
			prows.Close()
			return nil, err
		}
		plans = append(plans, id)
	}
	prows.Close()
	if err := prows.Err(); err != nil {
		return nil, err
	}
	for _, id := range plans {
		if err := lockPlan(ctx, tx, id); err != nil {
			return nil, err
		}
	}
	type op struct {
		id, plan  int64
		src       int
		path, old string
		approved  bool
	}
	rows, err := tx.Query(ctx, `SELECT o.id, o.plan_id, o.src_source_id, o.src_path, o.state,
	       EXISTS (SELECT 1 FROM tidy_op_events e WHERE e.op_id = o.id AND e.event = 'approved')`+mine+` ORDER BY o.plan_id, o.id FOR UPDATE OF o`, key, userID)
	if err != nil {
		return nil, err
	}
	var ops []op
	for rows.Next() {
		var o op
		if err := rows.Scan(&o.id, &o.plan, &o.src, &o.path, &o.old, &o.approved); err != nil {
			rows.Close()
			return nil, err
		}
		ops = append(ops, o)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	touched := map[int64]bool{}
	for _, o := range ops {
		switch {
		case o.approved:
			res.Approved++
			approved[fmt.Sprint(o.src, ":", o.path)] = true
			continue
		case desired[fmt.Sprint(o.plan, ":", o.src, ":", o.path)]:
			continue
		}
		if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET state = 'rejected', state_by = $2, state_at = now() WHERE id = $1`, o.id, userID); err != nil {
			return nil, err
		}
		if err := event(ctx, tx, o.id, userID, "rejected", o.old, StateRejected, map[string]any{"reason": reason, "cluster_id": clusterID}, nil); err != nil {
			return nil, err
		}
		res.Withdrawn++
		touched[o.plan] = true
	}
	for _, id := range plans {
		if touched[id] && id != res.PlanID {
			if err := s.recomputeTx(ctx, tx, id); err != nil {
				return nil, err
			}
		}
	}
	return approved, nil
}

func (s *Store) codeMap(cs []copyPath) map[int]string {
	m := map[int]string{}
	for _, c := range cs {
		m[c.Source] = c.Code
	}
	return m
}

func sourceIDsOf(cs []copyPath) []int {
	seen := map[int]bool{}
	var out []int
	for _, c := range cs {
		if !seen[c.Source] {
			seen[c.Source] = true
			out = append(out, c.Source)
		}
	}
	return out
}

// chooseKept picks what stays among the paths the caller sees.
func chooseKept(kind string, keep []string, visible []copyPath) ([]copyPath, error) {
	if len(visible) == 0 {
		return nil, invalid("this cluster has no path you may see")
	}
	var out []copyPath
	for _, k := range keep {
		n := len(out)
		for _, c := range visible {
			byPath := k == c.Code+":"+c.path() || k == c.path()
			byBlob := kind != "exact" && k == c.Blake3
			if byPath || byBlob {
				out = append(out, c)
				if byPath {
					break
				}
			}
		}
		if len(out) == n {
			return nil, invalid("%q is not a member of this cluster (a BLAKE3 for a near cluster, <source>:<folder>/<filename> for an exact one)", k)
		}
	}
	if len(out) > 0 {
		return dedupePaths(out), nil
	}
	if kind != "exact" {
		return nil, invalid("a near-duplicate cluster needs an explicit choice of what to keep")
	}
	// Oldest, then shallowest, then by name: deterministic.
	sorted := append([]copyPath(nil), visible...)
	sort.SliceStable(sorted, func(i, j int) bool {
		a, b := sorted[i], sorted[j]
		if a.Mtime != b.Mtime {
			return a.Mtime < b.Mtime
		}
		if depth(a.Folder) != depth(b.Folder) {
			return depth(a.Folder) < depth(b.Folder)
		}
		return a.Code+a.path() < b.Code+b.path()
	})
	return sorted[:1], nil
}

func dedupePaths(cs []copyPath) []copyPath {
	seen := map[string]bool{}
	var out []copyPath
	for _, c := range cs {
		k := fmt.Sprint(c.Source, ":", c.path())
		if !seen[k] {
			seen[k] = true
			out = append(out, c)
		}
	}
	return out
}

// manualPlan is the user's plan of that name, made when there is none, in its own transaction.
func (s *Store) manualPlan(ctx context.Context, sc authz.Scope, userID int, name string) (int64, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	id, err := s.manualPlanTx(ctx, tx, sc, userID, name)
	if err != nil {
		return 0, err
	}
	return id, tx.Commit(ctx)
}

// All actions for the same manual plan share a lock even before the plan exists.
func (s *Store) manualPlanTx(ctx context.Context, tx pgx.Tx, sc authz.Scope, userID int, name string) (int64, error) {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1,hashtext('manual plan:' || $2::text))`, userID, name); err != nil {
		return 0, err
	}
	var id int64
	err := tx.QueryRow(ctx, `SELECT id FROM tidy_plans WHERE created_by = $1 AND NOT quarantined AND status <> 'archived' AND scope @> '{"manual": true}' AND name = $2 ORDER BY id DESC LIMIT 1 FOR UPDATE`, userID, name).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return s.insertPlan(ctx, db.Queries{Conn: tx}, sc, userID, CreateRequest{Name: name, Manual: true})
	}
	return id, err
}

// Review is a stored cluster decision.
type Review struct {
	ID         int64     `json:"id"`
	ClusterKey string    `json:"cluster_key"`
	Kind       string    `json:"kind"`
	Action     string    `json:"action"`
	Keep       []string  `json:"keep"`
	PlanID     *int64    `json:"plan_id"`
	DecidedBy  string    `json:"decided_by"`
	DecidedAt  time.Time `json:"decided_at"`
}

// Reviews lists the caller's latest decision of each cluster key, newest first. A decision whose locations the
// credential cannot all see is absent, and so is the earlier one it replaced (the latest word is chosen before
// the scope is applied, so history never shows a decision that was superseded). A clusterID narrows it to that
// cluster (when the caller sees it).
func (s *Store) Reviews(ctx context.Context, sc authz.Scope, dups *duplicates.Store, clusterID int64, limit int) ([]Review, error) {
	var a sqlArgs
	where := ""
	if clusterID != 0 {
		if _, err := dups.Cluster(ctx, sc, clusterID); err != nil {
			if errors.Is(err, duplicates.ErrNotFound) {
				return nil, ErrNotFound
			}
			return nil, err
		}
		paths, err := s.clusterPaths(ctx, sc, clusterID)
		if err != nil {
			return nil, err
		}
		where = ` AND r.cluster_key = ` + a.add(clusterKey(paths))
	} else if !sc.CanSomewhere(authz.Browse) {
		return nil, nil
	}
	owner := a.add(sc.UserID)
	page := ""
	if limit > 0 {
		page = " LIMIT " + a.add(limit)
	}
	rows, err := s.Pool.Query(ctx, `SELECT latest.id, latest.cluster_key, latest.kind, latest.action, latest.keep, latest.plan_id, latest.username, latest.decided_at FROM (
		SELECT DISTINCT ON (r.cluster_key) r.id, r.cluster_key, r.kind, r.action, r.keep, r.plan_id, u.username, r.decided_at, r.locations
		  FROM dedup_reviews r JOIN users u ON u.id = r.decided_by WHERE r.decided_by = `+owner+where+` ORDER BY r.cluster_key, r.id DESC) latest
		WHERE latest.action <> 'retract' AND `+db.DuplicateLocationsVisible(sc, a.add, "latest.locations")+` ORDER BY latest.id DESC`+page, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Review
	for rows.Next() {
		var r Review
		var keep []byte
		if err := rows.Scan(&r.ID, &r.ClusterKey, &r.Kind, &r.Action, &keep, &r.PlanID, &r.DecidedBy, &r.DecidedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(keep, &r.Keep)
		out = append(out, r)
	}
	return out, rows.Err()
}
