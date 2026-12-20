package triage

import (
	"context"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// UserStats are the triage figures of one person over a period (spec 10 §F).
type UserStats struct {
	User        string `json:"user"`
	Decisions   int    `json:"decisions"`
	Accepts     int    `json:"accepts"`
	Corrections int    `json:"corrections"`
	Bulk        int    `json:"bulk"`
	Batches     int    `json:"batches"`
	// ActiveMinutes counts the minutes in which the person did something.
	ActiveMinutes      int     `json:"active_minutes"`
	DecisionsPerMinute float64 `json:"decisions_per_minute"`
	// CardsPerMinute counts a card looked at, not the folders a bulk action covered.
	CardsPerMinute float64 `json:"cards_per_minute"`
	// CorrectionRate is corrections over corrections and accepts: how good the model is on what people look at.
	CorrectionRate float64 `json:"correction_rate"`
	// UndoRate is the decisions undone over the decisions made.
	UndoRate float64 `json:"undo_rate"`
}

// Coverage is the share of bytes whose place is settled.
type Coverage struct {
	Bytes        int64   `json:"bytes"`
	DecidedBytes int64   `json:"decided_bytes"`
	Share        float64 `json:"share"`
}

// Stats is what GET /triage/stats returns.
type Stats struct {
	Since    string      `json:"since"`
	Users    []UserStats `json:"users"`
	Coverage Coverage    `json:"coverage"`
	Dedup    struct {
		ClustersResolved int   `json:"clusters_resolved"`
		PlannedBytes     int64 `json:"planned_bytes"`
	} `json:"dedup"`
	PlanReview struct {
		OperationsDecided int `json:"operations_decided"`
		Approvals         int `json:"approvals"`
	} `json:"plan_review"`
	// Projects is the catalogue: project roots, those with a state (active, archived or abandoned: not "unsure"), and the
	// bytes in archived ones.
	Projects struct {
		Total         int   `json:"total"`
		Settled       int   `json:"settled"`
		ArchivedBytes int64 `json:"archived_bytes"`
	} `json:"projects"`
}

// Stats computes the metrics from the append-only data of the caller alone: their own decisions, their own
// plans and reviews, on what their credential shows (no names, paths or contents are in any figure).
func (s *Store) Stats(ctx context.Context, sc authz.Scope, userID int, source string, since time.Time) (*Stats, error) {
	ids, err := s.sourceIDs(ctx, sc, source)
	if err != nil {
		return nil, err
	}
	st := &Stats{Since: since.UTC().Format(time.RFC3339), Users: []UserStats{}}
	rows, err := s.Pool.Query(ctx, `
		SELECT u.username,
		       count(*), count(*) FILTER (WHERE a.action = 'accept'), count(*) FILTER (WHERE a.action = 'correct'), count(*) FILTER (WHERE a.action = 'bulk'),
		       count(DISTINCT a.batch_id), count(DISTINCT date_trunc('minute', a.at)),
		       count(*) FILTER (WHERE EXISTS (SELECT 1 FROM decision_undos x WHERE x.decision_id = a.decision_id))
		  FROM triage_actions a JOIN users u ON u.id = a.user_id JOIN decisions d ON d.id = a.decision_id
		 WHERE a.at >= $1 AND d.source_id = ANY($2) AND a.user_id = $3
		 GROUP BY u.username ORDER BY u.username`, since, ids, sc.UserID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var u UserStats
		var undone int
		if err := rows.Scan(&u.User, &u.Decisions, &u.Accepts, &u.Corrections, &u.Bulk, &u.Batches, &u.ActiveMinutes, &undone); err != nil {
			return nil, err
		}
		if u.ActiveMinutes > 0 {
			u.DecisionsPerMinute = round3(float64(u.Decisions) / float64(u.ActiveMinutes))
			u.CardsPerMinute = round3(float64(u.Accepts+u.Corrections) / float64(u.ActiveMinutes))
		}
		if n := u.Accepts + u.Corrections; n > 0 {
			u.CorrectionRate = round3(float64(u.Corrections) / float64(n))
		}
		if u.Decisions > 0 {
			u.UndoRate = round3(float64(undone) / float64(u.Decisions))
		}
		st.Users = append(st.Users, u)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return st, nil
	}
	if err := s.coverage(ctx, sc, ids, &st.Coverage); err != nil {
		return nil, err
	}
	// Duplicates: clusters resolved in the period and the bytes their accepted operations put in quarantine.
	var r sqlArgs
	if err := s.Pool.QueryRow(ctx, `SELECT count(DISTINCT r.cluster_key) FROM dedup_reviews r
		 WHERE r.action <> 'retract' AND r.decided_at >= `+r.add(since)+` AND r.decided_by = `+r.add(sc.UserID)+` AND `+db.DuplicateLocationsVisible(sc, r.add, "r.locations"), r.vals...).Scan(&st.Dedup.ClustersResolved); err != nil {
		return nil, err
	}
	var a sqlArgs
	if err := s.Pool.QueryRow(ctx, `SELECT coalesce(sum(o.impact_bytes), 0)::bigint FROM tidy_ops o JOIN tidy_plans p ON p.id = o.plan_id
		 WHERE o.kind = 'delete_copy' AND o.state IN ('accepted', 'edited') AND o.state_at >= `+a.add(since)+`
		   AND p.created_by = `+a.add(sc.UserID)+` AND NOT p.quarantined AND `+db.DuplicateLocationsVisible(sc, a.add, "o.duplicate_locations")+` AND `+
		sc.Cond(authz.Browse, a.add, "o.src_source_id", `regexp_replace(o.src_path, '/?[^/]*$', '')`), a.vals...).Scan(&st.Dedup.PlannedBytes); err != nil {
		return nil, err
	}
	var b sqlArgs
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE e.event IN ('accepted', 'rejected', 'edited')), count(*) FILTER (WHERE e.event = 'approved')
		  FROM tidy_op_events e JOIN tidy_ops o ON o.id = e.op_id JOIN tidy_plans p ON p.id = o.plan_id
		 WHERE e.at >= `+b.add(since)+` AND p.created_by = `+b.add(sc.UserID)+` AND NOT p.quarantined AND (o.kind <> 'delete_copy' OR `+db.DuplicateLocationsVisible(sc, b.add, "o.duplicate_locations")+`) AND `+
		sc.Cond(authz.Browse, b.add, "o.src_source_id", `regexp_replace(o.src_path, '/?[^/]*$', '')`), b.vals...).Scan(&st.PlanReview.OperationsDecided, &st.PlanReview.Approvals); err != nil {
		return nil, err
	}
	st.Projects.Total, st.Projects.Settled, st.Projects.ArchivedBytes, err = s.DB.ProjectCatalogueStats(ctx, sc, ids)
	if err != nil {
		return nil, err
	}
	return st, nil
}

// coverage is the share of bytes under a human decision or a confident, undisputed verdict (dependency
// directories, protected paths and what the caller cannot see are out of it).
func (s *Store) coverage(ctx context.Context, sc authz.Scope, ids []int, c *Coverage) error {
	var a sqlArgs
	srcs := a.add(ids)
	q := `
WITH hdtop AS MATERIALIZED (
    SELECT c.source_id, c.path FROM folder_current_decisions c JOIN decisions d ON d.id = c.decision_id
     WHERE d.source = 'human' AND d.kind IN ('thematic_block', 'project') AND c.source_id = ANY(` + srcs + `)
), imm AS MATERIALIZED (
    SELECT DISTINCT im.source_id, i.folder FROM imported_files i JOIN imports im ON im.id = i.import_id WHERE im.kind = 'immich' AND im.source_id = ANY(` + srcs + `)
), ` + db.FolderDecisionsCTE(srcs) + `
SELECT coalesce(sum(f.direct_size), 0)::bigint,
       coalesce(sum(f.direct_size) FILTER (WHERE cd.source = 'human'
            OR (cd.confidence >= 0.9 AND co.disagreement IS NULL AND NOT cd.needs_review)
            OR EXISTS (SELECT 1 FROM hdtop h WHERE h.source_id = f.source_id AND (h.path = '' OR f.path = h.path OR left(f.path, length(h.path) + 1) = h.path || '/'))), 0)::bigint
  FROM folders f JOIN sources s ON s.id = f.source_id ` + db.FolderDecisionsJoin + `
  LEFT JOIN coherence co ON co.source_id = f.source_id AND co.path = f.path
 WHERE f.source_id = ANY(` + srcs + `) AND ` + sc.Cond(authz.Browse, a.add, "f.source_id", "f.path") + ` AND f.dependency_dir IS NULL
   AND NOT EXISTS (SELECT 1 FROM imm WHERE imm.source_id = f.source_id AND (imm.folder = f.path OR left(f.path, length(imm.folder) + 1) = imm.folder || '/'))` + s.skipSQL(&a)
	if err := s.Pool.QueryRow(ctx, q, a.vals...).Scan(&c.Bytes, &c.DecidedBytes); err != nil {
		return err
	}
	if c.Bytes > 0 {
		c.Share = round3(float64(c.DecidedBytes) / float64(c.Bytes))
	}
	return nil
}
