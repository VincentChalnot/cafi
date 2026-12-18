package tidy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// Errors a caller maps to answers.
var (
	ErrNotFound  = errors.New("not found")
	ErrForbidden = errors.New("forbidden")
	// ErrBlocked: the operation has a blocking conflict and cannot be accepted.
	ErrBlocked = errors.New("the operation has a blocking conflict")
	// ErrStale: the operation must be refreshed first.
	ErrStale = errors.New("the operation is stale: refresh it first")
	// ErrInvalid wraps what is wrong with a request.
	ErrInvalid = errors.New("invalid")
	// ErrConflict: the request conflicts with the current state.
	ErrConflict = errors.New("conflict")
)

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, a...))
}

// Plan states.
const (
	StatusDraft     = "draft"
	StatusReviewing = "reviewing"
	StatusArchived  = "archived"
)

// Operation states.
const (
	StateProposed = "proposed"
	StateAccepted = "accepted"
	StateEdited   = "edited"
	StateRejected = "rejected"
)

// Store is the tidy plans of a database. Reading needs the browse permission on an operation's
// source, changing it plan, approving it approve: every method that returns or changes what a user
// may see takes their authz.Scope.
type Store struct {
	DB   *db.DB
	Pool *pgxpool.Pool
	// Layout is the target tree; Protected adds "<source or *>:<folder>" entries to its own (the
	// subtrees of the content policy's skip_paths: Immich's).
	Layout    *Layout
	Protected []string
	Now       func() time.Time
	// StaleVolumeDays: a source not seen for that long gets a warning on its operations (default 14).
	StaleVolumeDays int
}

// NewStore returns a store with the embedded layout unless one is given.
func NewStore(database *db.DB, layout *Layout, protected []string) *Store {
	if layout == nil {
		layout = DefaultLayout()
	}
	return &Store{DB: database, Pool: database.Pool, Layout: layout, Protected: protected, Now: time.Now, StaleVolumeDays: 14}
}

func (s *Store) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// Scope of a plan: which folders the proposer looks at.
type Scope struct {
	Sources    []string `json:"sources"`
	SourceIDs  []int    `json:"source_ids"`
	PathPrefix string   `json:"path_prefix,omitempty"`
	// Kinds restricts the verdict kinds that may produce an operation (empty: all).
	Kinds []string `json:"kinds,omitempty"`
	// Manual plans propose nothing: their operations come from people (a resolved duplicate cluster).
	Manual bool `json:"manual,omitempty"`
}

// Plan is a row of tidy_plans.
type Plan struct {
	ID          int64
	Name        string
	Scope       Scope
	LayoutHash  string
	TaxonomyVer string
	Generation  int
	Status      string
	Summary     map[string]any
	CreatedBy   int
	Creator     string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

const planColumns = `p.id, p.name, p.scope, p.layout_hash, p.taxonomy_ver, p.generation, p.status, p.summary, p.created_by, u.username, p.created_at, p.updated_at`

func scanPlan(row pgx.Row) (*Plan, error) {
	var p Plan
	var scope, summary []byte
	if err := row.Scan(&p.ID, &p.Name, &scope, &p.LayoutHash, &p.TaxonomyVer, &p.Generation, &p.Status, &summary, &p.CreatedBy, &p.Creator, &p.CreatedAt, &p.UpdatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	_ = json.Unmarshal(scope, &p.Scope)
	_ = json.Unmarshal(summary, &p.Summary)
	return &p, nil
}

type sqlArgs struct{ vals []any }

func (a *sqlArgs) add(v any) string {
	a.vals = append(a.vals, v)
	return fmt.Sprintf("$%d", len(a.vals))
}

// opFolder is the folder an operation's source path lives in (the path of a folder, the folder of a file).
const opFolder = `CASE WHEN o.node_type = 'folder' THEN o.src_path ELSE regexp_replace(o.src_path, '/?[^/]*$', '') END`

// visibleOps is the SQL condition "the caller may perm this operation's source", on tidy_ops o.
func visibleOps(sc authz.Scope, perm authz.Perm, a *sqlArgs) string {
	cond := sc.Cond(authz.Browse, a.add, "o.src_source_id", opFolder)
	if perm != authz.Browse {
		cond += " AND " + sc.Cond(perm, a.add, "o.src_source_id", opFolder)
	}
	return cond + " AND (o.kind <> 'delete_copy' OR " + db.DuplicateLocationsVisible(sc, a.add, "o.duplicate_locations") + ")"
}

// A plan is private, including its name, scope, summary and revision metadata.
// A narrowed credential must cover the plan's declared scope to read it.
func (s *Store) loadPlan(ctx context.Context, sc authz.Scope, id int64) (*Plan, error) {
	p, err := scanPlan(s.Pool.QueryRow(ctx, `SELECT `+planColumns+` FROM tidy_plans p JOIN users u ON u.id = p.created_by
		WHERE p.id = $1 AND p.created_by = $2 AND NOT p.quarantined`, id, sc.UserID))
	if err != nil {
		return nil, err
	}
	if !p.readable(sc) {
		return nil, ErrNotFound
	}
	return p, nil
}

func (p *Plan) readable(sc authz.Scope) bool {
	for _, id := range p.Scope.SourceIDs {
		if !sc.Can(authz.Browse, id, p.Scope.PathPrefix) {
			return false
		}
	}
	return sc.CanSomewhere(authz.Browse)
}

// CreateRequest creates a plan.
type CreateRequest struct {
	Name       string
	Sources    []string // codes; empty: every source the caller may plan on
	PathPrefix string
	Kinds      []string
	Manual     bool
}

// CreatePlan makes a plan and runs the proposer over its scope. The caller needs the plan
// permission on every source (and folder) of the scope.
func (s *Store) CreatePlan(ctx context.Context, sc authz.Scope, userID int, req CreateRequest) (*Plan, *Change, error) {
	id, err := s.insertPlan(ctx, s.DB.Queries, sc, userID, req)
	if err != nil {
		return nil, nil, err
	}
	ch, err := s.generate(ctx, id, userID)
	if err != nil {
		return nil, nil, err
	}
	p, err := s.loadPlan(ctx, sc, id)
	return p, ch, err
}

func (s *Store) insertPlan(ctx context.Context, q db.Queries, sc authz.Scope, userID int, req CreateRequest) (int64, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" || len(name) > 120 {
		return 0, invalid("a plan needs a name of 1 to 120 characters")
	}
	prefix := authz.Clean(req.PathPrefix)
	for _, k := range req.Kinds {
		if k != db.KindProject && k != db.KindBlock {
			return 0, invalid("kinds are project and thematic_block")
		}
	}
	scope := Scope{PathPrefix: prefix, Kinds: req.Kinds, Manual: req.Manual}
	ids, missing, err := q.SourceIDsByCode(ctx, sc, req.Sources)
	if err != nil {
		return 0, err
	}
	if len(missing) > 0 {
		return 0, invalid("unknown source(s): %s", strings.Join(missing, ", "))
	}
	for _, id := range ids {
		if len(req.Sources) == 0 && len(sc.Roots(authz.Plan, id)) == 0 {
			continue // "every source": only the ones the caller may plan on
		}
		if !sc.Can(authz.Plan, id, prefix) || !sc.Can(authz.Browse, id, prefix) {
			return 0, fmt.Errorf("%w: you do not have the plan permission on that part of the source", ErrForbidden)
		}
		scope.SourceIDs = append(scope.SourceIDs, id)
	}
	if len(scope.SourceIDs) == 0 {
		return 0, fmt.Errorf("%w: you may not plan on any source", ErrForbidden)
	}
	codes, err := sourceCodes(ctx, q, scope.SourceIDs)
	if err != nil {
		return 0, err
	}
	scope.Sources = codes
	raw, _ := json.Marshal(scope)
	_, taxVer, err := q.TidyTaxonomy(ctx, sc.UserID)
	if err != nil {
		return 0, err
	}
	var id int64
	if err := q.Conn.QueryRow(ctx, `INSERT INTO tidy_plans (name, scope, layout_hash, taxonomy_ver, created_by) VALUES ($1, $2, $3, $4, $5) RETURNING id`,
		name, raw, s.Layout.Fingerprint(), taxVer, userID).Scan(&id); err != nil {
		return 0, err
	}
	return id, nil
}

func sourceCodes(ctx context.Context, q db.Queries, ids []int) ([]string, error) {
	rows, err := q.Conn.Query(ctx, `SELECT code FROM sources WHERE id = ANY($1) ORDER BY id`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// OpRow is a stored operation.
type OpRow struct {
	ID, PlanID       int64
	Seq              int
	Kind, State      string
	NodeType         string
	SrcSourceID      int
	SrcSource        string
	SrcPath          string
	DstSourceID      *int
	DstSource        *string
	DstPath          *string
	ProposedDstPath  *string
	Blake3           *string
	Basis            Basis
	Rationale        map[string]any
	ImpactBytes      int64
	ImpactFiles      int
	Uncertainty      float64
	Conflicts        []Conflict
	DependsOn        []int64
	GroupID, BatchID *int64
	StaleAt          *time.Time
	StaleReason      *string
	StateBy          *string
	StateAt          *time.Time
	Note             string
}

const opColumns = `o.id, o.plan_id, o.seq, o.kind, o.state, o.node_type, o.src_source_id, ss.code, o.src_path, o.dst_source_id, ds.code, o.dst_path, o.proposed_dst_path,
	o.blake3, o.basis, o.rationale, o.impact_bytes, o.impact_files, o.uncertainty::float8, o.conflicts, o.depends_on, o.group_id, o.batch_id,
	o.stale_at, o.stale_reason, su.username, o.state_at, o.note`
const opFrom = `FROM tidy_ops o JOIN sources ss ON ss.id = o.src_source_id LEFT JOIN sources ds ON ds.id = o.dst_source_id LEFT JOIN users su ON su.id = o.state_by`

func scanOp(row pgx.Row) (*OpRow, error) {
	var o OpRow
	var basis, rat, conflicts []byte
	if err := row.Scan(&o.ID, &o.PlanID, &o.Seq, &o.Kind, &o.State, &o.NodeType, &o.SrcSourceID, &o.SrcSource, &o.SrcPath, &o.DstSourceID, &o.DstSource, &o.DstPath, &o.ProposedDstPath,
		&o.Blake3, &basis, &rat, &o.ImpactBytes, &o.ImpactFiles, &o.Uncertainty, &conflicts, &o.DependsOn, &o.GroupID, &o.BatchID,
		&o.StaleAt, &o.StaleReason, &o.StateBy, &o.StateAt, &o.Note); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if err := json.Unmarshal(basis, &o.Basis); err != nil {
		return nil, fmt.Errorf("decoding operation %d basis: %w", o.ID, err)
	}
	_ = json.Unmarshal(rat, &o.Rationale)
	_ = json.Unmarshal(conflicts, &o.Conflicts)
	return &o, nil
}

func (s *Store) queryOps(ctx context.Context, q string, args ...any) ([]OpRow, error) {
	rows, err := s.Pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OpRow
	for rows.Next() {
		o, err := scanOp(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *o)
	}
	return out, rows.Err()
}

// Change reports what a regeneration did.
type Change struct {
	Added       int            `json:"added"`
	Unchanged   int            `json:"unchanged"`
	Retargeted  int            `json:"retargeted"`
	Stale       int            `json:"stale"`
	Revalidated int            `json:"revalidated"`
	Reproposed  int            `json:"reproposed"`
	Skipped     map[string]int `json:"skipped"`
	Waiting     int            `json:"waiting_for_a_validated_theme"`
	Generation  int            `json:"generation"`
}

// protectedFunc builds the check "this folder is Immich's or declared protected".
func (s *Store) protectedFunc(ctx context.Context, q db.Queries, sourceIDs []int, codes map[int]string) (func(code, path string) bool, error) {
	type entry struct{ source, prefix string }
	var entries []entry
	for _, p := range append(append([]string(nil), s.Layout.Protected...), s.Protected...) {
		src, pfx, _ := strings.Cut(p, ":")
		entries = append(entries, entry{src, strings.Trim(pfx, "/")})
	}
	immich := map[string][]string{}
	for _, id := range sourceIDs {
		folders, err := q.ImmichFolders(ctx, id)
		if err != nil {
			return nil, err
		}
		immich[codes[id]] = folders
	}
	return func(code, path string) bool {
		for _, e := range entries {
			if (e.source == "*" || e.source == code) && under(e.prefix, path) {
				return true
			}
		}
		for _, f := range immich[code] {
			// Immich's files below or above the folder: moving either would move them.
			if under(path, f) || under(f, path) {
				return true
			}
		}
		return false
	}, nil
}

func (s *Store) loadPlanFacts(ctx context.Context, p *Plan) (Input, error) {
	nodes, err := s.DB.TidyNodes(ctx, p.CreatedBy, p.Scope.SourceIDs, p.Scope.PathPrefix)
	if err != nil {
		return Input{}, err
	}
	tax, ver, err := s.DB.TidyTaxonomy(ctx, p.CreatedBy)
	if err != nil {
		return Input{}, err
	}
	codes := map[int]string{}
	for i, id := range p.Scope.SourceIDs {
		if i < len(p.Scope.Sources) {
			codes[id] = p.Scope.Sources[i]
		}
	}
	prot, err := s.protectedFunc(ctx, s.DB.Queries, p.Scope.SourceIDs, codes)
	if err != nil {
		return Input{}, err
	}
	archived, err := s.DB.ArchivedProjects(ctx, p.Scope.SourceIDs)
	if err != nil {
		return Input{}, err
	}
	return Input{Layout: s.Layout, Nodes: nodes, Taxonomy: tax, TaxonomyVer: ver, Protected: prot, Kinds: p.Scope.Kinds, Archived: archived, Now: s.now()}, nil
}

// proposerKinds are the operation kinds the proposer manages; others come from people.
var proposerKinds = []string{KindMoveFolder, KindArchiveProject}

func jsonb(v any) []byte { b, _ := json.Marshal(v); return b }

// generate runs the proposer and updates the plan's operations in place by key (spec 09 §4.2).
func (s *Store) generate(ctx context.Context, planID int64, userID int) (*Change, error) {
	p, err := scanPlan(s.Pool.QueryRow(ctx, `SELECT `+planColumns+` FROM tidy_plans p JOIN users u ON u.id = p.created_by WHERE p.id = $1`, planID))
	if err != nil {
		return nil, err
	}
	in, err := s.loadPlanFacts(ctx, p)
	if err != nil {
		return nil, err
	}
	var res Result
	if p.Scope.Manual {
		res = Result{Skipped: map[string]int{}}
	} else {
		res = Propose(in)
	}
	tx, err := s.beginPlan(ctx, planID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	ch := &Change{Skipped: res.Skipped, Waiting: res.Waiting}
	existing, err := queryOpsTx(ctx, tx, `SELECT `+opColumns+` `+opFrom+` WHERE o.plan_id = $1 AND o.kind = ANY($2) ORDER BY o.id`, planID, proposerKinds)
	if err != nil {
		return nil, err
	}
	type okey struct {
		kind   string
		source int
		path   string
	}
	live := map[okey]*OpRow{}     // not rejected
	rejected := map[okey]*OpRow{} // the latest rejected
	for i := range existing {
		o := &existing[i]
		k := okey{o.Kind, o.SrcSourceID, o.SrcPath}
		switch o.State {
		case StateRejected:
			rejected[k] = o
		case StateProposed, StateAccepted, StateEdited:
			live[k] = o
		}
	}
	wanted := map[okey]bool{}
	for _, pr := range res.Proposals {
		k := okey{pr.Kind, pr.SourceID, pr.SrcPath}
		wanted[k] = true
		cur := live[k]
		switch {
		case cur == nil:
			note := ""
			if rej := rejected[k]; rej != nil {
				if rej.Basis.SameFacts(pr.Basis) {
					continue // rejected for this basis: it stays rejected
				}
				note = "proposed again: the folder or its verdict changed since you rejected it"
			}
			if err := insertProposal(ctx, tx, planID, pr, note, userID); err != nil {
				return nil, err
			}
			ch.Added++
		case cur.Basis.SameFacts(pr.Basis):
			target := ""
			if cur.DstPath != nil {
				target = *cur.DstPath
			}
			dstRule := cur.Basis.Target
			switch {
			case dstRule == pr.DstPath && cur.StaleAt == nil:
				ch.Unchanged++
				if cur.Basis.Layout != pr.Basis.Layout || cur.Basis.Taxonomy != pr.Basis.Taxonomy {
					cur.Basis.Layout, cur.Basis.Taxonomy = pr.Basis.Layout, pr.Basis.Taxonomy
					if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET basis = $2 WHERE id = $1`, cur.ID, jsonb(cur.Basis)); err != nil {
						return nil, err
					}
				}
			case dstRule == pr.DstPath && cur.StaleAt != nil:
				// The index agrees again with what was proposed: nothing to re-decide.
				if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET stale_at = NULL, stale_reason = NULL, basis = $2 WHERE id = $1`, cur.ID, jsonb(pr.Basis)); err != nil {
					return nil, err
				}
				if err := event(ctx, tx, cur.ID, userID, "revalidated", cur.State, cur.State, nil, nil); err != nil {
					return nil, err
				}
				ch.Revalidated++
			case cur.State == StateEdited:
				// The person's target is kept; the rule's new proposal is recorded next to it.
				cur.Basis.Target = pr.DstPath
				if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET proposed_dst_path = $2, basis = $3 WHERE id = $1`, cur.ID, pr.DstPath, jsonb(withBasis(cur.Basis, pr.Basis))); err != nil {
					return nil, err
				}
				ch.Retargeted++
			default:
				// A new target from the rules: back to proposed unless the person is still deciding.
				_ = target
				if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET dst_path = $2, dst_source_id = $3, basis = $4, rationale = $5, state = 'proposed', state_by = NULL, state_at = NULL,
					stale_at = NULL, stale_reason = NULL, proposed_dst_path = NULL WHERE id = $1`, cur.ID, pr.DstPath, pr.SourceID, jsonb(pr.Basis), jsonb(pr.Rationale)); err != nil {
					return nil, err
				}
				if err := event(ctx, tx, cur.ID, 0, "retargeted", cur.State, StateProposed, map[string]any{"from": target, "to": pr.DstPath, "rule": pr.Basis.Rule}, nil); err != nil {
					return nil, err
				}
				ch.Retargeted++
			}
		default:
			// The facts changed under it: the person re-validates (spec 09 §7).
			if cur.StaleAt == nil || deref(cur.StaleReason) != "src_changed" {
				if err := markStale(ctx, tx, cur, "src_changed"); err != nil {
					return nil, err
				}
				ch.Stale++
			}
		}
	}
	for k, cur := range live {
		if !wanted[k] && !p.Scope.Manual && cur.StaleAt == nil {
			if err := markStale(ctx, tx, cur, "no_longer_proposed"); err != nil {
				return nil, err
			}
			ch.Stale++
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE tidy_plans SET layout_hash = $2, taxonomy_ver = $3, generation = generation + 1,
		summary = $4, updated_at = now() WHERE id = $1`, planID, s.Layout.Fingerprint(), in.TaxonomyVer, jsonb(map[string]any{"skipped": res.Skipped, "waiting_for_a_validated_theme": res.Waiting})); err != nil {
		return nil, err
	}
	if err := s.publish(ctx, tx, planID); err != nil {
		return nil, err
	}
	_ = s.Pool.QueryRow(ctx, `SELECT generation FROM tidy_plans WHERE id = $1`, planID).Scan(&ch.Generation)
	return ch, nil
}

func withBasis(cur, pr Basis) Basis {
	cur.Layout, cur.Taxonomy, cur.Rule = pr.Layout, pr.Taxonomy, pr.Rule
	return cur
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func queryOpsTx(ctx context.Context, tx pgx.Tx, q string, args ...any) ([]OpRow, error) {
	rows, err := tx.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OpRow
	for rows.Next() {
		o, err := scanOp(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *o)
	}
	return out, rows.Err()
}

func event(ctx context.Context, tx pgx.Tx, opID int64, userID int, ev, from, to string, patch map[string]any, batch *int64) error {
	var uid *int
	if userID > 0 {
		uid = &userID
	}
	var f, t *string
	if from != "" {
		f = &from
	}
	if to != "" {
		t = &to
	}
	if patch == nil {
		patch = map[string]any{}
	}
	_, err := tx.Exec(ctx, `INSERT INTO tidy_op_events (op_id, user_id, event, from_state, to_state, patch, batch_id) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		opID, uid, ev, f, t, jsonb(patch), batch)
	return err
}

func markStale(ctx context.Context, tx pgx.Tx, o *OpRow, reason string) error {
	if _, err := tx.Exec(ctx, `UPDATE tidy_ops SET stale_at = now(), stale_reason = $2 WHERE id = $1`, o.ID, reason); err != nil {
		return err
	}
	return event(ctx, tx, o.ID, 0, "stale", o.State, o.State, map[string]any{"reason": reason}, nil)
}

func insertProposal(ctx context.Context, tx pgx.Tx, planID int64, pr Proposal, note string, userID int) error {
	var id int64
	err := tx.QueryRow(ctx, `
		INSERT INTO tidy_ops (plan_id, seq, kind, node_type, src_source_id, src_path, dst_source_id, dst_path, basis, rationale, impact_bytes, impact_files, uncertainty, note)
		VALUES ($1, 0, $2, $3, $4, $5, $4, $6, $7, $8, $9, $10, $11, $12) RETURNING id`,
		planID, pr.Kind, pr.NodeType, pr.SourceID, pr.SrcPath, pr.DstPath, jsonb(pr.Basis), jsonb(pr.Rationale), pr.Bytes, pr.Files, pr.Uncertain, note).Scan(&id)
	if err != nil {
		return err
	}
	return event(ctx, tx, id, 0, "proposed", "", StateProposed, map[string]any{"target": pr.DstPath, "rule": pr.Basis.Rule}, nil)
}

// sortedKeys is a helper for deterministic output.
func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
