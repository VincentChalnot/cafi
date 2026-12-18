package tidy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// RevisionFormat is the format of the revisions approved now. Format 2 hashes the verification basis of
// each operation (the folder signature and complete snapshot it was proposed for); revisions approved
// before carry no format (0) and no basis: they verify against their hash but are review-only.
const RevisionFormat = 2

// RevScope is what a revision covers.
type RevScope struct {
	Format   int      `json:"format,omitempty"`
	Path     string   `json:"path"`
	Side     string   `json:"side"`
	Sources  []string `json:"sources"`
	Taxonomy string   `json:"taxonomy"`
}

// RevOp is an operation as approved. It is self-contained: executing a revision needs nothing else
// from the plan.
type RevOp struct {
	ID          int64          `json:"id"`
	Seq         int            `json:"seq"`
	Kind        string         `json:"kind"`
	NodeType    string         `json:"node_type"`
	SourceID    int            `json:"source_id"`
	Source      string         `json:"source"`
	SrcPath     string         `json:"src_path"`
	DstSource   string         `json:"dst_source,omitempty"`
	DstPath     string         `json:"dst_path,omitempty"`
	ProposedDst string         `json:"proposed_dst_path,omitempty"`
	Blake3      string         `json:"blake3,omitempty"`
	Bytes       int64          `json:"impact_bytes"`
	Files       int            `json:"impact_files"`
	DependsOn   []int64        `json:"depends_on"`
	Rationale   map[string]any `json:"rationale"`
	Warnings    []Conflict     `json:"warnings"`
	Note        string         `json:"note,omitempty"`
	// Basis is the immutable verification basis the operation was proposed and approved for (format 2).
	Basis *Basis `json:"basis,omitempty"`
}

// hashed is what the sha256 of a revision covers.
type hashed struct {
	Scope  RevScope `json:"scope"`
	Layout string   `json:"layout"`
	Ops    []RevOp  `json:"ops"`
}

// Revision is an approved, immutable scope of a plan.
type Revision struct {
	ID         int64     `json:"id"`
	PlanID     int64     `json:"plan_id"`
	PlanName   string    `json:"plan"`
	Rev        int       `json:"rev"`
	Scope      RevScope  `json:"scope"`
	Layout     string    `json:"layout"`
	Ops        []RevOp   `json:"ops"`
	SHA256     string    `json:"sha256"`
	Signature  *string   `json:"signature"`
	Note       string    `json:"note"`
	ApprovedBy string    `json:"approved_by"`
	ApprovedAt time.Time `json:"approved_at"`
	// Partial: the caller sees only some of the operations; the hash covers them all.
	Partial bool `json:"partial,omitempty"`
	// ReviewOnly: approved before revisions carried their verification basis; it can be read and its
	// hash verified, but an executor must not run it.
	ReviewOnly bool `json:"review_only,omitempty"`
}

func digest(h hashed) string {
	b, _ := json.Marshal(h)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// ApproveRequest names the part of a plan to approve.
type ApproveRequest struct {
	Path string
	Side string // source (default) or target
	Note string
}

// ApproveResult is the revision and what was left out of it.
type ApproveResult struct {
	Revision *Revision      `json:"revision"`
	Excluded map[string]int `json:"excluded"`
}

// Approve freezes the accepted, current, unblocked operations of a subtree into a new immutable
// revision. It needs the approve permission on each of them; those the caller may not approve, the
// stale and blocked ones, and those that depend on one of those are left out, and counted.
func (s *Store) Approve(ctx context.Context, sc authz.Scope, userID int, planID int64, req ApproveRequest) (*ApproveResult, error) {
	p, err := s.loadPlan(ctx, sc, planID)
	if err != nil {
		return nil, err
	}
	side := req.Side
	if side == "" {
		side = "source"
	}
	if side != "source" && side != "target" {
		return nil, invalid("side must be source or target")
	}
	note := strings.TrimSpace(req.Note)
	if len(note) > 1000 {
		return nil, invalid("the note is limited to 1000 characters")
	}
	// The whole decision happens under the plan's lock, so two approvals never number the same revision.
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT 1 FROM tidy_plans WHERE id = $1 FOR UPDATE`, planID); err != nil {
		return nil, err
	}
	var a sqlArgs
	f := OpFilter{Path: req.Path, Side: side}
	w, err := f.where(sc, authz.Browse, &a, planID)
	if err != nil {
		return nil, err
	}
	rows, err := queryOpsTx(ctx, tx, `SELECT `+opColumns+` `+opFrom+` WHERE `+w+` AND o.state IN ('accepted', 'edited') ORDER BY o.seq, o.id`, a.vals...)
	if err != nil {
		return nil, err
	}
	excluded := map[string]int{}
	var picked []OpRow
	permitted := 0
	for _, o := range rows {
		switch {
		case !sc.Can(authz.Approve, o.SrcSourceID, opFolderOf(o)):
			excluded["no_approve_permission"]++
		case o.StaleAt != nil:
			excluded["stale"]++
			permitted++
		case Blocking(o.Conflicts):
			excluded["blocked"]++
			permitted++
		default:
			picked = append(picked, o)
			permitted++
		}
	}
	if len(rows) > 0 && permitted == 0 {
		return nil, fmt.Errorf("%w: you do not have the approve permission on this part of the plan", ErrForbidden)
	}
	// An operation whose dependency is not in the revision cannot be approved without it.
	for changed := true; changed; {
		changed = false
		in := map[int64]bool{}
		for _, o := range picked {
			in[o.ID] = true
		}
		var kept []OpRow
		for _, o := range picked {
			ok := true
			for _, d := range o.DependsOn {
				if !in[d] {
					ok = false
				}
			}
			if ok {
				kept = append(kept, o)
			} else {
				excluded["dependency_not_approved"]++
				changed = true
			}
		}
		picked = kept
	}
	if len(picked) == 0 {
		return nil, fmt.Errorf("%w: nothing to approve here: no accepted, current and unblocked operation (%s)", ErrInvalid, describe(excluded))
	}
	var rev int
	if err := tx.QueryRow(ctx, `SELECT coalesce(max(rev), 0) + 1 FROM tidy_revisions WHERE plan_id = $1`, planID).Scan(&rev); err != nil {
		return nil, err
	}
	scope := RevScope{Format: RevisionFormat, Path: authz.Clean(req.Path), Side: side, Sources: p.Scope.Sources}
	scope.Taxonomy = p.TaxonomyVer
	ops := make([]RevOp, 0, len(picked))
	for _, o := range picked {
		ops = append(ops, revOp(o))
	}
	h := hashed{Scope: scope, Layout: p.LayoutHash, Ops: ops}
	sum := digest(h)
	var id int64
	var at time.Time
	if err := tx.QueryRow(ctx, `INSERT INTO tidy_revisions (plan_id, rev, scope, ops, layout_hash, sha256, note, approved_by) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id, approved_at`,
		planID, rev, jsonb(scope), jsonb(ops), p.LayoutHash, sum, note, userID).Scan(&id, &at); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE tidy_plans SET status = CASE WHEN status = 'draft' THEN 'reviewing' ELSE status END, updated_at = now() WHERE id = $1`, planID); err != nil {
		return nil, err
	}
	for _, o := range picked {
		if err := event(ctx, tx, o.ID, userID, "approved", o.State, o.State, map[string]any{"revision": rev, "sha256": sum}, nil); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	var who string
	_ = s.Pool.QueryRow(ctx, `SELECT username FROM users WHERE id = $1`, userID).Scan(&who)
	return &ApproveResult{Excluded: excluded, Revision: &Revision{ID: id, PlanID: planID, PlanName: p.Name, Rev: rev, Scope: scope, Layout: p.LayoutHash, Ops: ops, SHA256: sum, Note: note, ApprovedBy: who, ApprovedAt: at}}, nil
}

func describe(m map[string]int) string {
	if len(m) == 0 {
		return "nothing was accepted"
	}
	var parts []string
	for _, k := range sortedKeys(m) {
		parts = append(parts, fmt.Sprintf("%d %s", m[k], k))
	}
	return strings.Join(parts, ", ")
}

func revOp(o OpRow) RevOp {
	basis := o.Basis
	r := RevOp{Basis: &basis, ID: o.ID, Seq: o.Seq, Kind: o.Kind, NodeType: o.NodeType, SourceID: o.SrcSourceID, Source: o.SrcSource, SrcPath: o.SrcPath, Bytes: o.ImpactBytes, Files: o.ImpactFiles,
		DependsOn: append([]int64{}, o.DependsOn...), Rationale: o.Rationale, Warnings: []Conflict{}, Note: o.Note}
	if r.Rationale == nil {
		r.Rationale = map[string]any{}
	}
	if o.DstPath != nil {
		r.DstPath = *o.DstPath
		r.DstSource = o.SrcSource
		if o.DstSource != nil {
			r.DstSource = *o.DstSource
		}
	}
	if o.ProposedDstPath != nil {
		r.ProposedDst = *o.ProposedDstPath
	}
	if o.Blake3 != nil {
		r.Blake3 = *o.Blake3
	}
	for _, c := range o.Conflicts {
		if c.Severity == SeverityWarning {
			r.Warnings = append(r.Warnings, c)
		}
	}
	return r
}

const revColumns = `r.id, r.plan_id, p.name, r.rev, r.scope, r.ops, r.layout_hash, r.sha256, r.signature, r.note, u.username, r.approved_at`

func scanRevision(row pgx.Row) (*Revision, error) {
	var r Revision
	var scope, ops []byte
	if err := row.Scan(&r.ID, &r.PlanID, &r.PlanName, &r.Rev, &scope, &ops, &r.Layout, &r.SHA256, &r.Signature, &r.Note, &r.ApprovedBy, &r.ApprovedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	_ = json.Unmarshal(scope, &r.Scope)
	_ = json.Unmarshal(ops, &r.Ops)
	r.ReviewOnly = r.Scope.Format < RevisionFormat
	return &r, nil
}

// Revisions lists the revisions of a plan, newest first, without their operations.
func (s *Store) Revisions(ctx context.Context, sc authz.Scope, planID int64) ([]Revision, error) {
	if _, err := s.loadPlan(ctx, sc, planID); err != nil {
		return nil, err
	}
	var a sqlArgs
	rows, err := s.Pool.Query(ctx, `SELECT `+revColumns+` FROM tidy_revisions r JOIN tidy_plans p ON p.id = r.plan_id JOIN users u ON u.id = r.approved_by WHERE r.plan_id = `+a.add(planID)+` AND `+revisionVisible(sc, &a)+` ORDER BY r.rev DESC`, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Revision
	for rows.Next() {
		r, err := scanRevision(rows)
		if err != nil {
			return nil, err
		}
		s.restrict(sc, r)
		out = append(out, *r)
	}
	return out, rows.Err()
}

// GetRevision returns a revision, showing the caller only the operations on sources they may browse.
func (s *Store) GetRevision(ctx context.Context, sc authz.Scope, planID int64, rev int) (*Revision, error) {
	if _, err := s.loadPlan(ctx, sc, planID); err != nil {
		return nil, err
	}
	var a sqlArgs
	r, err := scanRevision(s.Pool.QueryRow(ctx, `SELECT `+revColumns+` FROM tidy_revisions r JOIN tidy_plans p ON p.id = r.plan_id JOIN users u ON u.id = r.approved_by WHERE r.plan_id = `+a.add(planID)+` AND r.rev = `+a.add(rev)+` AND `+revisionVisible(sc, &a), a.vals...))
	if err != nil {
		return nil, err
	}
	s.restrict(sc, r)
	return r, nil
}

// The rationale, basis and checksum form one immutable document. Withhold
// it as a whole if any duplicate reference cannot be authorized.
func revisionVisible(sc authz.Scope, a *sqlArgs) string {
	return `NOT EXISTS (SELECT FROM jsonb_array_elements(r.ops) item
		LEFT JOIN tidy_ops o ON o.id = (item->>'id')::bigint AND o.plan_id = r.plan_id
		WHERE item->>'kind' = 'delete_copy' AND NOT ` + db.DuplicateLocationsVisible(sc, a.add, "o.duplicate_locations") + `)`
}

func (s *Store) restrict(sc authz.Scope, r *Revision) {
	var kept []RevOp
	for _, o := range r.Ops {
		folder := o.SrcPath
		if o.NodeType == "file" {
			folder = parent(o.SrcPath)
		}
		if sc.Can(authz.Browse, o.SourceID, folder) {
			kept = append(kept, o)
		}
	}
	if len(kept) != len(r.Ops) {
		r.Partial = true
	}
	r.Ops = kept
}

// VerifyRevision recomputes the hash of a full revision: false means the stored operations do not
// match their sha256.
func VerifyRevision(r *Revision) bool {
	return !r.Partial && digest(hashed{Scope: r.Scope, Layout: r.Layout, Ops: r.Ops}) == r.SHA256
}
