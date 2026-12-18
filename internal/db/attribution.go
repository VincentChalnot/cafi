package db

import (
	"context"
	"errors"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/jackc/pgx/v5"
)

// Undo refusals.
var (
	// ErrNotUndoable: the decision is not a human one, or is already undone.
	ErrNotUndoable = errors.New("this decision cannot be undone")
	// ErrNotLatest: someone decided the node since; the undo would not restore what the caller thinks.
	ErrNotLatest = errors.New("the node was decided again since: undo refused")
	// ErrNotAuthor: only the author of a decision, or an administrator of its source, can undo it.
	ErrNotAuthor = errors.New("only the author of a decision or an administrator of the source can undo it")
)

// NextBatchID returns the id of a new bulk action.
func (d *DB) NextBatchID(ctx context.Context) (int64, error) {
	var id int64
	err := d.Pool.QueryRow(ctx, `SELECT nextval('decision_batches')`).Scan(&id)
	return id, err
}

func (d *DB) isSourceAdmin(ctx context.Context, sourceID, userID int) (bool, error) {
	var ok bool
	err := d.Pool.QueryRow(ctx, `SELECT is_source_admin($1, $2)`, sourceID, userID).Scan(&ok)
	return ok, err
}

// UndoDecision appends an undo of a human decision: it stops being the effective
// decision of its node and the previous verdict is effective again, with nothing
// copied and no history lost. Allowed to its author and to an administrator of
// the source, for a decision the scope lets the caller decide on and that is still
// the node's effective one.
func (d *DB) UndoDecision(ctx context.Context, sc authz.Scope, decisionID int64, userID int) (*Decision, error) {
	return d.undo(ctx, sc, decisionID, userID, nil)
}

func (d *DB) undo(ctx context.Context, sc authz.Scope, decisionID int64, userID int, batch *int64) (*Decision, error) {
	x, err := scanDecision(d.Pool.QueryRow(ctx, `SELECT `+decisionColumns+` FROM decisions WHERE id = $1`, decisionID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if !sc.Can(authz.Browse, x.SourceID, nodeFolderPath(x.NodeType, x.Path)) {
		return nil, ErrNotFound
	}
	if !sc.Can(authz.Decide, x.SourceID, nodeFolderPath(x.NodeType, x.Path)) {
		return nil, ErrNotAuthor
	}
	if x.Source != SrcHuman {
		return nil, ErrNotUndoable
	}
	cur, err := d.CurrentDecision(ctx, x.SourceID, x.NodeType, x.Path)
	if err != nil {
		return nil, err
	}
	if cur == nil || cur.ID != x.ID {
		// Either undone already, or decided again since.
		var undone bool
		if err := d.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM decision_undos WHERE decision_id = $1)`, x.ID).Scan(&undone); err != nil {
			return nil, err
		}
		if undone {
			return nil, ErrNotUndoable
		}
		return nil, ErrNotLatest
	}
	if x.DecidedBy == nil || *x.DecidedBy != userID {
		ok, err := d.isSourceAdmin(ctx, x.SourceID, userID)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrNotAuthor
		}
	}
	if _, err := d.Pool.Exec(ctx, `INSERT INTO decision_undos (decision_id, undone_by, batch_id) VALUES ($1, $2, $3)`, x.ID, userID, batch); err != nil {
		return nil, err
	}
	return x, nil
}

// BatchUndoReport is the outcome of undoing a bulk action.
type BatchUndoReport struct {
	Undone  int
	Refused []RefusedUndo
}

// RefusedUndo is a node an undo left alone, and why.
type RefusedUndo struct {
	SourceID int
	Path     string
	Reason   error
}

// UndoBatch undoes the decisions of a bulk action that are still the effective
// ones, one by one: a node decided again since, or one the caller may not undo,
// is reported and left alone (undoing a batch never overrides someone else).
func (d *DB) UndoBatch(ctx context.Context, sc authz.Scope, batchID int64, userID int) (*BatchUndoReport, error) {
	rows, err := d.Pool.Query(ctx, `SELECT id FROM decisions WHERE batch_id = $1 ORDER BY id`, batchID)
	if err != nil {
		return nil, err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, ErrNotFound
	}
	rep := &BatchUndoReport{}
	seen := false
	for _, id := range ids {
		_, err := d.undo(ctx, sc, id, userID, &batchID)
		switch {
		case err == nil:
			rep.Undone++
			seen = true
		case errors.Is(err, ErrNotFound):
			// not visible: not part of what this caller can know about
		case errors.Is(err, ErrNotLatest) || errors.Is(err, ErrNotAuthor) || errors.Is(err, ErrNotUndoable):
			if x2, e2 := scanDecision(d.Pool.QueryRow(ctx, `SELECT `+decisionColumns+` FROM decisions WHERE id = $1`, id)); e2 == nil {
				rep.Refused = append(rep.Refused, RefusedUndo{SourceID: x2.SourceID, Path: x2.Path, Reason: err})
				seen = true
			}
		default:
			return nil, err
		}
	}
	if !seen {
		return nil, ErrNotFound
	}
	return rep, nil
}

// ConflictSide is one author's position in a conflict.
type ConflictSide struct {
	DecisionID  int64
	UserID      int
	Username    string
	DisplayName string
	Kind        string
	Theme       string
	Note        string
	At          time.Time
}

// Conflict is a node on which people disagree.
type Conflict struct {
	SourceID   int
	SourceCode string
	NodeType   string
	Path       string
	Sides      []ConflictSide
}

// ListConflicts lists the disputed nodes the scope shows (source "" for all).
func (d *DB) ListConflicts(ctx context.Context, sc authz.Scope, source string, limit, offset int) ([]Conflict, int, error) {
	var a sqlArgs
	where := sc.Cond(authz.Browse, a.add, "c.source_id", nodeFolder("c.path", "c.node_type")) + ` AND (` + a.add(source) + ` = '' OR s.code = ` + a.add(source) + `)`
	var total int
	if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM decision_conflicts c JOIN sources s ON s.id = c.source_id WHERE `+where, a.vals...).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := d.Pool.Query(ctx, `SELECT c.source_id, s.code, c.node_type, c.path, c.decision_ids FROM decision_conflicts c JOIN sources s ON s.id = c.source_id
		 WHERE `+where+` ORDER BY s.code, c.path COLLATE "C" LIMIT `+a.add(limit)+` OFFSET `+a.add(offset), a.vals...)
	if err != nil {
		return nil, 0, err
	}
	var out []Conflict
	var all [][]int64
	for rows.Next() {
		var c Conflict
		var ids []int64
		if err := rows.Scan(&c.SourceID, &c.SourceCode, &c.NodeType, &c.Path, &ids); err != nil {
			rows.Close()
			return nil, 0, err
		}
		out, all = append(out, c), append(all, ids)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	for i := range out {
		if out[i].Sides, err = d.conflictSides(ctx, all[i]); err != nil {
			return nil, 0, err
		}
	}
	return out, total, nil
}

func (d *DB) conflictSides(ctx context.Context, ids []int64) ([]ConflictSide, error) {
	rows, err := d.Pool.Query(ctx, `SELECT x.id, x.decided_by, u.username, u.display_name, x.kind, x.theme, x.note, x.created_at
		FROM decisions x JOIN users u ON u.id = x.decided_by WHERE x.id = ANY($1) ORDER BY x.id`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ConflictSide
	for rows.Next() {
		var s ConflictSide
		if err := rows.Scan(&s.DecisionID, &s.UserID, &s.Username, &s.DisplayName, &s.Kind, &s.Theme, &s.Note, &s.At); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// ConflictOn returns the dispute on one node, nil if there is none. The node must
// already have been authorised by the caller.
func (d *DB) ConflictOn(ctx context.Context, sc authz.Scope, sourceID int, nodeType, path string) (*Conflict, error) {
	if !sc.Can(authz.Browse, sourceID, nodeFolderPath(nodeType, path)) {
		return nil, nil
	}
	var ids []int64
	err := d.Pool.QueryRow(ctx, `SELECT decision_ids FROM decision_conflicts WHERE source_id = $1 AND node_type = $2 AND path = $3`, sourceID, nodeType, path).Scan(&ids)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	c := &Conflict{SourceID: sourceID, NodeType: nodeType, Path: path}
	c.Sides, err = d.conflictSides(ctx, ids)
	return c, err
}

// HasConflict reports whether people disagree on a node (system use: the tidy
// planner blocks operations built on a disputed decision).
func (d Queries) HasConflict(ctx context.Context, sourceID int, nodeType, path string) (bool, error) {
	var ok bool
	err := d.Conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM decision_conflicts WHERE source_id = $1 AND node_type = $2 AND path = $3)`, sourceID, nodeType, path).Scan(&ok)
	return ok, err
}

// SetDecisionPolicy sets what happens when two people decide the same node.
func (d *DB) SetDecisionPolicy(ctx context.Context, sourceID int, policy string) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE sources SET decision_policy = $2 WHERE id = $1`, sourceID, policy)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// SourceOwner returns the owner of a source (system use: attributing what the
// operator does through the command line).
func (d *DB) SourceOwner(ctx context.Context, sourceID int) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx, `SELECT user_id FROM sources WHERE id = $1`, sourceID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotFound
	}
	return id, err
}

// SetUserDisabled disables or enables an account: its sessions end and its tokens
// stop working.
func (d *DB) SetUserDisabled(ctx context.Context, userID int, disabled bool) error {
	q := `UPDATE users SET disabled_at = NULL WHERE id = $1`
	if disabled {
		q = `UPDATE users SET disabled_at = coalesce(disabled_at, now()) WHERE id = $1`
	}
	if _, err := d.Pool.Exec(ctx, q, userID); err != nil {
		return err
	}
	if disabled {
		_, err := d.DeleteSessionsOfUser(ctx, userID)
		return err
	}
	return nil
}
