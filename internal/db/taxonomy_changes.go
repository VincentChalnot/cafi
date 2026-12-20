package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Kinds of taxonomy changes that can be undone.
const (
	ChangeMerge = "merge"
	ChangeMove  = "move"
)

// Taxonomy change errors.
var (
	// ErrAlreadyUndone: the change was put back already.
	ErrAlreadyUndone = errors.New("the change was undone already")
	// ErrChangedSince: the taxonomy was edited after the change in a way that makes putting it back unsafe.
	ErrChangedSince = errors.New("the taxonomy changed since")
)

// LabelState is what a label looked like before a change.
type LabelState struct {
	Label      string   `json:"label"`
	Display    string   `json:"display"`
	Pinned     bool     `json:"pinned"`
	Similarity *float64 `json:"similarity"`
}

// MergePayload is what a merge removed: the category and the labels it held.
type MergePayload struct {
	FromID          int          `json:"from_id"`
	FromCanonical   string       `json:"from_canonical"`
	FromStatus      string       `json:"from_status"`
	FromCreatedAt   time.Time    `json:"from_created_at"`
	FromValidatedAt *time.Time   `json:"from_validated_at"`
	Into            int          `json:"into"`
	Labels          []LabelState `json:"labels"`
}

// MovePayload is where a label was before a move. A label with no row (it only appears in decisions) was in no category.
type MovePayload struct {
	LabelState
	Existed bool `json:"existed"`
	From    *int `json:"from"`
	To      *int `json:"to"`
}

// TaxonomyChange is a recorded change of the taxonomy.
type TaxonomyChange struct {
	ID        int64
	OwnerID   int
	Kind      string
	CreatedAt time.Time
	UndoneAt  *time.Time
	Merge     *MergePayload
	Move      *MovePayload
}

func insertChange(ctx context.Context, tx pgx.Tx, ownerID, userID int, kind string, payload any) (int64, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	var id int64
	err = tx.QueryRow(ctx, `INSERT INTO taxonomy_changes (owner_id, kind, changed_by, payload) VALUES ($1, $2, $3, $4) RETURNING id`,
		ownerID, kind, userID, raw).Scan(&id)
	return id, err
}

// GetTaxonomyChange returns a change of the owner's taxonomy.
func (d *DB) GetTaxonomyChange(ctx context.Context, ownerID int, id int64) (*TaxonomyChange, error) {
	var c TaxonomyChange
	var raw []byte
	err := d.Pool.QueryRow(ctx, `SELECT id, owner_id, kind, created_at, undone_at, payload FROM taxonomy_changes WHERE id = $1 AND owner_id = $2`, id, ownerID).
		Scan(&c.ID, &c.OwnerID, &c.Kind, &c.CreatedAt, &c.UndoneAt, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	switch c.Kind {
	case ChangeMerge:
		c.Merge = &MergePayload{}
		err = json.Unmarshal(raw, c.Merge)
	case ChangeMove:
		c.Move = &MovePayload{}
		err = json.Unmarshal(raw, c.Move)
	}
	return &c, err
}

// TaxonomyUndoReport says what undoing a change put back.
type TaxonomyUndoReport struct {
	Kind     string
	Restored int
	// Skipped are labels of a merge that are no longer in the category they were moved to: someone moved them since,
	// and that later choice is kept.
	Skipped int
}

// UndoTaxonomyChange puts a change back, for its owner. A merge brings the category back (same id and name, status and
// dates) with the labels it held that are still where the merge put them; a move puts the label back where it was,
// if it is still where the move put it. It refuses with ErrChangedSince when the category to come back, or the one
// the labels must leave, can no longer be told apart (the name is taken, the target is gone, the label moved on).
func (d *DB) UndoTaxonomyChange(ctx context.Context, ownerID, userID int, id int64) (*TaxonomyUndoReport, error) {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	var kind string
	var undone *time.Time
	var raw []byte
	err = tx.QueryRow(ctx, `SELECT kind, undone_at, payload FROM taxonomy_changes WHERE id = $1 AND owner_id = $2 FOR UPDATE`, id, ownerID).Scan(&kind, &undone, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if undone != nil {
		return nil, ErrAlreadyUndone
	}
	rep := &TaxonomyUndoReport{Kind: kind}
	switch kind {
	case ChangeMerge:
		var p MergePayload
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, err
		}
		if err := undoMerge(ctx, tx, ownerID, &p, rep); err != nil {
			return nil, err
		}
	case ChangeMove:
		var p MovePayload
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, err
		}
		if err := undoMove(ctx, tx, ownerID, &p, rep); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unknown taxonomy change %q", kind)
	}
	if _, err := tx.Exec(ctx, `UPDATE taxonomy_changes SET undone_at = now(), undone_by = $2 WHERE id = $1`, id, userID); err != nil {
		return nil, err
	}
	return rep, tx.Commit(ctx)
}

func undoMerge(ctx context.Context, tx pgx.Tx, ownerID int, p *MergePayload, rep *TaxonomyUndoReport) error {
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM (SELECT id FROM theme_categories WHERE owner_id = $1 AND id = $2 FOR UPDATE) c`, ownerID, p.Into).Scan(&n); err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: the category the labels were merged into is gone", ErrChangedSince)
	}
	var taken bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM theme_categories WHERE owner_id = $1 AND (id = $2 OR canonical = $3))`, ownerID, p.FromID, p.FromCanonical).Scan(&taken); err != nil {
		return err
	}
	if taken {
		return fmt.Errorf("%w: a category has taken the name or the place of the merged one", ErrChangedSince)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO theme_categories (id, owner_id, canonical, status, created_at, validated_at) OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, $5, $6)`,
		p.FromID, ownerID, p.FromCanonical, p.FromStatus, p.FromCreatedAt, p.FromValidatedAt); err != nil {
		return err
	}
	for _, l := range p.Labels {
		tag, err := tx.Exec(ctx, `UPDATE theme_labels SET category_id = $3, pinned = $4, similarity = $5 WHERE owner_id = $1 AND label = $2 AND category_id = $6`,
			ownerID, l.Label, p.FromID, l.Pinned, l.Similarity, p.Into)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			rep.Restored++
		} else {
			rep.Skipped++
		}
	}
	return nil
}

func undoMove(ctx context.Context, tx pgx.Tx, ownerID int, p *MovePayload, rep *TaxonomyUndoReport) error {
	var cur *int
	err := tx.QueryRow(ctx, `SELECT category_id FROM theme_labels WHERE owner_id = $1 AND label = $2 FOR UPDATE`, ownerID, p.Label).Scan(&cur)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !sameCategory(cur, p.To) {
		return fmt.Errorf("%w: the label was moved again", ErrChangedSince)
	}
	if err != nil {
		return err
	}
	if !p.Existed {
		if _, err := tx.Exec(ctx, `DELETE FROM theme_labels WHERE owner_id = $1 AND label = $2`, ownerID, p.Label); err != nil {
			return err
		}
		rep.Restored = 1
		return nil
	}
	if p.From != nil {
		var ok bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM theme_categories WHERE owner_id = $1 AND id = $2)`, ownerID, *p.From).Scan(&ok); err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w: the category the label came from is gone", ErrChangedSince)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE theme_labels SET category_id = $3, pinned = $4, similarity = $5, display = $6 WHERE owner_id = $1 AND label = $2`,
		ownerID, p.Label, p.From, p.Pinned, p.Similarity, p.Display); err != nil {
		return err
	}
	rep.Restored = 1
	return nil
}

func sameCategory(a, b *int) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// MoveLabelRecorded puts a label in a category of the owner's (nil: in none), pinned there, and records the change for
// undoing; it returns the change's id. A category that is not the owner's is ErrNotFound.
func (d *DB) MoveLabelRecorded(ctx context.Context, ownerID, userID int, label, display string, to *int) (int64, error) {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	p := MovePayload{LabelState: LabelState{Label: label, Display: display}, To: to}
	err = tx.QueryRow(ctx, `SELECT display, category_id, pinned, similarity::float8 FROM theme_labels WHERE owner_id = $1 AND label = $2 FOR UPDATE`, ownerID, label).
		Scan(&p.Display, &p.From, &p.Pinned, &p.Similarity)
	switch {
	case err == nil:
		p.Existed = true
	case errors.Is(err, pgx.ErrNoRows):
		p.Display = display
	default:
		return 0, err
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO theme_labels (owner_id, label, display, category_id, similarity, pinned)
		SELECT $1, $2, $3, $4, NULL, true
		 WHERE $4::int IS NULL OR EXISTS (SELECT FROM theme_categories WHERE owner_id = $1 AND id = $4)
		ON CONFLICT (owner_id, label) DO UPDATE SET display = EXCLUDED.display, category_id = EXCLUDED.category_id,
		       similarity = EXCLUDED.similarity, pinned = EXCLUDED.pinned`, ownerID, label, p.Display, to)
	if err != nil {
		return 0, err
	}
	if tag.RowsAffected() == 0 {
		return 0, ErrNotFound
	}
	id, err := insertChange(ctx, tx, ownerID, userID, ChangeMove, p)
	if err != nil {
		return 0, err
	}
	return id, tx.Commit(ctx)
}
