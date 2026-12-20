package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Category statuses.
const (
	CategoryPending   = "pending"
	CategoryValidated = "validated"
	CategoryRejected  = "rejected"
)

// ThemeLabel is a normalised theme label and the category it belongs to.
type ThemeLabel struct {
	Label      string
	Display    string
	Similarity *float64
	Pinned     bool
}

// ThemeCategory is a canonical theme with its synonyms.
type ThemeCategory struct {
	ID          int
	Canonical   string
	Status      string
	CreatedAt   time.Time
	ValidatedAt *time.Time
	Labels      []ThemeLabel
}

// Taxonomy returns every category with its labels, by canonical name, and the
// labels that belong to none.
func (d *DB) Taxonomy(ctx context.Context, ownerID int) (cats []ThemeCategory, loose []ThemeLabel, err error) {
	rows, err := d.Pool.Query(ctx, `SELECT id, canonical, status, created_at, validated_at FROM theme_categories WHERE owner_id = $1 ORDER BY canonical`, ownerID)
	if err != nil {
		return nil, nil, err
	}
	byID := map[int]int{}
	for rows.Next() {
		var c ThemeCategory
		if err := rows.Scan(&c.ID, &c.Canonical, &c.Status, &c.CreatedAt, &c.ValidatedAt); err != nil {
			rows.Close()
			return nil, nil, err
		}
		byID[c.ID] = len(cats)
		cats = append(cats, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	lr, err := d.Pool.Query(ctx, `SELECT label, display, category_id, similarity::float8, pinned FROM theme_labels WHERE owner_id = $1 ORDER BY label`, ownerID)
	if err != nil {
		return nil, nil, err
	}
	defer lr.Close()
	for lr.Next() {
		var l ThemeLabel
		var cid *int
		if err := lr.Scan(&l.Label, &l.Display, &cid, &l.Similarity, &l.Pinned); err != nil {
			return nil, nil, err
		}
		if cid == nil {
			loose = append(loose, l)
		} else if i, ok := byID[*cid]; ok {
			cats[i].Labels = append(cats[i].Labels, l)
		}
	}
	return cats, loose, lr.Err()
}

// CreateCategory adds a pending category (or returns the existing one with that
// canonical name).
func (d *DB) CreateCategory(ctx context.Context, ownerID int, canonical string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx, `INSERT INTO theme_categories (owner_id, canonical) VALUES ($1, $2)
		ON CONFLICT (owner_id, canonical) DO UPDATE SET canonical = EXCLUDED.canonical RETURNING id`, ownerID, canonical).Scan(&id)
	return id, err
}

// AssignLabel puts a label in a category (nil: in none).
func (d *DB) AssignLabel(ctx context.Context, ownerID int, label, display string, categoryID *int, similarity *float64, pinned bool) error {
	tag, err := d.Pool.Exec(ctx, `
		INSERT INTO theme_labels (owner_id, label, display, category_id, similarity, pinned)
		SELECT $1, $2, $3, $4, $5, $6
		 WHERE $4::int IS NULL OR EXISTS (SELECT FROM theme_categories WHERE owner_id = $1 AND id = $4)
		ON CONFLICT (owner_id, label) DO UPDATE SET display = EXCLUDED.display, category_id = EXCLUDED.category_id,
		       similarity = EXCLUDED.similarity, pinned = EXCLUDED.pinned`, ownerID, label, display, categoryID, similarity, pinned)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// SetCategoryStatus validates or rejects a category.
func (d *DB) SetCategoryStatus(ctx context.Context, ownerID, id int, status string) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE theme_categories SET status = $2, validated_at = CASE WHEN $2 = 'validated' THEN now() ELSE NULL END WHERE id = $1 AND owner_id = $3`, id, status, ownerID)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// RenameCategory changes the canonical name of a category. The new name must not
// be another category's.
func (d *DB) RenameCategory(ctx context.Context, ownerID, id int, canonical string) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE theme_categories SET canonical = $2 WHERE id = $1 AND owner_id = $3`, id, canonical, ownerID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// MergeCategories moves the labels of one category to another and removes it.
// The moved labels are pinned: a human decided they belong together.
func (d *DB) MergeCategories(ctx context.Context, ownerID, from, into int) error {
	_, err := d.mergeCategories(ctx, ownerID, 0, from, into, false)
	return err
}

// MergeCategoriesRecorded is MergeCategories that also records what it changed, to put it back with
// UndoTaxonomyChange; it returns the change's id.
func (d *DB) MergeCategoriesRecorded(ctx context.Context, ownerID, userID, from, into int) (int64, error) {
	return d.mergeCategories(ctx, ownerID, userID, from, into, true)
}

func (d *DB) mergeCategories(ctx context.Context, ownerID, userID, from, into int, record bool) (int64, error) {
	if from == into {
		return 0, fmt.Errorf("cannot merge a category into itself")
	}
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM (SELECT id FROM theme_categories WHERE owner_id = $3 AND id IN ($1, $2) ORDER BY id FOR UPDATE) AS locked`, from, into, ownerID).Scan(&n); err != nil {
		return 0, err
	}
	if n != 2 {
		return 0, ErrNotFound
	}
	var changeID int64
	if record {
		p := MergePayload{FromID: from, Into: into, Labels: []LabelState{}}
		if err := tx.QueryRow(ctx, `SELECT canonical, status, created_at, validated_at FROM theme_categories WHERE id = $1 AND owner_id = $2`, from, ownerID).
			Scan(&p.FromCanonical, &p.FromStatus, &p.FromCreatedAt, &p.FromValidatedAt); err != nil {
			return 0, err
		}
		rows, err := tx.Query(ctx, `SELECT label, display, pinned, similarity::float8 FROM theme_labels WHERE category_id = $1 AND owner_id = $2 ORDER BY label`, from, ownerID)
		if err != nil {
			return 0, err
		}
		for rows.Next() {
			var l LabelState
			if err := rows.Scan(&l.Label, &l.Display, &l.Pinned, &l.Similarity); err != nil {
				rows.Close()
				return 0, err
			}
			p.Labels = append(p.Labels, l)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return 0, err
		}
		if changeID, err = insertChange(ctx, tx, ownerID, userID, ChangeMerge, p); err != nil {
			return 0, err
		}
	}
	// The canonical name of the merged category stays a synonym of the target.
	if _, err := tx.Exec(ctx, `UPDATE theme_labels SET category_id = $2, pinned = true WHERE category_id = $1 AND owner_id = $3`, from, into, ownerID); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM theme_categories WHERE id = $1 AND owner_id = $2`, from, ownerID); err != nil {
		return 0, err
	}
	return changeID, tx.Commit(ctx)
}

// CategoryByName returns the id of a category by canonical name.
func (d *DB) CategoryByName(ctx context.Context, ownerID int, canonical string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx, `SELECT id FROM theme_categories WHERE owner_id = $1 AND canonical = $2`, ownerID, canonical).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotFound
	}
	return id, err
}

// TaxonomyOwner picks whose taxonomy an operator command works on: the user
// with that username, or, with none given, the only owner of sources.
func (d *DB) TaxonomyOwner(ctx context.Context, username string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx, `SELECT min(u.id) FROM users u
		 WHERE ($1 <> '' AND u.username = $1)
		    OR ($1 = '' AND EXISTS (SELECT 1 FROM sources s WHERE s.user_id = u.id AND s.retired_at IS NULL))
		HAVING count(*) = 1`, username).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("the taxonomy belongs to one user: give --owner USERNAME (no single owner found)")
	}
	return id, err
}
