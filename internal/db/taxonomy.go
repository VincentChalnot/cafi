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
	// Paperless: the files of folders whose verdict falls in this category are candidates for Paperless.
	Paperless bool
	Labels    []ThemeLabel
}

// Taxonomy returns every category with its labels, by canonical name, and the
// labels that belong to none.
func (d *DB) Taxonomy(ctx context.Context) (cats []ThemeCategory, loose []ThemeLabel, err error) {
	rows, err := d.Pool.Query(ctx, `SELECT id, canonical, status, created_at, validated_at, paperless FROM theme_categories ORDER BY canonical`)
	if err != nil {
		return nil, nil, err
	}
	byID := map[int]int{}
	for rows.Next() {
		var c ThemeCategory
		if err := rows.Scan(&c.ID, &c.Canonical, &c.Status, &c.CreatedAt, &c.ValidatedAt, &c.Paperless); err != nil {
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
	lr, err := d.Pool.Query(ctx, `SELECT label, display, category_id, similarity::float8, pinned FROM theme_labels ORDER BY label`)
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
func (d *DB) CreateCategory(ctx context.Context, canonical string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx, `INSERT INTO theme_categories (canonical) VALUES ($1)
		ON CONFLICT (canonical) DO UPDATE SET canonical = EXCLUDED.canonical RETURNING id`, canonical).Scan(&id)
	return id, err
}

// AssignLabel puts a label in a category (nil: in none).
func (d *DB) AssignLabel(ctx context.Context, label, display string, categoryID *int, similarity *float64, pinned bool) error {
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO theme_labels (label, display, category_id, similarity, pinned) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (label) DO UPDATE SET display = EXCLUDED.display, category_id = EXCLUDED.category_id,
		       similarity = EXCLUDED.similarity, pinned = EXCLUDED.pinned`, label, display, categoryID, similarity, pinned)
	return err
}

// SetCategoryStatus validates or rejects a category.
func (d *DB) SetCategoryStatus(ctx context.Context, id int, status string) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE theme_categories SET status = $2, validated_at = CASE WHEN $2 = 'validated' THEN now() ELSE NULL END WHERE id = $1`, id, status)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// SetCategoryPaperless flags (or unflags) a category as one whose files are candidates for Paperless.
func (d *DB) SetCategoryPaperless(ctx context.Context, id int, paperless bool) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE theme_categories SET paperless = $2 WHERE id = $1`, id, paperless)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// RenameCategory changes the canonical name of a category. The new name must not
// be another category's.
func (d *DB) RenameCategory(ctx context.Context, id int, canonical string) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE theme_categories SET canonical = $2 WHERE id = $1`, id, canonical)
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
func (d *DB) MergeCategories(ctx context.Context, from, into int) error {
	if from == into {
		return fmt.Errorf("cannot merge a category into itself")
	}
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM theme_categories WHERE id IN ($1, $2)`, from, into).Scan(&n); err != nil {
		return err
	}
	if n != 2 {
		return ErrNotFound
	}
	// The canonical name of the merged category stays a synonym of the target.
	if _, err := tx.Exec(ctx, `UPDATE theme_labels SET category_id = $2, pinned = true WHERE category_id = $1`, from, into); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM theme_categories WHERE id = $1`, from); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// CategoryByName returns the id of a category by canonical name.
func (d *DB) CategoryByName(ctx context.Context, canonical string) (int, error) {
	var id int
	err := d.Pool.QueryRow(ctx, `SELECT id FROM theme_categories WHERE canonical = $1`, canonical).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotFound
	}
	return id, err
}
