package db

import (
	"context"
	"fmt"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// ProjectFilter selects detected projects.
type ProjectFilter struct {
	Scope      authz.Scope
	Source     string // code; empty = all the sources the scope shows
	Text       string // substring of the folder path (case-insensitive)
	Type       string
	Category   string
	Confidence string
	// Role is root (default), subproject, or any.
	Role string
	// RootID restricts to the subprojects of one root.
	RootID     int64
	ReviewOnly bool
	// State is a project state, or "none" for a project nobody said anything about.
	State string
	// IdleBefore keeps the projects whose last change is before this Unix time (none in them counts as idle).
	IdleBefore *int64
	Order      string // key of ProjectOrders
	Limit      int
	Offset     int
	WithFacets bool
}

// ProjectOrders maps the documented order values to SQL.
var ProjectOrders = map[string]string{
	"path":         `s.code, f.path COLLATE "C"`,
	"-size":        `f.total_size DESC, s.code, f.path COLLATE "C"`,
	"-file_count":  `f.file_count DESC, s.code, f.path COLLATE "C"`,
	"-mtime":       `f.max_mtime DESC NULLS LAST, s.code, f.path COLLATE "C"`,
	"type":         `f.project_type, s.code, f.path COLLATE "C"`,
	"-subprojects": `f.subproject_count DESC, s.code, f.path COLLATE "C"`,
	// The catalogue: flagged ones first, then the idlest.
	"review": `f.needs_review DESC, f.max_mtime NULLS FIRST, s.code, f.path COLLATE "C"`,
	"idle":   `f.max_mtime NULLS FIRST, s.code, f.path COLLATE "C"`,
}

// ProjectFacets counts projects by type, category and confidence over the
// user's (optionally one source's) roots.
type ProjectFacets struct {
	Type        []FacetValue
	Category    []FacetValue
	Confidence  []FacetValue
	NeedsReview int64
}

func (f ProjectFilter) where(a *sqlArgs, withFilters bool) string {
	conds := []string{f.Scope.Cond(authz.Browse, a.add, "f.source_id", "f.path")}
	if f.Source != "" {
		conds = append(conds, "s.code = "+a.add(f.Source))
	}
	role := f.Role
	switch role {
	case "subproject":
		conds = append(conds, "f.project_role = 'subproject'")
	case "any":
		conds = append(conds, "f.project_role IN ('root', 'subproject')")
	default:
		conds = append(conds, "f.project_role = 'root'")
	}
	if !withFilters {
		return strings.Join(conds, " AND ")
	}
	if f.RootID > 0 {
		conds = append(conds, "f.project_root_id = "+a.add(f.RootID))
	}
	if f.Text != "" {
		conds = append(conds, "strpos(lower(f.path), lower("+a.add(f.Text)+")) > 0")
	}
	if f.Type != "" {
		conds = append(conds, "f.project_type = "+a.add(f.Type))
	}
	if f.Category != "" {
		conds = append(conds, "f.project_category = "+a.add(f.Category))
	}
	if f.Confidence != "" {
		conds = append(conds, "f.project_confidence = "+a.add(f.Confidence))
	}
	if f.ReviewOnly {
		conds = append(conds, "f.needs_review")
	}
	if f.State != "" {
		conds = append(conds, "coalesce((SELECT c.state FROM current_project_states c WHERE c.source_id = f.source_id AND c.path = f.path), 'none') = "+a.add(f.State))
	}
	if f.IdleBefore != nil {
		conds = append(conds, "(f.max_mtime IS NULL OR f.max_mtime < "+a.add(*f.IdleBefore)+")")
	}
	return strings.Join(conds, " AND ")
}

// ListProjects returns the detected projects matching the filter, the total
// number of matches, and (when asked) facets over the source's roots.
func (d *DB) ListProjects(ctx context.Context, f ProjectFilter) (projects []Folder, total int64, facets *ProjectFacets, err error) {
	order, ok := ProjectOrders[f.Order]
	if !ok {
		return nil, 0, nil, fmt.Errorf("unknown project order %q", f.Order)
	}
	var a sqlArgs
	where := f.where(&a, true)
	if err := d.Pool.QueryRow(ctx,
		`SELECT count(*) FROM folders f JOIN sources s ON s.id = f.source_id WHERE `+where, a.vals...).Scan(&total); err != nil {
		return nil, 0, nil, err
	}
	a = sqlArgs{}
	where = f.where(&a, true)
	lim, off := a.add(f.Limit), a.add(f.Offset)
	rows, err := d.Pool.Query(ctx,
		`SELECT `+folderColumns+` `+folderFrom+`
		  WHERE `+where+` ORDER BY `+order+`, f.id LIMIT `+lim+` OFFSET `+off, a.vals...)
	if err != nil {
		return nil, 0, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		fo, err := scanFolder(rows)
		if err != nil {
			return nil, 0, nil, err
		}
		projects = append(projects, *fo)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, nil, err
	}
	rows.Close()
	if err := d.adjustFolders(ctx, f.Scope, projects); err != nil {
		return nil, 0, nil, err
	}
	if f.WithFacets {
		if facets, err = d.projectFacets(ctx, f); err != nil {
			return nil, 0, nil, err
		}
	}
	return projects, total, facets, nil
}

func (d *DB) projectFacets(ctx context.Context, f ProjectFilter) (*ProjectFacets, error) {
	out := &ProjectFacets{}
	for col, dst := range map[string]*[]FacetValue{
		"project_type": &out.Type, "project_category": &out.Category, "project_confidence": &out.Confidence,
	} {
		var a sqlArgs
		where := f.where(&a, false)
		rows, err := d.Pool.Query(ctx,
			`SELECT f.`+col+`, count(*) FROM folders f JOIN sources s ON s.id = f.source_id WHERE `+where+` GROUP BY 1 ORDER BY 2 DESC, 1`, a.vals...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var v FacetValue
			if err := rows.Scan(&v.Value, &v.Count); err != nil {
				rows.Close()
				return nil, err
			}
			*dst = append(*dst, v)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	var a sqlArgs
	where := f.where(&a, false)
	if err := d.Pool.QueryRow(ctx,
		`SELECT count(*) FROM folders f JOIN sources s ON s.id = f.source_id WHERE `+where+` AND f.needs_review`, a.vals...).Scan(&out.NeedsReview); err != nil {
		return nil, err
	}
	return out, nil
}
