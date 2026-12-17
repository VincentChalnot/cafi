package db

import (
	"context"
	"sort"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// Every function of this package that returns rows a user may see takes an
// authz.Scope and expresses it in SQL (Scope.Cond), so counts, pages and
// aggregates are those of what the user can see. TestDataFunctionsTakeAScope
// fails the build when one of them does not.

// below reports whether path is strictly under prefix.
func below(prefix, path string) bool {
	if path == prefix {
		return false
	}
	return prefix == "" || strings.HasPrefix(path, prefix+"/")
}

// allSourcesVisible reports whether the scope shows every source of the database
// entirely, so that global counters are the user's own (the single-user case keeps
// its cheap queries).
func (d *DB) allSourcesVisible(ctx context.Context, sc authz.Scope) (bool, error) {
	var n int
	if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM sources`).Scan(&n); err != nil {
		return false, err
	}
	return n == len(sc.FullSources(authz.Browse)), nil
}

type folderTotals struct {
	files, size int64
	mime        map[string]int64
}

// holeTotals reads the recursive statistics of the folder rows at the given paths.
func (d *DB) holeTotals(ctx context.Context, sourceID int, paths []string) (map[string]folderTotals, error) {
	out := map[string]folderTotals{}
	if len(paths) == 0 {
		return out, nil
	}
	rows, err := d.Pool.Query(ctx, `SELECT path, file_count, total_size, mime_counts FROM folders WHERE source_id = $1 AND path = ANY($2)`, sourceID, paths)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var p string
		var t folderTotals
		if err := rows.Scan(&p, &t.files, &t.size, &t.mime); err != nil {
			return nil, err
		}
		out[p] = t
	}
	return out, rows.Err()
}

// visibleTotals is the file count and size a scope sees in a source: the totals
// of the visible roots minus those of the holes inside them.
func (d *DB) visibleTotals(ctx context.Context, sc authz.Scope, sourceID int) (files, size int64, err error) {
	roots := sc.Roots(authz.Browse, sourceID)
	holes := sc.Holes(authz.Browse, sourceID)
	got, err := d.holeTotals(ctx, sourceID, append(append([]string{}, roots...), holes...))
	if err != nil {
		return 0, 0, err
	}
	for _, r := range roots {
		files, size = files+got[r].files, size+got[r].size
	}
	for _, h := range holes {
		files, size = files-got[h].files, size-got[h].size
	}
	return files, size, nil
}

// adjustFolders removes from the recursive statistics of folders the hidden
// subtrees below them: file and folder counts, sizes and MIME distribution by
// subtraction of the hole roots' own totals (nested holes are subtracted once, at
// their outermost), the modification range and the sub-project count by
// recomputing over what is visible. Folders with no hole below are untouched.
func (d *DB) adjustFolders(ctx context.Context, sc authz.Scope, fs []Folder) error {
	holesBySource := map[int][]string{}
	for i := range fs {
		f := &fs[i]
		// The parent of the top of a partial tree is not part of what is shown.
		if f.Depth > 0 && f.ParentID != nil {
			if idx := strings.LastIndex(f.Path, "/"); !sc.Can(authz.Browse, f.SourceID, f.Path[:max(idx, 0)]) {
				f.ParentID = nil
			}
		}
		hs, ok := holesBySource[f.SourceID]
		if !ok {
			hs = sc.Holes(authz.Browse, f.SourceID)
			holesBySource[f.SourceID] = hs
		}
		var under []string
		for _, h := range hs {
			if below(f.Path, h) {
				under = append(under, h)
			}
		}
		if len(under) == 0 {
			continue
		}
		totals, err := d.holeTotals(ctx, f.SourceID, under)
		if err != nil {
			return err
		}
		for _, h := range under {
			t := totals[h]
			f.FileCount -= t.files
			f.TotalSize -= t.size
			for k, n := range t.mime {
				if f.MimeCounts[k] -= n; f.MimeCounts[k] <= 0 {
					delete(f.MimeCounts, k)
				}
			}
			if idx := strings.LastIndex(h, "/"); (idx < 0 && f.Path == "") || (idx >= 0 && h[:idx] == f.Path) {
				f.FolderCount--
			}
		}
		// Modification range over the visible files only.
		var a sqlArgs
		cond := "fp.source_id = " + a.add(f.SourceID) + " AND fp.deleted_at IS NULL AND NOT " + anyHole(&a, "fp.folder", under)
		if f.Path != "" {
			cond += " AND " + authz.PrefixCond(a.add, "fp.folder", f.Path)
		}
		var minM, maxM *int64
		if err := d.Pool.QueryRow(ctx, `SELECT min(fp.mtime), max(fp.mtime) FROM file_paths fp WHERE `+cond, a.vals...).Scan(&minM, &maxM); err != nil {
			return err
		}
		f.MinMtime, f.MaxMtime = minM, maxM
		if f.Project != nil && f.Project.SubprojectCount > 0 {
			var b sqlArgs
			c := "sf.project_root_id = " + b.add(f.ID) + " AND sf.project_role = 'subproject' AND NOT " + anyHole(&b, "sf.path", under)
			if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM folders sf WHERE `+c, b.vals...).Scan(&f.Project.SubprojectCount); err != nil {
				return err
			}
		}
	}
	return nil
}

func anyHole(a *sqlArgs, pathExpr string, holes []string) string {
	sort.Strings(holes)
	parts := make([]string, len(holes))
	for i, h := range holes {
		parts[i] = authz.PrefixCond(a.add, pathExpr, h)
	}
	return "(" + strings.Join(parts, " OR ") + ")"
}

// holeSumSQL is the SQL for the total of a statistics column of the hidden
// subtrees below folder alias f (a folders row): what must come off f's recursive
// figure. "0" when the scope has no hole.
func holeSumSQL(sc authz.Scope, a *sqlArgs, f, col string) string {
	var perSource []string
	for _, id := range sc.Sources(authz.Browse) {
		if holes := sc.Holes(authz.Browse, id); len(holes) > 0 {
			perSource = append(perSource, "(h.source_id = "+a.add(int32(id))+" AND h.path = ANY("+a.add(holes)+"))")
		}
	}
	if len(perSource) == 0 {
		return "0"
	}
	return `(SELECT coalesce(sum(h.` + col + `), 0) FROM folders h WHERE h.source_id = ` + f + `.source_id
	   AND (` + f + `.path = '' OR starts_with(h.path, ` + f + `.path || '/')) AND (` + strings.Join(perSource, " OR ") + `))`
}

// visCol is a recursive statistics column of folder alias f as the scope sees it
// (file_count, total_size): the stored figure less the hidden subtrees below.
func visCol(sc authz.Scope, a *sqlArgs, f, col string) string {
	if sum := holeSumSQL(sc, a, f, col); sum != "0" {
		return "(" + f + "." + col + " - " + sum + ")"
	}
	return f + "." + col
}

// nodeFolder is the folder of a decision node path (a file's folder, a folder itself).
func nodeFolder(pathExpr, typeExpr string) string {
	return "CASE WHEN " + typeExpr + " = 'folder' THEN " + pathExpr + " ELSE regexp_replace(" + pathExpr + ", '/?[^/]*$', '') END"
}
