package tidy

import (
	"context"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

// dbFacts answers conflict detection from the index, memoising each question for a run.
type dbFacts struct {
	ctx       context.Context
	q         db.Queries
	s         *Store
	codes     map[int]string
	owner     int
	protected func(code, path string) bool
	exists    map[PathRef]bool
	siblings  map[PathRef][]string
	inProj    map[PathRef]bool
	srcInProj map[PathRef]bool
	maxRel    map[string]int
	seen      map[int]*time.Time
	live      map[string][]PathRef
	err       error
}

func (s *Store) newFacts(ctx context.Context, q db.Queries, sourceIDs []int) (*dbFacts, error) {
	// Every source of the owner: duplicates and protections live beyond the plan's scope.
	rows, err := q.Conn.Query(ctx, `SELECT id, code, user_id FROM sources WHERE user_id IN (SELECT user_id FROM sources WHERE id = ANY($1))`, sourceIDs)
	if err != nil {
		return nil, err
	}
	codes := map[int]string{}
	var owner int
	var all []int
	for rows.Next() {
		var id int
		var c string
		if err := rows.Scan(&id, &c, &owner); err != nil {
			rows.Close()
			return nil, err
		}
		codes[id] = c
		all = append(all, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	prot, err := s.protectedFunc(ctx, q, all, codes)
	if err != nil {
		return nil, err
	}
	seen, err := q.SourceSeen(ctx, sourceIDs)
	if err != nil {
		return nil, err
	}
	return &dbFacts{q: q, ctx: ctx, s: s, codes: codes, owner: owner, protected: prot, exists: map[PathRef]bool{}, siblings: map[PathRef][]string{}, inProj: map[PathRef]bool{},
		srcInProj: map[PathRef]bool{}, maxRel: map[string]int{}, seen: seen, live: map[string][]PathRef{}}, nil
}

func (f *dbFacts) fail(err error) {
	if f.err == nil {
		f.err = err
	}
}

func (f *dbFacts) Exists(source int, path string) bool {
	k := PathRef{source, path}
	if v, ok := f.exists[k]; ok {
		return v
	}
	var ok bool
	err := f.q.Conn.QueryRow(f.ctx, `
		SELECT EXISTS (SELECT 1 FROM folders WHERE source_id = $1 AND path = $2)
		    OR EXISTS (SELECT 1 FROM file_paths WHERE source_id = $1 AND folder = $3 AND filename = $4 AND deleted_at IS NULL)`,
		source, path, parent(path), base(path)).Scan(&ok)
	f.fail(err)
	f.exists[k] = ok
	return ok
}

func (f *dbFacts) Siblings(source int, folder string) []string {
	k := PathRef{source, folder}
	if v, ok := f.siblings[k]; ok {
		return v
	}
	var names []string
	rows, err := f.q.Conn.Query(f.ctx, `
		SELECT name FROM folders WHERE source_id = $1 AND depth > 0 AND parent_id = (SELECT id FROM folders WHERE source_id = $1 AND path = $2)
		UNION ALL
		SELECT filename FROM file_paths WHERE source_id = $1 AND folder = $2 AND deleted_at IS NULL`, source, folder)
	if err != nil {
		f.fail(err)
		return nil
	}
	defer rows.Close()
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			f.fail(err)
			return nil
		}
		names = append(names, n)
	}
	f.fail(rows.Err())
	f.siblings[k] = names
	return names
}

func (f *dbFacts) InProject(source int, path string) bool {
	k := PathRef{source, path}
	if v, ok := f.inProj[k]; ok {
		return v
	}
	// The nearest existing folder at or above the path decides: a folder that is a project, or inside one.
	var ancestors []string
	for p := path; ; p = parent(p) {
		ancestors = append(ancestors, p)
		if p == "" {
			break
		}
	}
	var ok bool
	err := f.q.Conn.QueryRow(f.ctx, `SELECT EXISTS (SELECT 1 FROM folders WHERE source_id = $1 AND path = ANY($2) AND project_role IS NOT NULL)`, source, ancestors).Scan(&ok)
	f.fail(err)
	f.inProj[k] = ok
	return ok
}

func (f *dbFacts) SrcInsideProject(source int, path string) bool {
	k := PathRef{source, path}
	if v, ok := f.srcInProj[k]; ok {
		return v
	}
	var role *string
	err := f.q.Conn.QueryRow(f.ctx, `SELECT project_role FROM folders WHERE source_id = $1 AND path = $2`, source, path).Scan(&role)
	if err != nil {
		role = nil
	}
	ok := role != nil && (*role == "inside" || *role == "subproject")
	f.srcInProj[k] = ok
	return ok
}

func (f *dbFacts) Protected(source int, path string) bool { return f.protected(f.codes[source], path) }

func (f *dbFacts) MaxRel(source int, path string, file bool) int {
	if file {
		return 0
	}
	key := string(rune(source)) + ":" + path
	if v, ok := f.maxRel[key]; ok {
		return v
	}
	var n *int
	err := f.q.Conn.QueryRow(f.ctx, `
		SELECT max(length(fp.folder) + length(fp.filename) + 1) FROM file_paths fp
		 WHERE fp.source_id = $1 AND fp.deleted_at IS NULL AND ($2 = '' OR fp.folder = $2 OR left(fp.folder, length($2) + 1) = $2 || '/')`, source, path).Scan(&n)
	f.fail(err)
	rel := 0
	if n != nil {
		rel = *n - len(path)
		if path == "" {
			rel = *n
		}
	}
	f.maxRel[key] = max(rel, 0)
	return f.maxRel[key]
}

func (f *dbFacts) StaleVolume(source int) bool {
	t, ok := f.seen[source]
	if !ok || t == nil {
		return false
	}
	return f.s.now().Sub(*t) > time.Duration(f.s.StaleVolumeDays)*24*time.Hour
}

func (f *dbFacts) LivePaths(blake3 string) []PathRef {
	if v, ok := f.live[blake3]; ok {
		return v
	}
	rows, err := f.q.Conn.Query(f.ctx, `
		SELECT fp.source_id, CASE WHEN fp.folder = '' THEN fp.filename ELSE fp.folder || '/' || fp.filename END
		  FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id WHERE b.blake3 = $1 AND b.owner_id = $2 AND fp.deleted_at IS NULL`, blake3, f.owner)
	if err != nil {
		f.fail(err)
		return nil
	}
	defer rows.Close()
	var out []PathRef
	for rows.Next() {
		var r PathRef
		if err := rows.Scan(&r.Source, &r.Path); err != nil {
			f.fail(err)
			return nil
		}
		out = append(out, r)
	}
	f.fail(rows.Err())
	f.live[blake3] = out
	return out
}
