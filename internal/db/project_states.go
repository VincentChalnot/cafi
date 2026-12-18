package db

import (
	"context"
	"errors"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// Project states (spec 10 §C).
const (
	ProjectActive    = "active"
	ProjectArchived  = "archived"
	ProjectAbandoned = "abandoned"
	ProjectUnsure    = "unsure"
)

// ProjectStates lists the states in the order of the documentation.
var ProjectStates = []string{ProjectActive, ProjectArchived, ProjectAbandoned, ProjectUnsure}

// ErrNotAProject: the folder is not the root of a detected project.
var ErrNotAProject = errors.New("the folder is not a detected project")

// ErrNoPermission: the caller may not decide on that folder.
var ErrNoPermission = errors.New("you do not have the decide permission on that project")

// ErrInvalidState: not one of the project states.
var ErrInvalidState = errors.New("state must be active, archived, abandoned or unsure")

// ProjectState is what a person said about a project.
type ProjectState struct {
	State     string
	Note      string
	DecidedBy *string
	DecidedAt time.Time
}

// SetProjectState records what a person says about a project root. It needs the decide permission on the
// folder; the history keeps every earlier statement.
func (d *DB) SetProjectState(ctx context.Context, sc authz.Scope, userID int, f *Folder, state, note string) (*ProjectState, error) {
	if f.Project == nil || (f.Project.Role != "root" && f.Project.Role != "subproject") {
		return nil, ErrNotAProject
	}
	if userID != sc.UserID || !sc.Can(authz.Browse, f.SourceID, f.Path) || !sc.Can(authz.Decide, f.SourceID, f.Path) {
		return nil, ErrNoPermission
	}
	ok := false
	for _, s := range ProjectStates {
		ok = ok || s == state
	}
	if !ok {
		return nil, ErrInvalidState
	}
	var out ProjectState
	err := d.Pool.QueryRow(ctx, `
		WITH ins AS (INSERT INTO project_states (source_id, path, state, note, decided_by) VALUES ($1, $2, $3, $4, $5) RETURNING *)
		SELECT ins.state, ins.note, u.username, ins.decided_at FROM ins LEFT JOIN users u ON u.id = ins.decided_by`,
		f.SourceID, f.Path, state, note, userID).Scan(&out.State, &out.Note, &out.DecidedBy, &out.DecidedAt)
	return &out, err
}

// ProjectStatesOf returns the current state of folders of a source, by path (a project with none is absent).
func (d *DB) ProjectStatesOf(ctx context.Context, sourceID int, paths []string) (map[string]ProjectState, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT c.path, c.state, c.note, u.username, c.decided_at FROM current_project_states c LEFT JOIN users u ON u.id = c.decided_by
		 WHERE c.source_id = $1 AND c.path = ANY($2)`, sourceID, paths)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]ProjectState{}
	for rows.Next() {
		var p string
		var s ProjectState
		if err := rows.Scan(&p, &s.State, &s.Note, &s.DecidedBy, &s.DecidedAt); err != nil {
			return nil, err
		}
		out[p] = s
	}
	return out, rows.Err()
}

// ArchivedProjects returns the projects whose current state is archived, as "<source code>:<path>": the
// tidy proposer turns them into archive operations.
func (d *DB) ArchivedProjects(ctx context.Context, sourceIDs []int) (map[string]bool, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT s.code, c.path FROM current_project_states c JOIN sources s ON s.id = c.source_id
		 WHERE c.state = 'archived' AND c.source_id = ANY($1)`, sourceIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var code, path string
		if err := rows.Scan(&code, &path); err != nil {
			return nil, err
		}
		out[code+":"+path] = true
	}
	return out, rows.Err()
}

// ProjectCatalogueStats counts the project roots the scope shows, those with a state other than unsure, and
// the bytes in archived ones.
func (d *DB) ProjectCatalogueStats(ctx context.Context, sc authz.Scope, sourceIDs []int) (total, settled int, archivedBytes int64, err error) {
	var a sqlArgs
	err = d.Pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE c.state IN ('active', 'archived', 'abandoned')),
		       coalesce(sum(`+visCol(sc, &a, "f", "total_size")+`) FILTER (WHERE c.state = 'archived'), 0)::bigint
		  FROM folders f LEFT JOIN current_project_states c ON c.source_id = f.source_id AND c.path = f.path
		 WHERE f.project_role = 'root' AND f.source_id = ANY(`+a.add(sourceIDs)+`) AND `+sc.Cond(authz.Browse, a.add, "f.source_id", "f.path"), a.vals...).Scan(&total, &settled, &archivedBytes)
	return
}
