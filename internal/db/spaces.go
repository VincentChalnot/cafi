package db

import (
	"context"
	"errors"
	"regexp"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authz"
	pathutil "github.com/VincentChalnot/cafi/internal/paths"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	// ErrNotOwner: the space exists for the caller (they received it) but only its owner may change it.
	ErrNotOwner = errors.New("only the owner of a space can change it")
	// ErrNoContentAccess: the caller sees the file's metadata only.
	ErrNoContentAccess = errors.New("this file is shared without its content")
	// ErrSpaceInvite is a refused invitation (unknown, disabled or own account).
	ErrSpaceInvite = errors.New("this user cannot receive the space")
)

var uuidRE = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// IsUUID tells whether s can be bound to a uuid column. Every id taken from a
// URL goes through it, so a malformed id is a plain "not found".
func IsUUID(s string) bool { return uuidRE.MatchString(s) }

// Space is a named selection of its owner's files, shared to individual members.
// A member sees Name, Owner and Access only; members and selections are the owner's.
type Space struct {
	ID      string
	Name    string
	Owner   string
	OwnerID int
	// Access is owner, metadata or content: the caller's own.
	Access  string
	Members []SpaceMember
	Items   []SpaceItem
}

// SpaceMember is one invited user.
type SpaceMember struct {
	UserID   int
	Username string
	Access   string
}

// SpaceItem is one selection: a file pinned to one version, or a folder and
// everything that will ever be under it. Active is false when the pinned version
// was replaced or deleted, or the source is gone.
type SpaceItem struct {
	ID       string
	Kind     string // file | folder
	SourceID int
	Source   string
	Path     string
	Active   bool
}

func spaceErr(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

// CreateSpace makes an empty private space.
func (d *DB) CreateSpace(ctx context.Context, owner int, name string) (*Space, error) {
	name = strings.TrimSpace(name)
	var id string
	if err := d.Pool.QueryRow(ctx, `INSERT INTO spaces(owner_id, name) VALUES ($1, $2) RETURNING id::text`, owner, name).Scan(&id); err != nil {
		return nil, err
	}
	return d.OwnedSpace(ctx, owner, id)
}

// ListSpaces returns the spaces the user owns (with members and selections) and
// those they received (without them).
func (d *DB) ListSpaces(ctx context.Context, userID int) (owned, received []Space, err error) {
	rows, err := d.Pool.Query(ctx, `SELECT id::text, name, owner, owner_id, access FROM space_access WHERE user_id = $1 ORDER BY (access = 'owner') DESC, lower(name), id`, userID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var s Space
		if err := rows.Scan(&s.ID, &s.Name, &s.Owner, &s.OwnerID, &s.Access); err != nil {
			return nil, nil, err
		}
		if s.Access == "owner" {
			owned = append(owned, s)
		} else {
			received = append(received, s)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	for i := range owned {
		if err := d.fillSpace(ctx, &owned[i]); err != nil {
			return nil, nil, err
		}
	}
	return owned, received, nil
}

// GetSpace returns a space for a user it is visible to: the owner's full
// view, a member's reduced one. Anything else is ErrNotFound.
func (d *DB) GetSpace(ctx context.Context, userID int, id string) (*Space, error) {
	if !IsUUID(id) {
		return nil, ErrNotFound
	}
	var s Space
	err := d.Pool.QueryRow(ctx, `SELECT id::text, name, owner, owner_id, access FROM space_access WHERE id = $1 AND user_id = $2`, id, userID).
		Scan(&s.ID, &s.Name, &s.Owner, &s.OwnerID, &s.Access)
	if err != nil {
		return nil, spaceErr(err)
	}
	if s.Access == "owner" {
		if err := d.fillSpace(ctx, &s); err != nil {
			return nil, err
		}
	}
	return &s, nil
}

// OwnedSpace is GetSpace for a space the caller must own: a member gets ErrNotOwner,
// everybody else ErrNotFound.
func (d *DB) OwnedSpace(ctx context.Context, userID int, id string) (*Space, error) {
	s, err := d.GetSpace(ctx, userID, id)
	if err != nil {
		return nil, err
	}
	if s.Access != "owner" {
		return nil, ErrNotOwner
	}
	return s, nil
}

func (d *DB) fillSpace(ctx context.Context, s *Space) error {
	rows, err := d.Pool.Query(ctx, `SELECT m.user_id, u.username, m.access FROM space_members m JOIN users u ON u.id = m.user_id
		WHERE m.space_id = $1 ORDER BY u.username`, s.ID)
	if err != nil {
		return err
	}
	for rows.Next() {
		var m SpaceMember
		if err := rows.Scan(&m.UserID, &m.Username, &m.Access); err != nil {
			rows.Close()
			return err
		}
		s.Members = append(s.Members, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	rows, err = d.Pool.Query(ctx, `
		SELECT i.id::text, i.version_id IS NOT NULL, i.source_id, s.code, i.path,
		       s.retired_at IS NULL AND CASE WHEN i.version_id IS NOT NULL
		         THEN EXISTS (SELECT 1 FROM file_paths f WHERE f.version_id = i.version_id AND f.deleted_at IS NULL)
		         ELSE i.path = '' OR EXISTS (SELECT 1 FROM folders f WHERE f.source_id = i.source_id AND f.path = i.path) END
		  FROM space_items i JOIN sources s ON s.id = i.source_id
		 WHERE i.space_id = $1 ORDER BY s.code, i.path COLLATE "C", i.id`, s.ID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var it SpaceItem
		var file bool
		if err := rows.Scan(&it.ID, &file, &it.SourceID, &it.Source, &it.Path, &it.Active); err != nil {
			return err
		}
		it.Kind = "folder"
		if file {
			it.Kind = "file"
		}
		s.Items = append(s.Items, it)
	}
	return rows.Err()
}

// RenameSpace changes the name of an owned space.
func (d *DB) RenameSpace(ctx context.Context, owner int, id, name string) (*Space, error) {
	if _, err := d.OwnedSpace(ctx, owner, id); err != nil {
		return nil, err
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE spaces SET name = $3 WHERE id = $1 AND owner_id = $2`, id, owner, strings.TrimSpace(name)); err != nil {
		return nil, err
	}
	return d.OwnedSpace(ctx, owner, id)
}

// DeleteSpace removes a space, its selections and every membership at once.
func (d *DB) DeleteSpace(ctx context.Context, owner int, id string) error {
	if _, err := d.OwnedSpace(ctx, owner, id); err != nil {
		return err
	}
	_, err := d.Pool.Exec(ctx, `DELETE FROM spaces WHERE id = $1 AND owner_id = $2`, id, owner)
	return err
}

// SetSpaceMember invites a user by name, or changes their access.
func (d *DB) SetSpaceMember(ctx context.Context, owner int, id, username, access string) (*Space, error) {
	if _, err := d.OwnedSpace(ctx, owner, id); err != nil {
		return nil, err
	}
	var uid int
	err := d.Pool.QueryRow(ctx, `SELECT id FROM users WHERE username = $1 AND disabled_at IS NULL`, username).Scan(&uid)
	if errors.Is(err, pgx.ErrNoRows) || uid == owner {
		return nil, ErrSpaceInvite
	}
	if err != nil {
		return nil, err
	}
	if _, err := d.Pool.Exec(ctx, `INSERT INTO space_members(space_id, user_id, access) VALUES ($1, $2, $3)
		ON CONFLICT (space_id, user_id) DO UPDATE SET access = EXCLUDED.access`, id, uid, access); err != nil {
		return nil, err
	}
	return d.OwnedSpace(ctx, owner, id)
}

// RemoveSpaceMember revokes one membership. Revoking nobody is not an error.
func (d *DB) RemoveSpaceMember(ctx context.Context, owner int, id string, userID int) (*Space, error) {
	if _, err := d.OwnedSpace(ctx, owner, id); err != nil {
		return nil, err
	}
	if _, err := d.Pool.Exec(ctx, `DELETE FROM space_members WHERE space_id = $1 AND user_id = $2`, id, userID); err != nil {
		return nil, err
	}
	return d.OwnedSpace(ctx, owner, id)
}

// SpaceItemTarget is what a selection resolved to, for the audit.
type SpaceItemTarget struct {
	SourceID int
	Path     string
}

// AddSpaceFile pins the live version of one of the caller's own files.
func (d *DB) AddSpaceFile(ctx context.Context, sc authz.Scope, id, fileID string) (*SpaceItemTarget, error) {
	if _, err := d.OwnedSpace(ctx, sc.UserID, id); err != nil {
		return nil, err
	}
	f, err := d.OwnFile(ctx, sc, fileID, authz.Browse)
	if err != nil {
		return nil, err
	}
	path := pathutil.JoinPath(f.Folder, f.Filename)
	_, err = d.Pool.Exec(ctx, `INSERT INTO space_items(space_id, owner_id, source_id, path, version_id) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT DO NOTHING`, id, sc.UserID, f.SourceID, path, f.FileID)
	if err != nil {
		return nil, mapSpaceItemErr(err)
	}
	return &SpaceItemTarget{SourceID: f.SourceID, Path: path}, nil
}

// AddSpaceFolder includes a folder of the caller's own, and everything that
// will ever be under it.
func (d *DB) AddSpaceFolder(ctx context.Context, sc authz.Scope, id string, folderID int64) (*SpaceItemTarget, error) {
	if _, err := d.OwnedSpace(ctx, sc.UserID, id); err != nil {
		return nil, err
	}
	f, err := d.GetFolderByID(ctx, sc, folderID)
	if err != nil {
		return nil, err
	}
	_, err = d.Pool.Exec(ctx, `INSERT INTO space_items(space_id, owner_id, source_id, path, version_id) VALUES ($1, $2, $3, $4, NULL)
		ON CONFLICT DO NOTHING`, id, sc.UserID, f.SourceID, f.Path)
	if err != nil {
		return nil, mapSpaceItemErr(err)
	}
	return &SpaceItemTarget{SourceID: f.SourceID, Path: f.Path}, nil
}

// mapSpaceItemErr turns a foreign-key race (the source went away) into "not found".
func mapSpaceItemErr(err error) error {
	var pe *pgconn.PgError
	if errors.As(err, &pe) && pe.Code == "23503" {
		return ErrNotFound
	}
	return err
}

// RemoveSpaceItem drops one selection of an owned space.
func (d *DB) RemoveSpaceItem(ctx context.Context, owner int, id, itemID string) (*SpaceItemTarget, error) {
	if _, err := d.OwnedSpace(ctx, owner, id); err != nil {
		return nil, err
	}
	if !IsUUID(itemID) {
		return nil, ErrNotFound
	}
	var t SpaceItemTarget
	err := d.Pool.QueryRow(ctx, `DELETE FROM space_items WHERE id = $1 AND space_id = $2 RETURNING source_id, path`, itemID, id).Scan(&t.SourceID, &t.Path)
	if err != nil {
		return nil, spaceErr(err)
	}
	return &t, nil
}

// SpaceFolder is one level of a space as a member sees it: folder names under
// the selected roots and the files directly in the folder. Paths are the public
// ones (rooted at the name of the selected folder), never the owner's.
type SpaceFolder struct {
	Folder  string
	Folders []string
	Files   []SpaceFile
	Total   int
}

// SpaceFile is a file of a space with the metadata a metadata member may read: no hash, no private path.
type SpaceFile struct {
	FileID   string
	Folder   string
	Filename string
	Size     int64
	MimeType *string
	Mtime    int64
	Owner    string
	SpaceID  string
	Access   string
}

// BrowseSpace lists one level of a space visible to the user.
func (d *DB) BrowseSpace(ctx context.Context, userID int, id, folder string, limit, offset int) (*SpaceFolder, error) {
	if _, err := d.GetSpace(ctx, userID, id); err != nil {
		return nil, err
	}
	folder = pathutil.Normalize(folder)
	out := &SpaceFolder{Folder: folder}
	// The files of a space once each, whichever selections reach them.
	const files = `(SELECT DISTINCT ON (sf.version_id) sf.* FROM space_files sf WHERE sf.space_id = $1 AND sf.user_id = $2 ORDER BY sf.version_id) x`
	rows, err := d.Pool.Query(ctx, `
		SELECT n FROM (SELECT DISTINCT split_part(CASE WHEN $3 = '' THEN x.folder ELSE substr(x.folder, length($3) + 2) END, '/', 1) AS n FROM `+files+`
		 WHERE x.folder <> '' AND x.folder <> $3 AND ($3 = '' OR starts_with(x.folder, $3 || '/'))) q ORDER BY n COLLATE "C"`, id, userID, folder)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			rows.Close()
			return nil, err
		}
		out.Folders = append(out.Folders, n)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM `+files+` WHERE x.folder = $3`, id, userID, folder).Scan(&out.Total); err != nil {
		return nil, err
	}
	rows, err = d.Pool.Query(ctx, `
		SELECT x.version_id::text, x.folder, x.filename, b.size, b.mime_type, x.mtime, x.owner, x.space_id::text, x.access
		  FROM `+files+` JOIN blobs b ON b.id = x.blob_id
		 WHERE x.folder = $3 ORDER BY x.filename COLLATE "C", x.version_id LIMIT $4 OFFSET $5`, id, userID, folder, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var f SpaceFile
		if err := rows.Scan(&f.FileID, &f.Folder, &f.Filename, &f.Size, &f.MimeType, &f.Mtime, &f.Owner, &f.SpaceID, &f.Access); err != nil {
			return nil, err
		}
		out.Files = append(out.Files, f)
	}
	return out, rows.Err()
}

// SourceCodesByID resolves ids among the sources the scope shows. Unknown ids,
// and ids of sources the scope does not show, are reported in missing.
func (d *DB) SourceCodesByID(ctx context.Context, sc authz.Scope, ids []int) (codes []string, missing []int, err error) {
	var a sqlArgs
	rows, err := d.Pool.Query(ctx, `SELECT s.id, s.code FROM sources s WHERE s.retired_at IS NULL AND s.id = ANY(`+a.add(ids)+`) AND `+sc.SourceCond(authz.Browse, a.add, "s.id"), a.vals...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	byID := map[int]string{}
	for rows.Next() {
		var id int
		var code string
		if err := rows.Scan(&id, &code); err != nil {
			return nil, nil, err
		}
		byID[id] = code
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	for _, id := range ids {
		if c, ok := byID[id]; ok {
			codes = append(codes, c)
		} else {
			missing = append(missing, id)
		}
	}
	return codes, missing, nil
}
