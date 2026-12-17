package db

import (
	"context"
	"errors"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/jackc/pgx/v5"
)

// File is one live version of an indexed file, resolved for a caller. FileID is
// the version identifier (it changes when the path is replaced or moved) and is
// an address, never a capability: every use resolves it again under the caller's rights.
type File struct {
	FileID   string
	BlobID   int
	SourceID int
	Source   string
	// Folder is the owner's real folder: for authorization and for the transport only,
	// never sent to a member. PublicFolder is what a space shows.
	Folder       string
	PublicFolder string
	Filename     string
	Blake3       string
	Size         int64
	MimeType     string
	Mtime        int64
	Owner        string
	OwnerID      int
	// SpaceID is set for a file reached through a space.
	SpaceID string
	// Access is owner, metadata or content.
	Access string
}

const fileCols = `fp.version_id::text, b.id, s.id, s.code, fp.folder, fp.filename, b.blake3, b.size, coalesce(b.mime_type, ''), fp.mtime, u.username, u.id`

// OwnFile returns a live file of one of the caller's own sources on which the
// scope holds perm.
func (d *DB) OwnFile(ctx context.Context, sc authz.Scope, fileID string, perm authz.Perm) (*File, error) {
	if !IsUUID(fileID) {
		return nil, ErrNotFound
	}
	var a sqlArgs
	f := &File{Access: "owner"}
	err := d.Pool.QueryRow(ctx, `SELECT `+fileCols+`
		  FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id JOIN sources s ON s.id = fp.source_id JOIN users u ON u.id = s.user_id
		 WHERE fp.version_id = `+a.add(fileID)+` AND fp.deleted_at IS NULL AND s.retired_at IS NULL AND s.user_id = `+a.add(sc.UserID)+
		` AND `+sc.Cond(perm, a.add, "fp.source_id", "fp.folder"), a.vals...).
		Scan(&f.FileID, &f.BlobID, &f.SourceID, &f.Source, &f.Folder, &f.Filename, &f.Blake3, &f.Size, &f.MimeType, &f.Mtime, &f.Owner, &f.OwnerID)
	if err != nil {
		return nil, spaceErr(err)
	}
	f.PublicFolder = f.Folder
	return f, nil
}

// FileFor resolves a file id for the caller: first among their own files, then,
// for an unrestricted credential, among the files of the spaces shared with them.
// With content, a file shared as metadata only is ErrNoContentAccess. Whatever the caller cannot see is ErrNotFound.
func (d *DB) FileFor(ctx context.Context, sc authz.Scope, fileID string, content bool) (*File, error) {
	if !IsUUID(fileID) {
		return nil, ErrNotFound
	}
	f, err := d.OwnFile(ctx, sc, fileID, authz.Browse)
	if err == nil {
		if content && !sc.Can(authz.Content, f.SourceID, f.Folder) {
			return nil, ErrNoContentAccess
		}
		return f, nil
	}
	if !errors.Is(err, ErrNotFound) || !sc.Unrestricted() {
		return nil, err
	}
	f = &File{}
	// A file reachable through several spaces is as open as the most generous.
	err = d.Pool.QueryRow(ctx, `SELECT `+fileCols+`, sf.private_folder, sf.folder, sf.space_id::text, sf.access
		  FROM space_files sf JOIN file_paths fp ON fp.id = sf.id JOIN blobs b ON b.id = sf.blob_id
		  JOIN sources s ON s.id = sf.source_id JOIN users u ON u.id = s.user_id
		 WHERE sf.version_id = $1 AND sf.user_id = $2 AND sf.access <> 'owner'
		 ORDER BY (sf.access = 'content') DESC, sf.space_id LIMIT 1`, fileID, sc.UserID).
		Scan(&f.FileID, &f.BlobID, &f.SourceID, &f.Source, &f.Folder, &f.Filename, &f.Blake3, &f.Size, &f.MimeType, &f.Mtime, &f.Owner, &f.OwnerID,
			&f.Folder, &f.PublicFolder, &f.SpaceID, &f.Access)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if content && f.Access != "content" {
		return nil, ErrNoContentAccess
	}
	return f, nil
}
