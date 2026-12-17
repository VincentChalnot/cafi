package db

import (
	"context"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// Paperless actions.
const (
	PaperlessSend     = "send"
	PaperlessNotAdmin = "not_admin"
)

// PaperlessMIMEs are the types of document that may be sent: PDF, pictures and word-processor files.
var PaperlessMIMEs = []string{
	"application/pdf", "image/jpeg", "image/png", "image/tiff", "image/webp", "image/bmp", "image/gif",
	"application/vnd.openxmlformats-officedocument.wordprocessingml.document", "application/vnd.oasis.opendocument.text", "application/msword",
}

// PaperlessFolder is a folder whose verdict falls in a category flagged for Paperless.
type PaperlessFolder struct {
	SourceID   int
	FolderID   int64
	Path       string
	Category   string
	Theme      string
	Confidence float64
}

// PaperlessVerdicts lists the folders a candidate may be in: the effective verdict of the folder is a thematic block (outside any project) and
// the caller's scope shows it with the content permission. The category is resolved by the caller (the taxonomy normalises labels).
func (d *DB) PaperlessVerdicts(ctx context.Context, sc authz.Scope) ([]FolderTheme, error) {
	var a sqlArgs
	rows, err := d.Pool.Query(ctx, `
		SELECT f.source_id, f.id, f.path, cd.theme, cd.confidence
		  `+folderFrom+`
		 WHERE cd.kind = 'thematic_block' AND coalesce(cd.theme, '') <> '' AND f.project_role IS NULL AND `+sc.Cond(authz.Content, a.add, "f.source_id", "f.path"), a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FolderTheme
	for rows.Next() {
		var t FolderTheme
		if err := rows.Scan(&t.SourceID, &t.FolderID, &t.Path, &t.Theme, &t.Confidence); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// FolderTheme is a folder and the theme of its verdict.
type FolderTheme struct {
	SourceID   int
	FolderID   int64
	Path       string
	Theme      string
	Confidence float64
}

// SourcePrefix is a folder of a source.
type SourcePrefix struct {
	SourceID int
	Prefix   string
}

// PaperlessCursor is where the previous page ended.
type PaperlessCursor struct {
	Code, Folder, Filename string
	BlobID                 int
}

// PaperlessFilter selects candidates.
type PaperlessFilter struct {
	Scope authz.Scope
	// Folders are the verdict folders whose category is flagged (resolved by the caller).
	Folders []PaperlessFolder
	// Excluded are the subtrees that are never sent: the protected ones and Immich's.
	Excluded []SourcePrefix
	Source   string // code; empty = all
	Path     string // folder prefix; empty = all
	After    *PaperlessCursor
	Limit    int
}

// PaperlessCandidate is a document to look at: one per content, with the path that represents it.
type PaperlessCandidate struct {
	BlobID     int
	Blake3     string
	Mime       string
	Size       int64
	SourceID   int
	SourceCode string
	Folder     string
	Filename   string
	Mtime      int64
	FolderID   int64
	Category   string
	Theme      string
	Confidence float64
	// Copies is the number of live paths of the content.
	Copies int
}

func (f PaperlessFilter) cte(a *sqlArgs) string {
	var sids []int
	var fids []int64
	var paths, cats, themes []string
	var confs []float64
	for _, p := range f.Folders {
		sids, fids, paths, cats, themes, confs = append(sids, p.SourceID), append(fids, p.FolderID), append(paths, p.Path), append(cats, p.Category), append(themes, p.Theme), append(confs, p.Confidence)
	}
	var xs []int
	var xp []string
	for _, e := range f.Excluded {
		xs, xp = append(xs, e.SourceID), append(xp, e.Prefix)
	}
	cond := f.Scope.Cond(authz.Content, a.add, "fp.source_id", "fp.folder")
	if f.Source != "" {
		cond += " AND s.code = " + a.add(f.Source)
	}
	if f.Path != "" {
		cond += " AND (fp.folder = " + a.add(f.Path) + " OR left(fp.folder, length(" + a.add(f.Path) + ") + 1) = " + a.add(f.Path) + " || '/')"
	}
	return `WITH dec AS (
		SELECT * FROM unnest(` + a.add(sids) + `::int[], ` + a.add(fids) + `::bigint[], ` + a.add(paths) + `::text[], ` + a.add(cats) + `::text[], ` + a.add(themes) + `::text[], ` + a.add(confs) + `::float8[]) AS d(sid, fid, path, cat, theme, conf)
	), prot AS (
		SELECT * FROM unnest(` + a.add(xs) + `::int[], ` + a.add(xp) + `::text[]) AS p(sid, pfx)
	), reps AS (
		SELECT DISTINCT ON (b.id) b.id AS blob_id, b.blake3, coalesce(b.mime_type, '') AS mime, b.size, fp.source_id, s.code, fp.folder, fp.filename, fp.mtime,
		       d.fid, d.cat, d.theme, d.conf,
		       (SELECT count(*) FROM file_paths x WHERE x.blob_id = b.id AND x.deleted_at IS NULL)::int AS copies
		  FROM dec d
		  JOIN file_paths fp ON fp.source_id = d.sid AND fp.deleted_at IS NULL
		       AND (d.path = '' OR fp.folder = d.path OR left(fp.folder, length(d.path) + 1) = d.path || '/')
		  JOIN blobs b ON b.id = fp.blob_id AND b.mime_type = ANY(` + a.add(PaperlessMIMEs) + `)
		  JOIN sources s ON s.id = fp.source_id
		 WHERE ` + cond + `
		   AND NOT EXISTS (SELECT 1 FROM current_paperless_decisions c WHERE c.blob_id = b.id)
		   AND NOT EXISTS (SELECT 1 FROM folders pf WHERE pf.source_id = fp.source_id AND pf.path = fp.folder AND (pf.project_role IS NOT NULL OR pf.dependency_dir IS NOT NULL))
		   AND NOT EXISTS (SELECT 1 FROM prot p WHERE p.sid = fp.source_id AND (p.pfx = '' OR fp.folder = p.pfx OR left(fp.folder, length(p.pfx) + 1) = p.pfx || '/'))
		   AND NOT EXISTS (SELECT 1 FROM tidy_ops o WHERE o.kind = 'delete_copy' AND o.state IN ('proposed', 'accepted', 'edited') AND o.src_source_id = fp.source_id
		                      AND o.src_path = CASE WHEN fp.folder = '' THEN fp.filename ELSE fp.folder || '/' || fp.filename END)
		 ORDER BY b.id, fp.mtime, length(fp.folder), fp.folder COLLATE "C", fp.filename COLLATE "C", length(d.path) DESC
	)`
}

// PaperlessCandidates lists the documents to look at, in the order of their path, and how many there are in all.
func (d *DB) PaperlessCandidates(ctx context.Context, f PaperlessFilter) ([]PaperlessCandidate, int, error) {
	if len(f.Folders) == 0 {
		return nil, 0, nil
	}
	var a sqlArgs
	cte := f.cte(&a)
	var total int
	if err := d.Pool.QueryRow(ctx, cte+` SELECT count(*) FROM reps`, a.vals...).Scan(&total); err != nil {
		return nil, 0, err
	}
	where := ""
	if f.After != nil {
		where = ` WHERE (code COLLATE "C", folder COLLATE "C", filename COLLATE "C", blob_id) > (` + a.add(f.After.Code) + `, ` + a.add(f.After.Folder) + `, ` + a.add(f.After.Filename) + `, ` + a.add(f.After.BlobID) + `)`
	}
	limit := ""
	if f.Limit > 0 {
		limit = ` LIMIT ` + a.add(f.Limit)
	}
	rows, err := d.Pool.Query(ctx, cte+` SELECT blob_id, blake3, mime, size, source_id, code, folder, filename, mtime, fid, cat, theme, conf, copies FROM reps`+where+
		` ORDER BY code COLLATE "C", folder COLLATE "C", filename COLLATE "C", blob_id`+limit, a.vals...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []PaperlessCandidate
	for rows.Next() {
		var c PaperlessCandidate
		if err := rows.Scan(&c.BlobID, &c.Blake3, &c.Mime, &c.Size, &c.SourceID, &c.SourceCode, &c.Folder, &c.Filename, &c.Mtime, &c.FolderID, &c.Category, &c.Theme, &c.Confidence, &c.Copies); err != nil {
			return nil, 0, err
		}
		out = append(out, c)
	}
	return out, total, rows.Err()
}

// PaperlessDecision is the latest word on a document.
type PaperlessDecision struct {
	Action    string
	OpID      *int64
	DecidedBy *string
	DecidedAt time.Time
}

// PaperlessDecisions returns the current decision of blobs, by BLAKE3 (undecided ones are absent).
func (d *DB) PaperlessDecisions(ctx context.Context, blake3s []string) (map[string]PaperlessDecision, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT b.blake3, c.action, c.op_id, u.username, c.decided_at
		  FROM current_paperless_decisions c JOIN blobs b ON b.id = c.blob_id LEFT JOIN users u ON u.id = c.decided_by
		 WHERE b.blake3 = ANY($1)`, blake3s)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]PaperlessDecision{}
	for rows.Next() {
		var h string
		var p PaperlessDecision
		if err := rows.Scan(&h, &p.Action, &p.OpID, &p.DecidedBy, &p.DecidedAt); err != nil {
			return nil, err
		}
		out[h] = p
	}
	return out, rows.Err()
}

// Excerpts returns the first block of extracted text of blobs, cut to max characters. The caller checks the content permission.
func (d *DB) Excerpts(ctx context.Context, blobIDs []int, max int) (map[int]string, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT DISTINCT ON (blob_id) blob_id, left(content, $2) FROM blob_content WHERE blob_id = ANY($1) ORDER BY blob_id, block_index, processor_code`, blobIDs, max)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int]string{}
	for rows.Next() {
		var id int
		var t string
		if err := rows.Scan(&id, &t); err != nil {
			return nil, err
		}
		out[id] = t
	}
	return out, rows.Err()
}

// PaperlessSettled counts the documents a scope shows that a person settled (sent or not administrative).
func (d *DB) PaperlessSettled(ctx context.Context, sc authz.Scope) (sent, notAdmin int, err error) {
	var a sqlArgs
	err = d.Pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE c.action = 'send'), count(*) FILTER (WHERE c.action = 'not_admin')
		  FROM current_paperless_decisions c
		 WHERE EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = c.blob_id AND fp.deleted_at IS NULL AND `+sc.Cond(authz.Content, a.add, "fp.source_id", "fp.folder")+`)`, a.vals...).Scan(&sent, &notAdmin)
	return
}

// PaperlessPath is a live path of a blob.
type PaperlessPath struct {
	BlobID     int
	Blake3     string
	Mime       string
	Size       int64
	SourceID   int
	SourceCode string
	Folder     string
	Filename   string
}

// PaperlessPaths returns the live paths, visible with the content permission, of blobs of a type that may be sent, by BLAKE3 (oldest, shallowest first).
func (d *DB) PaperlessPaths(ctx context.Context, sc authz.Scope, blake3s []string) (map[string][]PaperlessPath, error) {
	var a sqlArgs
	rows, err := d.Pool.Query(ctx, `
		SELECT b.id, b.blake3, coalesce(b.mime_type, ''), b.size, fp.source_id, s.code, fp.folder, fp.filename
		  FROM blobs b JOIN file_paths fp ON fp.blob_id = b.id AND fp.deleted_at IS NULL JOIN sources s ON s.id = fp.source_id
		 WHERE b.blake3 = ANY(`+a.add(blake3s)+`) AND b.mime_type = ANY(`+a.add(PaperlessMIMEs)+`) AND `+sc.Cond(authz.Content, a.add, "fp.source_id", "fp.folder")+`
		 ORDER BY b.blake3, fp.mtime, length(fp.folder), fp.folder COLLATE "C", fp.filename COLLATE "C"`, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]PaperlessPath{}
	for rows.Next() {
		var p PaperlessPath
		if err := rows.Scan(&p.BlobID, &p.Blake3, &p.Mime, &p.Size, &p.SourceID, &p.SourceCode, &p.Folder, &p.Filename); err != nil {
			return nil, err
		}
		out[p.Blake3] = append(out[p.Blake3], p)
	}
	return out, rows.Err()
}
