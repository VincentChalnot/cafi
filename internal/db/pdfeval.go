package db

import "context"

// PDFRef is a PDF blob and one local path through which its bytes can be read.
type PDFRef struct {
	BlobID     int
	Blake3     string
	Size       int64
	Mtime      int64
	SourceID   int
	SourceCode string
	SourcePath string
	Folder     string
	Filename   string
}

// PDFSample picks up to limit PDF blobs readable from here, in a seeded random
// order: the blobs are ordered by md5(seed || blake3), so the same seed on the
// same data gives the same sample whatever the insertion order. Readable means
// reachable through a local source, or through a source whose code is in rooted
// (the caller reads it from a directory of its own: a remote source mounted
// here). source "" means every source, owner "" every owner (a username
// scopes the sample, and the codes of rooted, to that user's sources). It also returns how many PDFs the
// population holds and how many live only on sources nobody can read from here.
func (d *DB) PDFSample(ctx context.Context, owner, source, seed string, limit int, rooted []string) (refs []PDFRef, population, remoteOnly int, err error) {
	if rooted == nil {
		rooted = []string{}
	}
	const candidates = `
		SELECT DISTINCT ON (b.id) b.id AS blob_id, b.blake3, b.size, fp.mtime, s.id AS source_id, s.code, coalesce(s.path, '') AS path, fp.folder, fp.filename
		  FROM blobs b
		  JOIN file_paths fp ON fp.blob_id = b.id AND fp.deleted_at IS NULL
		  JOIN sources s ON s.id = fp.source_id
		 WHERE b.mime_type = 'application/pdf' AND ((s.strategy = $1 AND s.path IS NOT NULL) OR s.code = ANY($3::text[])) AND ($2 = '' OR s.code = $2) AND ($4 = '' OR s.user_id = (SELECT id FROM users WHERE username = $4))
		 ORDER BY b.id, fp.source_id, fp.folder COLLATE "C", fp.filename COLLATE "C"`
	if err = d.Pool.QueryRow(ctx, `SELECT count(*) FROM (`+candidates+`) c`, StrategyLocal, source, rooted, owner).Scan(&population); err != nil {
		return nil, 0, 0, err
	}
	if err = d.Pool.QueryRow(ctx, `
		SELECT count(DISTINCT b.id) FROM blobs b JOIN file_paths fp ON fp.blob_id = b.id AND fp.deleted_at IS NULL JOIN sources s ON s.id = fp.source_id
		 WHERE b.mime_type = 'application/pdf' AND ($2 = '' OR s.code = $2) AND ($4 = '' OR s.user_id = (SELECT id FROM users WHERE username = $4))
		   AND NOT ((s.strategy = $1 AND s.path IS NOT NULL) OR s.code = ANY($3::text[]))
		   AND NOT EXISTS (SELECT 1 FROM file_paths f2 JOIN sources s2 ON s2.id = f2.source_id
		                    WHERE f2.blob_id = b.id AND f2.deleted_at IS NULL AND ((s2.strategy = $1 AND s2.path IS NOT NULL) OR s2.code = ANY($3::text[])))`,
		StrategyLocal, source, rooted, owner).Scan(&remoteOnly); err != nil {
		return nil, 0, 0, err
	}
	rows, err := d.Pool.Query(ctx, `SELECT blob_id, blake3, size, mtime, source_id, code, path, folder, filename FROM (`+candidates+`) c
		 ORDER BY md5($5 || c.blake3), c.blob_id LIMIT $6`, StrategyLocal, source, rooted, owner, seed, limit)
	if err != nil {
		return nil, 0, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var r PDFRef
		if err = rows.Scan(&r.BlobID, &r.Blake3, &r.Size, &r.Mtime, &r.SourceID, &r.SourceCode, &r.SourcePath, &r.Folder, &r.Filename); err != nil {
			return nil, 0, 0, err
		}
		refs = append(refs, r)
	}
	return refs, population, remoteOnly, rows.Err()
}
