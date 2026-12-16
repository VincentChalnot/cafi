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

// PDFSample picks up to limit PDF blobs readable through a local source (the
// bytes of a remote source are not here to read) in a seeded random order: the
// blobs are ordered by md5(seed || blake3), so the same seed on the same data
// gives the same sample whatever the insertion order. source "" means every
// source. It also returns how many PDFs the population holds (local ones) and
// how many live only on remote sources.
func (d *DB) PDFSample(ctx context.Context, source, seed string, limit int) (refs []PDFRef, population, remoteOnly int, err error) {
	const candidates = `
		SELECT DISTINCT ON (b.id) b.id AS blob_id, b.blake3, b.size, fp.mtime, s.id AS source_id, s.code, s.path, fp.folder, fp.filename
		  FROM blobs b
		  JOIN file_paths fp ON fp.blob_id = b.id AND fp.deleted_at IS NULL
		  JOIN sources s ON s.id = fp.source_id
		 WHERE b.mime_type = 'application/pdf' AND s.strategy = $1 AND s.path IS NOT NULL AND ($2 = '' OR s.code = $2)
		 ORDER BY b.id, fp.source_id, fp.folder COLLATE "C", fp.filename COLLATE "C"`
	if err = d.Pool.QueryRow(ctx, `SELECT count(*) FROM (`+candidates+`) c`, StrategyLocal, source).Scan(&population); err != nil {
		return nil, 0, 0, err
	}
	if err = d.Pool.QueryRow(ctx, `
		SELECT count(DISTINCT b.id) FROM blobs b JOIN file_paths fp ON fp.blob_id = b.id AND fp.deleted_at IS NULL JOIN sources s ON s.id = fp.source_id
		 WHERE b.mime_type = 'application/pdf' AND s.strategy <> $1 AND ($2 = '' OR s.code = $2)
		   AND NOT EXISTS (SELECT 1 FROM file_paths f2 JOIN sources s2 ON s2.id = f2.source_id
		                    WHERE f2.blob_id = b.id AND f2.deleted_at IS NULL AND s2.strategy = $1 AND s2.path IS NOT NULL)`, StrategyLocal, source).Scan(&remoteOnly); err != nil {
		return nil, 0, 0, err
	}
	rows, err := d.Pool.Query(ctx, `SELECT blob_id, blake3, size, mtime, source_id, code, path, folder, filename FROM (`+candidates+`) c
		 ORDER BY md5($3 || c.blake3), c.blob_id LIMIT $4`, StrategyLocal, source, seed, limit)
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
