package db

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// SourceWithStats is a source and its counters, taken from its root folder.
type SourceWithStats struct {
	ID             int
	Code           string
	Strategy       int
	Path           *string
	FileCount      int64
	TotalSize      int64
	LastSeenAt     *time.Time
	IndexChangedAt *time.Time
	FoldersBuiltAt *time.Time
}

// ListSourcesWithStats returns the user's sources ordered by code. Counters
// come from the root folder, so they are as fresh as the folders (see
// FoldersBuiltAt and IndexChangedAt).
func (d *DB) ListSourcesWithStats(ctx context.Context, userID int) ([]SourceWithStats, error) {
	rows, err := d.Pool.Query(ctx,
		`SELECT s.id, s.code, s.strategy, s.path, coalesce(f.file_count, 0), coalesce(f.total_size, 0),
		        s.last_seen_at, s.index_changed_at, s.folders_built_at
		   FROM sources s LEFT JOIN folders f ON f.source_id = s.id AND f.depth = 0
		  WHERE s.user_id = $1 ORDER BY s.code`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SourceWithStats
	for rows.Next() {
		var s SourceWithStats
		if err := rows.Scan(&s.ID, &s.Code, &s.Strategy, &s.Path, &s.FileCount, &s.TotalSize,
			&s.LastSeenAt, &s.IndexChangedAt, &s.FoldersBuiltAt); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// IndexStats are index-wide counters.
type IndexStats struct {
	Paths             int64
	Blobs             int64
	TotalBytes        int64 // sum over paths: what the sources hold
	DedupBytes        int64 // sum over distinct blobs: what the content weighs once
	QueueByStatus     map[string]int64
	BlobsWithContent  int64
	FoldersStaleCount int
}

// GetIndexStats returns index-wide counters for the user's sources. Path and
// byte totals come from the root folders; blob totals from blobs.
func (d *DB) GetIndexStats(ctx context.Context, userID int) (*IndexStats, error) {
	var st IndexStats
	if err := d.Pool.QueryRow(ctx,
		`SELECT coalesce(sum(f.file_count), 0)::bigint, coalesce(sum(f.total_size), 0)::bigint
		   FROM folders f JOIN sources s ON s.id = f.source_id
		  WHERE s.user_id = $1 AND f.depth = 0`, userID).Scan(&st.Paths, &st.TotalBytes); err != nil {
		return nil, err
	}
	if err := d.Pool.QueryRow(ctx,
		`SELECT count(*), coalesce(sum(size), 0)::bigint FROM blobs`).Scan(&st.Blobs, &st.DedupBytes); err != nil {
		return nil, err
	}
	st.QueueByStatus = map[string]int64{}
	rows, err := d.Pool.Query(ctx, `SELECT status, count(*) FROM index_queue GROUP BY status`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var status string
		var n int64
		if err := rows.Scan(&status, &n); err != nil {
			rows.Close()
			return nil, err
		}
		st.QueueByStatus[status] = n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := d.Pool.QueryRow(ctx, `SELECT count(DISTINCT blob_id) FROM blob_content`).Scan(&st.BlobsWithContent); err != nil {
		return nil, err
	}
	if err := d.Pool.QueryRow(ctx,
		`SELECT count(*) FROM sources s
		  WHERE s.user_id = $1 AND (s.folders_built_at IS NULL OR s.index_changed_at > s.folders_built_at)`, userID).
		Scan(&st.FoldersStaleCount); err != nil {
		return nil, err
	}
	return &st, nil
}

// BlobPath is one path of a blob.
type BlobPath struct {
	Source   string
	Folder   string
	Filename string
	Mtime    int64
}

// BlobDetail is everything known about one blob, as visible to a user.
type BlobDetail struct {
	Blake3       string
	Size         int64
	MimeType     *string
	FirstSeenAt  time.Time
	Paths        []BlobPath
	Metadata     []BlobMetadata
	Content      []BlobContentSummary
	IndexStatus  *string
	HoldingCodes []string
	LocalCodes   []string
}

// BlobMetadata is a row of blob_metadata.
type BlobMetadata struct {
	Code      string
	Value     string
	Processor string
}

// BlobContentSummary summarises a blob_content row without its text.
type BlobContentSummary struct {
	// Code is the processor that produced the block.
	Code   string
	Index  int
	Kind   string
	Label  string
	Length int
}

// GetBlobDetail returns a blob that has at least one non-deleted path in the
// user's sources.
func (d *DB) GetBlobDetail(ctx context.Context, userID int, blake3 string) (*BlobDetail, error) {
	var b BlobDetail
	var blobID int
	err := d.Pool.QueryRow(ctx,
		`SELECT b.id, b.blake3, b.size, b.mime_type, b.first_seen_at FROM blobs b
		  WHERE b.blake3 = $1
		    AND EXISTS (SELECT 1 FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		                 WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL AND s.user_id = $2)`,
		blake3, userID).Scan(&blobID, &b.Blake3, &b.Size, &b.MimeType, &b.FirstSeenAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	rows, err := d.Pool.Query(ctx,
		`SELECT s.code, s.strategy, fp.folder, fp.filename, fp.mtime
		   FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		  WHERE fp.blob_id = $1 AND fp.deleted_at IS NULL AND s.user_id = $2
		  ORDER BY s.code, fp.folder COLLATE "C", fp.filename COLLATE "C"`, blobID, userID)
	if err != nil {
		return nil, err
	}
	holding, local := map[string]bool{}, map[string]bool{}
	for rows.Next() {
		var p BlobPath
		var strategy int
		if err := rows.Scan(&p.Source, &strategy, &p.Folder, &p.Filename, &p.Mtime); err != nil {
			rows.Close()
			return nil, err
		}
		b.Paths = append(b.Paths, p)
		if !holding[p.Source] {
			holding[p.Source] = true
			b.HoldingCodes = append(b.HoldingCodes, p.Source)
		}
		if strategy == 1 && !local[p.Source] { // strategy local: the server can read it directly
			local[p.Source] = true
			b.LocalCodes = append(b.LocalCodes, p.Source)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	mrows, err := d.Pool.Query(ctx, `SELECT code, value, processor_code FROM blob_metadata WHERE blob_id = $1 ORDER BY code, processor_code`, blobID)
	if err != nil {
		return nil, err
	}
	for mrows.Next() {
		var m BlobMetadata
		if err := mrows.Scan(&m.Code, &m.Value, &m.Processor); err != nil {
			mrows.Close()
			return nil, err
		}
		b.Metadata = append(b.Metadata, m)
	}
	mrows.Close()
	if err := mrows.Err(); err != nil {
		return nil, err
	}

	crows, err := d.Pool.Query(ctx,
		`SELECT processor_code, block_index, block_kind, coalesce(block_label, ''), char_length(content) FROM blob_content WHERE blob_id = $1 ORDER BY processor_code, block_index`, blobID)
	if err != nil {
		return nil, err
	}
	for crows.Next() {
		var c BlobContentSummary
		if err := crows.Scan(&c.Code, &c.Index, &c.Kind, &c.Label, &c.Length); err != nil {
			crows.Close()
			return nil, err
		}
		b.Content = append(b.Content, c)
	}
	crows.Close()
	if err := crows.Err(); err != nil {
		return nil, err
	}

	var status string
	err = d.Pool.QueryRow(ctx, `SELECT status FROM index_queue WHERE blob_id = $1`, blobID).Scan(&status)
	switch {
	case err == nil:
		b.IndexStatus = &status
	case !errors.Is(err, pgx.ErrNoRows):
		return nil, err
	}
	return &b, nil
}

// Ping checks that the database answers.
func (d *DB) Ping(ctx context.Context) error { return d.Pool.Ping(ctx) }

// FoldersStale reports whether the counters and folders of the source do not
// yet reflect its latest sync.
func (s SourceWithStats) FoldersStale() bool {
	if s.IndexChangedAt == nil {
		return false
	}
	return s.FoldersBuiltAt == nil || s.IndexChangedAt.After(*s.FoldersBuiltAt)
}
