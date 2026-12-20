package db

import (
	"context"
	"errors"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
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
	// Roots are the folders the visible tree of this source starts at when the
	// caller sees only part of it (prefix grants, holes); nil: the whole source.
	Roots []string
	// Owner is the username of the owner of the source.
	Owner string
	// Sync is the state of the sync sessions of the source.
	Sync SyncState
}

// SyncState is what the sync sessions of a source did: open now, and the last burst of them.
type SyncState struct {
	Active     bool
	StartedAt  *time.Time
	FinishedAt *time.Time
	// FilesReceived counts the events recorded by the burst, for the whole source: nil when the caller sees only part
	// of it (the figure would tell what happened outside their view).
	FilesReceived *int64
	// Error is the class of the failure that ended a session of the burst; nil when none failed.
	Error *string
}

// ListSourcesWithStats returns the sources the scope shows, ordered by code. Counters
// come from the root folder, so they are as fresh as the folders (see
// FoldersBuiltAt and IndexChangedAt); for a source seen in part they are the totals
// of what is visible. The server-side path is shown to administrators of the source only.
func (d *DB) ListSourcesWithStats(ctx context.Context, sc authz.Scope) ([]SourceWithStats, error) {
	var a sqlArgs
	rows, err := d.Pool.Query(ctx,
		`SELECT s.id, s.code, s.strategy, s.path, coalesce(f.file_count, 0), coalesce(f.total_size, 0),
		        s.last_seen_at, s.index_changed_at, s.folders_built_at, u.username,
		        s.sync_active > 0, s.sync_started_at, s.sync_finished_at, s.sync_files_received, s.sync_error
		   FROM sources s JOIN users u ON u.id = s.user_id LEFT JOIN folders f ON f.source_id = s.id AND f.depth = 0
		  WHERE `+sc.SourceCond(authz.Browse, a.add, "s.id")+` ORDER BY s.code, (s.user_id = `+a.add(sc.UserID)+`) DESC, s.id`, a.vals...)
	if err != nil {
		return nil, err
	}
	var out []SourceWithStats
	for rows.Next() {
		var s SourceWithStats
		var received int64
		if err := rows.Scan(&s.ID, &s.Code, &s.Strategy, &s.Path, &s.FileCount, &s.TotalSize,
			&s.LastSeenAt, &s.IndexChangedAt, &s.FoldersBuiltAt, &s.Owner,
			&s.Sync.Active, &s.Sync.StartedAt, &s.Sync.FinishedAt, &received, &s.Sync.Error); err != nil {
			rows.Close()
			return nil, err
		}
		s.Sync.FilesReceived = &received
		out = append(out, s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		s := &out[i]
		if !sc.Can(authz.Admin, s.ID, "") {
			s.Path = nil
		}
		if sc.Full(authz.Browse, s.ID) {
			continue
		}
		s.Sync.FilesReceived = nil
		if roots := sc.Roots(authz.Browse, s.ID); len(roots) != 1 || roots[0] != "" {
			s.Roots = roots
		}
		if s.FileCount, s.TotalSize, err = d.visibleTotals(ctx, sc, s.ID); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// IndexStats are index-wide counters.
type IndexStats struct {
	Paths         int64
	Blobs         int64
	TotalBytes    int64 // sum over paths: what the sources hold
	DedupBytes    int64 // sum over distinct blobs: what the content weighs once
	QueueByStatus map[string]int64
	// Extraction says whether the extraction queue moves: when it last finished a blob, and how long the oldest
	// blob has been waiting.
	Extraction QueueActivity
	// AwaitingSources are the sources the blobs waiting for their source (status awaiting_source) are held by.
	AwaitingSources []AwaitingSource
	// WaitingForClient are the sources of the blobs that are pending and can only be read through a client (route -1:
	// no local copy): they move when a client of the source opens a session, which nothing here can start.
	WaitingForClient  []AwaitingSource
	BlobsWithContent  int64
	FoldersStaleCount int
}

// QueueActivity tells whether a queue is moving, from the rows the caller sees.
type QueueActivity struct {
	// LastProgressAt is when a row last reached `done`; nil when none has.
	LastProgressAt *time.Time
	// OldestPendingAt is when the oldest row still `pending` was queued; nil when none waits.
	OldestPendingAt *time.Time
}

// note records a status group of a queue (the latest update and the oldest creation among its rows).
func (a *QueueActivity) note(status string, updated, created time.Time) {
	switch status {
	case "done":
		a.LastProgressAt = &updated
	case "pending":
		a.OldestPendingAt = &created
	}
}

// AwaitingSource is a source the blobs waiting for it are held by: the extraction of each needs a copy from it.
type AwaitingSource struct {
	ID    int
	Code  string
	Blobs int64
	// Since is when the oldest of them began to wait.
	Since time.Time
}

// GetIndexStats returns index-wide counters for what the scope shows. Path and
// byte totals come from the root folders (less the holes); blob totals from the
// blobs that have a visible path.
func (d *DB) GetIndexStats(ctx context.Context, sc authz.Scope) (*IndexStats, error) {
	var st IndexStats
	srcs := sc.Sources(authz.Browse)
	for _, id := range srcs {
		files, size, err := d.visibleTotals(ctx, sc, id)
		if err != nil {
			return nil, err
		}
		st.Paths, st.TotalBytes = st.Paths+files, st.TotalBytes+size
	}
	var a sqlArgs
	visible := `EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL AND ` +
		sc.Cond(authz.Browse, a.add, "fp.source_id", "fp.folder") + `)`
	if err := d.Pool.QueryRow(ctx,
		`SELECT count(*), coalesce(sum(b.size), 0)::bigint FROM blobs b WHERE `+visible, a.vals...).Scan(&st.Blobs, &st.DedupBytes); err != nil {
		return nil, err
	}
	st.QueueByStatus = map[string]int64{}
	rows, err := d.Pool.Query(ctx,
		`SELECT q.status, count(*), max(q.updated_at), min(q.created_at) FROM index_queue q JOIN blobs b ON b.id = q.blob_id WHERE `+visible+` GROUP BY q.status`, a.vals...)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var status string
		var n int64
		var updated, created time.Time
		if err := rows.Scan(&status, &n, &updated, &created); err != nil {
			rows.Close()
			return nil, err
		}
		st.QueueByStatus[status] = n
		st.Extraction.note(status, updated, created)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if st.AwaitingSources, err = d.queueSources(ctx, sc, `q.status = 'awaiting_source'`); err != nil {
		return nil, err
	}
	if st.WaitingForClient, err = d.queueSources(ctx, sc, `q.status = 'pending' AND q.route < 0`); err != nil {
		return nil, err
	}
	if err := d.Pool.QueryRow(ctx,
		`SELECT count(DISTINCT c.blob_id) FROM blob_content c JOIN blobs b ON b.id = c.blob_id WHERE `+visible, a.vals...).Scan(&st.BlobsWithContent); err != nil {
		return nil, err
	}
	var b sqlArgs
	if err := d.Pool.QueryRow(ctx,
		`SELECT count(*) FROM sources s
		  WHERE `+sc.SourceCond(authz.Browse, b.add, "s.id")+` AND (s.folders_built_at IS NULL OR s.index_changed_at > s.folders_built_at)`, b.vals...).
		Scan(&st.FoldersStaleCount); err != nil {
		return nil, err
	}
	return &st, nil
}

// queueSources groups the queue rows matching cond (on q) by the visible source that holds them, most blobs first.
func (d *DB) queueSources(ctx context.Context, sc authz.Scope, cond string) ([]AwaitingSource, error) {
	var w sqlArgs
	rows, err := d.Pool.Query(ctx, `SELECT s.id, s.code, count(DISTINCT q.blob_id), min(q.updated_at)
		   FROM index_queue q JOIN file_paths fp ON fp.blob_id = q.blob_id AND fp.deleted_at IS NULL
		   JOIN sources s ON s.id = fp.source_id
		  WHERE `+cond+` AND `+sc.Cond(authz.Browse, w.add, "fp.source_id", "fp.folder")+`
		  GROUP BY s.id, s.code ORDER BY 3 DESC, s.code, s.id`, w.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AwaitingSource
	for rows.Next() {
		var as AwaitingSource
		if err := rows.Scan(&as.ID, &as.Code, &as.Blobs, &as.Since); err != nil {
			return nil, err
		}
		out = append(out, as)
	}
	return out, rows.Err()
}

// BlobPath is one path of a blob.
type BlobPath struct {
	FileID, SpaceID, Owner, Access string
	SourceID                       int
	Source                         string
	Folder                         string
	Filename                       string
	Mtime                          int64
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

// GetBlobDetail returns a blob that has at least one non-deleted path the scope
// shows, with only the paths it shows. Extracted metadata and content summaries
// need the content permission on one of those paths.
func (d *DB) GetBlobDetail(ctx context.Context, sc authz.Scope, blake3 string) (*BlobDetail, error) {
	var b BlobDetail
	var blobID int
	var a sqlArgs
	err := d.Pool.QueryRow(ctx,
		`SELECT b.id, b.blake3, b.size, b.mime_type, b.first_seen_at FROM blobs b
		  WHERE b.blake3 = `+a.add(blake3)+`
		    AND EXISTS (SELECT 1 FROM file_paths fp
		                 WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL AND `+sc.Cond(authz.Browse, a.add, "fp.source_id", "fp.folder")+`)`,
		a.vals...).Scan(&blobID, &b.Blake3, &b.Size, &b.MimeType, &b.FirstSeenAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	var pa sqlArgs
	rows, err := d.Pool.Query(ctx,
		`SELECT s.code, s.strategy, fp.folder, fp.filename, fp.mtime, fp.version_id::text,s.id,(SELECT username FROM users WHERE id=s.user_id)
		   FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		  WHERE fp.blob_id = `+pa.add(blobID)+` AND fp.deleted_at IS NULL AND `+sc.Cond(authz.Browse, pa.add, "fp.source_id", "fp.folder")+`
		  ORDER BY s.code, fp.folder COLLATE "C", fp.filename COLLATE "C"`, pa.vals...)
	if err != nil {
		return nil, err
	}
	holding, local := map[string]bool{}, map[string]bool{}
	for rows.Next() {
		var p BlobPath
		var strategy int
		if err := rows.Scan(&p.Source, &strategy, &p.Folder, &p.Filename, &p.Mtime, &p.FileID, &p.SourceID, &p.Owner); err != nil {
			rows.Close()
			return nil, err
		}
		p.Access = "owner"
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

	var ca sqlArgs
	var contentOK bool
	if err := d.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = `+ca.add(blobID)+` AND fp.deleted_at IS NULL AND `+
		sc.Cond(authz.Content, ca.add, "fp.source_id", "fp.folder")+`)`, ca.vals...).Scan(&contentOK); err != nil {
		return nil, err
	}
	if !contentOK {
		return d.blobIndexStatus(ctx, &b, blobID)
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

	return d.blobIndexStatus(ctx, &b, blobID)
}

func (d *DB) blobIndexStatus(ctx context.Context, b *BlobDetail, blobID int) (*BlobDetail, error) {
	var status string
	err := d.Pool.QueryRow(ctx, `SELECT status FROM index_queue WHERE blob_id = $1`, blobID).Scan(&status)
	switch {
	case err == nil:
		b.IndexStatus = &status
	case !errors.Is(err, pgx.ErrNoRows):
		return nil, err
	}
	return b, nil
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
