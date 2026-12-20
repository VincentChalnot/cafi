package db

import (
	"context"
	"sort"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	cafipaths "github.com/VincentChalnot/cafi/internal/paths"
)

// The stages whose queues keep failed rows.
const (
	StageExtraction     = "extraction"
	StageEmbedding      = "embedding"
	StageClassification = "classification"
)

// MaxFailureError bounds the error text of a failure (characters) once the API has scrubbed it; the query reads
// more, so that a server path cut by the bound is not left half visible.
const MaxFailureError = 500
const ReadFailureError = 4000

// Classes of a failure (api: error_class), set where the failure is recorded.
const (
	ClassTimeout       = "timeout"        // a processor ran out of time
	ClassOutputLimit   = "output_limit"   // a processor produced more than it may
	ClassToolMissing   = "tool_missing"   // the processor's executable was not found
	ClassToolError     = "tool_error"     // the processor ran and exited with an error
	ClassNoOutput      = "no_output"      // the processor ended without writing its output
	ClassReadError     = "read_error"     // the file could not be read or staged
	ClassSourceChanged = "source_changed" // the file is gone or no longer has the indexed content
	ClassUnsafePath    = "unsafe_path"    // the path was refused
	ClassStorageError  = "storage_error"  // the result could not be stored
	ClassInterrupted   = "interrupted"    // the server restarted while the row was being processed
	ClassLeaseExpired  = "lease_expired"  // the worker died or hung
	ClassRejectedInput = "rejected_input" // the embedding service refuses the input
	ClassServiceError  = "service_error"  // the embedding service failed
	ClassOther         = "other"
)

// IndexFailure is one row a queue gave up on.
type IndexFailure struct {
	Stage string
	// Source and Path are the source code and the path of the file (extraction, embedding: its first visible path
	// by source, folder and name) or of the folder (classification).
	Source string
	Path   string
	// PathCount is the number of visible live paths of the blob; 0 for a folder.
	PathCount int
	// Blake3, Size and MimeType describe the blob; empty for a folder.
	Blake3   string
	Size     int64
	MimeType *string
	Attempts int
	// Error is the last error the stage recorded; the API scrubs it and cuts it to MaxFailureError characters.
	Error *string
	// ErrorClass is its class (one of the Class constants); nil when the stage records none.
	ErrorClass    *string
	LastAttemptAt time.Time

	// tie identifies the row inside its stage, for the cursor.
	tieID   int64
	tiePath string
}

// FailureCursor is the position after which the next page starts: the order is the last attempt (newest first),
// then the stage, then the row.
type FailureCursor struct {
	At    time.Time `json:"t"`
	Stage string    `json:"s"`
	ID    int64     `json:"i"`
	Path  string    `json:"p,omitempty"`
}

// FailureFilter selects failures. Stage and Source are empty for all.
type FailureFilter struct {
	Stage  string
	Source string
	Limit  int
	After  *FailureCursor
}

// Cursor is the position of a failure in the listing.
func (f IndexFailure) Cursor() FailureCursor {
	return FailureCursor{At: f.LastAttemptAt, Stage: f.Stage, ID: f.tieID, Path: f.tiePath}
}

// ListIndexFailures returns the failed rows of the queues the filter names, as far as the scope can browse the file
// or folder they are about, the latest attempt first, one page after f.After; more says whether another page
// follows. total counts every match, whatever the page.
func (d *DB) ListIndexFailures(ctx context.Context, sc authz.Scope, f FailureFilter) (items []IndexFailure, more bool, total int, err error) {
	stages := []string{StageClassification, StageEmbedding, StageExtraction} // the order of the listing's tie-break
	for _, st := range stages {
		if f.Stage != "" && f.Stage != st {
			continue
		}
		var part []IndexFailure
		var n int
		switch st {
		case StageClassification:
			part, n, err = d.classificationFailures(ctx, sc, f)
		default:
			part, n, err = d.blobFailures(ctx, sc, st, f)
		}
		if err != nil {
			return nil, false, 0, err
		}
		items = append(items, part...)
		total += n
	}
	sort.SliceStable(items, func(i, j int) bool {
		a, b := items[i], items[j]
		switch {
		case !a.LastAttemptAt.Equal(b.LastAttemptAt):
			return a.LastAttemptAt.After(b.LastAttemptAt)
		case a.Stage != b.Stage:
			return a.Stage < b.Stage
		case a.tieID != b.tieID:
			return a.tieID > b.tieID
		}
		return a.tiePath > b.tiePath
	})
	if len(items) > f.Limit {
		items, more = items[:f.Limit], true
	}
	return items, more, total, nil
}

// after is the condition that keeps the rows of a stage that follow the cursor in the listing's order. cols are the
// SQL of the row's tie-break columns, in descending order.
func (f FailureFilter) after(a *sqlArgs, stage, updated string, cols []string, vals []any) string {
	c := f.After
	if c == nil {
		return ""
	}
	switch {
	case stage > c.Stage: // same instant, a later stage: still to come
		return " AND " + updated + " <= " + a.add(c.At)
	case stage < c.Stage:
		return " AND " + updated + " < " + a.add(c.At)
	}
	row, args := "("+updated, []string{a.add(c.At)}
	for i, col := range cols {
		row += ", " + col
		args = append(args, a.add(vals[i]))
	}
	row += ")"
	list := args[0]
	for _, x := range args[1:] {
		list += ", " + x
	}
	return " AND " + row + " < (" + list + ")"
}

// blobFailures reads the failed rows of the extraction or the embedding queue.
func (d *DB) blobFailures(ctx context.Context, sc authz.Scope, stage string, f FailureFilter) ([]IndexFailure, int, error) {
	var a sqlArgs
	table, where := "index_queue", "q.status = 'failed'"
	if stage == StageEmbedding {
		m, err := d.ActiveModel(ctx)
		if err != nil || m == nil {
			return nil, 0, err
		}
		table, where = "embed_queue", "q.status = 'failed' AND q.model_id = "+a.add(m.ID)
	}
	src := ""
	if f.Source != "" {
		src = " AND s.code = " + a.add(f.Source)
	}
	pathCond := `fp.blob_id = b.id AND fp.deleted_at IS NULL AND ` + sc.Cond(authz.Browse, a.add, "fp.source_id", "fp.folder") + src

	var total int
	if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM `+table+` q JOIN blobs b ON b.id = q.blob_id
		WHERE `+where+` AND EXISTS (SELECT 1 FROM file_paths fp JOIN sources s ON s.id = fp.source_id WHERE `+pathCond+`)`, a.vals...).Scan(&total); err != nil {
		return nil, 0, err
	}
	var cursorVals []any
	if f.After != nil {
		cursorVals = []any{f.After.ID}
	}
	page := f.after(&a, stage, "q.updated_at", []string{"q.blob_id"}, cursorVals)
	rows, err := d.Pool.Query(ctx, `SELECT q.updated_at, q.blob_id, b.blake3, b.size, b.mime_type, q.attempts, left(q.last_error, `+a.add(ReadFailureError)+`), q.error_class,
		       p.code, p.folder, p.filename, p.n
		  FROM `+table+` q JOIN blobs b ON b.id = q.blob_id
		  JOIN LATERAL (SELECT s.code, fp.folder, fp.filename, (count(*) OVER ())::int AS n
		                  FROM file_paths fp JOIN sources s ON s.id = fp.source_id WHERE `+pathCond+`
		                 ORDER BY s.code COLLATE "C", fp.folder COLLATE "C", fp.filename COLLATE "C", fp.id LIMIT 1) p ON true
		 WHERE `+where+page+`
		 ORDER BY q.updated_at DESC, q.blob_id DESC LIMIT `+a.add(f.Limit+1), a.vals...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []IndexFailure
	for rows.Next() {
		it := IndexFailure{Stage: stage}
		var folder, filename string
		if err := rows.Scan(&it.LastAttemptAt, &it.tieID, &it.Blake3, &it.Size, &it.MimeType, &it.Attempts, &it.Error, &it.ErrorClass, &it.Source, &folder, &filename, &it.PathCount); err != nil {
			return nil, 0, err
		}
		it.Path = cafipaths.JoinPath(folder, filename)
		out = append(out, it)
	}
	return out, total, rows.Err()
}

// classificationFailures reads the failed rows of the classification queue.
func (d *DB) classificationFailures(ctx context.Context, sc authz.Scope, f FailureFilter) ([]IndexFailure, int, error) {
	var a sqlArgs
	where := `q.status = 'failed' AND ` + sc.Cond(authz.Browse, a.add, "q.source_id", "q.path")
	if f.Source != "" {
		where += " AND s.code = " + a.add(f.Source)
	}
	var total int
	if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM classify_queue q JOIN sources s ON s.id = q.source_id WHERE `+where, a.vals...).Scan(&total); err != nil {
		return nil, 0, err
	}
	var cursorVals []any
	if f.After != nil {
		cursorVals = []any{f.After.ID, f.After.Path}
	}
	page := f.after(&a, StageClassification, "q.updated_at", []string{"q.source_id", `q.path COLLATE "C"`}, cursorVals)
	rows, err := d.Pool.Query(ctx, `SELECT q.updated_at, q.source_id, s.code, q.path, q.attempts, left(q.last_error, `+a.add(ReadFailureError)+`)
		  FROM classify_queue q JOIN sources s ON s.id = q.source_id WHERE `+where+page+`
		 ORDER BY q.updated_at DESC, q.source_id DESC, q.path COLLATE "C" DESC LIMIT `+a.add(f.Limit+1), a.vals...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []IndexFailure
	for rows.Next() {
		it := IndexFailure{Stage: StageClassification}
		if err := rows.Scan(&it.LastAttemptAt, &it.tieID, &it.Source, &it.Path, &it.Attempts, &it.Error); err != nil {
			return nil, 0, err
		}
		it.tiePath = it.Path
		out = append(out, it)
	}
	return out, total, rows.Err()
}
