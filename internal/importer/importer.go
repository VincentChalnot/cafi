// Package importer attaches data produced by other tools (sist2, Immich) to
// the blobs Cafi has indexed.
//
// Matching rule (plan §3.18, specs/07-importers.md): an external record is
// matched to an indexed file when the source-relative path (after the prefix
// mapping), the size and the mtime are all identical. A file that changed
// after the external tool saw it does not match and inherits nothing. The
// content hash of the external tool is recorded but never used for matching
// (Immich's checksum of an external library is a hash of the path).
//
// An import is a single transaction: it replaces the previous import of the
// same kind, source and label, or leaves everything as it was.
package importer

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/paths"
)

// Kind names the origin of imported data.
const (
	KindSist2  = "sist2"
	KindImmich = "immich"
)

// Statuses of an imported record.
const (
	StatusMatched = "matched"
	StatusStale   = "stale"
	StatusOrphan  = "orphan"
)

// Meta is what a source knows about one file, enough to match it.
type Meta struct {
	ExternalID string
	Path       string // as the external tool knows it
	Size       int64  // -1 when unknown
	Mtime      int64  // Unix seconds
	Mime       string
	HashAlgo   string
	HashValue  string
	// DuplicateGroup identifies a group of duplicates in the external tool.
	DuplicateGroup string
}

// Detail is the data attached to a matched file. Fields may be empty.
type Detail struct {
	ExternalID string
	// Texts maps a kind ("text" or "ocr") to the extracted text.
	Texts map[string]string
	// Metadata is a JSON object; it may contain GPS coordinates and must
	// never be logged.
	Metadata json.RawMessage
	// Embedding is a pgvector text literal ("[0.1,0.2,...]") and its model.
	Embedding      string
	EmbeddingModel string
}

// Source reads an external tool's data.
type Source interface {
	// Kind is KindSist2 or KindImmich.
	Kind() string
	// Version is the version of the tool that produced the data ("" if unknown).
	Version() string
	// Scan calls fn for every file record, in any order. Records of deleted
	// or otherwise invisible files must not be reported.
	Scan(ctx context.Context, fn func(Meta) error) error
	// Details calls fn with the details of the given external ids (some may
	// have none). It is called with matched files only.
	Details(ctx context.Context, ids []string, fn func(Detail) error) error
	// Skipped reports records read but not offered by Scan, per reason
	// (e.g. "deleted"), once Scan has returned.
	Skipped() map[string]int64
}

// Options configure a run.
type Options struct {
	SourceID int
	Label    string
	Maps     []PrefixMap
	// Progress, when set, receives aggregate progress lines (counts only).
	Progress func(string)
}

// Report holds the aggregates of a run. It never contains paths.
type Report struct {
	Kind        string           `json:"kind"`
	ToolVersion string           `json:"tool_version"`
	Read        int64            `json:"read"`         // records offered by the source
	OutsideMap  int64            `json:"outside_map"`  // not under any mapped prefix: not imported
	Imported    int64            `json:"imported"`     // stored in imported_files
	Matched     int64            `json:"matched"`      //
	Stale       int64            `json:"stale"`        //
	Orphan      int64            `json:"orphan"`       //
	Reasons     map[string]int64 `json:"reasons"`      // status/reason -> count
	Skipped     map[string]int64 `json:"skipped"`      // read by the source, not offered
	Texts       map[string]int64 `json:"texts"`        // kind -> files with that text
	TextChars   int64            `json:"text_chars"`   // total characters stored
	Metadata    int64            `json:"metadata"`     // files with metadata
	Embeddings  int64            `json:"embeddings"`   //
	DupGroups   int64            `json:"dup_groups"`   // distinct duplicate groups among matched files
	ByTopLevel  []TopLevel       `json:"by_top_level"` // per first-level folder
	Seconds     float64          `json:"seconds"`
}

// TopLevel is the match rate of one first-level folder of the source.
type TopLevel struct {
	Folder  string `json:"folder"` // "(root)" for files at the source root
	Matched int64  `json:"matched"`
	Stale   int64  `json:"stale"`
	Orphan  int64  `json:"orphan"`
}

const detailChunk = 500

// Run imports the source into the database and returns its report.
func Run(ctx context.Context, pool *pgxpool.Pool, src Source, opt Options) (*Report, error) {
	started := time.Now()
	mapper := NewMapper(opt.Maps)
	say := func(f string, a ...any) {
		if opt.Progress != nil {
			opt.Progress(fmt.Sprintf(f, a...))
		}
	}
	rep := &Report{Kind: src.Kind(), ToolVersion: src.Version(), Reasons: map[string]int64{}, Texts: map[string]int64{}}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	mapsJSON, _ := json.Marshal(mapper.Maps())
	var importID int
	if err := tx.QueryRow(ctx,
		`INSERT INTO imports (kind, source_id, label, tool_version, prefix_map) VALUES ($1,$2,$3,$4,$5) RETURNING id`,
		src.Kind(), opt.SourceID, opt.Label, src.Version(), mapsJSON).Scan(&importID); err != nil {
		return nil, fmt.Errorf("creating import: %w", err)
	}

	// Phase 1: every record, matched later in SQL. Rows are staged with a
	// provisional status and resolved by a single UPDATE.
	cols := []string{"import_id", "external_id", "folder", "filename", "size", "mtime", "mime_type",
		"hash_algo", "hash_value", "duplicate_group", "status", "reason"}
	var batch [][]any
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := tx.CopyFrom(ctx, pgx.Identifier{"imported_files"}, cols, pgx.CopyFromRows(batch))
		batch = batch[:0]
		return err
	}
	err = src.Scan(ctx, func(m Meta) error {
		rep.Read++
		rel, ok := mapper.Map(m.Path)
		if !ok {
			rep.OutsideMap++
			return nil
		}
		folder, filename := paths.SplitPath(rel)
		var size any
		if m.Size >= 0 {
			size = m.Size
		}
		batch = append(batch, []any{importID, m.ExternalID, folder, filename, size, m.Mtime, nullIfEmpty(m.Mime),
			nullIfEmpty(m.HashAlgo), nullIfEmpty(m.HashValue), nullIfEmpty(m.DuplicateGroup), StatusOrphan, "pending"})
		rep.Imported++
		if len(batch) >= 5000 {
			if err := flush(); err != nil {
				return err
			}
			if rep.Imported%100000 < 5000 {
				say("read %d records", rep.Read)
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", src.Kind(), err)
	}
	if err := flush(); err != nil {
		return nil, fmt.Errorf("storing records: %w", err)
	}
	rep.Skipped = src.Skipped()
	say("read %d records (%d outside the prefix mapping)", rep.Read, rep.OutsideMap)

	// Phase 2: match on path, size and mtime.
	if err := match(ctx, tx, importID, opt.SourceID); err != nil {
		return nil, err
	}

	// Phase 3: details of the matched files only.
	if err := attachDetails(ctx, tx, src, importID, rep, say); err != nil {
		return nil, err
	}

	// Phase 4: report, and replace the previous import of the same kind.
	if err := summarize(ctx, tx, importID, rep); err != nil {
		return nil, err
	}
	// Lock even when there is no predecessor. Keep the DELETE in its own
	// statement so READ COMMITTED sees the generation that just published.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext('import:' || $2::text || ':' || $3::text))`,
		opt.SourceID, src.Kind(), opt.Label); err != nil {
		return nil, fmt.Errorf("locking import publication: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM imports WHERE kind=$1 AND source_id=$2 AND label=$3 AND id <> $4`,
		src.Kind(), opt.SourceID, opt.Label, importID); err != nil {
		return nil, fmt.Errorf("replacing the previous import: %w", err)
	}
	rep.Seconds = time.Since(started).Seconds()
	repJSON, _ := json.Marshal(rep)
	if _, err := tx.Exec(ctx, `UPDATE imports SET finished_at = now(), report = $2 WHERE id = $1`, importID, repJSON); err != nil {
		return nil, fmt.Errorf("saving the report: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	return rep, nil
}

// match resolves the status of every staged record against file_paths.
func match(ctx context.Context, tx pgx.Tx, importID, sourceID int) error {
	_, err := tx.Exec(ctx, `
UPDATE imported_files i SET
  status = CASE
    WHEN f.deleted_at IS NOT NULL THEN 'orphan'
    WHEN i.size IS NULL THEN 'stale'
    WHEN i.size = b.size AND i.mtime = f.mtime THEN 'matched'
    ELSE 'stale' END,
  reason = CASE
    WHEN f.deleted_at IS NOT NULL THEN 'deleted'
    WHEN i.size IS NULL THEN 'unknown_size'
    WHEN i.size = b.size AND i.mtime = f.mtime THEN 'same_path_size_mtime'
    WHEN i.size <> b.size AND i.mtime <> f.mtime THEN 'size_and_mtime_changed'
    WHEN i.size <> b.size THEN 'size_changed'
    ELSE 'mtime_changed' END,
  file_path_id = f.id,
  blob_id = CASE WHEN f.deleted_at IS NULL AND i.size = b.size AND i.mtime = f.mtime THEN f.blob_id END
FROM file_paths f JOIN blobs b ON b.id = f.blob_id
WHERE i.import_id = $1 AND f.source_id = $2 AND f.folder = i.folder AND f.filename = i.filename`,
		importID, sourceID)
	if err != nil {
		return fmt.Errorf("matching: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE imported_files SET reason = 'not_indexed' WHERE import_id = $1 AND reason = 'pending'`, importID); err != nil {
		return fmt.Errorf("marking orphans: %w", err)
	}
	return nil
}

func attachDetails(ctx context.Context, tx pgx.Tx, src Source, importID int, rep *Report, say func(string, ...any)) error {
	// Matched files, by keyset on the primary key: the transaction cannot hold
	// a cursor open while it inserts, so each page is read fully first.
	var after, done int64
	for {
		rows, err := tx.Query(ctx,
			`SELECT id, external_id FROM imported_files WHERE import_id=$1 AND status='matched' AND id > $2 ORDER BY id LIMIT $3`,
			importID, after, detailChunk)
		if err != nil {
			return fmt.Errorf("listing matched files: %w", err)
		}
		ids := make(map[string]int64, detailChunk)
		var ext []string
		for rows.Next() {
			var id int64
			var e string
			if err := rows.Scan(&id, &e); err != nil {
				rows.Close()
				return err
			}
			ids[e] = id
			ext = append(ext, e)
			after = id
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(ext) == 0 {
			return nil
		}
		err = src.Details(ctx, ext, func(d Detail) error {
			fid, ok := ids[d.ExternalID]
			if !ok {
				return nil
			}
			for kind, text := range d.Texts {
				if text == "" {
					continue
				}
				if _, err := tx.Exec(ctx,
					`INSERT INTO imported_texts (imported_file_id, kind, content, char_count) VALUES ($1,$2,$3,$4)`,
					fid, kind, text, len([]rune(text))); err != nil {
					return fmt.Errorf("storing text: %w", err)
				}
				rep.Texts[kind]++
				rep.TextChars += int64(len([]rune(text)))
			}
			if len(d.Metadata) > 0 {
				if _, err := tx.Exec(ctx,
					`INSERT INTO imported_metadata (imported_file_id, data) VALUES ($1,$2)`, fid, []byte(d.Metadata)); err != nil {
					return fmt.Errorf("storing metadata: %w", err)
				}
				rep.Metadata++
			}
			if d.Embedding != "" {
				if _, err := tx.Exec(ctx,
					`INSERT INTO immich_clip_embeddings (imported_file_id, model, embedding) VALUES ($1,$2,$3::public.halfvec(512))`,
					fid, d.EmbeddingModel, d.Embedding); err != nil {
					return fmt.Errorf("storing embedding: %w", err)
				}
				rep.Embeddings++
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("reading details from %s: %w", src.Kind(), err)
		}
		done += int64(len(ext))
		if done%20000 < detailChunk {
			say("details of %d matched files", done)
		}
	}
}

func summarize(ctx context.Context, tx pgx.Tx, importID int, rep *Report) error {
	rows, err := tx.Query(ctx, `SELECT status, reason, count(*) FROM imported_files WHERE import_id=$1 GROUP BY 1,2`, importID)
	if err != nil {
		return err
	}
	for rows.Next() {
		var st, reason string
		var n int64
		if err := rows.Scan(&st, &reason, &n); err != nil {
			rows.Close()
			return err
		}
		rep.Reasons[st+"/"+reason] = n
		switch st {
		case StatusMatched:
			rep.Matched += n
		case StatusStale:
			rep.Stale += n
		case StatusOrphan:
			rep.Orphan += n
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx,
		`SELECT count(DISTINCT duplicate_group) FROM imported_files WHERE import_id=$1 AND status='matched'`, importID).Scan(&rep.DupGroups); err != nil {
		return err
	}
	rows, err = tx.Query(ctx, `
SELECT CASE WHEN folder = '' THEN '(root)' ELSE split_part(folder, '/', 1) END AS top,
       count(*) FILTER (WHERE status='matched'), count(*) FILTER (WHERE status='stale'), count(*) FILTER (WHERE status='orphan')
  FROM imported_files WHERE import_id=$1 GROUP BY 1 ORDER BY 2 DESC, 1`, importID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var t TopLevel
		if err := rows.Scan(&t.Folder, &t.Matched, &t.Stale, &t.Orphan); err != nil {
			return err
		}
		rep.ByTopLevel = append(rep.ByTopLevel, t)
	}
	return rows.Err()
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
