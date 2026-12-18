package db

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/jackc/pgx/v5"
)

// namesSQL is the hashes of the names of the files directly in the folder
// fp-aliased as f (a folders row): at most 512, sorted, distinct.
const namesSQL = `(SELECT coalesce(array_agg(h ORDER BY h), '{}') FROM (
		SELECT DISTINCT hashtext(fp.filename) AS h FROM file_paths fp
		 WHERE fp.source_id = f.source_id AND fp.folder = f.path AND fp.deleted_at IS NULL
		 ORDER BY h LIMIT 512) names)`

// SnapshotFolder records what a folder looks like now as the baseline of the
// next rescan: it was just classified, or a human decided it.
func (d Queries) SnapshotFolder(ctx context.Context, sourceID int, path string) error {
	_, err := d.Conn.Exec(ctx, `
		INSERT INTO classify_state (source_id, path, direct_sig, direct_names, file_count, total_size)
		SELECT f.source_id, f.path, f.direct_sig, `+namesSQL+`, f.file_count, f.total_size FROM folders f
		 WHERE f.source_id = $1 AND f.path = $2
		ON CONFLICT (source_id, path) DO UPDATE SET direct_sig = EXCLUDED.direct_sig, direct_names = EXCLUDED.direct_names,
		       file_count = EXCLUDED.file_count, total_size = EXCLUDED.total_size, recorded_at = now()`, sourceID, path)
	return err
}

// RescanReport says what a rescan did.
type RescanReport struct {
	// Skipped: the source was never classified, so nothing is queued on its behalf.
	Skipped bool
	// Changed folders: their own files changed, they are new, or a sub-folder vanished.
	Changed int
	// Requeued: the changed folders and their ancestors that are worth a verdict.
	Requeued int
	// Flagged human decisions (content changed a lot).
	Flagged int
	// Baselined folders classified before snapshots existed: taken as they are.
	Baselined    int
	ChangedPaths []string
}

// HumanChange measures how much a folder changed since its snapshot, 0 to 1: the
// biggest of the share of files that came or went (recursively), the share of
// the names directly inside that differ, and the change of size.
func HumanChange(oldCount, newCount, oldSize, newSize int64, oldNames, newNames []int32) float64 {
	ratio := func(a, b int64) float64 {
		return math.Abs(float64(b-a)) / math.Max(float64(max(a, b)), 1)
	}
	change := math.Max(ratio(oldCount, newCount), ratio(oldSize, newSize))
	if len(oldNames) > 0 || len(newNames) > 0 {
		seen := make(map[int32]bool, len(oldNames))
		for _, h := range oldNames {
			seen[h] = true
		}
		inter := 0
		for _, h := range newNames {
			if seen[h] {
				inter++
			}
		}
		union := len(oldNames) + len(newNames) - inter
		change = math.Max(change, 1-float64(inter)/float64(max(union, 1)))
	}
	return change
}

// Rescan finds what changed in the folders of a source since they were
// classified, queues those folders and their ancestors for classification (the
// model is still not asked again for an input it has answered), and flags the
// human decisions whose folder changed by at least humanChange (0 to 1). A source
// that was never classified is left alone.
//
// It runs in a repeatable-read transaction taken before it waits for the
// source's lock, so a rebuild that finished meanwhile can make it fail to
// serialize: it then starts again.
func (d *DB) Rescan(ctx context.Context, sourceID int, humanChange float64) (rep *RescanReport, err error) {
	err = RetryTransient(ctx, func() error {
		rep, err = d.rescan(ctx, sourceID, humanChange)
		return err
	})
	return rep, err
}

func (d *DB) rescan(ctx context.Context, sourceID int, humanChange float64) (*RescanReport, error) {
	rep := &RescanReport{}
	var any bool
	if err := d.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM decisions WHERE source_id = $1)`, sourceID).Scan(&any); err != nil {
		return nil, err
	}
	if !any {
		rep.Skipped = true
		return rep, nil
	}
	tx, err := d.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, advisoryNamespace, sourceID); err != nil {
		return nil, err
	}

	// Folders decided before snapshots existed take their current state as the baseline.
	tag, err := tx.Exec(ctx, `
		INSERT INTO classify_state (source_id, path, direct_sig, direct_names, file_count, total_size)
		SELECT f.source_id, f.path, f.direct_sig, `+namesSQL+`, f.file_count, f.total_size FROM folders f
		 WHERE f.source_id = $1
		   AND EXISTS (SELECT 1 FROM decisions x WHERE x.source_id = f.source_id AND x.node_type = 'folder' AND x.path = f.path)
		   AND NOT EXISTS (SELECT 1 FROM classify_state cs WHERE cs.source_id = f.source_id AND cs.path = f.path)`, sourceID)
	if err != nil {
		return nil, fmt.Errorf("baselining: %w", err)
	}
	rep.Baselined = int(tag.RowsAffected())

	if _, err := tx.Exec(ctx, `
		CREATE TEMP TABLE cafi_changed ON COMMIT DROP AS
		SELECT f.path FROM folders f JOIN classify_state cs ON cs.source_id = f.source_id AND cs.path = f.path
		 WHERE f.source_id = $1 AND cs.direct_sig IS DISTINCT FROM f.direct_sig
		UNION
		SELECT f.path FROM folders f
		 WHERE f.source_id = $1 AND f.file_count > 0 AND (f.project_role IS NULL OR f.project_role = 'root') AND f.dependency_dir IS NULL
		   AND NOT EXISTS (SELECT 1 FROM decisions x WHERE x.source_id = f.source_id AND x.node_type = 'folder' AND x.path = f.path)
		   AND NOT EXISTS (SELECT 1 FROM classify_queue q WHERE q.source_id = f.source_id AND q.path = f.path AND q.status IN ('pending', 'processing'))
		UNION
		SELECT CASE WHEN position('/' in cs.path) = 0 THEN '' ELSE regexp_replace(cs.path, '/[^/]*$', '') END
		  FROM classify_state cs
		 WHERE cs.source_id = $1 AND cs.path <> '' AND NOT EXISTS (SELECT 1 FROM folders f WHERE f.source_id = cs.source_id AND f.path = cs.path)`, sourceID); err != nil {
		return nil, fmt.Errorf("finding changes: %w", err)
	}
	// A parent that vanished too is not a folder any more: keep what exists.
	if _, err := tx.Exec(ctx, `DELETE FROM cafi_changed c WHERE NOT EXISTS (SELECT 1 FROM folders f WHERE f.source_id = $1 AND f.path = c.path)`, sourceID); err != nil {
		return nil, err
	}
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM cafi_changed`).Scan(&rep.Changed); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT path FROM cafi_changed ORDER BY path COLLATE "C" LIMIT 200`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			rows.Close()
			return nil, err
		}
		rep.ChangedPaths = append(rep.ChangedPaths, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// The changed folders and all their ancestors, root included.
	if _, err := tx.Exec(ctx, `
		CREATE TEMP TABLE cafi_scope ON COMMIT DROP AS
		SELECT DISTINCT a.path
		  FROM cafi_changed c,
		       LATERAL (SELECT string_to_array(c.path, '/') AS parts) p,
		       LATERAL generate_series(0, cardinality(p.parts)) AS k,
		       LATERAL (SELECT array_to_string((p.parts)[1:k], '/') AS path) a`); err != nil {
		return nil, fmt.Errorf("finding ancestors: %w", err)
	}

	tag, err = tx.Exec(ctx, `
		INSERT INTO classify_queue (source_id, path, depth)
		SELECT f.source_id, f.path, f.depth FROM folders f JOIN cafi_scope s ON s.path = f.path
		 WHERE f.source_id = $1 AND f.file_count > 0 AND (f.project_role IS NULL OR f.project_role = 'root') AND f.dependency_dir IS NULL
		ON CONFLICT (source_id, path) DO UPDATE SET
		   status = CASE WHEN classify_queue.status = 'processing' THEN classify_queue.status ELSE 'pending' END,
		   attempts = 0, available_after = now(), depth = EXCLUDED.depth, last_error = NULL, updated_at = now()`, sourceID)
	if err != nil {
		return nil, fmt.Errorf("queueing: %w", err)
	}
	rep.Requeued = int(tag.RowsAffected())

	// Human decisions are never touched; the ones whose folder changed a lot are flagged.
	hrows, err := tx.Query(ctx, `
		SELECT f.path, f.file_count, f.total_size, cs.file_count, cs.total_size, cs.direct_names, `+namesSQL+`
		  FROM folders f
		  JOIN cafi_scope s ON s.path = f.path
		  JOIN classify_state cs ON cs.source_id = f.source_id AND cs.path = f.path
		  JOIN current_decisions cd ON cd.source_id = f.source_id AND cd.node_type = 'folder' AND cd.path = f.path AND cd.source = 'human'
		 WHERE f.source_id = $1`, sourceID)
	if err != nil {
		return nil, fmt.Errorf("human decisions: %w", err)
	}
	type flag struct {
		path  string
		ratio float64
	}
	var flags []flag
	for hrows.Next() {
		var path string
		var nc, ns, oc, os int64
		var on, nn []int32
		if err := hrows.Scan(&path, &nc, &ns, &oc, &os, &on, &nn); err != nil {
			hrows.Close()
			return nil, err
		}
		if r := HumanChange(oc, nc, os, ns, on, nn); r >= humanChange {
			flags = append(flags, flag{path, r})
		}
	}
	hrows.Close()
	if err := hrows.Err(); err != nil {
		return nil, err
	}
	for _, f := range flags {
		if _, err := tx.Exec(ctx, `
			INSERT INTO review_flags (source_id, path, reason, change_ratio) VALUES ($1, $2, 'content_changed', $3)
			ON CONFLICT (source_id, path) DO UPDATE SET change_ratio = EXCLUDED.change_ratio, flagged_at = now()`, sourceID, f.path, f.ratio); err != nil {
			return nil, err
		}
	}
	rep.Flagged = len(flags)

	// What disappeared leaves no baseline and no queue row behind.
	if _, err := tx.Exec(ctx, `DELETE FROM classify_state cs WHERE cs.source_id = $1 AND NOT EXISTS (SELECT 1 FROM folders f WHERE f.source_id = cs.source_id AND f.path = cs.path)`, sourceID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM classify_queue q WHERE q.source_id = $1 AND q.status <> 'processing' AND NOT EXISTS (SELECT 1 FROM folders f WHERE f.source_id = q.source_id AND f.path = q.path)`, sourceID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO rescan_log (source_id, changed, requeued, flagged, baselined) VALUES ($1, $2, $3, $4, $5)`,
		sourceID, rep.Changed, rep.Requeued, rep.Flagged, rep.Baselined); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return rep, nil
}

// RecordTidyStale notes, on the latest rescan of a source, how many tidy operations the same
// change made stale.
func (d *DB) RecordTidyStale(ctx context.Context, sourceID, n int) error {
	_, err := d.Pool.Exec(ctx, `UPDATE rescan_log SET tidy_stale = $2 WHERE id = (SELECT max(id) FROM rescan_log WHERE source_id = $1)`, sourceID, n)
	return err
}

// RescanEntry is a line of the rescan log.
type RescanEntry struct {
	At                                   time.Time
	Changed, Requeued, Flagged, Baseline int
}

// LastRescan returns the latest rescan of the sources the scope shows (nil if none).
func (d *DB) LastRescan(ctx context.Context, sc authz.Scope, source string) (*RescanEntry, error) {
	var e RescanEntry
	var a sqlArgs
	err := d.Pool.QueryRow(ctx, `
		SELECT l.at, l.changed, l.requeued, l.flagged, l.baselined FROM rescan_log l JOIN sources s ON s.id = l.source_id
		 WHERE `+sc.SourceCond(authz.Browse, a.add, "s.id")+` AND (`+a.add(source)+` = '' OR s.code = `+a.add(source)+`) ORDER BY l.id DESC LIMIT 1`, a.vals...).
		Scan(&e.At, &e.Changed, &e.Requeued, &e.Flagged, &e.Baseline)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &e, err
}

// HasOpenFlag reports whether a human decision on a folder is flagged: content
// changed a lot after it was taken.
func (d *DB) HasOpenFlag(ctx context.Context, sourceID int, path string) (bool, error) {
	var ok bool
	err := d.Pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM review_flags rf JOIN current_decisions cd
		   ON cd.source_id = rf.source_id AND cd.node_type = 'folder' AND cd.path = rf.path AND cd.source = 'human'
		 WHERE rf.source_id = $1 AND rf.path = $2 AND rf.flagged_at > cd.created_at)`, sourceID, path).Scan(&ok)
	return ok, err
}

// ClassifyPending lists the folders waiting in the classification queue (all
// sources), by path: for tests and diagnostics.
func (d *DB) ClassifyPending(ctx context.Context) ([]string, error) {
	rows, err := d.Pool.Query(ctx, `SELECT path FROM classify_queue WHERE status = 'pending' ORDER BY path COLLATE "C"`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// RescanCount is the number of rescans recorded (all sources).
func (d *DB) RescanCount(ctx context.Context) (int, error) {
	var n int
	err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM rescan_log`).Scan(&n)
	return n, err
}
