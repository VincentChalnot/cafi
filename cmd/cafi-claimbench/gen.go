package main

import (
	"context"
	"flag"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// scale is the size of the synthetic instance. The defaults are those of the
// instance the benchmark was written for: one remote source, 735k blobs, 1.2M
// live paths, ~221k rows waiting in the queue, a third of them reachable only
// through project or dependency folders (never indexable under SkipProjects).
type scale struct {
	Blobs      int
	Paths      int
	Tombstones int
	Folders    int
	Flagged    float64 // share of folders that are a project or a dependency directory
	Pending    int
	Awaiting   int
	Skipped    int
	Staged     int
	Ineligible float64 // share of the pending rows whose every live path is in a flagged folder
	LocalBlobs int     // blobs of an additional local source (half of them pending); 0: no local source
	Seed       float64
}

func (s *scale) flags(fs *flag.FlagSet) {
	fs.IntVar(&s.Blobs, "blobs", 735_000, "blobs of the remote source")
	fs.IntVar(&s.Paths, "paths", 1_200_000, "live file paths of the remote source")
	fs.IntVar(&s.Tombstones, "tombstones", 90_000, "deleted file paths")
	fs.IntVar(&s.Folders, "folders", 130_000, "folders of the remote source")
	fs.Float64Var(&s.Flagged, "flagged", 0.10, "share of the folders that are a project or a dependency directory")
	fs.IntVar(&s.Pending, "pending", 221_000, "queue rows pending")
	fs.IntVar(&s.Awaiting, "awaiting", 2_000, "queue rows awaiting a source")
	fs.IntVar(&s.Skipped, "skipped", 15_000, "queue rows skipped (no processor)")
	fs.IntVar(&s.Staged, "staged", 50, "queue rows staged")
	fs.Float64Var(&s.Ineligible, "ineligible", 0.30, "share of the pending rows that policy keeps out")
	fs.IntVar(&s.LocalBlobs, "local-blobs", 0, "blobs of an additional local source, half of them pending (0: none)")
	fs.Float64Var(&s.Seed, "seed", 0.42, "setseed() of the generator, in [-1, 1]")
}

// generate fills the schema (already migrated) with the synthetic instance. Rows
// are inserted with triggers disabled (the inventory guard checks what the
// generator already guarantees) and the file search index dropped: neither takes
// part in a claim.
func generate(ctx context.Context, pool *pgxpool.Pool, s scale) error {
	start := time.Now()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	exec := func(what, sql string, args ...any) error {
		t := time.Now()
		if _, err := conn.Exec(ctx, sql, args...); err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		fmt.Printf("  %-34s %6.1fs\n", what, time.Since(t).Seconds())
		return nil
	}
	if err := exec("session", `SET session_replication_role = replica`); err != nil {
		return err
	}
	steps := []struct{ what, sql string }{
		{"drop the bm25 index", `DROP INDEX IF EXISTS file_paths_search_idx`},
		{"user and sources", `
			INSERT INTO users (username) VALUES ('bench');
			INSERT INTO sources (user_id, code, strategy, folders_built_at, index_generation, folders_generation, last_seen_at)
			  SELECT id, 'nas', 2, now(), 5, 5, now() FROM users WHERE username = 'bench';`},
		// One row per blob with the dice every later step reads.
		{"dice", `
			CREATE TEMP TABLE dice AS
			SELECT i, random() AS r_queue, random() AS r_elig, random() AS r_size, random() AS r_prio, random() AS r_age, random() AS r_mime
			  FROM generate_series(1, $1::int) i`},
		{"blobs", `
			INSERT INTO blobs (owner_id, blake3, mime_type, size)
			SELECT (SELECT id FROM users WHERE username = 'bench'), md5(i::text) || md5(i::text || 'x'),
			       (ARRAY['application/pdf','text/plain','image/jpeg','application/zip','text/x-go','application/msword','text/html'])[1 + floor(r_mime * 7)::int],
			       CASE WHEN i <= $1::int AND r_elig < $2::float8
			            THEN floor(exp(3 + 6 * r_size))::bigint
			            ELSE floor(exp(4 + 11 * power(r_size, 1.3)))::bigint END
			  FROM dice ORDER BY i`},
		{"folders", `
			INSERT INTO folders (source_id, path, name, parent_id, depth, folder_count, direct_file_count, file_count, direct_size, total_size,
			                     project_role, project_type, project_confidence, dependency_dir)
			SELECT (SELECT id FROM sources WHERE code = 'nas'), 'a' || (k % 500) || '/b' || k, 'b' || k, NULL, 2, 0, 0, 0, 0, 0,
			       CASE WHEN f.flag AND f.kind < 0.35 THEN 'root' WHEN f.flag AND f.kind < 0.65 THEN 'inside' END,
			       CASE WHEN f.flag AND f.kind < 0.35 THEN 'go' END,
			       CASE WHEN f.flag AND f.kind < 0.35 THEN 'high' END,
			       CASE WHEN f.flag AND f.kind >= 0.65 THEN 'node_modules' END
			  FROM (SELECT k, random() < $1::float8 AS flag, random() AS kind FROM generate_series(1, $2::int) k) f`},
		{"folder lookup", `
			CREATE TEMP TABLE fl AS
			SELECT row_number() OVER (PARTITION BY flagged ORDER BY id) AS n, path, flagged
			  FROM (SELECT id, path, (project_role IS NOT NULL OR dependency_dir IS NOT NULL) AS flagged FROM folders) x;
			CREATE INDEX ON fl (flagged, n);
			CREATE TEMP TABLE flt AS SELECT flagged, count(*) AS total FROM fl GROUP BY flagged;
			CREATE FUNCTION pg_temp.pick(flag boolean, k bigint, salt int) RETURNS text LANGUAGE sql STABLE AS $f$
			  SELECT fl.path FROM flt JOIN fl ON fl.flagged = flt.flagged
			   WHERE flt.flagged = flag AND fl.n = 1 + abs(hashtextextended(k::text, salt)) % flt.total $f$;`},
		// Queue rows: pending first (blobs 1..Pending), then awaiting, skipped,
		// staged; the rest is done. Which blobs are ineligible is the dice's call.
		{"queue", `
			INSERT INTO index_queue (blob_id, status, created_at, priority, reason, available_after)
			SELECT i,
			       CASE WHEN i <= $1::int THEN 'pending'
			            WHEN i <= $1::int + $2::int THEN 'awaiting_source'
			            WHEN i <= $1::int + $2::int + $3::int THEN 'skipped'
			            WHEN i <= $1::int + $2::int + $3::int + $4::int THEN 'staged'
			            ELSE 'done' END,
			       now() - make_interval(secs => r_age * 30 * 86400),
			       (ARRAY[10, 20, 50, 100])[1 + least(3, floor(power(r_prio, 0.35) * 4)::int)],
			       CASE WHEN i > $1::int + $2::int AND i <= $1::int + $2::int + $3::int THEN 'no_processor' END,
			       now() - interval '1 hour'
			  FROM dice`},
		// The ineligible blobs are the first share of the pending ones (by dice).
		{"primary paths", `
			INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime)
			SELECT (SELECT id FROM sources WHERE code = 'nas'), pg_temp.pick(d.i <= $1::int AND d.r_elig < $2::float8, d.i, 1),
			       'f' || d.i || '.dat', d.i, 1700000000 + d.i
			  FROM dice d`},
		// An extra path of an ineligible blob stays in a flagged folder; 5% of the
		// extras of the others are in one too (a blob in a project and in a clean folder).
		{"extra paths", `
			INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime)
			SELECT (SELECT id FROM sources WHERE code = 'nas'),
			       pg_temp.pick((e.blob <= $1::int AND d.r_elig < $2::float8) OR e.pick < 0.05, e.k, 2),
			       'c' || e.k || '.dat', e.blob, 1700000000 + e.k
			  FROM (SELECT k, 1 + floor(random() * $3::int)::int AS blob, random() AS pick FROM generate_series(1, $4::int) k) e
			  JOIN dice d ON d.i = e.blob`},
		{"tombstones", `
			INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime, deleted_at)
			SELECT (SELECT id FROM sources WHERE code = 'nas'), pg_temp.pick(false, e.k, 3), 't' || e.k || '.dat', e.blob, 1700000000 + e.k, now() - interval '2 days'
			  FROM (SELECT k, 1 + floor(random() * $1::int)::int AS blob FROM generate_series(1, $2::int) k) e`},
	}
	if err := exec("seed", `SELECT setseed($1)`, s.Seed); err != nil {
		return err
	}
	args := map[string][]any{
		"dice":          {s.Blobs},
		"blobs":         {s.Pending, s.Ineligible},
		"folders":       {s.Flagged, s.Folders},
		"queue":         {s.Pending, s.Awaiting, s.Skipped, s.Staged},
		"primary paths": {s.Pending, s.Ineligible},
		"extra paths":   {s.Pending, s.Ineligible, s.Blobs, s.Paths - s.Blobs},
		"tombstones":    {s.Blobs, s.Tombstones},
	}
	for _, st := range steps {
		if err := exec(st.what, st.sql, args[st.what]...); err != nil {
			return err
		}
	}
	if s.LocalBlobs > 0 {
		if err := generateLocal(ctx, exec, s); err != nil {
			return err
		}
	}
	for _, q := range []string{
		`VACUUM (ANALYZE) blobs`, `VACUUM (ANALYZE) file_paths`, `VACUUM (ANALYZE) folders`, `VACUUM (ANALYZE) index_queue`, `VACUUM (ANALYZE) sources`,
	} {
		if err := exec(q, q); err != nil {
			return err
		}
	}
	var blobs, live, queue, pending, ineligible int
	err = conn.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM blobs), (SELECT count(*) FROM file_paths WHERE deleted_at IS NULL),
		       (SELECT count(*) FROM index_queue), (SELECT count(*) FROM index_queue WHERE status = 'pending'),
		       (SELECT count(*) FROM index_queue q WHERE q.status = 'pending' AND NOT EXISTS (
		          SELECT 1 FROM file_paths fp WHERE fp.blob_id = q.blob_id AND fp.deleted_at IS NULL AND NOT EXISTS (
		            SELECT 1 FROM folders f WHERE f.source_id = fp.source_id AND f.path = fp.folder
		               AND (f.project_role IS NOT NULL OR f.dependency_dir IS NOT NULL))))`).Scan(&blobs, &live, &queue, &pending, &ineligible)
	if err != nil {
		return err
	}
	fmt.Printf("generated in %.0fs: %d blobs, %d live paths, %d queue rows, %d pending, %d of them ineligible\n",
		time.Since(start).Seconds(), blobs, live, queue, pending, ineligible)
	return nil
}

// generateLocal adds a local source whose blobs are distinct from the remote
// ones: a mixed instance, where ClaimLocal has real candidates among the
// remote-only rows it must pass.
func generateLocal(ctx context.Context, exec func(what, sql string, args ...any) error, s scale) error {
	return exec("local source", `
		WITH src AS (
		  INSERT INTO sources (user_id, code, strategy, path, folders_built_at, index_generation, folders_generation, last_seen_at)
		  SELECT id, 'laptop', 1, '/bench/local', now(), 5, 5, now() FROM users WHERE username = 'bench' RETURNING id),
		b AS (
		  INSERT INTO blobs (owner_id, blake3, mime_type, size)
		  SELECT (SELECT id FROM users WHERE username = 'bench'), md5('l' || i::text) || md5('l' || i::text || 'x'), 'text/plain', floor(exp(4 + 9 * random()))::bigint
		    FROM generate_series(1, $1::int) i RETURNING id),
		q AS (
		  INSERT INTO index_queue (blob_id, status, priority, created_at)
		  SELECT id, CASE WHEN id % 2 = 0 THEN 'pending' ELSE 'done' END, 100, now() - make_interval(secs => random() * 86400)
		    FROM b RETURNING blob_id)
		INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime)
		SELECT (SELECT id FROM src), 'l' || (b.id % 200), 'l' || b.id || '.txt', b.id, 1700000000 + b.id FROM b`, s.LocalBlobs)
}
