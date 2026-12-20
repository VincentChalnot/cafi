package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/markers"
	"github.com/jackc/pgx/v5"
)

// Folder is a row of folders, with its source code.
type Folder struct {
	ID              int64
	SourceID        int
	SourceCode      string
	Path            string
	Name            string
	ParentID        *int64
	Depth           int
	FolderCount     int
	DirectFileCount int64
	FileCount       int64
	DirectSize      int64
	TotalSize       int64
	MinMtime        *int64
	MaxMtime        *int64
	MimeCounts      map[string]int64
	Markers         []string
	UpdatedAt       time.Time
	// Project detection (nil Project: the folder is not in a project).
	Project *ProjectInfo
	// DependencyDir is the name of the dependency directory (vendor,
	// node_modules…) the folder is or is below; nil elsewhere. Such a folder is
	// never classified and its files are not indexed.
	DependencyDir *string
	// Class is the effective classification (nil: not classified), with the
	// coherence score computed next to it.
	Class *FolderClass
	// FoldersBuiltAt and IndexChangedAt are those of the source: the folder is
	// stale when the index changed after the folders were computed.
	FoldersBuiltAt *time.Time
	IndexChangedAt *time.Time
}

// FolderClass is the effective decision on a folder and its coherence.
type FolderClass struct {
	DecisionID int64
	Kind       string
	Theme      string
	Confidence float64
	Source     string
	// NeedsReview: marked to review, or a human decision whose folder changed a
	// lot since (ReviewReason content_changed).
	NeedsReview  bool
	ReviewReason *string
	DecidedAt    time.Time
	// Score is the coherence score; nil when none was computed.
	Score             *float64
	Candidate         bool
	SameThemeChildren bool
	// Disagreement is candidate_vs_llm or low_vs_block.
	Disagreement *string
}

// ProjectInfo is the project detection result of a folder.
type ProjectInfo struct {
	// Role is root, subproject or inside.
	Role string
	// Type, Category, Confidence and Markers are set on roots and subprojects.
	Type            *string
	Category        *string
	Confidence      *string
	Markers         []string
	RootID          *int64
	SubprojectCount int
	NeedsReview     bool
	// ReviewReason says why a root needs review when it is not the weakness of
	// its markers ("dependency dir without manifest"); nil otherwise.
	ReviewReason *string
}

// Stale reports whether the source changed since its folders were computed.
func (f *Folder) Stale() bool {
	return f.IndexChangedAt != nil && (f.FoldersBuiltAt == nil || f.IndexChangedAt.After(*f.FoldersBuiltAt))
}

// ErrNotFound is returned when a requested row does not exist (or is not
// visible to the user).
var ErrNotFound = errors.New("not found")

// advisoryNamespace namespaces the advisory locks taken by RebuildFolders.
const advisoryNamespace = 0x43414649 // "CAFI"

// DetectionChanged is what RebuildFolders writes in the classification snapshot
// of a folder whose project detection changed: it matches no folder signature, so
// the next rescan sees the folder as changed.
const DetectionChanged = "project-detection-changed"

// RebuildFolders recomputes the folders of one source from file_paths and
// blobs, in one transaction on a consistent snapshot. It is idempotent and
// keeps the ids of folders that still exist, so anything that later refers to
// a folder survives a rebuild. It returns the number of folders.
//
// This is both the maintenance path (run after sync sessions) and the
// backfill path for a database populated before folders existed
// (`cafi-server folders rebuild`).
func (d *DB) RebuildFolders(ctx context.Context, sourceID int) (int, error) {
	return d.RebuildFoldersWithHook(ctx, sourceID, nil)
}

// RebuildFoldersWithHook records a durable post-commit notification until the
// consumer succeeds. A crash between publishing and notifying replays it on startup.
func (d *DB) RebuildFoldersWithHook(ctx context.Context, sourceID int, hook func(context.Context, int) error) (int, error) {
	set := d.markerSet()
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// One rebuild per source at a time.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, advisoryNamespace, sourceID); err != nil {
		return 0, fmt.Errorf("locking source %d: %w", sourceID, err)
	}

	// A repeatable-read transaction updating the same source as a long scan
	// would continually fail serialization at publication. Freeze just the
	// live inputs, reading the generation first: a concurrent mutation can
	// leave this snapshot conservatively stale, never falsely current.
	var generation int64
	if err := tx.QueryRow(ctx, `SELECT index_generation FROM sources WHERE id = $1`, sourceID).Scan(&generation); err != nil {
		return 0, err
	}

	steps := []struct {
		what string
		sql  string
		args []any
	}{
		{"input snapshot", `
			CREATE TEMP TABLE cafi_paths ON COMMIT DROP AS
			SELECT fp.folder, fp.filename, fp.blob_id, fp.mtime, b.size, b.mime_type
			  FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id
			 WHERE fp.source_id = $1 AND fp.deleted_at IS NULL`, []any{sourceID}},
		{"direct statistics", `
			CREATE TEMP TABLE cafi_direct ON COMMIT DROP AS
			SELECT fp.folder, count(*)::bigint AS cnt, coalesce(sum(fp.size), 0)::bigint AS size,
			       min(fp.mtime) AS min_mtime, max(fp.mtime) AS max_mtime,
			       md5(string_agg(fp.filename || ':' || fp.blob_id || ':' || fp.mtime, ',' ORDER BY fp.filename COLLATE "C")) AS sig
			  FROM cafi_paths fp GROUP BY fp.folder`, nil},
		{"direct mime types", `
			CREATE TEMP TABLE cafi_direct_mime ON COMMIT DROP AS
			SELECT folder, coalesce(mime_type, '') AS mime, count(*)::bigint AS cnt
			  FROM cafi_paths GROUP BY folder, coalesce(mime_type, '')`, nil},
		// Every folder with a file below it, with recursive aggregates: each
		// direct row is expanded to all its ancestors (root included).
		{"recursive statistics", `
			CREATE TEMP TABLE cafi_nodes ON COMMIT DROP AS
			SELECT a.path, k AS depth,
			       sum(d.cnt)::bigint AS file_count, sum(d.size)::bigint AS total_size,
			       min(d.min_mtime) AS min_mtime, max(d.max_mtime) AS max_mtime
			  FROM cafi_direct d,
			       LATERAL (SELECT string_to_array(d.folder, '/') AS parts) p,
			       LATERAL generate_series(0, cardinality(p.parts)) AS k,
			       LATERAL (SELECT array_to_string((p.parts)[1:k], '/') AS path) a
			 GROUP BY a.path, k`, nil},
		{"node keys", `ALTER TABLE cafi_nodes ADD PRIMARY KEY (path)`, nil},
		{"node columns", `
			ALTER TABLE cafi_nodes
			  ADD COLUMN name text, ADD COLUMN parent_path text,
			  ADD COLUMN direct_count bigint NOT NULL DEFAULT 0, ADD COLUMN direct_size bigint NOT NULL DEFAULT 0,
			  ADD COLUMN folder_count int NOT NULL DEFAULT 0,
			  ADD COLUMN mime jsonb NOT NULL DEFAULT '{}', ADD COLUMN markers text[] NOT NULL DEFAULT '{}',
			  ADD COLUMN project_role text, ADD COLUMN project_type text, ADD COLUMN project_category text,
			  ADD COLUMN project_confidence text, ADD COLUMN project_markers text[] NOT NULL DEFAULT '{}',
			  ADD COLUMN project_root_path text, ADD COLUMN subproject_count int NOT NULL DEFAULT 0,
			  ADD COLUMN needs_review boolean NOT NULL DEFAULT false, ADD COLUMN direct_sig text,
			  ADD COLUMN project_review_reason text, ADD COLUMN dependency_dir text`, nil},
		{"names", `
			UPDATE cafi_nodes SET
			  name = CASE WHEN depth = 0 THEN '' ELSE (string_to_array(path, '/'))[depth] END,
			  parent_path = CASE WHEN depth = 0 THEN NULL ELSE array_to_string((string_to_array(path, '/'))[1:depth - 1], '/') END`, nil},
		{"direct values", `
			UPDATE cafi_nodes n SET direct_count = d.cnt, direct_size = d.size, direct_sig = d.sig
			  FROM cafi_direct d WHERE d.folder = n.path`, nil},
		{"sub-folder counts", `
			UPDATE cafi_nodes n SET folder_count = c.k
			  FROM (SELECT parent_path, count(*)::int AS k FROM cafi_nodes WHERE depth > 0 GROUP BY parent_path) c
			 WHERE c.parent_path = n.path`, nil},
		{"recursive mime types", `
			UPDATE cafi_nodes n SET mime = m.j
			  FROM (SELECT path, jsonb_object_agg(mime, cnt) AS j
			          FROM (SELECT a.path, dm.mime, sum(dm.cnt)::bigint AS cnt
			                  FROM cafi_direct_mime dm,
			                       LATERAL (SELECT string_to_array(dm.folder, '/') AS parts) p,
			                       LATERAL generate_series(0, cardinality(p.parts)) AS k,
			                       LATERAL (SELECT array_to_string((p.parts)[1:k], '/') AS path) a
			                 GROUP BY a.path, dm.mime) x
			         GROUP BY path) m
			 WHERE m.path = n.path`, nil},
	}
	for _, s := range steps {
		if _, err := tx.Exec(ctx, s.sql, s.args...); err != nil {
			return 0, fmt.Errorf("folders of source %d, %s: %w", sourceID, s.what, err)
		}
	}

	if err := detectFolderProjects(ctx, tx, sourceID, set); err != nil {
		return 0, err
	}

	// A folder whose project detection just changed (a new marker table: roots that
	// are inside a vendor tree now, a folder that became a project) has a different
	// summary and so a different verdict to give: its snapshot no longer matches, and
	// the next rescan queues it with its ancestors, with no new scan.
	if _, err := tx.Exec(ctx, `
		UPDATE classify_state cs SET direct_sig = $2
		  FROM cafi_nodes n JOIN folders f ON f.source_id = $1 AND f.path = n.path
		 WHERE cs.source_id = $1 AND cs.path = n.path
		   AND (f.project_role, f.project_type, f.project_confidence, f.project_markers, f.needs_review, f.project_review_reason, f.dependency_dir)
		       IS DISTINCT FROM
		       (n.project_role, n.project_type, n.project_confidence, n.project_markers, n.needs_review, n.project_review_reason, n.dependency_dir)`,
		sourceID, DetectionChanged); err != nil {
		return 0, fmt.Errorf("finding folders whose project detection changed in source %d: %w", sourceID, err)
	}

	// Stale folders out, then parents before children so parent_id resolves.
	if _, err := tx.Exec(ctx,
		`DELETE FROM folders f WHERE f.source_id = $1 AND NOT EXISTS (SELECT 1 FROM cafi_nodes n WHERE n.path = f.path)`,
		sourceID); err != nil {
		return 0, fmt.Errorf("deleting stale folders of source %d: %w", sourceID, err)
	}
	var maxDepth int
	if err := tx.QueryRow(ctx, `SELECT coalesce(max(depth), -1) FROM cafi_nodes`).Scan(&maxDepth); err != nil {
		return 0, err
	}
	for depth := 0; depth <= maxDepth; depth++ {
		if _, err := tx.Exec(ctx, `
			INSERT INTO folders (source_id, path, name, parent_id, depth, folder_count, direct_file_count, file_count,
			                     direct_size, total_size, min_mtime, max_mtime, mime_counts, markers, updated_at,
			                     project_role, project_type, project_category, project_confidence, project_markers,
			                     project_root_id, subproject_count, needs_review, direct_sig, project_review_reason, dependency_dir)
			SELECT $1, n.path, n.name, p.id, n.depth, n.folder_count, n.direct_count, n.file_count,
			       n.direct_size, n.total_size, n.min_mtime, n.max_mtime, n.mime, n.markers, now(),
			       n.project_role, n.project_type, n.project_category, n.project_confidence, n.project_markers,
			       rt.id, n.subproject_count, n.needs_review, n.direct_sig, n.project_review_reason, n.dependency_dir
			  FROM cafi_nodes n
			  LEFT JOIN folders p ON p.source_id = $1 AND p.path = n.parent_path
			  LEFT JOIN folders rt ON rt.source_id = $1 AND rt.path = n.project_root_path
			 WHERE n.depth = $2
			ON CONFLICT (source_id, path) DO UPDATE SET
			  name = EXCLUDED.name, parent_id = EXCLUDED.parent_id, depth = EXCLUDED.depth,
			  folder_count = EXCLUDED.folder_count, direct_file_count = EXCLUDED.direct_file_count,
			  file_count = EXCLUDED.file_count, direct_size = EXCLUDED.direct_size, total_size = EXCLUDED.total_size,
			  min_mtime = EXCLUDED.min_mtime, max_mtime = EXCLUDED.max_mtime,
			  mime_counts = EXCLUDED.mime_counts, markers = EXCLUDED.markers, updated_at = now(),
			  project_role = EXCLUDED.project_role, project_type = EXCLUDED.project_type,
			  project_category = EXCLUDED.project_category, project_confidence = EXCLUDED.project_confidence,
			  project_markers = EXCLUDED.project_markers, project_root_id = EXCLUDED.project_root_id,
			  subproject_count = EXCLUDED.subproject_count, needs_review = EXCLUDED.needs_review,
			  direct_sig = EXCLUDED.direct_sig, project_review_reason = EXCLUDED.project_review_reason,
			  dependency_dir = EXCLUDED.dependency_dir`,
			sourceID, depth); err != nil {
			return 0, fmt.Errorf("writing folders of source %d at depth %d: %w", sourceID, depth, err)
		}
	}
	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM cafi_nodes`).Scan(&count); err != nil {
		return 0, err
	}
	var notification *time.Time
	if err := tx.QueryRow(ctx, `UPDATE sources SET folders_generation = $3, folders_markers_hash = $2,
		folders_built_at = CASE WHEN index_generation = $3 THEN greatest(clock_timestamp(), index_changed_at)
		                   ELSE least(now(), index_changed_at - interval '1 microsecond') END,
		folders_notify_at = CASE WHEN $4 THEN clock_timestamp() ELSE folders_notify_at END
		WHERE id = $1 RETURNING folders_notify_at`, sourceID, set.Hash(), generation, hook != nil).Scan(&notification); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("committing folders of source %d: %w", sourceID, err)
	}
	if hook != nil {
		if err := hook(ctx, sourceID); err != nil {
			return count, err
		}
		_, err = d.Pool.Exec(ctx, `UPDATE sources SET folders_notify_at = NULL
			WHERE id = $1 AND folders_notify_at = $2`, sourceID, notification)
	}
	return count, err
}

// detectFolderProjects fills cafi_nodes with the markers of each folder and the
// project detection built on them (internal/markers).
func detectFolderProjects(ctx context.Context, tx pgx.Tx, sourceID int, set *markers.Set) error {
	// Files that can matter: a marker or something a rule requires.
	files := map[string][]string{}
	rows, err := tx.Query(ctx, `
		SELECT DISTINCT folder, filename FROM cafi_paths
		 WHERE lower(filename) = ANY($1) OR lower(substring(filename from '\.[^.]*$')) = ANY($2)`,
		set.PrefilterNames(), set.PrefilterExts())
	if err != nil {
		return fmt.Errorf("finding marker files of source %d: %w", sourceID, err)
	}
	for rows.Next() {
		var folder, filename string
		if err := rows.Scan(&folder, &filename); err != nil {
			rows.Close()
			return err
		}
		files[folder] = append(files[folder], filename)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	// The folder tree: directories of a folder are its child folders (a
	// directory holding files only below sub-directories still has a folder).
	subdirs := map[string][]string{}
	var all []string
	nrows, err := tx.Query(ctx, `SELECT path, coalesce(parent_path, ''), name, depth FROM cafi_nodes`)
	if err != nil {
		return err
	}
	for nrows.Next() {
		var path, parent, name string
		var depth int
		if err := nrows.Scan(&path, &parent, &name, &depth); err != nil {
			nrows.Close()
			return err
		}
		all = append(all, path)
		if depth > 0 {
			subdirs[parent] = append(subdirs[parent], name)
		}
	}
	nrows.Close()
	if err := nrows.Err(); err != nil {
		return err
	}

	nodes := make([]markers.Node, 0, len(all))
	keysOf := map[string][]string{}
	for _, p := range all {
		var keys []string
		if !set.SkipPath(p) {
			keys = markers.Keys(set.Evaluate(files[p], subdirs[p]))
		}
		nodes = append(nodes, markers.Node{Path: p, Keys: keys})
		if len(keys) > 0 {
			keysOf[p] = keys
		}
	}
	detections := set.DetectProjects(nodes)
	// What is in a dependency directory is nobody's marker: the keys served to
	// the tree stop at its door, as at a skipped directory.
	for p, det := range detections {
		if det.DependencyDir != "" {
			delete(keysOf, p)
		}
	}

	// One UPDATE for all folders that have something to record.
	var paths, mk, roles, types, cats, confs, pmarkers, roots, reasons, deps []string
	var subs []int32
	var review []bool
	for _, p := range all {
		det, keys := detections[p], keysOf[p]
		if det == nil && len(keys) == 0 {
			continue
		}
		paths = append(paths, p)
		if keys == nil {
			keys = []string{}
		}
		kb, _ := json.Marshal(keys)
		mk = append(mk, string(kb))
		role, typ, cat, conf, root, reason, dep := "", "", "", "", "", "", ""
		pm := []string{}
		var sc int32
		var rv bool
		if det != nil {
			role, root, sc, rv = det.Role, det.RootPath, int32(det.Subprojects), det.NeedsReview
			reason, dep = det.ReviewReason, det.DependencyDir
			if det.Verdict != nil {
				typ, cat, conf, pm = det.Verdict.Type, det.Verdict.Category, det.Verdict.Confidence, det.Verdict.Markers
			}
		}
		pb, _ := json.Marshal(pm)
		roles, types, cats, confs, pmarkers, roots = append(roles, role), append(types, typ), append(cats, cat), append(confs, conf), append(pmarkers, string(pb)), append(roots, root)
		subs, review = append(subs, sc), append(review, rv)
		reasons, deps = append(reasons, reason), append(deps, dep)
	}
	if len(paths) == 0 {
		return nil
	}
	_, err = tx.Exec(ctx, `
		UPDATE cafi_nodes n SET
		  markers = ARRAY(SELECT jsonb_array_elements_text(u.mk::jsonb)),
		  project_role = nullif(u.role, ''), project_type = nullif(u.typ, ''), project_category = nullif(u.cat, ''),
		  project_confidence = nullif(u.conf, ''), project_markers = ARRAY(SELECT jsonb_array_elements_text(u.pm::jsonb)),
		  project_root_path = nullif(u.root, ''), subproject_count = u.subs, needs_review = u.review,
		  project_review_reason = nullif(u.reason, ''), dependency_dir = nullif(u.dep, '')
		  FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::int[], $10::bool[], $11::text[], $12::text[])
		       AS u(path, mk, role, typ, cat, conf, pm, root, subs, review, reason, dep)
		 WHERE n.path = u.path`,
		paths, mk, roles, types, cats, confs, pmarkers, roots, subs, review, reasons, deps)
	return err
}

const folderColumns = `f.id, f.source_id, s.code, f.path, f.name, f.parent_id, f.depth, f.folder_count,
	f.direct_file_count, f.file_count, f.direct_size, f.total_size, f.min_mtime, f.max_mtime,
	f.mime_counts, f.markers, f.updated_at, s.folders_built_at, s.index_changed_at,
	f.project_role, f.project_type, f.project_category, f.project_confidence, f.project_markers, f.project_root_id,
	f.subproject_count, f.needs_review, f.project_review_reason, f.dependency_dir,
	cd.id, cd.kind, cd.theme, cd.confidence, cd.source, cd.needs_review, cd.created_at, cd.review_reason,
	co.score::float8, co.candidate, co.same_theme_children, co.disagreement`

// FolderDecisionLateral joins the effective decision of folder f (source s) as cd: a human decision
// first, else the latest. It reads the decisions index, not the whole view; the staleness sweep of
// tidy plans uses the same one.
const FolderDecisionLateral = `LEFT JOIN LATERAL (
	    SELECT d.id, d.kind, d.theme, d.confidence::float8 AS confidence, d.source, d.created_at,
	           d.needs_review OR rf.reason IS NOT NULL AS needs_review, rf.reason AS review_reason
	      FROM decisions d
	      LEFT JOIN review_flags rf ON rf.source_id = d.source_id AND rf.path = d.path AND d.source = 'human' AND rf.flagged_at > d.created_at
	     WHERE d.source_id = f.source_id AND d.node_type = 'folder' AND d.path = f.path
	       AND NOT EXISTS (SELECT 1 FROM decision_undos u WHERE u.decision_id = d.id)
	     ORDER BY (d.source = 'human') DESC,
	              (s.decision_policy = 'owner_priority' AND d.source = 'human' AND is_source_admin(d.source_id, d.decided_by)) DESC, d.id DESC LIMIT 1) cd ON true`

// FolderDecisionsCTE is the CTE "cur": the effective decision of every folder of the given sources at once, as
// FolderDecisionLateral gives it folder by folder (the same order: a human decision first, the owner's first under
// owner_priority, then the latest; undone ones ignored), with the columns of cd plus source_id and path to join on
// (FolderDecisionsJoin). A query that reads a large share of the folders of a source joins this by hashing
// (a hundred thousand folders: 0.4 s) where a lookup per folder costs seventeen microseconds each (1.7 s, D291);
// a query that reads a few folders keeps the lateral. srcs is the SQL of an int[] of source ids.
func FolderDecisionsCTE(srcs string) string {
	return `cur AS (
	    SELECT DISTINCT ON (d.source_id, d.path) d.source_id, d.path, d.id, d.kind, d.theme, d.confidence::float8 AS confidence, d.source, d.created_at,
	           d.needs_review OR rf.reason IS NOT NULL AS needs_review, rf.reason AS review_reason
	      FROM decisions d JOIN sources ds ON ds.id = d.source_id
	      LEFT JOIN review_flags rf ON rf.source_id = d.source_id AND rf.path = d.path AND d.source = 'human' AND rf.flagged_at > d.created_at
	     WHERE d.node_type = 'folder' AND d.source_id = ANY(` + srcs + `)
	       AND NOT EXISTS (SELECT 1 FROM decision_undos u WHERE u.decision_id = d.id)
	     ORDER BY d.source_id, d.path, (d.source = 'human') DESC,
	              (ds.decision_policy = 'owner_priority' AND d.source = 'human' AND is_source_admin(d.source_id, d.decided_by)) DESC, d.id DESC)`
}

// FolderDecisionsJoin joins the CTE of FolderDecisionsCTE as cd, in place of FolderDecisionLateral.
const FolderDecisionsJoin = `LEFT JOIN cur cd ON cd.source_id = f.source_id AND cd.path = f.path`

// folderFromSet is folderFrom over the CTE of FolderDecisionsCTE.
const folderFromSet = `FROM folders f JOIN sources s ON s.id = f.source_id
	` + FolderDecisionsJoin + `
	LEFT JOIN coherence co ON co.source_id = f.source_id AND co.path = f.path`

// withDecisions is the WITH clause of the queries over folderFromSet: the decisions of the sources the scope shows.
func withDecisions(sc authz.Scope, a *sqlArgs) string {
	ids := make([]int32, 0)
	for _, id := range sc.Sources(authz.Browse) {
		ids = append(ids, int32(id))
	}
	return `WITH ` + FolderDecisionsCTE(a.add(ids)) + ` `
}

// folderFrom is the FROM clause of folderColumns: the folder, its source, its effective
// classification and its coherence row.
const folderFrom = `FROM folders f JOIN sources s ON s.id = f.source_id
	` + FolderDecisionLateral + `
	LEFT JOIN coherence co ON co.source_id = f.source_id AND co.path = f.path`

func scanFolder(row pgx.Row) (*Folder, error) {
	var f Folder
	var pi ProjectInfo
	var role *string
	var dID *int64
	var dKind, dTheme, dSource *string
	var dConf, score *float64
	var dReview, candidate, sameTheme *bool
	var dAt *time.Time
	var disagreement, reviewReason *string
	err := row.Scan(&f.ID, &f.SourceID, &f.SourceCode, &f.Path, &f.Name, &f.ParentID, &f.Depth, &f.FolderCount,
		&f.DirectFileCount, &f.FileCount, &f.DirectSize, &f.TotalSize, &f.MinMtime, &f.MaxMtime,
		&f.MimeCounts, &f.Markers, &f.UpdatedAt, &f.FoldersBuiltAt, &f.IndexChangedAt,
		&role, &pi.Type, &pi.Category, &pi.Confidence, &pi.Markers, &pi.RootID, &pi.SubprojectCount, &pi.NeedsReview, &pi.ReviewReason, &f.DependencyDir,
		&dID, &dKind, &dTheme, &dConf, &dSource, &dReview, &dAt, &reviewReason, &score, &candidate, &sameTheme, &disagreement)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if role != nil {
		pi.Role = *role
		f.Project = &pi
	}
	if dID != nil {
		c := &FolderClass{DecisionID: *dID, Kind: *dKind, Theme: *dTheme, Confidence: *dConf, Source: *dSource, NeedsReview: *dReview, DecidedAt: *dAt, ReviewReason: reviewReason}
		if score != nil {
			c.Score, c.Candidate, c.SameThemeChildren, c.Disagreement = score, *candidate, *sameTheme, disagreement
		}
		f.Class = c
	}
	return &f, nil
}

// SourceFolderState describes whether the folders of a source can be trusted.
type SourceFolderState struct {
	SourceID       int
	Code           string
	FoldersBuiltAt *time.Time
	IndexChangedAt *time.Time
}

// GetSourceFolderState returns the folder bookkeeping of a source the scope
// shows. When two visible sources share a code the caller's own comes first.
func (d *DB) GetSourceFolderState(ctx context.Context, sc authz.Scope, code string) (*SourceFolderState, error) {
	var s SourceFolderState
	var a sqlArgs
	err := d.Pool.QueryRow(ctx,
		`SELECT s.id, s.code, s.folders_built_at, s.index_changed_at
		   FROM sources s WHERE `+sc.SourceCond(authz.Browse, a.add, "s.id")+` AND s.code = `+a.add(code)+`
		  ORDER BY (s.user_id = `+a.add(sc.UserID)+`) DESC, s.id LIMIT 1`, a.vals...).
		Scan(&s.SourceID, &s.Code, &s.FoldersBuiltAt, &s.IndexChangedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &s, nil
}

// SourcesNeedingFolders includes interrupted rebuilds and notifications,
// even if the change removed the source's last file.
func (d *DB) SourcesNeedingFolders(ctx context.Context) ([]int, error) {
	rows, err := d.Pool.Query(ctx,
		`SELECT s.id FROM sources s
		  WHERE s.index_generation <> s.folders_generation OR s.folders_notify_at IS NOT NULL
		     OR ((s.folders_built_at IS NULL OR s.folders_markers_hash IS DISTINCT FROM $1)
		         AND EXISTS (SELECT 1 FROM file_paths fp WHERE fp.source_id = s.id AND fp.deleted_at IS NULL))
		  ORDER BY s.id`, d.markerSet().Hash())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// OwnerSourceIDs returns the ids of the sources of a user by username ("" for every
// user), by id (admin CLI).
func (d *DB) OwnerSourceIDs(ctx context.Context, owner string) ([]int, error) {
	rows, err := d.Pool.Query(ctx, `SELECT s.id FROM sources s JOIN users u ON u.id = s.user_id
		 WHERE s.retired_at IS NULL AND ($1 = '' OR u.username = $1) ORDER BY s.id`, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// scanOneFolder scans one visible folder and takes the hidden subtrees out of its totals.
func (d *DB) scanOneFolder(ctx context.Context, sc authz.Scope, row pgx.Row) (*Folder, error) {
	f, err := scanFolder(row)
	if err != nil {
		return nil, err
	}
	one := []Folder{*f}
	if err := d.adjustFolders(ctx, sc, one); err != nil {
		return nil, err
	}
	return &one[0], nil
}

// GetFolderByID returns a folder the scope shows.
func (d *DB) GetFolderByID(ctx context.Context, sc authz.Scope, id int64) (*Folder, error) {
	var a sqlArgs
	return d.scanOneFolder(ctx, sc, d.Pool.QueryRow(ctx,
		`SELECT `+folderColumns+` `+folderFrom+`
		  WHERE f.id = `+a.add(id)+` AND `+sc.Cond(authz.Browse, a.add, "f.source_id", "f.path"), a.vals...))
}

// GetFolderByPath returns the folder at path (relative, "" for the root) in a
// source the scope shows. When two visible sources share a code the caller's own
// comes first.
func (d *DB) GetFolderByPath(ctx context.Context, sc authz.Scope, sourceCode, path string) (*Folder, error) {
	var a sqlArgs
	return d.scanOneFolder(ctx, sc, d.Pool.QueryRow(ctx,
		`SELECT `+folderColumns+` `+folderFrom+`
		  WHERE s.code = `+a.add(sourceCode)+` AND f.path = `+a.add(path)+` AND `+sc.Cond(authz.Browse, a.add, "f.source_id", "f.path")+`
		  ORDER BY (s.user_id = `+a.add(sc.UserID)+`) DESC, s.id LIMIT 1`, a.vals...))
}

// FolderAncestors returns the folders above f that the scope shows, the topmost
// first: the root of the source when it is visible, otherwise the first folder a
// grant starts at. f itself is not part of it.
func (d *DB) FolderAncestors(ctx context.Context, sc authz.Scope, f *Folder) ([]Folder, error) {
	if f.Depth == 0 {
		return nil, nil
	}
	paths := make([]string, 0, f.Depth)
	paths = append(paths, "")
	for i := 0; i < len(f.Path); i++ {
		if f.Path[i] == '/' {
			paths = append(paths, f.Path[:i])
		}
	}
	var a sqlArgs
	rows, err := d.Pool.Query(ctx,
		`SELECT `+folderColumns+` `+folderFrom+`
		  WHERE f.source_id = `+a.add(f.SourceID)+` AND f.path = ANY(`+a.add(paths)+`) AND `+sc.Cond(authz.Browse, a.add, "f.source_id", "f.path")+`
		  ORDER BY f.depth`, a.vals...)
	if err != nil {
		return nil, err
	}
	return d.collectFolders(ctx, sc, rows)
}

// FolderOrders maps the documented order values to SQL.
var FolderOrders = map[string]string{
	"name":        `f.name COLLATE "C", f.id`,
	"-size":       `f.total_size DESC, f.name COLLATE "C", f.id`,
	"-file_count": `f.file_count DESC, f.name COLLATE "C", f.id`,
	"-mtime":      `f.max_mtime DESC NULLS LAST, f.name COLLATE "C", f.id`,
}

// ListChildFolders returns the direct sub-folders of a folder the scope shows, in
// the given order (a key of FolderOrders), without the hidden ones. When hidden
// subtrees lie below the folder, the figures the order uses are those adjusted
// for them, so the children are fetched, adjusted, sorted and paged here.
func (d *DB) ListChildFolders(ctx context.Context, sc authz.Scope, parent *Folder, order string, limit, offset int) ([]Folder, error) {
	orderSQL, ok := FolderOrders[order]
	if !ok {
		return nil, fmt.Errorf("unknown folder order %q", order)
	}
	holey := false
	for _, h := range sc.Holes(authz.Browse, parent.SourceID) {
		if below(parent.Path, h) {
			holey = true
		}
	}
	var a sqlArgs
	where := `f.parent_id = ` + a.add(parent.ID) + ` AND ` + sc.Cond(authz.Browse, a.add, "f.source_id", "f.path")
	if !holey {
		// The page is chosen among the folders first and only then given its decisions: the lookup is per folder
		// of the page (50), not of the 44 000 children a folder may have (D291).
		rows, err := d.Pool.Query(ctx, `SELECT `+folderColumns+` FROM (SELECT f.* FROM folders f WHERE `+where+` ORDER BY `+orderSQL+` LIMIT `+a.add(limit)+` OFFSET `+a.add(offset)+`) f
		  JOIN sources s ON s.id = f.source_id `+FolderDecisionLateral+`
		  LEFT JOIN coherence co ON co.source_id = f.source_id AND co.path = f.path
		 ORDER BY `+orderSQL, a.vals...)
		if err != nil {
			return nil, err
		}
		return d.collectFolders(ctx, sc, rows)
	}
	rows, err := d.Pool.Query(ctx, `SELECT `+folderColumns+` `+folderFrom+` WHERE `+where, a.vals...)
	if err != nil {
		return nil, err
	}
	all, err := d.collectFolders(ctx, sc, rows)
	if err != nil {
		return nil, err
	}
	sort.SliceStable(all, func(i, j int) bool { return folderLess(order, &all[i], &all[j]) })
	lo := min(offset, len(all))
	return all[lo:min(lo+limit, len(all))], nil
}

// folderLess mirrors FolderOrders on adjusted folders.
func folderLess(order string, x, y *Folder) bool {
	byName := func() bool {
		if x.Name != y.Name {
			return x.Name < y.Name
		}
		return x.ID < y.ID
	}
	switch order {
	case "-size":
		if x.TotalSize != y.TotalSize {
			return x.TotalSize > y.TotalSize
		}
	case "-file_count":
		if x.FileCount != y.FileCount {
			return x.FileCount > y.FileCount
		}
	case "-mtime":
		switch {
		case x.MaxMtime == nil && y.MaxMtime != nil:
			return false
		case x.MaxMtime != nil && y.MaxMtime == nil:
			return true
		case x.MaxMtime != nil && *x.MaxMtime != *y.MaxMtime:
			return *x.MaxMtime > *y.MaxMtime
		}
	}
	return byName()
}

// ListChildFoldersUnscoped is ListChildFolders for the system itself (the
// classification pipeline reads every folder): never call it for a user.
func (d *DB) ListChildFoldersUnscoped(ctx context.Context, parentID int64, order string, limit, offset int) ([]Folder, error) {
	orderSQL, ok := FolderOrders[order]
	if !ok {
		return nil, fmt.Errorf("unknown folder order %q", order)
	}
	rows, err := d.Pool.Query(ctx,
		`SELECT `+folderColumns+` `+folderFrom+`
		  WHERE f.parent_id = $1 ORDER BY `+orderSQL+` LIMIT $2 OFFSET $3`, parentID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Folder
	for rows.Next() {
		f, err := scanFolder(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *f)
	}
	return out, rows.Err()
}

// collectFolders reads the rows of a folder query and adjusts their totals.
func (d *DB) collectFolders(ctx context.Context, sc authz.Scope, rows pgx.Rows) ([]Folder, error) {
	defer rows.Close()
	var out []Folder
	for rows.Next() {
		f, err := scanFolder(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *f)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	return out, d.adjustFolders(ctx, sc, out)
}

// SearchFolders finds folders of the user's sources whose name contains q
// (case-insensitive), biggest first. sourceCode may be empty.
func (d *DB) SearchFolders(ctx context.Context, sc authz.Scope, sourceCode, q string, limit, offset int) ([]Folder, error) {
	var a sqlArgs
	rows, err := d.Pool.Query(ctx,
		`SELECT `+folderColumns+` `+folderFrom+`
		  WHERE `+sc.Cond(authz.Browse, a.add, "f.source_id", "f.path")+` AND (`+a.add(sourceCode)+` = '' OR s.code = `+a.add(sourceCode)+`) AND f.depth > 0
		    AND strpos(lower(f.name), lower(`+a.add(q)+`)) > 0
		  ORDER BY `+visCol(sc, &a, "f", "file_count")+` DESC, f.path COLLATE "C", f.id LIMIT `+a.add(limit)+` OFFSET `+a.add(offset), a.vals...)
	if err != nil {
		return nil, err
	}
	return d.collectFolders(ctx, sc, rows)
}

// FolderFile is a file directly inside a folder.
type FolderFile struct {
	FileID   string
	Filename string
	Blake3   string
	Size     int64
	MimeType *string
	Mtime    int64
}

// FolderFileOrders maps the documented file orders to SQL; every one ends by
// the filename and the row id so that paging is stable.
var FolderFileOrders = map[string]string{
	"name":   `fp.filename COLLATE "C", fp.id`,
	"-size":  `b.size DESC, fp.filename COLLATE "C", fp.id`,
	"-mtime": `fp.mtime DESC, fp.filename COLLATE "C", fp.id`,
}

// FolderFileFilter narrows the files of a folder. The zero value keeps all of them.
type FolderFileFilter struct {
	MimePrefix string // the MIME type starts with it
	Name       string // the filename contains it, case-insensitive
}

// Any reports whether the filter drops anything.
func (f FolderFileFilter) Any() bool { return f.MimePrefix != "" || f.Name != "" }

// folderFilesFrom is the FROM and WHERE of the files directly inside a folder the
// scope shows.
func folderFilesFrom(a *sqlArgs, sc authz.Scope, f *Folder, flt FolderFileFilter) string {
	q := ` FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id
		  WHERE fp.source_id = ` + a.add(f.SourceID) + ` AND fp.folder = ` + a.add(f.Path) + ` AND fp.deleted_at IS NULL
		    AND ` + sc.Cond(authz.Browse, a.add, "fp.source_id", "fp.folder")
	if flt.MimePrefix != "" {
		q += ` AND b.mime_type LIKE ` + a.add(likeEscape(flt.MimePrefix)+"%")
	}
	if flt.Name != "" {
		q += ` AND strpos(lower(fp.filename), lower(` + a.add(flt.Name) + `)) > 0`
	}
	return q
}

// ListFolderFiles returns the files directly inside a folder, in the given
// order (a key of FolderFileOrders), narrowed by the filter.
func (d *DB) ListFolderFiles(ctx context.Context, sc authz.Scope, f *Folder, flt FolderFileFilter, order string, limit, offset int) ([]FolderFile, error) {
	orderSQL, ok := FolderFileOrders[order]
	if !ok {
		return nil, fmt.Errorf("unknown file order %q", order)
	}
	var a sqlArgs
	rows, err := d.Pool.Query(ctx,
		`SELECT fp.version_id::text,fp.filename, b.blake3, b.size, b.mime_type, fp.mtime`+folderFilesFrom(&a, sc, f, flt)+`
		  ORDER BY `+orderSQL+` LIMIT `+a.add(limit)+` OFFSET `+a.add(offset), a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FolderFile
	for rows.Next() {
		var ff FolderFile
		if err := rows.Scan(&ff.FileID, &ff.Filename, &ff.Blake3, &ff.Size, &ff.MimeType, &ff.Mtime); err != nil {
			return nil, err
		}
		out = append(out, ff)
	}
	return out, rows.Err()
}

// CountFolderFiles counts the files ListFolderFiles would return without paging.
func (d *DB) CountFolderFiles(ctx context.Context, sc authz.Scope, f *Folder, flt FolderFileFilter) (int64, error) {
	var a sqlArgs
	var n int64
	err := d.Pool.QueryRow(ctx, `SELECT count(*)`+folderFilesFrom(&a, sc, f, flt), a.vals...).Scan(&n)
	return n, err
}
