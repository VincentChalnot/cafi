package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
	"time"
)

// This file is what the tidy proposer reads (internal/tidy): the folders of some sources with their
// effective verdict, and the validated theme taxonomy. They are the system's reads, not a user's:
// who may see an operation is decided when plans are read (internal/tidy, with the caller's Scope).

// TidyNode is a folder as the proposer sees it.
type TidyNode struct {
	FolderID   int64
	SourceID   int
	SourceCode string
	Path, Name string
	Depth      int
	FileCount  int64
	TotalSize  int64
	MaxMtime   *int64
	DirectSig  string

	ProjectRole, ProjectType, ProjectCategory string
	DependencyDir                             bool

	// The effective decision; DecisionID 0 when the folder has none.
	DecisionID     int64
	Kind, Theme    string
	Confidence     float64
	DecisionSource string
	NeedsReview    bool
	// Disputed: two people decided this folder differently (spec 11 §6.2).
	Disputed bool
}

// TidyNodes lists the folders of the given sources at or under prefix, by source then path.
func (d *DB) TidyNodes(ctx context.Context, sourceIDs []int, prefix string) ([]TidyNode, error) {
	var a sqlArgs
	rows, err := d.Pool.Query(ctx, `
		SELECT f.id, f.source_id, s.code, f.path, f.name, f.depth, f.file_count, f.total_size, f.max_mtime, coalesce(f.direct_sig, ''),
		       coalesce(f.project_role, ''), coalesce(f.project_type, ''), coalesce(f.project_category, ''), f.dependency_dir IS NOT NULL,
		       coalesce(cd.id, 0), coalesce(cd.kind, ''), coalesce(cd.theme, ''), coalesce(cd.confidence, 0), coalesce(cd.source, ''), coalesce(cd.needs_review, false),
		       EXISTS (SELECT 1 FROM decision_conflicts dc WHERE dc.source_id = f.source_id AND dc.node_type = 'folder' AND dc.path = f.path)
		  `+folderFrom+`
		 WHERE f.source_id = ANY(`+a.add(sourceIDs)+`) AND (`+a.add(prefix)+` = '' OR f.path = `+a.add(prefix)+` OR left(f.path, length(`+a.add(prefix)+`) + 1) = `+a.add(prefix)+` || '/')
		 ORDER BY s.code, f.depth, f.path COLLATE "C"`, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TidyNode
	for rows.Next() {
		var n TidyNode
		if err := rows.Scan(&n.FolderID, &n.SourceID, &n.SourceCode, &n.Path, &n.Name, &n.Depth, &n.FileCount, &n.TotalSize, &n.MaxMtime, &n.DirectSig,
			&n.ProjectRole, &n.ProjectType, &n.ProjectCategory, &n.DependencyDir,
			&n.DecisionID, &n.Kind, &n.Theme, &n.Confidence, &n.DecisionSource, &n.NeedsReview, &n.Disputed); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// TidyCategory is the category a normalised theme label belongs to.
type TidyCategory struct {
	Canonical string
	Validated bool
	// Paperless: the files of the folders in this category are candidates for Paperless.
	Paperless bool
}

// TidyTaxonomy maps every normalised theme label that belongs to a category to that category,
// and returns a version of the validated part (it changes when a category is validated, renamed
// or loses or gains a label). The canonical names are also keys of themselves.
func (d Queries) TidyTaxonomy(ctx context.Context) (map[string]TidyCategory, string, error) {
	rows, err := d.Conn.Query(ctx, `
		SELECT l.label, c.canonical, c.status = 'validated', c.paperless
		  FROM theme_labels l JOIN theme_categories c ON c.id = l.category_id
		 ORDER BY c.canonical, l.label`)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	out := map[string]TidyCategory{}
	var lines []string
	for rows.Next() {
		var label string
		var c TidyCategory
		if err := rows.Scan(&label, &c.Canonical, &c.Validated, &c.Paperless); err != nil {
			return nil, "", err
		}
		out[label] = c
		if c.Validated {
			lines = append(lines, c.Canonical+"\x00"+label)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	cats, err := d.Conn.Query(ctx, `SELECT canonical FROM theme_categories WHERE status = 'validated' ORDER BY canonical`)
	if err != nil {
		return nil, "", err
	}
	defer cats.Close()
	for cats.Next() {
		var c string
		if err := cats.Scan(&c); err != nil {
			return nil, "", err
		}
		lines = append(lines, c)
	}
	sort.Strings(lines)
	h := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	return out, hex.EncodeToString(h[:8]), cats.Err()
}

// ImmichFolders lists the distinct folders Immich imported files from in a source: they are
// managed by Immich and never the source nor the target of a tidy operation.
func (d Queries) ImmichFolders(ctx context.Context, sourceID int) ([]string, error) {
	rows, err := d.Conn.Query(ctx, `
		SELECT DISTINCT i.folder FROM imported_files i JOIN imports im ON im.id = i.import_id
		 WHERE im.kind = 'immich' AND im.source_id = $1 ORDER BY 1`, sourceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var f string
		if err := rows.Scan(&f); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// SourceSeen is when each source last spoke to the server.
func (d Queries) SourceSeen(ctx context.Context, sourceIDs []int) (map[int]*time.Time, error) {
	rows, err := d.Conn.Query(ctx, `SELECT id, last_seen_at FROM sources WHERE id = ANY($1)`, sourceIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int]*time.Time{}
	for rows.Next() {
		var id int
		var t *time.Time
		if err := rows.Scan(&id, &t); err != nil {
			return nil, err
		}
		out[id] = t
	}
	return out, rows.Err()
}
