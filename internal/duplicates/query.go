package duplicates

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/phash"
)

// ErrNotFound: the cluster or blob does not exist, or is not visible to the user.
var ErrNotFound = errors.New("not found")

// Store reads the clusters of the last build. Every query takes the caller's
// authz.Scope: a cluster is visible when one of its members has a live path the scope
// shows, a member when it has such a path, and every figure of a cluster (member
// count, reclaimable bytes, the original shown) is computed over the visible members
// only, so a hidden copy neither appears nor weighs on what is shown.
type Store struct{ Pool *pgxpool.Pool }

type args struct{ vals []any }

func (a *args) add(v any) string {
	a.vals = append(a.vals, v)
	return fmt.Sprintf("$%d", len(a.vals))
}

// scopedClusters is the SQL prefix "WITH vis AS (...), agg AS (...)": vis are the
// visible members of the clusters of the last build (optionally of one kind, one
// cluster, one source code), agg the clusters they make up with their visible figures.
func scopedClusters(sc authz.Scope, a *args, source, kind string, clusterID int64) string {
	where := "c.build_id = (SELECT id FROM duplicate_builds WHERE owner_id = " + a.add(sc.UserID) + ")"
	if kind != "" {
		where += " AND c.kind = " + a.add(kind)
	}
	if clusterID > 0 {
		where += " AND c.id = " + a.add(clusterID)
	}
	pathCond := sc.Cond(authz.Browse, a.add, "fp.source_id", "fp.folder")
	if source != "" {
		pathCond += " AND fp.source_id IN (SELECT id FROM sources WHERE code = " + a.add(source) + ")"
	}
	return `WITH vis AS (
  SELECT m.id AS mid, m.cluster_id, m.blob_id, m.file_path_id, m.is_original, m.score, c.kind, c.member_count AS stored_count, c.max_distance AS stored_distance, b.size,
         row_number() OVER (PARTITION BY m.cluster_id ORDER BY m.is_original DESC, m.score DESC NULLS LAST, m.id) AS rn
    FROM duplicate_clusters c JOIN duplicate_members m ON m.cluster_id = c.id JOIN blobs b ON b.id = m.blob_id
   WHERE ` + where + `
     AND EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = m.blob_id AND fp.deleted_at IS NULL
                  AND (m.file_path_id IS NULL OR fp.id = m.file_path_id) AND ` + pathCond + `)
), agg AS (
  SELECT v.cluster_id, v.kind, count(*)::int AS member_count,
         CASE WHEN v.kind = 'exact' THEN (count(*) - 1) * max(v.size)
              ELSE coalesce(sum(v.size) FILTER (WHERE v.rn > 1), 0) END::bigint AS reclaimable,
         CASE WHEN count(*) = max(v.stored_count) THEN max(v.stored_distance) END AS max_distance,
         (array_agg(v.blob_id ORDER BY v.rn))[1] AS original_blob,
         (array_agg(v.file_path_id ORDER BY v.rn))[1] AS original_path_id
    FROM vis v GROUP BY v.cluster_id, v.kind
  -- Fewer than two visible members is not a group of duplicates from where the caller
  -- stands: showing it would tell them that a copy exists where they cannot look.
  HAVING count(*) >= 2
)`
}

// Summary is the overview of the clusters visible to a user.
type Summary struct {
	BuiltAt string                 `json:"built_at,omitempty"`
	Params  map[string]any         `json:"params,omitempty"`
	Kinds   map[string]KindSummary `json:"kinds"`
}

// KindSummary counts the visible clusters of one kind.
type KindSummary struct {
	Clusters         int   `json:"clusters"`
	Members          int   `json:"members"`
	ReclaimableBytes int64 `json:"reclaimable_bytes"`
}

// Summary returns the counts per kind (zero-valued kinds included).
func (s *Store) Summary(ctx context.Context, sc authz.Scope, source string) (*Summary, error) {
	out := &Summary{Kinds: map[string]KindSummary{"exact": {}, "near": {}, "visual": {}}}
	var built *string
	var params []byte
	err := s.Pool.QueryRow(ctx, `SELECT to_char(built_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), params FROM duplicate_builds WHERE owner_id = $1`, sc.UserID).Scan(&built, &params)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if built != nil {
		out.BuiltAt = *built
		out.Params = jsonMap(params)
	}
	var a args
	rows, err := s.Pool.Query(ctx, scopedClusters(sc, &a, source, "", 0)+`
SELECT kind, count(*), sum(member_count), sum(reclaimable) FROM agg GROUP BY kind`, a.vals...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		var ks KindSummary
		if err := rows.Scan(&kind, &ks.Clusters, &ks.Members, &ks.ReclaimableBytes); err != nil {
			return nil, err
		}
		out.Kinds[kind] = ks
	}
	return out, rows.Err()
}

// ClusterFilter selects clusters.
type ClusterFilter struct {
	Scope  authz.Scope
	Source string // source code, "" for all
	Kind   string // exact, near, visual, "" for all
	Order  string // "reclaimable" (default), "members"
	Limit  int
	Offset int
}

// ClusterRow is a cluster in a list.
type ClusterRow struct {
	ID               int64   `json:"id"`
	Kind             string  `json:"kind"`
	MemberCount      int     `json:"member_count"`
	ReclaimableBytes int64   `json:"reclaimable_bytes"`
	MaxDistance      *int    `json:"max_distance"`
	Original         *Blobby `json:"original"`
	// OriginalPath is where the likely original is shown from: the first live path of that member
	// the caller's scope shows (oldest mtime), the one a detail lists first. Nil when the original is nil.
	OriginalPath *OriginalPath `json:"original_path"`
}

// OriginalPath names a file for display: its source code, folder and file name.
type OriginalPath struct {
	Source   string `json:"source"`
	Folder   string `json:"folder"`
	Filename string `json:"filename"`
}

// originalPathJoin is the SQL join that gives each row of `agg` the display path of its original, as `op.src`,
// `op.folder`, `op.filename`. It is read only for the rows of a page (a lateral lookup on file_paths' blob index),
// under the same authz condition as every other path of a cluster, and under the list's source filter.
func originalPathJoin(sc authz.Scope, a *args, source string) string {
	cond := sc.Cond(authz.Browse, a.add, "fp.source_id", "fp.folder")
	if source != "" {
		cond += " AND fp.source_id IN (SELECT id FROM sources WHERE code = " + a.add(source) + ")"
	}
	return `LEFT JOIN LATERAL (
  SELECT s.code AS src, fp.folder, fp.filename FROM file_paths fp JOIN sources s ON s.id = fp.source_id
   WHERE fp.blob_id = a.original_blob AND fp.deleted_at IS NULL AND (a.original_path_id IS NULL OR fp.id = a.original_path_id) AND ` + cond + `
   ORDER BY fp.mtime, fp.id LIMIT 1) op ON true`
}

// scanRow reads the columns of a list row: the cluster's figures, its original blob and the original's path.
func scanRow(rows pgx.Rows, r *ClusterRow) error {
	var b3 *string
	var size *int64
	var mime, src, folder, filename *string
	if err := rows.Scan(&r.ID, &r.Kind, &r.MemberCount, &r.ReclaimableBytes, &r.MaxDistance, &b3, &size, &mime, &src, &folder, &filename); err != nil {
		return err
	}
	if b3 != nil {
		r.Original = &Blobby{Blake3: *b3, Size: *size, MimeType: mime}
	}
	if src != nil {
		r.OriginalPath = &OriginalPath{Source: *src, Folder: *folder, Filename: *filename}
	}
	return nil
}

// Blobby identifies a blob in a response.
type Blobby struct {
	Blake3   string  `json:"blake3"`
	Size     int64   `json:"size"`
	MimeType *string `json:"mime_type"`
}

// Clusters lists the visible clusters and their total.
func (s *Store) Clusters(ctx context.Context, f ClusterFilter) ([]ClusterRow, int, error) {
	order := "a.reclaimable DESC, a.cluster_id"
	if f.Order == "members" {
		order = "a.member_count DESC, a.cluster_id"
	}
	var a args
	cte := scopedClusters(f.Scope, &a, f.Source, f.Kind, 0)
	var total int
	if err := s.Pool.QueryRow(ctx, cte+` SELECT count(*) FROM agg`, a.vals...).Scan(&total); err != nil {
		return nil, 0, err
	}
	// The page is cut first and only its rows look up their original's path (not every cluster of the build).
	rows, err := s.Pool.Query(ctx, cte+`, page AS (
  SELECT a.* FROM agg a ORDER BY `+order+` LIMIT `+a.add(f.Limit)+` OFFSET `+a.add(f.Offset)+`
)
SELECT a.cluster_id, a.kind, a.member_count, a.reclaimable, a.max_distance::int, ob.blake3, ob.size, ob.mime_type, op.src, op.folder, op.filename
  FROM page a LEFT JOIN blobs ob ON ob.id = a.original_blob `+originalPathJoin(f.Scope, &a, f.Source)+`
 ORDER BY `+order, a.vals...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []ClusterRow{}
	for rows.Next() {
		var r ClusterRow
		if err := scanRow(rows, &r); err != nil {
			return nil, 0, err
		}
		out = append(out, r)
	}
	return out, total, rows.Err()
}

// Member is one member of a cluster in detail.
type Member struct {
	Blob       Blobby         `json:"blob"`
	Width      *int           `json:"width"`
	Height     *int           `json:"height"`
	IsOriginal bool           `json:"is_original"`
	Score      *float64       `json:"score"`
	Details    map[string]any `json:"details"`
	Paths      []MemberPath   `json:"paths"`
	PathCount  int            `json:"path_count"`
}

// MemberPath is a live path of a member, in a source of the user.
type MemberPath struct {
	Source   string `json:"source"`
	Folder   string `json:"folder"`
	Filename string `json:"filename"`
	Mtime    int64  `json:"mtime"`
}

// ClusterDetail is a cluster with its members, the likely original first.
type ClusterDetail struct {
	ClusterRow
	Members []Member `json:"members"`
}

const maxPathsPerMember = 50

// Cluster returns one cluster of the last build, with the members and paths the
// scope shows.
func (s *Store) Cluster(ctx context.Context, sc authz.Scope, id int64) (*ClusterDetail, error) {
	var a args
	cte := scopedClusters(sc, &a, "", "", id)
	rows, err := s.Pool.Query(ctx, cte+`
SELECT a.cluster_id, a.kind, a.member_count, a.reclaimable, a.max_distance::int, ob.blake3, ob.size, ob.mime_type
  FROM agg a LEFT JOIN blobs ob ON ob.id = a.original_blob`, a.vals...)
	if err != nil {
		return nil, err
	}
	var d ClusterDetail
	found := false
	for rows.Next() {
		found = true
		var b3 *string
		var size *int64
		var mime *string
		if err := rows.Scan(&d.ID, &d.Kind, &d.MemberCount, &d.ReclaimableBytes, &d.MaxDistance, &b3, &size, &mime); err != nil {
			rows.Close()
			return nil, err
		}
		if b3 != nil {
			d.Original = &Blobby{Blake3: *b3, Size: *size, MimeType: mime}
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotFound
	}

	var ma args
	mcte := scopedClusters(sc, &ma, "", "", id)
	mrows, err := s.Pool.Query(ctx, mcte+`
SELECT v.mid, v.blob_id, v.file_path_id, v.is_original, v.score, m.details, b.blake3, b.size, b.mime_type, p.width, p.height
  FROM vis v JOIN duplicate_members m ON m.id = v.mid JOIN blobs b ON b.id = v.blob_id LEFT JOIN blob_phash p ON p.blob_id = v.blob_id
 ORDER BY v.rn`, ma.vals...)
	if err != nil {
		return nil, err
	}
	type memberKey struct {
		blob int
		path *int64
	}
	var keys []memberKey
	for mrows.Next() {
		var m Member
		var mid int64
		var key memberKey
		var details []byte
		if err := mrows.Scan(&mid, &key.blob, &key.path, &m.IsOriginal, &m.Score, &details,
			&m.Blob.Blake3, &m.Blob.Size, &m.Blob.MimeType, &m.Width, &m.Height); err != nil {
			mrows.Close()
			return nil, err
		}
		m.Details = jsonMap(details)
		d.Members = append(d.Members, m)
		keys = append(keys, key)
	}
	mrows.Close()
	if err := mrows.Err(); err != nil {
		return nil, err
	}
	for i, k := range keys {
		var pa args
		q := `SELECT s.code, fp.folder, fp.filename, fp.mtime FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		       WHERE fp.blob_id = ` + pa.add(k.blob) + ` AND fp.deleted_at IS NULL AND ` + sc.Cond(authz.Browse, pa.add, "fp.source_id", "fp.folder")
		if k.path != nil {
			q += ` AND fp.id = ` + pa.add(*k.path)
		}
		prow, err := s.Pool.Query(ctx, q+` ORDER BY fp.mtime, fp.id`, pa.vals...)
		if err != nil {
			return nil, err
		}
		for prow.Next() {
			var p MemberPath
			if err := prow.Scan(&p.Source, &p.Folder, &p.Filename, &p.Mtime); err != nil {
				prow.Close()
				return nil, err
			}
			d.Members[i].PathCount++
			if len(d.Members[i].Paths) < maxPathsPerMember {
				d.Members[i].Paths = append(d.Members[i].Paths, p)
			}
		}
		prow.Close()
		if err := prow.Err(); err != nil {
			return nil, err
		}
	}
	// The first member is the likely original and its first path is the one shown: the list's `original_path`.
	if len(d.Members) > 0 && len(d.Members[0].Paths) > 0 {
		p := d.Members[0].Paths[0]
		d.OriginalPath = &OriginalPath{Source: p.Source, Folder: p.Folder, Filename: p.Filename}
	}
	return &d, nil
}

// Neighbour is an image close to another one in pHash.
type Neighbour struct {
	Blob     Blobby `json:"blob"`
	Distance int    `json:"distance"`
	Width    int    `json:"width"`
	Height   int    `json:"height"`
}

// BlobDuplicates is what is known about the duplicates of one blob.
type BlobDuplicates struct {
	Blake3 string `json:"blake3"`
	// Clusters of the last build that contain the blob.
	Clusters []ClusterRow `json:"clusters"`
	// Near: other images within `threshold` bits, computed now from the
	// bands index (so it includes images hashed since the last build).
	Near          []Neighbour `json:"near"`
	NearThreshold int         `json:"near_threshold"`
	HasHash       bool        `json:"has_hash"`
}

// ForBlob returns the clusters of a blob and its live near neighbours. The blob
// must have a live path the scope shows; clusters and neighbours are those it shows.
func (s *Store) ForBlob(ctx context.Context, sc authz.Scope, blake3 string, threshold, limit int) (*BlobDuplicates, error) {
	var blobID int
	var ba args
	err := s.Pool.QueryRow(ctx, `
SELECT b.id FROM blobs b WHERE b.blake3 = `+ba.add(blake3)+` AND b.owner_id = `+ba.add(sc.UserID)+` AND EXISTS (
  SELECT 1 FROM file_paths fp
   WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL AND `+sc.Cond(authz.Browse, ba.add, "fp.source_id", "fp.folder")+`)`, ba.vals...).Scan(&blobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	out := &BlobDuplicates{Blake3: blake3, Clusters: []ClusterRow{}, Near: []Neighbour{}, NearThreshold: threshold}

	var ca args
	rows, err := s.Pool.Query(ctx, scopedClusters(sc, &ca, "", "", 0)+`
SELECT a.cluster_id, a.kind, a.member_count, a.reclaimable, a.max_distance::int, ob.blake3, ob.size, ob.mime_type, op.src, op.folder, op.filename
  FROM agg a LEFT JOIN blobs ob ON ob.id = a.original_blob `+originalPathJoin(sc, &ca, "")+`
 WHERE EXISTS (SELECT 1 FROM vis v WHERE v.cluster_id = a.cluster_id AND v.blob_id = `+ca.add(blobID)+`)
 ORDER BY a.kind, a.cluster_id`, ca.vals...)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var r ClusterRow
		if err := scanRow(rows, &r); err != nil {
			rows.Close()
			return nil, err
		}
		out.Clusters = append(out.Clusters, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	var h int64
	var flat bool
	err = s.Pool.QueryRow(ctx, `SELECT phash, flat FROM blob_phash WHERE blob_id = $1`, blobID).Scan(&h, &flat)
	if errors.Is(err, pgx.ErrNoRows) || flat {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	out.HasHash = true
	// Any pair within `threshold` bits has, in at least one of the four 16-bit bands, values
	// at most threshold/4 bits apart (spec 08 §3): the candidates are read from the band
	// indexes, then verified on the 64 bits.
	r := threshold / 4
	b0 := phash.BandNeighbours(uint16(uint64(h)>>48), r)
	b1 := phash.BandNeighbours(uint16(uint64(h)>>32), r)
	b2 := phash.BandNeighbours(uint16(uint64(h)>>16), r)
	b3 := phash.BandNeighbours(uint16(uint64(h)), r)
	var na args
	nrows, err := s.Pool.Query(ctx, `
SELECT b.blake3, b.size, b.mime_type, p.width, p.height, bit_count((p.phash # `+na.add(h)+`)::bit(64))::int AS dist
  FROM blob_phash p JOIN blobs b ON b.id = p.blob_id
 WHERE p.blob_id <> `+na.add(blobID)+` AND NOT p.flat AND b.owner_id = `+na.add(sc.UserID)+`
   AND (p.band0 = ANY(`+na.add(b0)+`) OR p.band1 = ANY(`+na.add(b1)+`) OR p.band2 = ANY(`+na.add(b2)+`) OR p.band3 = ANY(`+na.add(b3)+`))
   AND bit_count((p.phash # $1)::bit(64)) <= `+na.add(threshold)+`
   AND EXISTS (SELECT 1 FROM file_paths fp
                WHERE fp.blob_id = p.blob_id AND fp.deleted_at IS NULL AND `+sc.Cond(authz.Browse, na.add, "fp.source_id", "fp.folder")+`)
 ORDER BY dist, b.id LIMIT `+na.add(limit), na.vals...)
	if err != nil {
		return nil, err
	}
	defer nrows.Close()
	for nrows.Next() {
		var n Neighbour
		if err := nrows.Scan(&n.Blob.Blake3, &n.Blob.Size, &n.Blob.MimeType, &n.Width, &n.Height, &n.Distance); err != nil {
			return nil, err
		}
		out.Near = append(out.Near, n)
	}
	return out, nrows.Err()
}

func jsonMap(b []byte) map[string]any {
	m := map[string]any{}
	if len(b) > 0 {
		_ = json.Unmarshal(b, &m)
	}
	return m
}
