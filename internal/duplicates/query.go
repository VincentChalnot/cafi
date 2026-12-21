package duplicates

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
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
     AND CASE WHEN m.file_path_id IS NOT NULL
              THEN EXISTS (SELECT 1 FROM file_paths fp WHERE fp.id = m.file_path_id AND fp.blob_id = m.blob_id AND fp.deleted_at IS NULL AND ` + pathCond + `)
              ELSE EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = m.blob_id AND fp.deleted_at IS NULL AND ` + pathCond + `) END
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

// storedClusters is scopedClusters for the case where the stored figures of the last build are what the caller
// would compute: it reads agg straight from duplicate_clusters, which an index serves in order. See StoredFiguresHold.
func storedClusters(sc authz.Scope, a *args, kind string) string {
	where := "c.build_id = (SELECT id FROM duplicate_builds WHERE owner_id = " + a.add(sc.UserID) + ")"
	if kind != "" {
		where += " AND c.kind = " + a.add(kind)
	}
	return `WITH agg AS (
  SELECT c.id AS cluster_id, c.kind, c.member_count, c.reclaimable_bytes AS reclaimable, c.max_distance, c.original_blob_id AS original_blob, c.original_file_path_id AS original_path_id
    FROM duplicate_clusters c WHERE ` + where + ` AND c.member_count >= 2
)`
}

// StoredFiguresHold says whether the figures stored with the clusters of the last build are exactly what the visible
// members would give: the caller sees all of their own active sources, and only those, whole, and no source of
// theirs has changed its paths since the build. Then listing needs no pass over the members and their paths
// (D289); otherwise the figures are computed from the live paths, as always.
func (s *Store) StoredFiguresHold(ctx context.Context, sc authz.Scope, source string) (bool, error) {
	if source != "" || !sc.Unrestricted() {
		return false, nil
	}
	full := sc.FullSources(authz.Browse)
	if len(full) != len(sc.Sources(authz.Browse)) {
		return false, nil
	}
	ids := make([]int32, len(full))
	for i, id := range full {
		ids[i] = int32(id)
	}
	var ok bool
	err := s.Pool.QueryRow(ctx, `
SELECT EXISTS (SELECT 1 FROM duplicate_builds b WHERE b.owner_id = $1)
   AND NOT EXISTS (SELECT 1 FROM sources s JOIN duplicate_builds b ON b.owner_id = $1
                    WHERE s.user_id = $1 AND s.retired_at IS NULL AND s.index_changed_at > b.built_at)
   AND coalesce((SELECT array_agg(s.id ORDER BY s.id) FROM sources s WHERE s.user_id = $1 AND s.retired_at IS NULL), '{}'::int[])
     = (SELECT coalesce(array_agg(x ORDER BY x), '{}'::int[]) FROM unnest($2::int[]) x)`, sc.UserID, ids).Scan(&ok)
	return ok, err
}

// decisionJoin is the SQL "LEFT JOIN LATERAL ... dc ON true" that gives each row of the clusters named by alias
// (a column cluster_id) the caller's latest decision on it: id, action, plan_id, decided_at, all NULL when there is
// none. A decision is about the set of BLAKE3s of the cluster's live paths, whoever can see them (the key
// internal/tidy computes: the digest alone for one blob, else the SHA-256 of the sorted digests joined by commas),
// and is shown only when every location it recorded is still visible to the scope, as in tidy.Store.Reviews: the
// latest one is chosen first, so a decision hidden from the credential reads as "none" and never as an older one.
func decisionJoin(sc authz.Scope, a *args, alias string) string {
	user := a.add(sc.UserID)
	return `LEFT JOIN LATERAL (
  SELECT x.id, x.action, x.plan_id, x.decided_at
    FROM (SELECT r.* FROM dedup_reviews r
           WHERE r.decided_by = ` + user + ` AND r.cluster_key = (
             SELECT CASE WHEN count(*) = 1 THEN min(h.blake3)
                         ELSE encode(sha256(convert_to(string_agg(h.blake3, ',' ORDER BY h.blake3 COLLATE "C"), 'UTF8')), 'hex') END
               FROM (SELECT DISTINCT kb.blake3
                       FROM duplicate_members km JOIN blobs kb ON kb.id = km.blob_id
                       JOIN file_paths kp ON kp.blob_id = km.blob_id AND kp.deleted_at IS NULL
                       JOIN sources ks ON ks.id = kp.source_id
                      WHERE km.cluster_id = ` + alias + `.cluster_id AND kb.owner_id = ` + user + ` AND ks.user_id = ` + user + ` AND ks.retired_at IS NULL
                        AND (km.file_path_id IS NULL OR kp.id = km.file_path_id)) h)
           ORDER BY r.id DESC LIMIT 1) x
   WHERE x.action <> 'retract' AND ` + db.DuplicateLocationsVisible(sc, a.add, "x.locations") + `) dc ON true`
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
	// State keeps the clusters the caller has not decided ("unresolved"), has decided ("decided"), or all of
	// them ("all", the default).
	State  string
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
	// Decision is the caller's latest decision on the cluster; null when there is none.
	Decision *Decision `json:"decision"`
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

// originalPathJoin is the SQL join that gives each row of the clusters named `a` the display path of its original, as
// `op.src`, `op.folder`, `op.filename`. Put it where only the rows of a page are left (a lateral lookup on file_paths'
// blob index), under the same authz condition as every other path of a cluster, and under the list's source filter.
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

// Decision is what the caller last decided about a cluster (the tidy package records it).
type Decision struct {
	ReviewID  int64     `json:"review_id"`
	Action    string    `json:"action"`
	PlanID    *int64    `json:"plan_id"`
	DecidedAt time.Time `json:"decided_at"`
}

// Blobby identifies a blob in a response.
type Blobby struct {
	Blake3   string  `json:"blake3"`
	Size     int64   `json:"size"`
	MimeType *string `json:"mime_type"`
}

// clusterColumns are the columns scanClusterRow reads: a cluster of agg (alias a), its original (ob) and its decision (dc).
const clusterColumns = `a.cluster_id, a.kind, a.member_count, a.reclaimable, a.max_distance::int, ob.blake3, ob.size, ob.mime_type,
  dc.id, dc.action, dc.plan_id, dc.decided_at, op.src, op.folder, op.filename`

func scanClusterRow(row pgx.Row, extra ...any) (ClusterRow, error) {
	var r ClusterRow
	var b3 *string
	var size *int64
	var mime *string
	var did *int64
	var action *string
	var plan *int64
	var at *time.Time
	var src, folder, filename *string
	if err := row.Scan(append([]any{&r.ID, &r.Kind, &r.MemberCount, &r.ReclaimableBytes, &r.MaxDistance, &b3, &size, &mime, &did, &action, &plan, &at, &src, &folder, &filename}, extra...)...); err != nil {
		return r, err
	}
	if b3 != nil {
		r.Original = &Blobby{Blake3: *b3, Size: *size, MimeType: mime}
	}
	if did != nil {
		r.Decision = &Decision{ReviewID: *did, Action: *action, PlanID: plan, DecidedAt: *at}
	}
	if src != nil {
		r.OriginalPath = &OriginalPath{Source: *src, Folder: *folder, Filename: *filename}
	}
	return r, nil
}

// Clusters lists the visible clusters and their total.
func (s *Store) Clusters(ctx context.Context, f ClusterFilter) ([]ClusterRow, int, error) {
	order := "a.reclaimable DESC, a.cluster_id"
	if f.Order == "members" {
		order = "a.member_count DESC, a.cluster_id"
	}
	var a args
	stored, err := s.StoredFiguresHold(ctx, f.Scope, f.Source)
	if err != nil {
		return nil, 0, err
	}
	var cte string
	if stored {
		cte = storedClusters(f.Scope, &a, f.Kind)
	} else {
		cte = scopedClusters(f.Scope, &a, f.Source, f.Kind, 0)
	}
	// The clusters of the page, narrowed by the state before paging; the decision shown is joined to the page only.
	page := `SELECT a.* FROM agg a`
	if f.State == "unresolved" || f.State == "decided" {
		// Without a decision of theirs no cluster is decided: the join that finds them is skipped.
		var any bool
		if err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM dedup_reviews WHERE decided_by = $1)`, f.Scope.UserID).Scan(&any); err != nil {
			return nil, 0, err
		}
		switch {
		case f.State == "unresolved" && any:
			page += ` ` + decisionJoin(f.Scope, &a, "a") + ` WHERE dc.id IS NULL`
		case f.State == "decided" && any:
			page += ` ` + decisionJoin(f.Scope, &a, "a") + ` WHERE dc.id IS NOT NULL`
		case f.State == "decided":
			page += ` WHERE false`
		}
	}
	pageArgs := len(a.vals)
	// The total comes with the page (a window count over the narrowed clusters, before the limit): one pass.
	rows, err := s.Pool.Query(ctx, cte+`
SELECT `+clusterColumns+`, a.total
  FROM (SELECT p.*, count(*) OVER () AS total FROM (`+page+`) p ORDER BY `+strings.ReplaceAll(order, "a.", "p.")+` LIMIT `+a.add(f.Limit)+` OFFSET `+a.add(f.Offset)+`) a
  LEFT JOIN blobs ob ON ob.id = a.original_blob
  `+decisionJoin(f.Scope, &a, "a")+`
  `+originalPathJoin(f.Scope, &a, f.Source)+`
 ORDER BY `+order, a.vals...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []ClusterRow{}
	total := 0
	for rows.Next() {
		r, err := scanClusterRow(rows, &total)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if len(out) == 0 && f.Offset > 0 {
		// A page past the end carries no total: count.
		if err := s.Pool.QueryRow(ctx, cte+` SELECT count(*) FROM (`+page+`) p`, a.vals[:pageArgs]...).Scan(&total); err != nil {
			return nil, 0, err
		}
	}
	return out, total, nil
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
SELECT `+clusterColumns+`
  FROM agg a LEFT JOIN blobs ob ON ob.id = a.original_blob
  `+decisionJoin(sc, &a, "a")+`
  `+originalPathJoin(sc, &a, ""), a.vals...)
	if err != nil {
		return nil, err
	}
	var d ClusterDetail
	found := false
	for rows.Next() {
		found = true
		r, err := scanClusterRow(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		d.ClusterRow = r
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
SELECT `+clusterColumns+`
  FROM agg a LEFT JOIN blobs ob ON ob.id = a.original_blob
  `+decisionJoin(sc, &ca, "a")+`
  `+originalPathJoin(sc, &ca, "")+`
 WHERE EXISTS (SELECT 1 FROM vis v WHERE v.cluster_id = a.cluster_id AND v.blob_id = `+ca.add(blobID)+`)
 ORDER BY a.kind, a.cluster_id`, ca.vals...)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		r, err := scanClusterRow(rows)
		if err != nil {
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
