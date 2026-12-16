package duplicates

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/phash"
)

// ErrNotFound: the cluster or blob does not exist, or is not visible to the user.
var ErrNotFound = errors.New("not found")

// Store reads the clusters of the last build. Every query is scoped to the
// sources of one user: a cluster is visible when one of its blobs has a live
// path in one of the user's sources, and only those paths are returned.
type Store struct{ Pool *pgxpool.Pool }

// visible is the SQL condition "cluster $alias is visible to user $1 (and source code $2 when set)".
const visible = `EXISTS (SELECT 1 FROM duplicate_members vm
	JOIN file_paths vfp ON vfp.blob_id = vm.blob_id AND vfp.deleted_at IS NULL AND (vm.file_path_id IS NULL OR vfp.id = vm.file_path_id)
	JOIN sources vs ON vs.id = vfp.source_id
	WHERE vm.cluster_id = c.id AND vs.user_id = $1 AND ($2 = '' OR vs.code = $2))`

const lastBuild = `c.build_id = (SELECT max(id) FROM duplicate_builds)`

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
func (s *Store) Summary(ctx context.Context, userID int, source string) (*Summary, error) {
	out := &Summary{Kinds: map[string]KindSummary{"exact": {}, "near": {}, "visual": {}}}
	var built *string
	var params []byte
	err := s.Pool.QueryRow(ctx, `SELECT to_char(built_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), params FROM duplicate_builds ORDER BY id DESC LIMIT 1`).Scan(&built, &params)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if built != nil {
		out.BuiltAt = *built
		out.Params = jsonMap(params)
	}
	rows, err := s.Pool.Query(ctx, `
SELECT c.kind, count(*), sum(c.member_count), sum(c.reclaimable_bytes)
  FROM duplicate_clusters c WHERE `+lastBuild+` AND `+visible+` GROUP BY c.kind`, userID, source)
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
	UserID int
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
}

// Blobby identifies a blob in a response.
type Blobby struct {
	Blake3   string  `json:"blake3"`
	Size     int64   `json:"size"`
	MimeType *string `json:"mime_type"`
}

// Clusters lists the visible clusters and their total.
func (s *Store) Clusters(ctx context.Context, f ClusterFilter) ([]ClusterRow, int, error) {
	order := "c.reclaimable_bytes DESC, c.id"
	if f.Order == "members" {
		order = "c.member_count DESC, c.id"
	}
	where := lastBuild + ` AND ($3 = '' OR c.kind = $3) AND ` + visible
	var total int
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM duplicate_clusters c WHERE `+where, f.UserID, f.Source, f.Kind).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := s.Pool.Query(ctx, `
SELECT c.id, c.kind, c.member_count, c.reclaimable_bytes, c.max_distance::int, ob.blake3, ob.size, ob.mime_type
  FROM duplicate_clusters c LEFT JOIN blobs ob ON ob.id = c.original_blob_id
 WHERE `+where+` ORDER BY `+order+` LIMIT $4 OFFSET $5`, f.UserID, f.Source, f.Kind, f.Limit, f.Offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []ClusterRow{}
	for rows.Next() {
		var r ClusterRow
		var b3 *string
		var size *int64
		var mime *string
		if err := rows.Scan(&r.ID, &r.Kind, &r.MemberCount, &r.ReclaimableBytes, &r.MaxDistance, &b3, &size, &mime); err != nil {
			return nil, 0, err
		}
		if b3 != nil {
			r.Original = &Blobby{Blake3: *b3, Size: *size, MimeType: mime}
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

// Cluster returns one cluster of the last build.
func (s *Store) Cluster(ctx context.Context, userID int, id int64) (*ClusterDetail, error) {
	rows, err := s.Pool.Query(ctx, `
SELECT c.id, c.kind, c.member_count, c.reclaimable_bytes, c.max_distance::int, ob.blake3, ob.size, ob.mime_type
  FROM duplicate_clusters c LEFT JOIN blobs ob ON ob.id = c.original_blob_id
 WHERE c.id = $3 AND `+lastBuild+` AND `+visible, userID, "", id)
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

	mrows, err := s.Pool.Query(ctx, `
SELECT m.id, m.blob_id, m.file_path_id, m.is_original, m.score, m.details, b.blake3, b.size, b.mime_type, p.width, p.height
  FROM duplicate_members m JOIN blobs b ON b.id = m.blob_id LEFT JOIN blob_phash p ON p.blob_id = m.blob_id
 WHERE m.cluster_id = $1 ORDER BY m.is_original DESC, m.score DESC NULLS LAST, m.id`, id)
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
		q := `SELECT s.code, fp.folder, fp.filename, fp.mtime FROM file_paths fp JOIN sources s ON s.id = fp.source_id
		       WHERE fp.blob_id = $1 AND fp.deleted_at IS NULL AND s.user_id = $2`
		args := []any{k.blob, userID}
		if k.path != nil {
			q += ` AND fp.id = $3`
			args = append(args, *k.path)
		}
		prow, err := s.Pool.Query(ctx, q+` ORDER BY fp.mtime, fp.id`, args...)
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
// must have a live path in one of the user's sources.
func (s *Store) ForBlob(ctx context.Context, userID int, blake3 string, threshold, limit int) (*BlobDuplicates, error) {
	var blobID int
	err := s.Pool.QueryRow(ctx, `
SELECT b.id FROM blobs b WHERE b.blake3 = $1 AND EXISTS (
  SELECT 1 FROM file_paths fp JOIN sources s ON s.id = fp.source_id
   WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL AND s.user_id = $2)`, blake3, userID).Scan(&blobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	out := &BlobDuplicates{Blake3: blake3, Clusters: []ClusterRow{}, Near: []Neighbour{}, NearThreshold: threshold}

	rows, err := s.Pool.Query(ctx, `
SELECT c.id, c.kind, c.member_count, c.reclaimable_bytes, c.max_distance::int, ob.blake3, ob.size, ob.mime_type
  FROM duplicate_clusters c LEFT JOIN blobs ob ON ob.id = c.original_blob_id
 WHERE `+lastBuild+` AND `+visible+` AND EXISTS (SELECT 1 FROM duplicate_members m WHERE m.cluster_id = c.id AND m.blob_id = $3)
 ORDER BY c.kind, c.id`, userID, "", blobID)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var r ClusterRow
		var b3 *string
		var size *int64
		var mime *string
		if err := rows.Scan(&r.ID, &r.Kind, &r.MemberCount, &r.ReclaimableBytes, &r.MaxDistance, &b3, &size, &mime); err != nil {
			rows.Close()
			return nil, err
		}
		if b3 != nil {
			r.Original = &Blobby{Blake3: *b3, Size: *size, MimeType: mime}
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
	nrows, err := s.Pool.Query(ctx, `
SELECT b.blake3, b.size, b.mime_type, p.width, p.height, bit_count((p.phash # $2)::bit(64))::int AS dist
  FROM blob_phash p JOIN blobs b ON b.id = p.blob_id
 WHERE p.blob_id <> $1 AND NOT p.flat
   AND (p.band0 = ANY($3) OR p.band1 = ANY($4) OR p.band2 = ANY($5) OR p.band3 = ANY($6))
   AND bit_count((p.phash # $2)::bit(64)) <= $7
   AND EXISTS (SELECT 1 FROM file_paths fp JOIN sources s ON s.id = fp.source_id
                WHERE fp.blob_id = p.blob_id AND fp.deleted_at IS NULL AND s.user_id = $8)
 ORDER BY dist, b.id LIMIT $9`, blobID, h, b0, b1, b2, b3, threshold, userID, limit)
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
