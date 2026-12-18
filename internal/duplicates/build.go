package duplicates

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/phash"
)

// DefaultNearThreshold is the largest pHash distance, in bits, at which two
// images are grouped as near duplicates. The fixtures' variants of one picture
// are at most 2 bits apart and different pictures at least 20 (docs/fixtures.md);
// 6 keeps a wide margin on both sides and is what real photo libraries use for
// "same picture, other encoding" (spec 08 §2).
const DefaultNearThreshold = 6

// BuildOptions configure BuildClusters.
type BuildOptions struct {
	OwnerID int // zero builds each owner's index independently
	// NearThreshold is the maximum Hamming distance of linked images (0..15).
	NearThreshold int
	Progress      func(string)
}

// BuildReport holds aggregates only.
type BuildReport struct {
	BuildID        int         `json:"build_id"`
	NearThreshold  int         `json:"near_threshold"`
	Exact          KindStats   `json:"exact"`
	Near           KindStats   `json:"near"`
	Visual         KindStats   `json:"visual"`
	HashedImages   int         `json:"hashed_images"`    // blobs with a usable (non-flat) hash that were compared
	FlatImages     int         `json:"flat_images"`      // blobs left out because their hash is noise
	ChainedNear    int         `json:"chained_near"`     // near clusters with a pair further apart than the threshold
	NearByDistance map[int]int `json:"near_by_distance"` // near clusters by max distance
	Seconds        float64     `json:"seconds"`
}

// KindStats counts the clusters of one kind.
type KindStats struct {
	Clusters         int   `json:"clusters"`
	Members          int   `json:"members"`
	ReclaimableBytes int64 `json:"reclaimable_bytes"`
}

// BuildClusters computes every cluster again (exact, near, visual) from the
// current index and replaces the previous build, in one transaction.
func BuildClusters(ctx context.Context, pool *pgxpool.Pool, opt BuildOptions) (*BuildReport, error) {
	start := time.Now()
	if opt.NearThreshold == 0 {
		opt.NearThreshold = DefaultNearThreshold
	}
	if opt.NearThreshold < 1 || opt.NearThreshold > phash.MaxRadius {
		return nil, fmt.Errorf("near threshold must be in [1, %d]", phash.MaxRadius)
	}
	say := func(f string, a ...any) {
		if opt.Progress != nil {
			opt.Progress(fmt.Sprintf(f, a...))
		}
	}
	rep := &BuildReport{NearThreshold: opt.NearThreshold, NearByDistance: map[int]int{}}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Serialize replacements per owner, in the same order even for two full builds.
	rows, err := tx.Query(ctx, `SELECT id FROM users u WHERE ($1::int = 0 OR id = $1)
		AND EXISTS (SELECT FROM sources s WHERE s.user_id = u.id AND s.retired_at IS NULL)
		ORDER BY id FOR NO KEY UPDATE`, opt.OwnerID)
	if err != nil {
		return nil, err
	}
	owners, err := pgx.CollectRows(rows, pgx.RowTo[int])
	if err != nil {
		return nil, err
	}
	for _, owner := range owners {
		r, err := buildOwner(ctx, tx, owner, opt, say)
		if err != nil {
			return nil, err
		}
		if len(owners) == 1 {
			return r, tx.Commit(ctx)
		}
		rep.HashedImages += r.HashedImages
		rep.FlatImages += r.FlatImages
		rep.ChainedNear += r.ChainedNear
		for distance, n := range r.NearByDistance {
			rep.NearByDistance[distance] += n
		}
		rep.Exact.add(r.Exact)
		rep.Near.add(r.Near)
		rep.Visual.add(r.Visual)
	}
	rep.Seconds = time.Since(start).Seconds()
	return rep, tx.Commit(ctx)
}

func (k *KindStats) add(other KindStats) {
	k.Clusters += other.Clusters
	k.Members += other.Members
	k.ReclaimableBytes += other.ReclaimableBytes
}

func buildOwner(ctx context.Context, tx pgx.Tx, owner int, opt BuildOptions, say func(string, ...any)) (*BuildReport, error) {
	start := time.Now()
	rep := &BuildReport{NearThreshold: opt.NearThreshold, NearByDistance: map[int]int{}}
	if _, err := tx.Exec(ctx, `DELETE FROM duplicate_builds WHERE owner_id = $1`, owner); err != nil {
		return nil, err
	}
	params, _ := json.Marshal(map[string]any{"near_threshold": opt.NearThreshold})
	if err := tx.QueryRow(ctx, `INSERT INTO duplicate_builds (owner_id, params) VALUES ($1, $2) RETURNING id`, owner, params).Scan(&rep.BuildID); err != nil {
		return nil, err
	}
	w := &writer{tx: tx, build: rep.BuildID, owner: owner}

	if err := buildExact(ctx, tx, w, rep); err != nil {
		return nil, fmt.Errorf("exact clusters: %w", err)
	}
	say("exact: %d clusters", rep.Exact.Clusters)
	if err := buildNear(ctx, tx, w, rep, opt.NearThreshold, say); err != nil {
		return nil, fmt.Errorf("near clusters: %w", err)
	}
	say("near: %d clusters", rep.Near.Clusters)
	if err := buildVisual(ctx, tx, w, rep); err != nil {
		return nil, fmt.Errorf("visual clusters: %w", err)
	}
	say("visual: %d clusters", rep.Visual.Clusters)
	if err := w.flush(ctx); err != nil {
		return nil, err
	}

	rep.Seconds = time.Since(start).Seconds()
	stats, _ := json.Marshal(rep)
	if _, err := tx.Exec(ctx, `UPDATE duplicate_builds SET stats = $2 WHERE id = $1`, rep.BuildID, stats); err != nil {
		return nil, err
	}
	return rep, nil
}

// writer inserts clusters and their members.
type writer struct {
	tx      pgx.Tx
	build   int
	owner   int
	members [][]any
}

type memberRow struct {
	blobID     int
	filePathID *int64
	original   bool
	score      *float64
	details    map[string]any
}

func (w *writer) cluster(ctx context.Context, kind string, reclaim int64, maxDist *int, origBlob int, origPath *int64, ms []memberRow) error {
	var id int64
	if err := w.tx.QueryRow(ctx, `
INSERT INTO duplicate_clusters (build_id, kind, member_count, reclaimable_bytes, max_distance, original_blob_id, original_file_path_id)
VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id`, w.build, kind, len(ms), reclaim, maxDist, origBlob, origPath).Scan(&id); err != nil {
		return err
	}
	for _, m := range ms {
		d, _ := json.Marshal(m.details)
		w.members = append(w.members, []any{id, m.blobID, m.filePathID, m.original, m.score, d})
	}
	if len(w.members) >= 20000 {
		return w.flush(ctx)
	}
	return nil
}

func (w *writer) flush(ctx context.Context) error {
	if len(w.members) == 0 {
		return nil
	}
	_, err := w.tx.CopyFrom(ctx, pgx.Identifier{"duplicate_members"},
		[]string{"cluster_id", "blob_id", "file_path_id", "is_original", "score", "details"}, pgx.CopyFromRows(w.members))
	w.members = w.members[:0]
	return err
}

// buildExact: a blob present at several live paths (empty files excluded: every
// empty file is "the same", which is no information).
func buildExact(ctx context.Context, tx pgx.Tx, w *writer, rep *BuildReport) error {
	rows, err := tx.Query(ctx, `
SELECT fp.blob_id, b.size, fp.id, fp.folder, fp.filename, fp.mtime
  FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id
 WHERE b.owner_id = $1 AND fp.deleted_at IS NULL AND b.size > 0
   AND EXISTS (SELECT FROM file_paths other WHERE other.blob_id = fp.blob_id AND other.deleted_at IS NULL AND other.id <> fp.id)
 ORDER BY fp.blob_id, fp.id`, w.owner)
	if err != nil {
		return err
	}
	type group struct {
		blob int
		size int64
		ps   []PathInfo
	}
	var groups []group
	for rows.Next() {
		var blob int
		var size int64
		var p PathInfo
		if err := rows.Scan(&blob, &size, &p.FilePathID, &p.Folder, &p.Filename, &p.Mtime); err != nil {
			rows.Close()
			return err
		}
		if n := len(groups); n == 0 || groups[n-1].blob != blob {
			groups = append(groups, group{blob: blob, size: size})
		}
		g := &groups[len(groups)-1]
		g.ps = append(g.ps, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, g := range groups {
		o := PickOriginalPath(g.ps)
		ms := make([]memberRow, len(g.ps))
		for i, p := range g.ps {
			id := p.FilePathID
			ms[i] = memberRow{blobID: g.blob, filePathID: &id, original: i == o, details: map[string]any{"mtime": p.Mtime}}
		}
		reclaim := int64(len(g.ps)-1) * g.size
		oid := g.ps[o].FilePathID
		if err := w.cluster(ctx, "exact", reclaim, nil, g.blob, &oid, ms); err != nil {
			return err
		}
		rep.Exact.Clusters++
		rep.Exact.Members += len(g.ps)
		rep.Exact.ReclaimableBytes += reclaim
	}
	return nil
}

// blobInfos loads what scoring needs for a set of blobs.
func blobInfos(ctx context.Context, tx pgx.Tx, ids []int) (map[int]Candidate, error) {
	rows, err := tx.Query(ctx, `
SELECT b.id, b.size, coalesce(b.mime_type, ''),
       coalesce(nullif((SELECT max((m.data->>'width')::int) FROM imported_files f JOIN imported_metadata m ON m.imported_file_id = f.id
                         WHERE f.blob_id = b.id AND f.status = 'matched'), 0), p.width, 0),
       coalesce(nullif((SELECT max((m.data->>'height')::int) FROM imported_files f JOIN imported_metadata m ON m.imported_file_id = f.id
                         WHERE f.blob_id = b.id AND f.status = 'matched'), 0), p.height, 0),
       greatest(
         coalesce((SELECT max((SELECT count(*) FROM jsonb_each(m.data) e WHERE e.value NOT IN ('null'::jsonb, '""'::jsonb, '[]'::jsonb)))
                     FROM imported_files f JOIN imported_metadata m ON m.imported_file_id = f.id
                    WHERE f.blob_id = b.id AND f.status = 'matched'), 0),
         (SELECT count(*) FROM blob_metadata bm WHERE bm.blob_id = b.id AND bm.code LIKE 'exif%')),
       coalesce((SELECT min(fp.mtime) FROM file_paths fp WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL), 0)
  FROM blobs b LEFT JOIN blob_phash p ON p.blob_id = b.id
 WHERE b.id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int]Candidate, len(ids))
	for rows.Next() {
		var c Candidate
		if err := rows.Scan(&c.BlobID, &c.Size, &c.Mime, &c.Width, &c.Height, &c.ExifKeys, &c.Mtime); err != nil {
			return nil, err
		}
		out[c.BlobID] = c
	}
	return out, rows.Err()
}

func scoredMembers(scored []Scored) ([]memberRow, int64) {
	ms := make([]memberRow, len(scored))
	var reclaim int64
	for i, s := range scored {
		sc := s.Score
		ms[i] = memberRow{blobID: s.BlobID, original: i == 0, score: &sc, details: map[string]any{
			"resolution": round3(s.Resolution), "size": round3(s.SizeRatio), "exif": round3(s.Exif), "age": round3(s.Age),
			"width": s.Width, "height": s.Height, "bytes": s.Size, "exif_fields": s.ExifKeys, "mtime": s.Mtime,
		}}
		if i > 0 {
			reclaim += s.Size
		}
	}
	return ms, reclaim
}

func round3(f float64) float64 { return float64(int(f*1000+0.5)) / 1000 }

// buildNear: blobs whose pHashes are within the threshold, single linkage.
func buildNear(ctx context.Context, tx pgx.Tx, w *writer, rep *BuildReport, threshold int, say func(string, ...any)) error {
	rows, err := tx.Query(ctx, `
SELECT p.blob_id, p.phash, p.flat FROM blob_phash p JOIN blobs b ON b.id = p.blob_id
 WHERE b.owner_id = $1 AND EXISTS (SELECT 1 FROM file_paths fp WHERE fp.blob_id = p.blob_id AND fp.deleted_at IS NULL)
 ORDER BY p.blob_id`, w.owner)
	if err != nil {
		return err
	}
	var blobs []int
	var hashes []uint64
	for rows.Next() {
		var id int
		var h int64
		var flat bool
		if err := rows.Scan(&id, &h, &flat); err != nil {
			rows.Close()
			return err
		}
		if flat {
			rep.FlatImages++
			continue
		}
		blobs = append(blobs, id)
		hashes = append(hashes, uint64(h))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	rep.HashedImages = len(hashes)
	say("near: comparing %d hashes", len(hashes))
	for _, comp := range phash.Cluster(hashes, threshold) {
		ids := make([]int, len(comp))
		for i, pos := range comp {
			ids[i] = blobs[pos]
		}
		infos, err := blobInfos(ctx, tx, ids)
		if err != nil {
			return err
		}
		cs := make([]Candidate, 0, len(ids))
		for _, id := range ids {
			cs = append(cs, infos[id])
		}
		scored := ScoreCandidates(cs)
		ms, reclaim := scoredMembers(scored)
		maxD := phash.MaxDistance(hashes, comp)
		for i := range ms {
			ms[i].details["distance_to_original"] = distanceTo(hashes, blobs, comp, scored[0].BlobID, scored[i].BlobID)
		}
		if err := w.cluster(ctx, "near", reclaim, &maxD, scored[0].BlobID, nil, ms); err != nil {
			return err
		}
		rep.Near.Clusters++
		rep.Near.Members += len(ms)
		rep.Near.ReclaimableBytes += reclaim
		rep.NearByDistance[maxD]++
		if maxD > threshold {
			rep.ChainedNear++
		}
	}
	return nil
}

func distanceTo(hashes []uint64, blobs, comp []int, a, b int) int {
	var ha, hb uint64
	for _, pos := range comp {
		switch blobs[pos] {
		case a:
			ha = hashes[pos]
		case b:
			hb = hashes[pos]
		}
	}
	return phash.Distance(ha, hb)
}

// buildVisual: the duplicate groups of Immich, as imported (spec 07). Only
// matched records count: the others do not describe a blob of this index.
func buildVisual(ctx context.Context, tx pgx.Tx, w *writer, rep *BuildReport) error {
	rows, err := tx.Query(ctx, `
SELECT f.duplicate_group, f.blob_id
  FROM imported_files f JOIN imports i ON i.id = f.import_id
  JOIN sources s ON s.id = i.source_id JOIN blobs b ON b.id = f.blob_id
 WHERE i.kind = 'immich' AND f.status = 'matched' AND f.duplicate_group IS NOT NULL
   AND s.user_id = $1 AND s.retired_at IS NULL AND b.owner_id = $1
   AND EXISTS (SELECT FROM file_paths fp WHERE fp.blob_id = b.id AND fp.deleted_at IS NULL)
 GROUP BY f.duplicate_group, f.blob_id
 ORDER BY f.duplicate_group, f.blob_id`, w.owner)
	if err != nil {
		return err
	}
	var groups [][]int
	var cur string
	for rows.Next() {
		var g string
		var blob int
		if err := rows.Scan(&g, &blob); err != nil {
			rows.Close()
			return err
		}
		if len(groups) == 0 || g != cur {
			groups = append(groups, nil)
			cur = g
		}
		groups[len(groups)-1] = append(groups[len(groups)-1], blob)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	sort.SliceStable(groups, func(i, j int) bool { return groups[i][0] < groups[j][0] })
	for _, ids := range groups {
		if len(ids) < 2 {
			continue
		}
		infos, err := blobInfos(ctx, tx, ids)
		if err != nil {
			return err
		}
		cs := make([]Candidate, 0, len(ids))
		for _, id := range ids {
			cs = append(cs, infos[id])
		}
		scored := ScoreCandidates(cs)
		ms, reclaim := scoredMembers(scored)
		if err := w.cluster(ctx, "visual", reclaim, nil, scored[0].BlobID, nil, ms); err != nil {
			return err
		}
		rep.Visual.Clusters++
		rep.Visual.Members += len(ms)
		rep.Visual.ReclaimableBytes += reclaim
	}
	return nil
}
