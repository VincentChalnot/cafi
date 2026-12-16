package duplicates_test

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/zeebo/blake3"

	"github.com/VincentChalnot/cafi/internal/duplicates"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/importer"
	"github.com/VincentChalnot/cafi/internal/importer/importertest"
)

// fixtureWorld indexes the fixtures (as a scan would: excluded files left out)
// and hashes the pictures from the files on disk.
type fixtureWorld struct {
	*importertest.World
	root  string
	m     *fixtures.Manifest
	blobs map[string]int // path -> blob id
}

func newFixtureWorld(t *testing.T) *fixtureWorld {
	t.Helper()
	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	w := importertest.New(t)
	fw := &fixtureWorld{World: w, root: root, m: m, blobs: map[string]int{}}
	for _, f := range m.Files {
		if f.Excluded {
			continue
		}
		fw.blobs[f.Path] = w.IndexMime(f.Path, f.Blake3, f.MimeSniffed, f.Size, f.Mtime)
	}
	return fw
}

func (fw *fixtureWorld) hash(t *testing.T) *duplicates.PHashReport {
	t.Helper()
	rep, err := duplicates.ComputePHashes(context.Background(), fw.Pool,
		&duplicates.LocalFiles{Pool: fw.Pool, Roots: map[string]string{"home": fw.root}}, duplicates.PHashOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

func (fw *fixtureWorld) build(t *testing.T) *duplicates.BuildReport {
	t.Helper()
	rep, err := duplicates.BuildClusters(context.Background(), fw.Pool, duplicates.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

// clusterBlobs returns, per cluster of a kind, the sorted blob ids of its members.
func (fw *fixtureWorld) clusterBlobs(t *testing.T, kind string) [][]int {
	t.Helper()
	rows, err := fw.Pool.Query(context.Background(), `
SELECT c.id, m.blob_id FROM duplicate_clusters c JOIN duplicate_members m ON m.cluster_id = c.id
 WHERE c.kind = $1 ORDER BY c.id, m.blob_id`, kind)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out [][]int
	var cur int64 = -1
	for rows.Next() {
		var id int64
		var blob int
		if err := rows.Scan(&id, &blob); err != nil {
			t.Fatal(err)
		}
		if id != cur {
			out = append(out, nil)
			cur = id
		}
		out[len(out)-1] = append(out[len(out)-1], blob)
	}
	sort.Slice(out, func(i, j int) bool { return out[i][0] < out[j][0] })
	return out
}

func sameSets(a, b [][]int) bool {
	key := func(x [][]int) []string {
		var ks []string
		for _, g := range x {
			g = append([]int(nil), g...)
			sort.Ints(g)
			ks = append(ks, fmt.Sprint(g))
		}
		sort.Strings(ks)
		return ks
	}
	return fmt.Sprint(key(a)) == fmt.Sprint(key(b))
}

// Acceptance: every variant of a fixture picture lands in the cluster of its
// picture, and no cluster holds two different pictures.
func TestFixtureVariantsGroupedWithoutFalseGroups(t *testing.T) {
	fw := newFixtureWorld(t)
	rep := fw.hash(t)
	if rep.Hashed < 25 || rep.Unavailable != 0 || rep.Changed != 0 || rep.Transient != 0 {
		t.Fatalf("pHash report: %+v", rep)
	}
	build := fw.build(t)

	// Expected near clusters: the blobs of each picture (ImageID), when it has several.
	byImage := map[string]map[int]bool{}
	for _, f := range fw.m.Files {
		if f.Excluded || f.ImageID == "" || f.MisleadingExtension {
			continue
		}
		if byImage[f.ImageID] == nil {
			byImage[f.ImageID] = map[int]bool{}
		}
		byImage[f.ImageID][fw.blobs[f.Path]] = true
	}
	var want [][]int
	for _, set := range byImage {
		if len(set) > 1 {
			var g []int
			for b := range set {
				g = append(g, b)
			}
			want = append(want, g)
		}
	}
	got := fw.clusterBlobs(t, "near")
	if !sameSets(got, want) {
		t.Errorf("near clusters differ from the pictures of the manifest:\n got %v\nwant %v", got, want)
	}
	if build.ChainedNear != 0 {
		t.Errorf("%d near clusters are chained beyond the threshold", build.ChainedNear)
	}

	// Exact clusters: the files of equal content (empty files excluded).
	byHash := map[string][]string{}
	for _, f := range fw.m.Files {
		if !f.Excluded && f.Size > 0 {
			byHash[f.Blake3] = append(byHash[f.Blake3], f.Path)
		}
	}
	var wantExact [][]int
	for _, ps := range byHash {
		if len(ps) > 1 {
			wantExact = append(wantExact, []int{fw.blobs[ps[0]]})
		}
	}
	if gotExact := fw.clusterBlobs(t, "exact"); !sameSets(distinctBlobs(gotExact), wantExact) {
		t.Errorf("exact clusters: got %v, want %v", gotExact, wantExact)
	}
	// An exact cluster lists the file paths, and one is the original.
	var members, originals int
	if err := fw.Pool.QueryRow(context.Background(), `
SELECT count(*), count(*) FILTER (WHERE is_original) FROM duplicate_members m JOIN duplicate_clusters c ON c.id = m.cluster_id
 WHERE c.kind = 'exact' AND m.file_path_id IS NOT NULL`).Scan(&members, &originals); err != nil {
		t.Fatal(err)
	}
	if members == 0 || originals != build.Exact.Clusters {
		t.Errorf("exact members %d, originals %d, clusters %d", members, originals, build.Exact.Clusters)
	}

	// The likely original of a near cluster has the most pixels.
	for _, g := range got {
		var orig, maxPix int
		_ = fw.Pool.QueryRow(context.Background(), `
SELECT (SELECT m.blob_id FROM duplicate_members m WHERE m.cluster_id = c.id AND m.is_original),
       (SELECT max(p.width * p.height) FROM duplicate_members m JOIN blob_phash p ON p.blob_id = m.blob_id WHERE m.cluster_id = c.id)
  FROM duplicate_clusters c JOIN duplicate_members m0 ON m0.cluster_id = c.id AND m0.blob_id = $1 WHERE c.kind = 'near'`, g[0]).Scan(&orig, &maxPix)
		var pix int
		_ = fw.Pool.QueryRow(context.Background(), `SELECT width * height FROM blob_phash WHERE blob_id = $1`, orig).Scan(&pix)
		if orig == 0 || pix != maxPix {
			t.Errorf("cluster of blob %d: original %d has %d pixels, the largest has %d", g[0], orig, pix, maxPix)
		}
	}
}

func distinctBlobs(clusters [][]int) [][]int {
	var out [][]int
	for _, c := range clusters {
		seen := map[int]bool{}
		var g []int
		for _, b := range c {
			if !seen[b] {
				seen[b] = true
				g = append(g, b)
			}
		}
		out = append(out, g)
	}
	return out
}

// Rebuilding replaces the previous build.
func TestRebuildReplaces(t *testing.T) {
	fw := newFixtureWorld(t)
	fw.hash(t)
	a := fw.build(t)
	b := fw.build(t)
	if a.BuildID == b.BuildID {
		t.Fatal("same build id")
	}
	var builds, clusters int
	if err := fw.Pool.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM duplicate_builds), (SELECT count(*) FROM duplicate_clusters)`).Scan(&builds, &clusters); err != nil {
		t.Fatal(err)
	}
	if builds != 1 || clusters != b.Exact.Clusters+b.Near.Clusters+b.Visual.Clusters {
		t.Errorf("builds %d, clusters %d, report %+v", builds, clusters, b)
	}
}

// A second hash run finds nothing to do; files that failed to decode are remembered, not retried.
func TestHashRunsAreIncremental(t *testing.T) {
	fw := newFixtureWorld(t)
	first := fw.hash(t)
	second := fw.hash(t)
	if second.Candidates != 0 || second.Hashed != 0 {
		t.Errorf("second run: %+v (first %+v)", second, first)
	}
}

func encodeJPEG(t *testing.T, img image.Image) []byte {
	var b bytes.Buffer
	if err := jpeg.Encode(&b, img, &jpeg.Options{Quality: 90}); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func encodePNG(t *testing.T, img image.Image) []byte {
	var b bytes.Buffer
	if err := png.Encode(&b, img); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func b3(data []byte) string { s := blake3.Sum256(data); return fmt.Sprintf("%x", s[:]) }

// addFile writes a file under root and indexes it like a scan.
func addFile(t *testing.T, w *importertest.World, root, rel, mime string, data []byte) int {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return w.IndexMime(rel, b3(data), mime, int64(len(data)), 1_600_000_000)
}

func gradient(w, h int, shift int) image.Image {
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			v := uint8((x*255/w + shift*y) % 256)
			img.Set(x, y, color.RGBA{v, uint8(y * 255 / h), 255 - v, 255})
		}
	}
	return img
}

// Blank images all look alike: they are hashed, flagged flat, and never grouped.
func TestFlatImagesAreNotGrouped(t *testing.T) {
	w := importertest.New(t)
	root := t.TempDir()
	white := image.NewRGBA(image.Rect(0, 0, 200, 200))
	for i := range white.Pix {
		white.Pix[i] = 255
	}
	grey := image.NewRGBA(image.Rect(0, 0, 300, 100))
	for i := 0; i < len(grey.Pix); i += 4 {
		grey.Pix[i], grey.Pix[i+1], grey.Pix[i+2], grey.Pix[i+3] = 200, 200, 200, 255
	}
	addFile(t, w, root, "blank1.png", "image/png", encodePNG(t, white))
	addFile(t, w, root, "blank2.png", "image/png", encodePNG(t, grey))
	addFile(t, w, root, "real.png", "image/png", encodePNG(t, gradient(200, 200, 3)))
	rep, err := duplicates.ComputePHashes(context.Background(), w.Pool, &duplicates.LocalFiles{Pool: w.Pool, Roots: map[string]string{"home": root}}, duplicates.PHashOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Hashed != 3 || rep.Flat != 2 {
		t.Errorf("report %+v", rep)
	}
	build, err := duplicates.BuildClusters(context.Background(), w.Pool, duplicates.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if build.Near.Clusters != 0 || build.FlatImages != 2 {
		t.Errorf("build %+v", build)
	}
}

// A file modified after the scan is not hashed as the blob it used to be; one
// that cannot be decoded is remembered; one nobody can serve is left for later.
func TestProviderOutcomes(t *testing.T) {
	w := importertest.New(t)
	root := t.TempDir()
	good := addFile(t, w, root, "good.jpg", "image/jpeg", encodeJPEG(t, gradient(120, 90, 2)))
	changed := addFile(t, w, root, "changed.jpg", "image/jpeg", encodeJPEG(t, gradient(120, 90, 5)))
	broken := addFile(t, w, root, "broken.jpg", "image/jpeg", []byte("\xff\xd8\xff not really a jpeg"))
	// changed.jpg is overwritten after the scan.
	if err := os.WriteFile(filepath.Join(root, "changed.jpg"), encodeJPEG(t, gradient(120, 90, 9)), 0o644); err != nil {
		t.Fatal(err)
	}
	w.IndexMime("absent.jpg", "00"+strings.Repeat("a", 62), "image/jpeg", 10, 1) // never on disk

	rep, err := duplicates.ComputePHashes(context.Background(), w.Pool, &duplicates.LocalFiles{Pool: w.Pool, Roots: map[string]string{"home": root}}, duplicates.PHashOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Hashed != 1 || rep.Changed != 1 || rep.Unavailable != 1 || rep.Failed["undecodable"] != 1 {
		t.Errorf("report %+v", rep)
	}
	has := func(table string, blob int) bool {
		var n int
		if err := w.Pool.QueryRow(context.Background(), `SELECT count(*) FROM `+table+` WHERE blob_id = $1`, blob).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	}
	if !has("blob_phash", good) || has("blob_phash", changed) || has("blob_phash", broken) || !has("blob_phash_errors", broken) {
		t.Error("stored results do not match the outcomes")
	}
	// The broken one is not retried unless asked.
	if again, _ := duplicates.ComputePHashes(context.Background(), w.Pool, &duplicates.LocalFiles{Pool: w.Pool, Roots: map[string]string{"home": root}}, duplicates.PHashOptions{}); again.Failed["undecodable"] != 0 {
		t.Errorf("the undecodable file was retried: %+v", again)
	}
}

// Immich previews: a read-only GET of the preview rendition, with the API key,
// recorded as such. The original is never requested.
func TestImmichPreviews(t *testing.T) {
	w := importertest.New(t)
	original := encodeJPEG(t, gradient(800, 600, 2))
	blob := w.IndexMime("Photos/a.jpg", b3(original), "image/jpeg", int64(len(original)), 1000)
	preview := encodeJPEG(t, gradient(160, 120, 2)) // what Immich would serve: smaller, same picture
	if _, err := w.Pool.Exec(context.Background(), `INSERT INTO imports (kind, source_id) VALUES ('immich', $1)`, w.SourceID); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Pool.Exec(context.Background(), `
INSERT INTO imported_files (import_id, external_id, folder, filename, size, mtime, status, reason, blob_id)
SELECT id, 'asset-uuid-1', 'Photos', 'a.jpg', $2, 1000, 'matched', 'same_path_size_mtime', $1 FROM imports WHERE kind = 'immich'`, blob, len(original)); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/api/assets/asset-uuid-1/thumbnail" || r.URL.Query().Get("size") != "preview" || r.Header.Get("x-api-key") != "key" {
			t.Errorf("unexpected request %s %s key=%q", r.Method, r.URL.String(), r.Header.Get("x-api-key"))
			rw.WriteHeader(400)
			return
		}
		_, _ = rw.Write(preview)
	}))
	defer srv.Close()
	rep, err := duplicates.ComputePHashes(context.Background(), w.Pool,
		duplicates.Chain{&duplicates.ImmichPreviews{Pool: w.Pool, BaseURL: srv.URL, APIKey: "key"}}, duplicates.PHashOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Hashed != 1 || rep.ByOrigin["immich-preview"] != 1 || calls.Load() != 1 {
		t.Fatalf("report %+v, %d calls", rep, calls.Load())
	}
	var origin string
	var width int
	if err := w.Pool.QueryRow(context.Background(), `SELECT origin, width FROM blob_phash WHERE blob_id = $1`, blob).Scan(&origin, &width); err != nil {
		t.Fatal(err)
	}
	if origin != "immich-preview" || width != 160 {
		t.Errorf("origin %s, width %d", origin, width)
	}

	// An API error is transient (retried later), and says nothing of the asset.
	if _, err := w.Pool.Exec(context.Background(), `DELETE FROM blob_phash`); err != nil {
		t.Fatal(err)
	}
	bad := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) { rw.WriteHeader(500) }))
	defer bad.Close()
	rep, err = duplicates.ComputePHashes(context.Background(), w.Pool,
		duplicates.Chain{&duplicates.ImmichPreviews{Pool: w.Pool, BaseURL: bad.URL, APIKey: "key"}}, duplicates.PHashOptions{})
	if err != nil || rep.Transient != 1 || rep.Hashed != 0 {
		t.Errorf("%v %+v", err, rep)
	}
}

// Visual clusters are Immich's duplicate groups as imported: matched records only.
func TestVisualClustersFromImmichGroups(t *testing.T) {
	w := importertest.New(t)
	b1 := w.IndexMime("p/1.jpg", "b1", "image/jpeg", 100, 1)
	b2 := w.IndexMime("p/2.jpg", "b2", "image/jpeg", 50, 2)
	b3 := w.IndexMime("p/3.jpg", "b3", "image/jpeg", 70, 3)
	w.IndexMime("p/4.jpg", "b4", "image/jpeg", 70, 4)
	src := &groupSource{metas: []importer.Meta{
		{ExternalID: "a", Path: "p/1.jpg", Size: 100, Mtime: 1, DuplicateGroup: "g1"},
		{ExternalID: "b", Path: "p/2.jpg", Size: 50, Mtime: 2, DuplicateGroup: "g1"},
		{ExternalID: "c", Path: "p/3.jpg", Size: 70, Mtime: 3, DuplicateGroup: "g2"},
		{ExternalID: "d", Path: "p/4.jpg", Size: 71, Mtime: 4, DuplicateGroup: "g2"}, // stale: not part of the group
		{ExternalID: "e", Path: "p/gone.jpg", Size: 9, Mtime: 9, DuplicateGroup: "g2"},
	}}
	if _, err := importer.Run(context.Background(), w.Pool, src, importer.Options{SourceID: w.SourceID}); err != nil {
		t.Fatal(err)
	}
	rep, err := duplicates.BuildClusters(context.Background(), w.Pool, duplicates.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// g1 has two matched blobs: a cluster, 50 bytes reclaimable; g2 has one: none.
	if rep.Visual.Clusters != 1 || rep.Visual.Members != 2 || rep.Visual.ReclaimableBytes != 50 {
		t.Fatalf("report %+v", rep.Visual)
	}
	_ = b3
	var orig int
	if err := w.Pool.QueryRow(context.Background(), `SELECT original_blob_id FROM duplicate_clusters WHERE kind='visual'`).Scan(&orig); err != nil {
		t.Fatal(err)
	}
	if orig != b1 && orig != b2 {
		t.Errorf("original %d", orig)
	}
}

type groupSource struct{ metas []importer.Meta }

func (g *groupSource) Kind() string              { return importer.KindImmich }
func (g *groupSource) Version() string           { return "test" }
func (g *groupSource) Skipped() map[string]int64 { return nil }
func (g *groupSource) Scan(_ context.Context, fn func(importer.Meta) error) error {
	for _, m := range g.metas {
		if err := fn(m); err != nil {
			return err
		}
	}
	return nil
}
func (g *groupSource) Details(context.Context, []string, func(importer.Detail) error) error {
	return nil
}
