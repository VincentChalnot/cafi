package api_test

import (
	"context"
	"encoding/json"
	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/authz/authztest"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/duplicates"
	"github.com/VincentChalnot/cafi/internal/duplicates/api"
	"github.com/VincentChalnot/cafi/internal/importer/importertest"
)

// world: user "u" (id from the helper) owns source home with 3 copies of one
// file and two near-duplicate pictures; a second user owns another source that
// holds the same content.
func setup(t *testing.T) (*httptest.Server, *importertest.World, map[string]int) {
	t.Helper()
	w := importertest.New(t)
	ctx := context.Background()
	blobs := map[string]int{}
	blobs["doc"] = w.IndexMime("a/doc.txt", strings64('d'), "text/plain", 1000, 10)
	w.IndexMime("b/copy of doc.txt", strings64('d'), "text/plain", 1000, 20)
	w.IndexMime("doc.txt", strings64('d'), "text/plain", 1000, 5)
	blobs["big"] = w.IndexMime("Photos/IMG_1.jpg", strings64('1'), "image/jpeg", 400_000, 100)
	blobs["small"] = w.IndexMime("Photos/IMG_1 small.jpg", strings64('2'), "image/jpeg", 40_000, 200)
	blobs["other"] = w.IndexMime("Photos/other.jpg", strings64('3'), "image/jpeg", 40_000, 300)
	insert := func(blob int, hash int64, wd, ht int) {
		if _, err := w.Pool.Exec(ctx, `INSERT INTO blob_phash (blob_id, phash, width, height, origin) VALUES ($1,$2,$3,$4,'server')`, blob, hash, wd, ht); err != nil {
			t.Fatal(err)
		}
	}
	insert(blobs["big"], 0x0123456789abcdef, 4000, 3000)
	insert(blobs["small"], 0x0123456789abcdef^0b101, 800, 600) // 2 bits away
	insert(blobs["other"], -0x0123456789abcdef-1, 800, 600)    // far
	// A second user with a source that holds the same content once.
	uid2, err := w.DB.CreateUser(ctx, "intruder")
	if err != nil {
		t.Fatal(err)
	}
	sid2, err := w.DB.CreateSource(ctx, uid2, "other", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	// The same content in another owner's space is that owner's own blob.
	blob2, err := w.DB.UpsertBlob(ctx, sid2, strings64('d'), "text/plain", 1000)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.DB.UpsertFilePath(ctx, sid2, "x", "mine.txt", blob2, 99); err != nil {
		t.Fatal(err)
	}
	if _, err := duplicates.BuildClusters(ctx, w.Pool, duplicates.BuildOptions{}); err != nil {
		t.Fatal(err)
	}
	var u1 int
	if err := w.Pool.QueryRow(ctx, `SELECT user_id FROM sources WHERE id = $1`, w.SourceID).Scan(&u1); err != nil {
		t.Fatal(err)
	}
	srv := &api.Server{Store: &duplicates.Store{Pool: w.Pool}, Scope: func(r *http.Request) (authz.Scope, bool) {
		switch r.Header.Get("Authorization") {
		case "u1":
			return authztest.Scope(t, w.DB, u1), true
		case "u2":
			return authztest.Scope(t, w.DB, uid2), true
		case "narrow": // u1, narrowed to two folders that leave out the file at the root
			sc, err := w.DB.LoadScope(context.Background(), u1, []authz.Narrow{
				{SourceID: w.SourceID, Prefix: "a", Perms: []authz.Perm{authz.Browse}},
				{SourceID: w.SourceID, Prefix: "b", Perms: []authz.Perm{authz.Browse}},
			}, false)
			if err != nil {
				t.Error(err)
			}
			return sc, true
		}
		return authz.Scope{}, false
	}}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts, w, blobs
}

func strings64(c byte) string { return strings.Repeat(string(c), 64) }

func get(t *testing.T, ts *httptest.Server, auth, path string, into any) int {
	t.Helper()
	req, _ := http.NewRequest("GET", ts.URL+path, nil)
	req.Header.Set("Authorization", auth)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if into != nil {
		if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode
}

func TestSummaryAndList(t *testing.T) {
	ts, _, _ := setup(t)
	var sum duplicates.Summary
	if code := get(t, ts, "u1", "/api/v1/duplicates", &sum); code != 200 {
		t.Fatalf("status %d", code)
	}
	if sum.Kinds["exact"].Clusters != 1 || sum.Kinds["exact"].Members != 3 || sum.Kinds["exact"].ReclaimableBytes != 2000 || // the other user's copy is not counted
		sum.Kinds["near"].Clusters != 1 || sum.Kinds["near"].ReclaimableBytes != 40_000 || sum.Kinds["visual"].Clusters != 0 {
		t.Errorf("summary: %+v", sum)
	}
	var list struct {
		Total    int                     `json:"total"`
		Clusters []duplicates.ClusterRow `json:"clusters"`
	}
	get(t, ts, "u1", "/api/v1/duplicates/clusters", &list)
	if list.Total != 2 || len(list.Clusters) != 2 || list.Clusters[0].Kind != "near" { // 40 kB before 2 kB
		t.Errorf("list: %+v", list)
	}
	get(t, ts, "u1", "/api/v1/duplicates/clusters?kind=exact&source=home", &list)
	if list.Total != 1 || list.Clusters[0].Kind != "exact" || list.Clusters[0].MemberCount != 3 {
		t.Errorf("filtered list: %+v", list)
	}
	get(t, ts, "u1", "/api/v1/duplicates/clusters?source=nowhere", &list)
	if list.Total != 0 {
		t.Errorf("unknown source: %+v", list)
	}
}

func TestClusterDetailAndOriginal(t *testing.T) {
	ts, _, _ := setup(t)
	var list struct {
		Clusters []duplicates.ClusterRow `json:"clusters"`
	}
	get(t, ts, "u1", "/api/v1/duplicates/clusters", &list)
	var near, exact duplicates.ClusterDetail
	for _, c := range list.Clusters {
		var d duplicates.ClusterDetail
		if code := get(t, ts, "u1", "/api/v1/duplicates/clusters/"+itoa(c.ID), &d); code != 200 {
			t.Fatalf("status %d", code)
		}
		if c.Kind == "near" {
			near = d
		} else {
			exact = d
		}
	}
	if len(near.Members) != 2 || !near.Members[0].IsOriginal || near.Members[0].Blob.Size != 400_000 || *near.Members[0].Width != 4000 ||
		near.Members[1].IsOriginal || near.MaxDistance == nil || *near.MaxDistance != 2 {
		t.Errorf("near: %+v", near)
	}
	if near.Members[0].Details["resolution"] == nil || near.Members[0].Score == nil || *near.Members[0].Score <= *near.Members[1].Score {
		t.Errorf("score details: %+v", near.Members)
	}
	if len(exact.Members) != 3 { // the other user's copy is not shown
		t.Fatalf("exact members: %+v", exact.Members)
	}
	var orig int
	for _, m := range exact.Members {
		if m.IsOriginal {
			orig++
			if len(m.Paths) != 1 || m.Paths[0].Filename != "doc.txt" || m.Paths[0].Folder != "" { // oldest mtime, at the root
				t.Errorf("exact original: %+v", m.Paths)
			}
		}
	}
	if orig != 1 {
		t.Errorf("%d originals", orig)
	}
}

// One user never sees another's paths, nor clusters that only exist because of sources they
// do not see: a blob they hold once is not a duplicate for them, even if someone else holds copies.
func TestUsersAreIsolated(t *testing.T) {
	ts, _, _ := setup(t)
	var list struct {
		Total    int                     `json:"total"`
		Clusters []duplicates.ClusterRow `json:"clusters"`
	}
	get(t, ts, "u2", "/api/v1/duplicates/clusters", &list)
	if list.Total != 0 {
		t.Fatalf("second user sees %+v", list)
	}
	var sum duplicates.Summary
	get(t, ts, "u2", "/api/v1/duplicates", &sum)
	if sum.Kinds["exact"].Clusters != 0 || sum.Kinds["exact"].Members != 0 || sum.Kinds["exact"].ReclaimableBytes != 0 {
		t.Errorf("second user's summary counts the first's copies: %+v", sum)
	}
	var all struct {
		Clusters []duplicates.ClusterRow `json:"clusters"`
	}
	get(t, ts, "u1", "/api/v1/duplicates/clusters", &all)
	for _, c := range all.Clusters {
		var d struct{ Error struct{ Code string } }
		if code := get(t, ts, "u2", "/api/v1/duplicates/clusters/"+itoa(c.ID), &d); code != 404 || d.Error.Code != "cluster_not_found" {
			t.Errorf("cluster %d for the second user: status %d, %+v", c.ID, code, d)
		}
	}
	// The blob they hold has no duplicates they can see.
	var bd duplicates.BlobDuplicates
	get(t, ts, "u2", "/api/v1/blobs/"+strings64('d')+"/duplicates", &bd)
	if len(bd.Clusters) != 0 {
		t.Errorf("clusters of a blob: %+v", bd.Clusters)
	}
}

func TestBlobDuplicates(t *testing.T) {
	ts, _, _ := setup(t)
	var d duplicates.BlobDuplicates
	if code := get(t, ts, "u1", "/api/v1/blobs/"+strings64('1')+"/duplicates", &d); code != 200 {
		t.Fatalf("status %d", code)
	}
	if !d.HasHash || len(d.Clusters) != 1 || d.Clusters[0].Kind != "near" || len(d.Near) != 1 || d.Near[0].Distance != 2 || d.Near[0].Blob.Blake3 != strings64('2') {
		t.Errorf("%+v", d)
	}
	// A wider threshold does not reach the unrelated picture (it is ~64 bits away).
	get(t, ts, "u1", "/api/v1/blobs/"+strings64('1')+"/duplicates?threshold=15", &d)
	if len(d.Near) != 1 {
		t.Errorf("threshold 15: %+v", d.Near)
	}
	// threshold 0 only returns identical hashes.
	get(t, ts, "u1", "/api/v1/blobs/"+strings64('1')+"/duplicates?threshold=0", &d)
	if len(d.Near) != 0 {
		t.Errorf("threshold 0: %+v", d.Near)
	}
	// A blob the user cannot see.
	var e struct{ Error struct{ Code string } }
	if code := get(t, ts, "u2", "/api/v1/blobs/"+strings64('1')+"/duplicates", &e); code != 404 || e.Error.Code != "blob_not_found" {
		t.Errorf("status %d %+v", code, e)
	}
}

func TestErrors(t *testing.T) {
	ts, _, _ := setup(t)
	for path, want := range map[string]int{
		"/api/v1/duplicates?typo=1":                                    400,
		"/api/v1/duplicates/clusters?kind=maybe":                       422,
		"/api/v1/duplicates/clusters?limit=0":                          422,
		"/api/v1/duplicates/clusters?limit=201":                        422,
		"/api/v1/duplicates/clusters/0":                                400,
		"/api/v1/duplicates/clusters/abc":                              400,
		"/api/v1/duplicates/clusters/999999":                           404,
		"/api/v1/blobs/zz/duplicates":                                  400,
		"/api/v1/blobs/" + strings64('1') + "/duplicates?threshold=16": 422,
	} {
		var e struct{ Error struct{ Code string } }
		if code := get(t, ts, "u1", path, &e); code != want || e.Error.Code == "" {
			t.Errorf("%s: status %d (%+v), want %d", path, code, e, want)
		}
	}
	if code := get(t, ts, "nobody", "/api/v1/duplicates", nil); code != 401 {
		t.Errorf("unauthenticated: %d", code)
	}
}

func itoa(n int64) string { return strings.TrimSpace(strings.Join([]string{jsonInt(n)}, "")) }

func jsonInt(n int64) string { b, _ := json.Marshal(n); return string(b) }

// A row names where its likely original is shown from, so that a list needs no request per row; the path is the one
// the detail lists first, and only ever one the caller's scope shows.
func TestOriginalPathOfAClusterRow(t *testing.T) {
	ts, _, _ := setup(t)
	var list struct {
		Clusters []duplicates.ClusterRow `json:"clusters"`
	}
	get(t, ts, "u1", "/api/v1/duplicates/clusters", &list)
	if len(list.Clusters) != 2 {
		t.Fatalf("clusters: %+v", list.Clusters)
	}
	for _, c := range list.Clusters {
		var d duplicates.ClusterDetail
		get(t, ts, "u1", "/api/v1/duplicates/clusters/"+itoa(c.ID), &d)
		first := d.Members[0].Paths[0]
		want := &duplicates.OriginalPath{Source: first.Source, Folder: first.Folder, Filename: first.Filename}
		if c.OriginalPath == nil || *c.OriginalPath != *want || d.OriginalPath == nil || *d.OriginalPath != *want {
			t.Errorf("cluster %d (%s): row %+v, detail %+v, first path of its first member %+v", c.ID, c.Kind, c.OriginalPath, d.OriginalPath, want)
		}
		switch c.Kind {
		case "exact": // the oldest copy, at the root of the source
			if want.Folder != "" || want.Filename != "doc.txt" {
				t.Errorf("exact original path %+v", want)
			}
		case "near": // the larger picture
			if want.Folder != "Photos" || want.Filename != "IMG_1.jpg" {
				t.Errorf("near original path %+v", want)
			}
		}
	}
	// The clusters of a blob carry it too.
	var bd duplicates.BlobDuplicates
	get(t, ts, "u1", "/api/v1/blobs/"+strings64('1')+"/duplicates", &bd)
	if len(bd.Clusters) != 1 || bd.Clusters[0].OriginalPath == nil || bd.Clusters[0].OriginalPath.Filename != "IMG_1.jpg" {
		t.Errorf("clusters of a blob: %+v", bd.Clusters)
	}
	// With the list filtered to a source the path is still one of that source.
	get(t, ts, "u1", "/api/v1/duplicates/clusters?kind=exact&source=home", &list)
	if len(list.Clusters) != 1 || list.Clusters[0].OriginalPath == nil {
		t.Errorf("filtered list: %+v", list.Clusters)
	}
}

// A caller who cannot see the file the cluster was built around is shown another path: never the hidden one.
func TestOriginalPathNeverNamesAHiddenFile(t *testing.T) {
	ts, _, _ := setup(t)
	var list struct {
		Clusters []duplicates.ClusterRow `json:"clusters"`
	}
	if code := get(t, ts, "narrow", "/api/v1/duplicates/clusters?kind=exact", &list); code != 200 || len(list.Clusters) != 1 {
		t.Fatalf("status %d: %+v", code, list.Clusters)
	}
	c := list.Clusters[0]
	if c.MemberCount != 2 || c.OriginalPath == nil {
		t.Fatalf("row: %+v", c)
	}
	// The copy at the root (the real original) is outside the scope.
	if c.OriginalPath.Folder != "a" && c.OriginalPath.Folder != "b" {
		t.Errorf("original path %+v is outside what the scope shows", *c.OriginalPath)
	}
	var d duplicates.ClusterDetail
	get(t, ts, "narrow", "/api/v1/duplicates/clusters/"+itoa(c.ID), &d)
	first := d.Members[0].Paths[0]
	if d.OriginalPath == nil || c.OriginalPath.Folder != first.Folder || c.OriginalPath.Filename != first.Filename {
		t.Errorf("row %+v is not the first path of the first member %+v", *c.OriginalPath, first)
	}
}

// The two pictures of the near cluster also live in the two folders the narrowed scope shows; the larger one, the
// original, has an older copy under Photos that the scope hides. A near member is a blob, not a path, so the
// path shown is chosen among the visible ones.
func TestOriginalPathOfANearClusterIsAVisibleCopy(t *testing.T) {
	ts, w, _ := setup(t)
	w.IndexMime("a/IMG_1 copy.jpg", strings64('1'), "image/jpeg", 400_000, 500) // newer than Photos/IMG_1.jpg (mtime 100)
	w.IndexMime("b/IMG_1 small copy.jpg", strings64('2'), "image/jpeg", 40_000, 600)
	var list struct {
		Clusters []duplicates.ClusterRow `json:"clusters"`
	}
	get(t, ts, "u1", "/api/v1/duplicates/clusters?kind=near", &list)
	if len(list.Clusters) != 1 || list.Clusters[0].OriginalPath == nil || list.Clusters[0].OriginalPath.Folder != "Photos" {
		t.Fatalf("whole scope: %+v", list.Clusters)
	}
	get(t, ts, "narrow", "/api/v1/duplicates/clusters?kind=near", &list)
	if len(list.Clusters) != 1 {
		t.Fatalf("narrowed scope: %+v", list.Clusters)
	}
	if got := list.Clusters[0].OriginalPath; got == nil || got.Folder != "a" || got.Filename != "IMG_1 copy.jpg" {
		t.Errorf("original path %+v: want the copy in a/, not the hidden one under Photos", got)
	}
}
