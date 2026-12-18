package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/auth"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/folders"
	"github.com/VincentChalnot/cafi/internal/httpapi"
	"github.com/VincentChalnot/cafi/internal/markers"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/server"
	"github.com/VincentChalnot/cafi/internal/testdb"
	"github.com/VincentChalnot/cafi/internal/webauth"
	"google.golang.org/grpc"
)

type apiClient struct {
	t     *testing.T
	base  string
	token string
}

func (c *apiClient) get(p string, out any) int {
	c.t.Helper()
	req, _ := http.NewRequest("GET", c.base+p, nil)
	req.Header.Set("Authorization", "Bearer "+c.token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	if out != nil && res.StatusCode == 200 {
		if err := json.Unmarshal(b, out); err != nil {
			c.t.Fatalf("GET %s: %v: %s", p, err, b)
		}
	}
	return res.StatusCode
}

type apiFolder struct {
	ID              int64  `json:"id"`
	Path            string `json:"path"`
	Name            string `json:"name"`
	ParentID        *int64 `json:"parent_id"`
	FolderCount     int    `json:"folder_count"`
	DirectFileCount int    `json:"direct_file_count"`
	FileCount       int    `json:"file_count"`
	DirectSize      int64  `json:"direct_size"`
	TotalSize       int64  `json:"total_size"`
	MimeTypes       []struct {
		Value string `json:"value"`
		Count int    `json:"count"`
	} `json:"mime_types"`
	MinMtime string `json:"min_mtime"`
	MaxMtime string `json:"max_mtime"`
	Markers  []struct {
		Name string `json:"name"`
	} `json:"markers"`
	Stale   bool `json:"stale"`
	Project *struct {
		Role            string   `json:"role"`
		Type            string   `json:"type"`
		Category        string   `json:"category"`
		Confidence      string   `json:"confidence"`
		RootID          *int64   `json:"root_id"`
		SubprojectCount int      `json:"subproject_count"`
		NeedsReview     bool     `json:"needs_review"`
		ReviewReason    string   `json:"review_reason"`
		Markers         []string `json:"markers"`
	} `json:"project"`
	DependencyDir *string `json:"dependency_dir"`
}

// startStack runs the real gRPC server (with the folder worker) and the HTTP
// API on a fresh database, and returns an API client plus the pieces tests
// need.
func startStack(t *testing.T) (api *apiClient, database *db.DB, worker *folders.Maintainer, grpcAddr, grpcToken string, sourceID int) {
	t.Helper()
	ctx := context.Background()
	database = db.New(testdb.Pool(t))
	if err := database.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	userID, err := database.CreateUser(ctx, "vincent")
	if err != nil {
		t.Fatal(err)
	}
	sourceID, err = database.CreateSource(ctx, userID, "home", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	secret, hash, err := auth.GenerateSecret()
	if err != nil {
		t.Fatal(err)
	}
	tokenID, err := database.CreateToken(ctx, userID, "t", hash, "9999-12-31T23:59:59Z")
	if err != nil {
		t.Fatal(err)
	}
	if err := database.AddTokenSources(ctx, tokenID, []int{sourceID}); err != nil {
		t.Fatal(err)
	}

	workerCtx, stop := context.WithCancel(ctx)
	t.Cleanup(stop)
	worker = folders.NewMaintainer(database, 50*time.Millisecond)
	go worker.Run(workerCtx)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.StreamInterceptor(auth.NewInterceptor(database).StreamInterceptor()))
	indexer := server.NewIndexerServer(database, false)
	indexer.Folders = worker
	cafiv1.RegisterIndexerServer(srv, indexer)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	jwtSecret := strings.Repeat("acceptance-secret-", 3)
	verifier, err := webauth.NewVerifier(database, jwtSecret)
	if err != nil {
		t.Fatal(err)
	}
	httpSrv := httptest.NewServer(httpapi.New(httpapi.Config{
		DB: database, Verifier: verifier, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		RateLimit: 1000, RateBurst: 1000,
	}).Handler())
	t.Cleanup(httpSrv.Close)
	jwt, _, err := webauth.Issue(ctx, database, jwtSecret, userID, "acceptance", "admin", time.Hour, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return &apiClient{t: t, base: httpSrv.URL, token: jwt}, database, worker, lis.Addr().String(), auth.FormatToken(tokenID, secret), sourceID
}

// waitFresh waits until the source's folders are computed and up to date.
func waitFresh(t *testing.T, api *apiClient) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var res struct {
			Sources []struct {
				Code           string  `json:"code"`
				FoldersBuiltAt *string `json:"folders_built_at"`
				FoldersStale   bool    `json:"folders_stale"`
			} `json:"sources"`
		}
		api.get("/api/v1/sources", &res)
		if len(res.Sources) == 1 && res.Sources[0].FoldersBuiltAt != nil && !res.Sources[0].FoldersStale {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("folders never became fresh: %+v", res.Sources)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// The acceptance criterion of milestone C1: the folder tree and its
// statistics, as served by the API after a real scan, match the fixture
// manifest.
func TestFolderTreeMatchesManifest(t *testing.T) {
	api, database, worker, addr, token, _ := startStack(t)

	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), addr, token)
	ignore := filepath.Join(t.TempDir(), "ignore.txt")
	if err := os.WriteFile(ignore, []byte(strings.Join(fixtures.ExclusionPatterns(), "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CAFI_IGNORE_FILE", ignore)
	runCLI(t, sourceAddCmd(), "home", root)
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}

	// The folders are computed in the background after the sync session.
	waitFresh(t, api)
	compareTree(t, api, m)
	compareProjectList(t, api, m)

	// A rescan that changes nothing leaves the statistics as they are; one that
	// changes a file updates exactly its ancestors.
	todo := filepath.Join(root, "Notes", "todo.txt")
	if err := os.WriteFile(todo, []byte("a much longer todo list than before\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	later := time.Unix(m.File("Notes/todo.txt").Mtime+3600, 0)
	if err := os.Chtimes(todo, later, later); err != nil {
		t.Fatal(err)
	}
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	waitFreshAfterChange(t, api, m, "Notes", int64(len("a much longer todo list than before\n"))-m.File("Notes/todo.txt").Size)

	// A database whose folders were computed by an older marker table (here:
	// no recorded fingerprint) is detected and recomputed by the backfill, with
	// the same result.
	ctx := context.Background()
	if _, err := database.Pool.Exec(ctx, `UPDATE sources SET folders_markers_hash = NULL`); err != nil {
		t.Fatal(err)
	}
	if ids, err := database.SourcesNeedingFolders(ctx); err != nil || len(ids) != 1 {
		t.Fatalf("a stale marker fingerprint must make the source need a rebuild: %v %v", ids, err)
	}
	if err := worker.Backfill(ctx); err != nil {
		t.Fatal(err)
	}
	if err := worker.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if ids, _ := database.SourcesNeedingFolders(ctx); len(ids) != 0 {
		t.Fatalf("still needing a rebuild: %v", ids)
	}

	// Backfill: a database populated before folders existed has paths and no
	// folders. The API says so, and the backfill brings it to the same state.
	if _, err := database.Pool.Exec(ctx, `DELETE FROM folders`); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Pool.Exec(ctx, `UPDATE sources SET folders_built_at = NULL`); err != nil {
		t.Fatal(err)
	}
	if code := api.get("/api/v1/sources/home/folder", nil); code != http.StatusConflict {
		t.Errorf("folders not built: status %d, want 409", code)
	}
	if err := worker.Backfill(ctx); err != nil {
		t.Fatal(err)
	}
	waitFresh(t, api)
	// The manifest still describes the tree except for the one edited file.
	f := api.mustFolder("Notes")
	want := m.Dir("Notes").TotalSize + int64(len("a much longer todo list than before\n")) - m.File("Notes/todo.txt").Size
	if f.TotalSize != want || f.FileCount != m.Dir("Notes").FileCount {
		t.Errorf("backfilled Notes: %d bytes / %d files, want %d / %d", f.TotalSize, f.FileCount, want, m.Dir("Notes").FileCount)
	}
}

func waitFreshAfterChange(t *testing.T, api *apiClient, m *fixtures.Manifest, folderPath string, deltaSize int64) {
	t.Helper()
	want := m.Dir(folderPath).TotalSize + deltaSize
	deadline := time.Now().Add(30 * time.Second)
	for {
		f := api.mustFolder(folderPath)
		if f.TotalSize == want && !f.Stale {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: total_size %d (stale=%v), want %d", folderPath, f.TotalSize, f.Stale, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *apiClient) mustFolder(p string) apiFolder {
	c.t.Helper()
	var f apiFolder
	if code := c.get("/api/v1/sources/home/folder?path="+url.QueryEscape(p), &f); code != 200 {
		c.t.Fatalf("folder %q: status %d", p, code)
	}
	return f
}

func compareTree(t *testing.T, api *apiClient, m *fixtures.Manifest) {
	t.Helper()
	// What must exist: every non-excluded directory with a file below it.
	expected := map[string]*fixtures.DirLabel{}
	for _, d := range m.Dirs {
		if !d.Excluded && d.FileCount > 0 {
			expected[d.Path] = d
		}
	}
	childrenOf := map[string][]string{}
	for p := range expected {
		if p != "" {
			parent := path.Dir(p)
			if parent == "." {
				parent = ""
			}
			childrenOf[parent] = append(childrenOf[parent], path.Base(p))
		}
	}
	filesOf := map[string][]*fixtures.FileLabel{}
	for _, f := range m.Files {
		if !f.Excluded {
			dir := path.Dir(f.Path)
			if dir == "." {
				dir = ""
			}
			filesOf[dir] = append(filesOf[dir], f)
		}
	}

	// Walk the tree through the children endpoint, from the root: the set of
	// folders the API exposes must be exactly the expected one.
	seen := map[string]bool{}
	var walk func(f apiFolder)
	walk = func(f apiFolder) {
		seen[f.Path] = true
		d := expected[f.Path]
		if d == nil {
			t.Errorf("the API has a folder %q the manifest does not", f.Path)
			return
		}
		compareFolder(t, api, f, d, filesOf, childrenOf, m)
		var kids struct {
			Total   int         `json:"total"`
			Folders []apiFolder `json:"folders"`
		}
		if code := api.get(fmt.Sprintf("/api/v1/folders/%d/children?limit=500", f.ID), &kids); code != 200 {
			t.Fatalf("children of %q: %d", f.Path, code)
		}
		want := append([]string(nil), childrenOf[f.Path]...)
		sort.Strings(want) // byte order, as documented
		var got []string
		for _, k := range kids.Folders {
			got = append(got, k.Name)
			if k.ParentID == nil || *k.ParentID != f.ID {
				t.Errorf("%q: wrong parent_id", k.Path)
			}
		}
		if strings.Join(got, "\x00") != strings.Join(want, "\x00") || kids.Total != len(want) {
			t.Errorf("children of %q: %q (total %d), want %q", f.Path, got, kids.Total, want)
		}
		for _, k := range kids.Folders {
			walk(k)
		}
	}
	var rootFolder apiFolder
	if code := api.get("/api/v1/sources/home/folder", &rootFolder); code != 200 {
		t.Fatalf("root folder: %d", code)
	}
	walk(rootFolder)
	for p := range expected {
		if !seen[p] {
			t.Errorf("manifest folder %q is missing from the API tree", p)
		}
	}
	if len(seen) < 100 {
		t.Errorf("only %d folders compared: the fixture tree changed?", len(seen))
	}

	// Excluded directories were never indexed: no folder.
	for _, p := range []string{"@eaDir", "#recycle", "Projets/site-vitrine/node_modules", "Projets/site-vitrine/.git/refs", "Projets/moteur-rust/target"} {
		if code := api.get("/api/v1/sources/home/folder?path="+url.QueryEscape(p), nil); code != http.StatusNotFound {
			t.Errorf("excluded %q: status %d, want 404", p, code)
		}
	}
}

func compareFolder(t *testing.T, api *apiClient, f apiFolder, d *fixtures.DirLabel, filesOf map[string][]*fixtures.FileLabel, childrenOf map[string][]string, m *fixtures.Manifest) {
	t.Helper()
	if f.DirectFileCount != d.DirectFileCount || f.FileCount != d.FileCount || f.TotalSize != d.TotalSize || f.FolderCount != len(childrenOf[d.Path]) {
		t.Errorf("%q: direct %d / files %d / size %d / folders %d, manifest %d / %d / %d / %d", d.Path,
			f.DirectFileCount, f.FileCount, f.TotalSize, f.FolderCount,
			d.DirectFileCount, d.FileCount, d.TotalSize, len(childrenOf[d.Path]))
	}
	var directSize int64
	for _, fl := range filesOf[d.Path] {
		directSize += fl.Size
	}
	if f.DirectSize != directSize {
		t.Errorf("%q: direct_size %d, manifest %d", d.Path, f.DirectSize, directSize)
	}

	// MIME distribution, mtime range: recomputed from the manifest's files.
	wantMimes := map[string]int{}
	minM, maxM := int64(1<<62), int64(0)
	prefix := d.Path + "/"
	for _, fl := range m.Files {
		if fl.Excluded || (d.Path != "" && !strings.HasPrefix(fl.Path, prefix)) {
			continue
		}
		wantMimes[fl.MimeSniffed]++
		minM, maxM = min(minM, fl.Mtime), max(maxM, fl.Mtime)
	}
	gotMimes := map[string]int{}
	for _, mt := range f.MimeTypes {
		gotMimes[mt.Value] = mt.Count
	}
	if fmt.Sprint(gotMimes) != fmt.Sprint(wantMimes) {
		t.Errorf("%q: mime distribution %v, manifest %v", d.Path, gotMimes, wantMimes)
	}
	if f.MinMtime != time.Unix(minM, 0).UTC().Format(time.RFC3339) || f.MaxMtime != time.Unix(maxM, 0).UTC().Format(time.RFC3339) {
		t.Errorf("%q: mtime range %s..%s, manifest %d..%d", d.Path, f.MinMtime, f.MaxMtime, minM, maxM)
	}

	// Markers: what the marker table finds among the folder's direct files and
	// sub-folders in the manifest.
	var fileNames []string
	for _, fl := range filesOf[d.Path] {
		fileNames = append(fileNames, path.Base(fl.Path))
	}
	var wantMarkers []string
	if !markers.Default().SkipPath(d.Path) && d.DependencyDir == "" {
		wantMarkers = markers.Keys(markers.Default().Evaluate(fileNames, childrenOf[d.Path]))
	}
	sort.Strings(wantMarkers)
	var gotMarkers []string
	for _, mk := range f.Markers {
		gotMarkers = append(gotMarkers, mk.Name)
	}
	sort.Strings(gotMarkers)
	if strings.Join(gotMarkers, "|") != strings.Join(wantMarkers, "|") {
		t.Errorf("%q: markers %v, expected %v", d.Path, gotMarkers, wantMarkers)
	}
	if d.Kind == fixtures.KindThematicBlock && len(gotMarkers) > 0 {
		t.Errorf("thematic block %q has markers %v", d.Path, gotMarkers)
	}
	compareProject(t, f, d, m)
	// Dependency directories: the directory and everything below it, nowhere else.
	if gotDep := deref(f.DependencyDir); gotDep != d.DependencyDir {
		t.Errorf("%q: dependency_dir %q, manifest %q", d.Path, gotDep, d.DependencyDir)
	}

	// Direct files, in filename byte order.
	if d.DirectFileCount > 0 {
		var files struct {
			Total int `json:"total"`
			Files []struct {
				Filename string `json:"filename"`
				Blake3   string `json:"blake3"`
				Size     int64  `json:"size"`
				Mime     string `json:"mime_type"`
				Mtime    string `json:"mtime"`
			} `json:"files"`
		}
		if code := api.get(fmt.Sprintf("/api/v1/folders/%d/files?limit=500", f.ID), &files); code != 200 {
			t.Fatalf("files of %q: %d", d.Path, code)
		}
		want := append([]*fixtures.FileLabel(nil), filesOf[d.Path]...)
		sort.Slice(want, func(i, j int) bool { return path.Base(want[i].Path) < path.Base(want[j].Path) })
		if len(files.Files) != len(want) || files.Total != len(want) {
			t.Errorf("%q: %d files listed (total %d), manifest %d", d.Path, len(files.Files), files.Total, len(want))
			return
		}
		for i, fl := range want {
			g := files.Files[i]
			if g.Filename != path.Base(fl.Path) || g.Blake3 != fl.Blake3 || g.Size != fl.Size || g.Mime != fl.MimeSniffed ||
				g.Mtime != time.Unix(fl.Mtime, 0).UTC().Format(time.RFC3339) {
				t.Errorf("%q: file %d is %+v, manifest %+v", d.Path, i, g, fl)
			}
		}
	}
}

// compareProject checks the project detection of a folder against the manifest:
// every marker-detectable project is found with its type and confidence, nested
// ones are subprojects of the topmost, and nothing else (thematic blocks
// included) is a project.
func compareProject(t *testing.T, f apiFolder, d *fixtures.DirLabel, m *fixtures.Manifest) {
	t.Helper()
	got := f.Project
	detectable := func(p *fixtures.ProjectLabel) bool { return p != nil && p.MarkerDetectable }
	switch {
	case d.Kind == fixtures.KindProject && detectable(d.Project):
		if got == nil || got.Role != "root" || got.Type != d.Project.Type || got.Category != d.Project.Category ||
			got.Confidence != d.Project.Confidence || got.NeedsReview != (d.Project.Confidence == fixtures.ConfidenceLow) ||
			got.SubprojectCount != len(d.Project.Subprojects) || got.RootID != nil {
			t.Errorf("project %q: detected %+v, manifest %+v", d.Path, got, d.Project)
		}
		// A candidate known only by its dependency directory says so, and names it.
		if got != nil && got.ReviewReason != d.Project.ReviewReason {
			t.Errorf("project %q: review reason %q, manifest %q", d.Path, got.ReviewReason, d.Project.ReviewReason)
		}
		if got != nil && d.Project.ReviewReason != "" && strings.Join(got.Markers, ",") != strings.Join(d.Project.Markers, ",") {
			t.Errorf("project %q: markers %v, manifest %v", d.Path, got.Markers, d.Project.Markers)
		}
	case d.Subproject != nil && detectable(m.Dir(d.InsideProject).Project):
		root := m.Dir(d.InsideProject)
		if got == nil || got.Role != "subproject" || got.Type != d.Subproject.Type || got.Confidence != fixtures.ConfidenceHigh ||
			got.RootID == nil || got.NeedsReview {
			t.Errorf("subproject %q: detected %+v, manifest %+v (root %q)", d.Path, got, d.Subproject, root.Path)
		}
	case d.InsideProject != "" && detectable(m.Dir(d.InsideProject).Project):
		if got == nil || got.Role != "inside" || got.RootID == nil || got.Type != "" {
			t.Errorf("%q inside %q: detected %+v", d.Path, d.InsideProject, got)
		}
	default:
		// Thematic blocks, mixed folders, the project nobody can detect and
		// what is inside it: no project.
		if got != nil {
			t.Errorf("%q (kind %q) is not a detectable project but has %+v", d.Path, d.Kind, got)
		}
	}
}

type apiProjects struct {
	Total    int         `json:"total"`
	Projects []apiFolder `json:"projects"`
	Facets   struct {
		Type []struct {
			Value string `json:"value"`
			Count int    `json:"count"`
		} `json:"type"`
		NeedsReview int `json:"needs_review"`
	} `json:"facets"`
}

// compareProjectList checks the projects endpoint against the manifest: 100 %
// of the marker-detectable projects, none of the others.
func compareProjectList(t *testing.T, api *apiClient, m *fixtures.Manifest) {
	t.Helper()
	wantRoots := map[string]*fixtures.ProjectLabel{}
	wantSubs := map[string]*fixtures.ProjectLabel{}
	lowConf := 0
	for _, d := range m.Dirs {
		switch {
		case d.Kind == fixtures.KindProject && d.Project != nil && d.Project.MarkerDetectable:
			wantRoots[d.Path] = d.Project
			if d.Project.Confidence == fixtures.ConfidenceLow {
				lowConf++
			}
		case d.Subproject != nil && m.Dir(d.InsideProject).Project.MarkerDetectable:
			wantSubs[d.Path] = d.Subproject
		}
	}
	var roots apiProjects
	if code := api.get("/api/v1/projects?limit=500&source=home", &roots); code != 200 {
		t.Fatalf("projects: %d", code)
	}
	got := map[string]string{}
	for _, p := range roots.Projects {
		got[p.Path] = p.Project.Type
	}
	for path, pl := range wantRoots {
		if got[path] != pl.Type {
			t.Errorf("project %q: listed as %q, manifest %q", path, got[path], pl.Type)
		}
	}
	if roots.Total != len(wantRoots) || len(got) != len(wantRoots) {
		t.Errorf("%d projects listed (total %d), manifest has %d detectable", len(got), roots.Total, len(wantRoots))
	}
	if roots.Facets.NeedsReview != lowConf || lowConf == 0 {
		t.Errorf("%d projects flagged for review, manifest has %d low-confidence", roots.Facets.NeedsReview, lowConf)
	}
	// The creative category only holds the creative tools.
	var creative apiProjects
	api.get("/api/v1/projects?category=creative&limit=500", &creative)
	for _, p := range creative.Projects {
		if wantRoots[p.Path] == nil || wantRoots[p.Path].Category != "creative" {
			t.Errorf("%q listed as creative", p.Path)
		}
	}
	// Review filter and the subprojects of one root.
	var review apiProjects
	api.get("/api/v1/projects?review=true&limit=500", &review)
	if review.Total != lowConf {
		t.Errorf("review filter: %d, want %d", review.Total, lowConf)
	}
	var subs apiProjects
	api.get("/api/v1/projects?role=subproject&limit=500", &subs)
	if subs.Total != len(wantSubs) {
		t.Errorf("%d subprojects, manifest has %d", subs.Total, len(wantSubs))
	}
	mono := api.mustFolder("Projets/monorepo-entreprise")
	var monoSubs apiProjects
	api.get(fmt.Sprintf("/api/v1/projects?role=subproject&root_id=%d", mono.ID), &monoSubs)
	if monoSubs.Total != 3 {
		t.Errorf("monorepo subprojects: %d, want 3", monoSubs.Total)
	}
	for _, sp := range monoSubs.Projects {
		if sp.Project.RootID == nil || *sp.Project.RootID != mono.ID {
			t.Errorf("subproject %q has root %v", sp.Path, sp.Project.RootID)
		}
	}
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
