package httpapi

import (
	"context"
	"net/url"
	"strings"
	"testing"
)

func (e *env) folder(source, path string) map[string]any {
	e.t.Helper()
	r := e.get("/api/v1/sources/" + source + "/folder?path=" + url.QueryEscape(path))
	e.expect(r, 200, "")
	return r.body
}

func names(v any, key string) string {
	var out []string
	for _, x := range list(v) {
		out = append(out, x.(map[string]any)[key].(string))
	}
	return strings.Join(out, "|")
}

func TestFolderTree(t *testing.T) {
	e := newEnv(t, nil)

	root := e.folder("home", "")
	if root["path"] != "" || root["name"] != "" || root["depth"] != float64(0) || root["parent_id"] != nil ||
		root["file_count"] != float64(len(homeFiles)) || root["direct_file_count"] != float64(1) ||
		root["folder_count"] != float64(4) || root["stale"] != false || root["source"] != "home" {
		t.Fatalf("root: %v", root)
	}
	if root["min_mtime"] != "2019-01-01T00:00:00Z" || root["max_mtime"] != "2024-03-11T14:22:31Z" {
		t.Errorf("root mtime range: %v .. %v", root["min_mtime"], root["max_mtime"])
	}
	mimes := list(root["mime_types"])
	first := mimes[0].(map[string]any)
	if first["value"] != "application/pdf" || first["count"] != float64(4) || len(mimes) != 3 {
		t.Errorf("mime distribution (count desc): %v", mimes)
	}
	rootID := int64(root["id"].(float64))

	// Children, in byte order of their names.
	r := e.get("/api/v1/folders/" + itoa(int(rootID)) + "/children")
	e.expect(r, 200, "")
	if got := names(r.body["folders"], "name"); got != "Downloads|Photos|code|docs" || r.body["total"] != float64(4) || r.body["order"] != "name" {
		t.Errorf("children: %s", r.raw)
	}
	for _, k := range list(r.body["folders"]) {
		if k.(map[string]any)["parent_id"] != float64(rootID) {
			t.Errorf("child with the wrong parent: %v", k)
		}
	}
	if got := names(e.get("/api/v1/folders/" + itoa(int(rootID)) + "/children?order=-size").body["folders"], "name"); got != "docs|Downloads|Photos|code" {
		t.Errorf("-size order: %s", got)
	}
	if got := names(e.get("/api/v1/folders/" + itoa(int(rootID)) + "/children?order=-file_count").body["folders"], "name"); got != "docs|Downloads|Photos|code" {
		t.Errorf("-file_count order: %s", got)
	}
	if got := names(e.get("/api/v1/folders/" + itoa(int(rootID)) + "/children?order=-mtime").body["folders"], "name"); got != "docs|code|Downloads|Photos" {
		t.Errorf("-mtime order: %s", got)
	}
	page := e.get("/api/v1/folders/" + itoa(int(rootID)) + "/children?limit=2&offset=1")
	if got := names(page.body["folders"], "name"); got != "Photos|code" || page.body["total"] != float64(4) {
		t.Errorf("paged children: %s", page.raw)
	}

	// A nested folder, by path and by id.
	docs := e.folder("home", "docs")
	if docs["file_count"] != float64(4) || docs["direct_file_count"] != float64(0) || docs["folder_count"] != float64(4) || docs["parent_id"] != float64(rootID) {
		t.Errorf("docs: %v", docs)
	}
	if again := e.folder("home", "/docs/"); again["id"] != docs["id"] {
		t.Error("a path with slashes around it must resolve to the same folder")
	}
	byID := e.get("/api/v1/folders/" + itoa(int(docs["id"].(float64))))
	e.expect(byID, 200, "")
	if byID.body["path"] != "docs" {
		t.Errorf("by id: %s", byID.raw)
	}
	kids := e.get("/api/v1/folders/" + itoa(int(docs["id"].(float64))) + "/children")
	if got := names(kids.body["folders"], "name"); got != "2023|2024|Factures EDF|Impôts" {
		t.Errorf("docs children: %s", got)
	}

	// Direct files, ordered by filename; sizes and mtimes in the API's units.
	app := e.folder("home", "code/myApp")
	files := e.get("/api/v1/folders/" + itoa(int(app["id"].(float64))) + "/files")
	e.expect(files, 200, "")
	f0 := list(files.body["files"])[0].(map[string]any)
	if files.body["total"] != float64(1) || f0["filename"] != "README.md" || f0["blake3"] != "blobE" || f0["size"] != float64(500) ||
		f0["mtime"] != "2022-06-01T10:00:00Z" || files.body["order"] != "name" {
		t.Errorf("files: %s", files.raw)
	}
	rootFiles := e.get("/api/v1/folders/" + itoa(int(rootID)) + "/files")
	if got := names(rootFiles.body["files"], "filename"); got != "notes.txt" {
		t.Errorf("root files: %s", got)
	}
	// Photos/2020/Corse holds IMG_2041 while Downloads holds the same blob.
	dl := e.folder("home", "Downloads")
	if dl["file_count"] != float64(1) || list(dl["mime_types"])[0].(map[string]any)["value"] != "image/jpeg" {
		t.Errorf("Downloads: %v", dl)
	}
}

// The files of a folder can be ordered, narrowed to a MIME type and to a name, and total counts what matches.
func TestFolderFilesOrderAndFilters(t *testing.T) {
	e := newEnv(t, nil)
	addFiles(t, e.d, e.home, []file{
		{"mix", "b.pdf", "x1", "application/pdf", 300, ts("2021-01-01T00:00:00Z")},
		{"mix", "a.pdf", "x2", "application/pdf", 100, ts("2023-01-01T00:00:00Z")},
		{"mix", "C.jpg", "x3", "image/jpeg", 200, ts("2022-01-01T00:00:00Z")},
		{"mix", "c.png", "x4", "image/png", 200, ts("2020-01-01T00:00:00Z")},
		{"mix", "100%_sure.txt", "x5", "text/plain", 50, ts("2024-01-01T00:00:00Z")},
		{"mix", "unknown.bin", "x6", "", 400, ts("2019-01-01T00:00:00Z")},
		{"mix/sub", "deeper.pdf", "x7", "application/pdf", 1, ts("2019-01-01T00:00:00Z")},
	})
	if _, err := e.d.RebuildFolders(context.Background(), e.home); err != nil {
		t.Fatal(err)
	}
	base := "/api/v1/folders/" + itoa(int(e.folder("home", "mix")["id"].(float64))) + "/files"
	files := func(qs string) (string, float64, string) {
		t.Helper()
		r := e.get(base + qs)
		e.expect(r, 200, "")
		return names(r.body["files"], "filename"), r.body["total"].(float64), r.body["order"].(string)
	}
	for _, c := range []struct {
		qs    string
		files string
		total float64
		order string
	}{
		{"", "100%_sure.txt|C.jpg|a.pdf|b.pdf|c.png|unknown.bin", 6, "name"},
		{"?order=-size", "unknown.bin|b.pdf|C.jpg|c.png|a.pdf|100%_sure.txt", 6, "-size"},
		{"?order=-mtime", "100%_sure.txt|a.pdf|C.jpg|b.pdf|c.png|unknown.bin", 6, "-mtime"},
		{"?mime_prefix=application/", "a.pdf|b.pdf", 2, "name"},
		{"?mime_prefix=image/&order=-mtime", "C.jpg|c.png", 2, "-mtime"},
		{"?mime_prefix=application/pdf", "a.pdf|b.pdf", 2, "name"},
		{"?mime_prefix=%25", "", 0, "name"},
		{"?q=C", "C.jpg|c.png", 2, "name"},
		{"?q=PDF", "a.pdf|b.pdf", 2, "name"},
		{"?q=%25_", "100%_sure.txt", 1, "name"},
		{"?q=c&mime_prefix=image/&order=-size&limit=1", "C.jpg", 2, "-size"},
		{"?q=c&mime_prefix=image/&order=-size&limit=1&offset=1", "c.png", 2, "-size"},
		{"?q=nothing", "", 0, "name"},
	} {
		if got, total, order := files(c.qs); got != c.files || total != c.total || order != c.order {
			t.Errorf("%q: %s (total %v, order %s), want %s (total %v, order %s)", c.qs, got, total, order, c.files, c.total, c.order)
		}
	}
}

// A tree opened on a deep path comes in one request: the levels are the folders and sub-folders the per-level requests give.
func TestFolderChain(t *testing.T) {
	e := newEnv(t, nil)
	chain := e.get("/api/v1/sources/home/folder/chain?path=" + url.QueryEscape("/docs/Impôts/"))
	e.expect(chain, 200, "")
	levels := list(chain.body["levels"])
	if chain.body["order"] != "name" || len(levels) != 3 {
		t.Fatalf("chain: %s", chain.raw)
	}
	for i, path := range []string{"", "docs", "docs/Impôts"} {
		lv := levels[i].(map[string]any)
		folder := lv["folder"].(map[string]any)
		want := e.folder("home", path)
		if folder["id"] != want["id"] || folder["path"] != path {
			t.Errorf("level %d is %v, want %q", i, folder["path"], path)
		}
		kids := e.get("/api/v1/folders/" + itoa(int(want["id"].(float64))) + "/children")
		if names(lv["children"], "path") != names(kids.body["folders"], "path") || lv["total"] != kids.body["total"] {
			t.Errorf("level %d children: %v, want %v", i, lv["children"], kids.body["folders"])
		}
	}
	if got := names(levels[0].(map[string]any)["children"], "name"); got != "Downloads|Photos|code|docs" {
		t.Errorf("root children: %s", got)
	}
	// order and limit apply to every level; total still counts them all.
	page := e.get("/api/v1/sources/home/folder/chain?path=docs&order=-size&limit=2")
	e.expect(page, 200, "")
	root := list(page.body["levels"])[0].(map[string]any)
	if page.body["order"] != "-size" || names(root["children"], "name") != "docs|Downloads" || root["total"] != float64(4) {
		t.Errorf("root level: %v", root)
	}
	// The root is a chain of one level.
	one := e.get("/api/v1/sources/home/folder/chain")
	e.expect(one, 200, "")
	if len(list(one.body["levels"])) != 1 {
		t.Errorf("root chain: %s", one.raw)
	}
	// The errors of the folder lookup.
	e.expect(e.get("/api/v1/sources/nowhere/folder/chain"), 404, CodeSourceNotFound)
	e.expect(e.get("/api/v1/sources/home/folder/chain?path=docs/missing"), 404, CodeFolderNotFound)
	e.expect(e.get("/api/v1/sources/home/folder/chain?path=a/../b"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/sources/home/folder/chain?limit=0"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/sources/home/folder/chain?order=colour"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/sources/home/folder/chain?bogus=1"), 400, CodeBadRequest)
}

func TestFolderMarkers(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	addFiles(t, e.d, e.home, []file{
		{"proj", "go.mod", "m1", "text/plain", 1, 1},
		{"proj", "Makefile", "m2", "text/plain", 1, 1},
		{"proj", "main.go", "m3", "text/plain", 1, 1},
		{"proj/.git", "HEAD", "m4", "text/plain", 1, 1},
		{"video", "Corse 2021.prproj", "m5", "application/gzip", 1, 1},
		{"letters", "lettre.tex", "m6", "text/plain", 1, 1},
	})
	if _, err := e.d.RebuildFolders(ctx, e.home); err != nil {
		t.Fatal(err)
	}
	proj := e.folder("home", "proj")
	var got []string
	for _, m := range list(proj["markers"]) {
		mm := m.(map[string]any)
		got = append(got, mm["name"].(string)+":"+mm["type"].(string))
		if mm["name"] == "Makefile" && mm["weak"] != true {
			t.Errorf("Makefile must be a weak marker: %v", mm)
		}
	}
	if strings.Join(got, ",") != ".git/:git,Makefile:make,go.mod:go" {
		t.Errorf("proj markers: %v", got)
	}
	if v := e.folder("home", "video")["markers"]; names(v, "type") != "premiere" {
		t.Errorf("video markers: %v", v)
	}
	// A lone .tex is not a marker, and the markers of a folder do not leak to its parent or children.
	for _, p := range []string{"letters", "", "proj/.git"} {
		if m := e.folder("home", p)["markers"]; len(list(m)) != 0 {
			t.Errorf("%q: unexpected markers %v", p, m)
		}
	}
}

func TestFolderErrors(t *testing.T) {
	e := newEnv(t, nil)
	e.expect(e.get("/api/v1/sources/nowhere/folder"), 404, CodeSourceNotFound)
	e.expect(e.get("/api/v1/sources/home/folder?path=docs/missing"), 404, CodeFolderNotFound)
	e.expect(e.get("/api/v1/sources/home/folder?path=a/../b"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/sources/home/folder?bogus=1"), 400, CodeBadRequest)
	e.expect(e.get("/api/v1/folders/999999"), 404, CodeFolderNotFound)
	e.expect(e.get("/api/v1/folders/abc"), 400, CodeBadRequest)
	e.expect(e.get("/api/v1/folders/0"), 400, CodeBadRequest)
	root := e.folder("home", "")
	id := itoa(int(root["id"].(float64)))
	e.expect(e.get("/api/v1/folders/"+id+"/children?order=colour"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/folders/"+id+"/children?limit=0"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/folders/"+id+"/children?limit=501"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/folders/"+id+"/children?limit=x"), 400, CodeBadRequest)
	e.expect(e.get("/api/v1/folders/"+id+"/files?nope=1"), 400, CodeBadRequest)
	e.expect(e.get("/api/v1/folders/"+id+"/files?order=filename"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/folders/"+id+"/files?order=-file_count"), 422, CodeInvalidQuery)

	// A source whose folders were never computed (a database populated before
	// folders existed) says so instead of pretending it is empty.
	ctx := context.Background()
	fresh, _ := e.d.CreateSource(ctx, e.userID, "fresh", 0, nil)
	addFiles(t, e.d, fresh, []file{{"x", "y.txt", "fresh1", "text/plain", 1, 1}})
	e.expect(e.get("/api/v1/sources/fresh/folder"), 409, CodeFoldersNotBuilt)

	// Other users' folders do not exist.
	other, _ := e.d.CreateUser(ctx, "other")
	src, _ := e.d.CreateSource(ctx, other, "theirs", 0, nil)
	addFiles(t, e.d, src, []file{{"d", "f.txt", "theirs1", "text/plain", 1, 1}})
	if _, err := e.d.RebuildFolders(ctx, src); err != nil {
		t.Fatal(err)
	}
	var theirs int64
	if err := e.d.Pool.QueryRow(ctx, `SELECT id FROM folders WHERE source_id = $1 AND path = 'd'`, src).Scan(&theirs); err != nil {
		t.Fatal(err)
	}
	e.expect(e.get("/api/v1/folders/"+itoa(int(theirs))), 404, CodeFolderNotFound)
	e.expect(e.get("/api/v1/sources/theirs/folder"), 404, CodeSourceNotFound)
}

func TestFolderSearchAndStaleness(t *testing.T) {
	e := newEnv(t, nil)
	r := e.get("/api/v1/folders?q=PHOTOS")
	e.expect(r, 200, "")
	if names(r.body["folders"], "path") != "Photos" {
		t.Errorf("search PHOTOS: %s", r.raw)
	}
	r = e.get("/api/v1/folders?q=20")
	// 2023, 2024, 2020 (docs/2023, docs/2024, Photos/2020), biggest first.
	if got := names(r.body["folders"], "name"); got != "2024|2023|2020" && got != "2023|2024|2020" && got != "2020|2023|2024" && got != "2020|2024|2023" {
		t.Errorf("search 20: %s", got)
	}
	if got := names(e.get("/api/v1/folders?q=20&source=nas").body["folders"], "path"); got != "" {
		t.Errorf("source filter: %s", got)
	}
	if got := names(e.get("/api/v1/folders?q=backup&source=nas").body["folders"], "path"); got != "backup" {
		t.Errorf("nas search: %s", got)
	}
	e.expect(e.get("/api/v1/folders"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/folders?q=a&limit=0"), 422, CodeInvalidQuery)

	// Staleness is visible on the folders.
	if err := e.d.MarkIndexChanged(context.Background(), e.home); err != nil {
		t.Fatal(err)
	}
	if e.folder("home", "docs")["stale"] != true || e.folder("nas", "")["stale"] != false {
		t.Error("staleness must be per source")
	}
}

func TestProjectsEndpoint(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	addFiles(t, e.d, e.home, []file{
		{"mono/.git", "HEAD", "j1", "text/plain", 10, ts("2023-01-01T00:00:00Z")},
		{"mono/api", "go.mod", "j2", "text/plain", 100, ts("2023-02-01T00:00:00Z")},
		{"mono/ui", "package.json", "j3", "text/plain", 50, ts("2023-03-01T00:00:00Z")},
		{"scripts", "Makefile", "j4", "text/plain", 5, ts("2021-01-01T00:00:00Z")},
		{"video/Corse", "Corse.prproj", "j5", "application/gzip", 1000, ts("2022-01-01T00:00:00Z")},
		{"video/Corse/Footage", "a.mp4", "j6", "video/mp4", 9000, ts("2022-01-02T00:00:00Z")},
	})
	if _, err := e.d.RebuildFolders(ctx, e.home); err != nil {
		t.Fatal(err)
	}

	r := e.get("/api/v1/projects?source=home")
	e.expect(r, 200, "")
	if names(r.body["projects"], "path") != "mono|scripts|video/Corse" || r.body["total"] != float64(3) || r.body["order"] != "path" {
		t.Fatalf("roots: %s", r.raw)
	}
	first := list(r.body["projects"])[0].(map[string]any)["project"].(map[string]any)
	if first["role"] != "root" || first["type"] != "git" || first["subproject_count"] != float64(2) || first["needs_review"] != false ||
		first["confidence"] != "high" || first["root_id"] != nil || len(list(first["markers"])) != 1 {
		t.Errorf("mono: %v", first)
	}
	facets := r.body["facets"].(map[string]any)
	if facets["needs_review"] != float64(1) || len(list(facets["type"])) != 3 || len(list(facets["confidence"])) != 2 {
		t.Errorf("facets: %v", facets)
	}

	for url, want := range map[string]string{
		"/api/v1/projects?order=-size":                  "video/Corse|mono|scripts",
		"/api/v1/projects?order=type":                   "mono|scripts|video/Corse", // git, make, premiere
		"/api/v1/projects?order=-subprojects":           "mono|scripts|video/Corse",
		"/api/v1/projects?category=creative":            "video/Corse",
		"/api/v1/projects?confidence=low":               "scripts",
		"/api/v1/projects?review=true":                  "scripts",
		"/api/v1/projects?type=git":                     "mono",
		"/api/v1/projects?q=CORSE":                      "video/Corse",
		"/api/v1/projects?role=subproject":              "mono/api|mono/ui",
		"/api/v1/projects?role=any&order=path&limit=10": "mono|mono/api|mono/ui|scripts|video/Corse",
		"/api/v1/projects?source=nas":                   "",
	} {
		r := e.get(url)
		e.expect(r, 200, "")
		if got := names(r.body["projects"], "path"); got != want {
			t.Errorf("%s: %q, want %q", url, got, want)
		}
	}
	mono := e.folder("home", "mono")
	r = e.get("/api/v1/projects?role=subproject&root_id=" + itoa(int(mono["id"].(float64))))
	if r.body["total"] != float64(2) {
		t.Errorf("root_id filter: %s", r.raw)
	}
	// Folders carry their detection, inside folders point to their root.
	if p := mono["project"].(map[string]any); p["role"] != "root" {
		t.Errorf("folder endpoint: %v", p)
	}
	footage := e.folder("home", "video/Corse/Footage")["project"].(map[string]any)
	if footage["role"] != "inside" || footage["type"] != nil || footage["root_id"] == nil {
		t.Errorf("inside folder: %v", footage)
	}
	if e.folder("home", "docs")["project"] != nil {
		t.Error("a plain folder has a project")
	}

	e.expect(e.get("/api/v1/projects?order=colour"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/projects?role=parent"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/projects?category=music"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/projects?limit=0"), 422, CodeInvalidQuery)
	e.expect(e.get("/api/v1/projects?typo=1"), 400, CodeBadRequest)
}
