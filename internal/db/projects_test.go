package db

import (
	"context"
	"reflect"
	"testing"

	"github.com/VincentChalnot/cafi/internal/markers"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

var projectFiles = []seedFile{
	// A git repository (only HEAD indexed, as the instance's ignore file does)
	// containing a Go service and a Node UI.
	{"mono/.git", "HEAD", "p1", "text/plain", 5, 100},
	{"mono/api", "go.mod", "p2", "text/plain", 5, 100},
	{"mono/api/cmd", "main.go", "p3", "text/plain", 5, 100},
	{"mono/ui", "package.json", "p4", "text/plain", 5, 100},
	// A lone Makefile, a lone .tex, a Blender file with and without assets.
	{"scripts", "Makefile", "p5", "text/plain", 5, 100},
	{"letters", "lettre.tex", "p6", "text/plain", 5, 100},
	{"3d/scene", "scene.blend", "p7", "application/octet-stream", 5, 100},
	{"3d/scene/textures", "wood.png", "p8", "image/png", 5, 100},
	{"3d/lone", "lone.blend", "p9", "application/octet-stream", 5, 100},
	// A thematic folder, and a project whose only marker is below a skipped directory.
	{"recipes", "tarte.md", "p10", "text/plain", 5, 100},
	{"deps/node_modules/x", "package.json", "p11", "text/plain", 5, 100},
	// A marker at the root of the source: the source is not a project.
	{"", "package.json", "p12", "text/plain", 5, 100},
}

func TestProjectDetectionIsPersisted(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, sourceID := seedSource(t, d, projectFiles)
	if _, err := d.RebuildFolders(ctx, sourceID); err != nil {
		t.Fatal(err)
	}
	got := foldersByPath(t, d, sourceID)

	type want struct {
		role, typ, conf string
		review          bool
		subs            int
		markers         []string
	}
	cases := map[string]want{
		"mono":              {role: "root", typ: "git", conf: "high", subs: 2, markers: []string{".git/"}},
		"mono/.git":         {role: "inside"},
		"mono/api":          {role: "subproject", typ: "go", conf: "high", markers: []string{"go.mod"}},
		"mono/api/cmd":      {role: "inside"},
		"mono/ui":           {role: "subproject", typ: "node", conf: "high", markers: []string{"package.json"}},
		"scripts":           {role: "root", typ: "make", conf: "low", review: true, markers: []string{"Makefile"}},
		"3d/scene":          {role: "root", typ: "blender", conf: "high", markers: []string{"scene.blend"}},
		"3d/scene/textures": {role: "inside"},
	}
	for path, w := range cases {
		f := got[path]
		p := f.Project
		if p == nil || p.Role != w.role || p.NeedsReview != w.review || p.SubprojectCount != w.subs {
			t.Errorf("%s: %+v, want %+v", path, p, w)
			continue
		}
		if w.typ != "" && (p.Type == nil || *p.Type != w.typ || *p.Confidence != w.conf || !reflect.DeepEqual(p.Markers, w.markers)) {
			t.Errorf("%s: type/confidence/markers %v/%v/%v, want %s/%s/%v", path, deref(p.Type), deref(p.Confidence), p.Markers, w.typ, w.conf, w.markers)
		}
		if (w.role == "subproject" || w.role == "inside") && (p.RootID == nil || *p.RootID != got[rootOf(path)].ID) {
			t.Errorf("%s: root_id %v, want folder %q", path, p.RootID, rootOf(path))
		}
		if w.role == "root" && p.RootID != nil {
			t.Errorf("%s: a root has a root_id", path)
		}
	}
	// Not projects: the source root (despite its package.json), a lone .tex, a
	// lone .blend, a thematic folder, everything under a skipped directory.
	for _, path := range []string{"", "letters", "3d", "3d/lone", "recipes", "deps", "deps/node_modules", "deps/node_modules/x"} {
		if p := got[path].Project; p != nil {
			t.Errorf("%q must not be a project: %+v", path, p)
		}
	}
	if got[""].Markers == nil || len(got[""].Markers) != 1 || got[""].Markers[0] != "package.json" {
		t.Errorf("the root still records its markers: %v", got[""].Markers)
	}

	// The project list: roots by default, filters, facets.
	roots, total, facets, err := d.ListProjects(ctx, ProjectFilter{UserID: uid, Order: "path", Limit: 50, WithFacets: true})
	if err != nil {
		t.Fatal(err)
	}
	if total != 3 || len(roots) != 3 || roots[0].Path != "3d/scene" || roots[1].Path != "mono" || roots[2].Path != "scripts" {
		t.Errorf("roots: total %d %v", total, paths(roots))
	}
	if facets.NeedsReview != 1 || len(facets.Type) != 3 {
		t.Errorf("facets: %+v", facets)
	}
	subs, total, _, _ := d.ListProjects(ctx, ProjectFilter{UserID: uid, Role: "subproject", RootID: got["mono"].ID, Order: "path", Limit: 50})
	if total != 2 || len(subs) != 2 {
		t.Errorf("subprojects of mono: %d", total)
	}
	if _, total, _, _ := d.ListProjects(ctx, ProjectFilter{UserID: uid, Role: "any", Order: "-size", Limit: 50}); total != 5 {
		t.Errorf("any role: %d", total)
	}
	if _, total, _, _ := d.ListProjects(ctx, ProjectFilter{UserID: uid + 1, Order: "path", Limit: 50}); total != 0 {
		t.Errorf("another user sees %d projects", total)
	}
	if _, total, _, _ := d.ListProjects(ctx, ProjectFilter{UserID: uid, Type: "git", Category: "code", Confidence: "high", Text: "MON", Order: "type", Limit: 5}); total != 1 {
		t.Errorf("combined filters: %d", total)
	}
}

func rootOf(path string) string {
	for _, r := range []string{"mono", "3d/scene"} {
		if path == r || len(path) > len(r) && path[:len(r)+1] == r+"/" {
			return r
		}
	}
	return ""
}

func deref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

func paths(fs []Folder) []string {
	out := make([]string, len(fs))
	for i, f := range fs {
		out[i] = f.Path
	}
	return out
}

// Folders computed with another marker table are stale: an upgrade or a changed
// CAFI_MARKERS_FILE is picked up by the next backfill, and detection follows
// the table.
func TestChangedMarkerTableTriggersARebuild(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, sourceID := seedSource(t, d, []seedFile{{"song", "demo.mtp", "q1", "text/plain", 5, 100}, {"code", "go.mod", "q2", "text/plain", 5, 100}})
	if _, err := d.RebuildFolders(ctx, sourceID); err != nil {
		t.Fatal(err)
	}
	if ids, _ := d.SourcesNeedingFolders(ctx); len(ids) != 0 {
		t.Fatalf("fresh folders reported stale: %v", ids)
	}
	if f, _ := d.GetFolderByPath(ctx, uid, "home", "song"); f.Project != nil {
		t.Fatalf("unknown extension detected: %+v", f.Project)
	}

	custom, err := markers.Load(writeMarkers(t, "version: 1\ndisable: [go]\nmarkers:\n  - {id: mtp, type: mytool, category: creative, priority: 60, exts: [.mtp]}\n"))
	if err != nil {
		t.Fatal(err)
	}
	d.Markers = custom
	if ids, _ := d.SourcesNeedingFolders(ctx); len(ids) != 1 {
		t.Fatalf("a changed table must make the source need a rebuild: %v", ids)
	}
	if _, err := d.RebuildFolders(ctx, sourceID); err != nil {
		t.Fatal(err)
	}
	song, _ := d.GetFolderByPath(ctx, uid, "home", "song")
	code, _ := d.GetFolderByPath(ctx, uid, "home", "code")
	if song.Project == nil || *song.Project.Type != "mytool" || code.Project != nil {
		t.Errorf("custom table not applied: song %+v code %+v", song.Project, code.Project)
	}
	if ids, _ := d.SourcesNeedingFolders(ctx); len(ids) != 0 {
		t.Errorf("still stale after the rebuild: %v", ids)
	}
}
