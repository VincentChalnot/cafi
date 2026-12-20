package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

type seedFile struct {
	folder, name, hash, mime string
	size, mtime              int64
}

func seedSource(t *testing.T, d *DB, files []seedFile) (userID, sourceID int) {
	t.Helper()
	ctx := context.Background()
	userID, err := d.CreateUser(ctx, "vincent")
	if err != nil {
		t.Fatal(err)
	}
	sourceID, err = d.CreateSource(ctx, userID, "home", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	addFiles(t, d, sourceID, files)
	return userID, sourceID
}

func addFiles(t *testing.T, d *DB, sourceID int, files []seedFile) {
	t.Helper()
	ctx := context.Background()
	for _, f := range files {
		blobID, err := d.UpsertBlob(ctx, sourceID, f.hash, f.mime, f.size)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.UpsertFilePath(ctx, sourceID, f.folder, f.name, blobID, f.mtime); err != nil {
			t.Fatal(err)
		}
	}
}

var sampleFiles = []seedFile{
	{"", "readme.txt", "h1", "text/plain; charset=utf-8", 10, 1000},
	{"docs", "a.pdf", "h2", "application/pdf", 100, 2000},
	{"docs", "b.pdf", "h3", "application/pdf", 200, 3000},
	{"docs/2021", "c.pdf", "h4", "application/pdf", 400, 1500},
	{"code/app", "go.mod", "h5", "text/plain; charset=utf-8", 20, 4000},
	{"code/app", "main.go", "h6", "text/plain; charset=utf-8", 30, 4100},
	{"code/app/.git", "HEAD", "h7", "text/plain; charset=utf-8", 5, 4200},
	{"photos", "one.jpg", "h8", "image/jpeg", 1000, 500},
	{"photos", "copy.jpg", "h8", "image/jpeg", 1000, 600}, // same blob, second path
}

func foldersByPath(t *testing.T, d *DB, sourceID int) map[string]Folder {
	t.Helper()
	rows, err := d.Pool.Query(context.Background(),
		`SELECT `+folderColumns+` `+folderFrom+` WHERE f.source_id = $1`, sourceID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]Folder{}
	for rows.Next() {
		f, err := scanFolder(rows)
		if err != nil {
			t.Fatal(err)
		}
		out[f.Path] = *f
	}
	return out
}

func TestRebuildFolders(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	_, sourceID := seedSource(t, d, sampleFiles)

	n, err := d.RebuildFolders(ctx, sourceID)
	if err != nil {
		t.Fatal(err)
	}
	got := foldersByPath(t, d, sourceID)
	// root, docs, docs/2021, code, code/app, code/app/.git, photos
	if n != 7 || len(got) != 7 {
		t.Fatalf("rebuild reported %d folders, table has %d: %v", n, len(got), keys(got))
	}

	type want struct {
		depth, folders    int
		direct, files     int64
		directSize, total int64
		minM, maxM        int64
		mimes             map[string]int64
		markers           []string
		parent            string
		isRoot            bool
	}
	text, pdf, jpg := "text/plain; charset=utf-8", "application/pdf", "image/jpeg"
	cases := map[string]want{
		"": {depth: 0, folders: 3, direct: 1, files: 9, directSize: 10, total: 10 + 100 + 200 + 400 + 20 + 30 + 5 + 1000 + 1000,
			minM: 500, maxM: 4200, mimes: map[string]int64{text: 4, pdf: 3, jpg: 2}, isRoot: true},
		"docs":          {depth: 1, folders: 1, direct: 2, files: 3, directSize: 300, total: 700, minM: 1500, maxM: 3000, mimes: map[string]int64{pdf: 3}, parent: ""},
		"docs/2021":     {depth: 2, direct: 1, files: 1, directSize: 400, total: 400, minM: 1500, maxM: 1500, mimes: map[string]int64{pdf: 1}, parent: "docs"},
		"code":          {depth: 1, folders: 1, files: 3, total: 55, minM: 4000, maxM: 4200, mimes: map[string]int64{text: 3}, parent: ""},
		"code/app":      {depth: 2, folders: 1, direct: 2, files: 3, directSize: 50, total: 55, minM: 4000, maxM: 4200, mimes: map[string]int64{text: 3}, markers: []string{".git/", "go.mod"}, parent: "code"},
		"code/app/.git": {depth: 3, direct: 1, files: 1, directSize: 5, total: 5, minM: 4200, maxM: 4200, mimes: map[string]int64{text: 1}, parent: "code/app"},
		"photos":        {depth: 1, direct: 2, files: 2, directSize: 2000, total: 2000, minM: 500, maxM: 600, mimes: map[string]int64{jpg: 2}, parent: ""},
	}
	for path, w := range cases {
		f, ok := got[path]
		if !ok {
			t.Errorf("%q: no folder", path)
			continue
		}
		if f.Depth != w.depth || f.FolderCount != w.folders || f.DirectFileCount != w.direct || f.FileCount != w.files ||
			f.DirectSize != w.directSize || f.TotalSize != w.total {
			t.Errorf("%q: depth/folders/direct/files/directSize/total = %d/%d/%d/%d/%d/%d, want %d/%d/%d/%d/%d/%d", path,
				f.Depth, f.FolderCount, f.DirectFileCount, f.FileCount, f.DirectSize, f.TotalSize,
				w.depth, w.folders, w.direct, w.files, w.directSize, w.total)
		}
		if f.MinMtime == nil || *f.MinMtime != w.minM || *f.MaxMtime != w.maxM {
			t.Errorf("%q: mtime range %v..%v, want %d..%d", path, f.MinMtime, f.MaxMtime, w.minM, w.maxM)
		}
		if !reflect.DeepEqual(f.MimeCounts, w.mimes) {
			t.Errorf("%q: mime counts %v, want %v", path, f.MimeCounts, w.mimes)
		}
		if !reflect.DeepEqual(append([]string{}, f.Markers...), append([]string{}, w.markers...)) {
			t.Errorf("%q: markers %v, want %v", path, f.Markers, w.markers)
		}
		switch {
		case w.isRoot && (f.ParentID != nil || f.Name != ""):
			t.Errorf("root: parent %v name %q", f.ParentID, f.Name)
		case !w.isRoot:
			p := got[w.parent]
			if f.ParentID == nil || *f.ParentID != p.ID {
				t.Errorf("%q: parent_id %v, want folder %q (%d)", path, f.ParentID, w.parent, p.ID)
			}
		}
	}
	if got["code/app"].Name != "app" {
		t.Errorf("name of code/app = %q", got["code/app"].Name)
	}

	// The source is now "built", and staleness follows index changes.
	st, err := d.GetSourceFolderState(ctx, ownerScope(t, d, 1), "home")
	if err != nil || st.FoldersBuiltAt == nil {
		t.Fatalf("folders_built_at not set: %+v %v", st, err)
	}
	if err := d.MarkIndexChanged(ctx, sourceID); err != nil {
		t.Fatal(err)
	}
	list, _ := d.ListSourcesWithStats(ctx, ownerScope(t, d, 1))
	if len(list) != 1 || !list[0].FoldersStale() || list[0].FileCount != 9 {
		t.Errorf("after an index change: %+v", list)
	}
	if _, err := d.RebuildFolders(ctx, sourceID); err != nil {
		t.Fatal(err)
	}
	list, _ = d.ListSourcesWithStats(ctx, ownerScope(t, d, 1))
	if list[0].FoldersStale() {
		t.Error("still stale after a rebuild")
	}
}

// A rebuild keeps the ids of surviving folders, follows additions and
// deletions, drops folders without files, and is idempotent.
func TestRebuildFoldersFollowsChanges(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	_, sourceID := seedSource(t, d, sampleFiles)
	if _, err := d.RebuildFolders(ctx, sourceID); err != nil {
		t.Fatal(err)
	}
	before := foldersByPath(t, d, sourceID)

	if _, err := d.RebuildFolders(ctx, sourceID); err != nil {
		t.Fatal(err)
	}
	again := foldersByPath(t, d, sourceID)
	for p, f := range before {
		if again[p].ID != f.ID || again[p].FileCount != f.FileCount {
			t.Errorf("%q changed on an idempotent rebuild: %+v -> %+v", p, f, again[p])
		}
	}

	// Delete the only file of docs/2021, move on: add a file in a new folder.
	if err := d.MarkFileDeleted(ctx, sourceID, "docs/2021", "c.pdf"); err != nil {
		t.Fatal(err)
	}
	addFiles(t, d, sourceID, []seedFile{{"new/deep/er", "x.bin", "h9", "application/octet-stream", 7, 9000}})
	if _, err := d.RebuildFolders(ctx, sourceID); err != nil {
		t.Fatal(err)
	}
	after := foldersByPath(t, d, sourceID)
	if _, ok := after["docs/2021"]; ok {
		t.Error("docs/2021 has no file left but still has a folder")
	}
	for _, p := range []string{"new", "new/deep", "new/deep/er"} {
		if _, ok := after[p]; !ok {
			t.Errorf("%q missing", p)
		}
	}
	if after["docs"].FileCount != 2 || after["docs"].FolderCount != 0 || after[""].FileCount != 9 {
		t.Errorf("docs/root counts: %d/%d/%d", after["docs"].FileCount, after["docs"].FolderCount, after[""].FileCount)
	}
	if after["docs"].ID != before["docs"].ID || after[""].ID != before[""].ID {
		t.Error("ids of surviving folders changed")
	}

	// Everything deleted: no folder left.
	for _, f := range sampleFiles {
		_ = d.MarkFileDeleted(ctx, sourceID, f.folder, f.name)
	}
	_ = d.MarkFileDeleted(ctx, sourceID, "new/deep/er", "x.bin")
	if n, err := d.RebuildFolders(ctx, sourceID); err != nil || n != 0 {
		t.Fatalf("empty source: %d folders, %v", n, err)
	}
	if left := foldersByPath(t, d, sourceID); len(left) != 0 {
		t.Errorf("folders left: %v", keys(left))
	}
}

// Sources are independent: rebuilding one never touches another's folders.
func TestRebuildFoldersIsPerSource(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, s1 := seedSource(t, d, sampleFiles)
	s2, err := d.CreateSource(ctx, uid, "nas", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	addFiles(t, d, s2, []seedFile{{"docs", "other.pdf", "h2", "application/pdf", 100, 2000}})
	for _, id := range []int{s1, s2} {
		if _, err := d.RebuildFolders(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if a, b := foldersByPath(t, d, s1), foldersByPath(t, d, s2); a["docs"].FileCount != 3 || b["docs"].FileCount != 1 || len(b) != 2 {
		t.Errorf("source folders mixed up: %d / %d (%v)", a["docs"].FileCount, b["docs"].FileCount, keys(b))
	}
	ids, err := d.SourcesNeedingFolders(ctx)
	if err != nil || len(ids) != 0 {
		t.Errorf("sources needing folders after the rebuilds: %v %v", ids, err)
	}
}

// A database populated before this migration has paths and no folders: it is
// detected, and one rebuild brings it up to date.
func TestBackfillOfAPopulatedDatabase(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))

	provider, cleanup, err := d.newMigrationProvider()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if _, err := provider.UpTo(ctx, 2); err != nil { // the schema as it was before folders
		t.Fatal(err)
	}
	// Populate with the pre-folders schema.
	var userID, sourceID int
	if err := d.Pool.QueryRow(ctx, `INSERT INTO users (username) VALUES ('vincent') RETURNING id`).Scan(&userID); err != nil {
		t.Fatal(err)
	}
	if err := d.Pool.QueryRow(ctx, `INSERT INTO sources (user_id, code) VALUES ($1, 'home') RETURNING id`, userID).Scan(&sourceID); err != nil {
		t.Fatal(err)
	}
	for _, f := range sampleFiles { // the schema of the time: one global blob per digest
		var blobID int
		if err := d.Pool.QueryRow(ctx, `INSERT INTO blobs (blake3, size, mime_type) VALUES ($1, $2, $3)
			ON CONFLICT (blake3) DO UPDATE SET size = EXCLUDED.size RETURNING id`, f.hash, f.size, f.mime).Scan(&blobID); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Pool.Exec(ctx, `INSERT INTO file_paths (source_id, folder, filename, blob_id, mtime) VALUES ($1, $2, $3, $4, $5)`,
			sourceID, f.folder, f.name, blobID, f.mtime); err != nil {
			t.Fatal(err)
		}
	}

	// The upgrade.
	if err := d.Up(ctx); err != nil {
		t.Fatal(err)
	}
	ids, err := d.SourcesNeedingFolders(ctx)
	if err != nil || !reflect.DeepEqual(ids, []int{sourceID}) {
		t.Fatalf("SourcesNeedingFolders = %v, %v", ids, err)
	}
	if n, _ := d.Pool.Query(ctx, `SELECT 1 FROM folders`); n != nil {
		n.Close()
	}
	if _, err := d.RebuildFolders(ctx, sourceID); err != nil {
		t.Fatal(err)
	}
	if ids, _ := d.SourcesNeedingFolders(ctx); len(ids) != 0 {
		t.Errorf("still needing folders: %v", ids)
	}
	if got := foldersByPath(t, d, sourceID); got[""].FileCount != 9 || got["docs"].FileCount != 3 {
		t.Errorf("backfilled stats: root %d docs %d", got[""].FileCount, got["docs"].FileCount)
	}
}

func keys(m map[string]Folder) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, fmt.Sprintf("%q", k))
	}
	sort.Strings(out)
	return out
}

func writeMarkers(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "markers.yaml")
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// The ancestors of a folder are the visible ones only, topmost first: a person who was given a subtree sees the chain
// start at it, never at the folders above.
func TestFolderAncestorsStartWhereTheScopeStarts(t *testing.T) {
	ctx := context.Background()
	d := New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	ownerID, sourceID := seedSource(t, d, []seedFile{
		{"a/b/c/d", "x.txt", "h1", "text/plain", 1, 1},
		{"a/b/c", "y.txt", "h2", "text/plain", 1, 1},
		{"a", "z.txt", "h3", "text/plain", 1, 1},
	})
	if _, err := d.RebuildFolders(ctx, sourceID); err != nil {
		t.Fatal(err)
	}
	guestID, err := d.CreateUser(ctx, "guest")
	if err != nil {
		t.Fatal(err)
	}
	owner := authz.Compile(ownerID, []int{sourceID}, nil, nil, false)
	guest := authz.Compile(guestID, nil, []authz.Grant{{SourceID: sourceID, Prefix: "a/b", Perms: []authz.Perm{authz.Browse}}}, nil, false)

	chain := func(sc authz.Scope, path string) []string {
		t.Helper()
		f, err := d.GetFolderByPath(ctx, sc, "home", path)
		if err != nil {
			t.Fatalf("%q: %v", path, err)
		}
		as, err := d.FolderAncestors(ctx, sc, f)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, a := range as {
			out = append(out, fmt.Sprintf("%q", a.Path))
		}
		return out
	}
	if got := chain(owner, "a/b/c/d"); !reflect.DeepEqual(got, []string{`""`, `"a"`, `"a/b"`, `"a/b/c"`}) {
		t.Errorf("owner: %v", got)
	}
	if got := chain(owner, ""); len(got) != 0 {
		t.Errorf("the root has no ancestor: %v", got)
	}
	if got := chain(owner, "a"); !reflect.DeepEqual(got, []string{`""`}) {
		t.Errorf("a: %v", got)
	}
	if got := chain(guest, "a/b/c/d"); !reflect.DeepEqual(got, []string{`"a/b"`, `"a/b/c"`}) {
		t.Errorf("guest: %v", got)
	}
	if got := chain(guest, "a/b"); len(got) != 0 {
		t.Errorf("the top of a grant has no visible ancestor: %v", got)
	}
}
