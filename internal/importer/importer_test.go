package importer_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/importer"
	"github.com/VincentChalnot/cafi/internal/importer/importertest"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

// fakeSource serves a fixed list of records.
type fakeSource struct {
	metas   []importer.Meta
	details map[string]importer.Detail
	failAt  int // fail Scan after this many records (0: never)
}

func (f *fakeSource) Kind() string              { return importer.KindSist2 }
func (f *fakeSource) Version() string           { return "fake" }
func (f *fakeSource) Skipped() map[string]int64 { return map[string]int64{} }
func (f *fakeSource) Scan(_ context.Context, fn func(importer.Meta) error) error {
	for i, m := range f.metas {
		if f.failAt > 0 && i == f.failAt {
			return errors.New("boom")
		}
		if err := fn(m); err != nil {
			return err
		}
	}
	return nil
}
func (f *fakeSource) Details(_ context.Context, ids []string, fn func(importer.Detail) error) error {
	for _, id := range ids {
		if d, ok := f.details[id]; ok {
			if err := fn(d); err != nil {
				return err
			}
		}
	}
	return nil
}

// world adds the helpers of this package's tests to the shared test world.
type world struct {
	*importertest.World
	t        *testing.T
	pool     *pgxpool.Pool
	d        *db.DB
	sourceID int
}

func newWorld(t *testing.T) *world {
	t.Helper()
	w := importertest.New(t)
	return &world{World: w, t: t, pool: w.Pool, d: w.DB, sourceID: w.SourceID}
}

func (w *world) index(rel, blake3 string, size, mtime int64) int {
	return w.Index(rel, blake3, size, mtime)
}

func (w *world) run(src importer.Source, maps ...importer.PrefixMap) *importer.Report {
	w.t.Helper()
	rep, err := importer.Run(context.Background(), w.pool, src, importer.Options{SourceID: w.sourceID, Maps: maps})
	if err != nil {
		w.t.Fatal(err)
	}
	return rep
}

// textsOfBlob lists the texts a consumer sees for a blob.
func (w *world) textsOfBlob(blob int) []string {
	var out []string
	for _, c := range w.BlobTexts(blob) {
		out = append(out, c.Content)
	}
	return out
}

func detail(id, text string) importer.Detail {
	return importer.Detail{ExternalID: id, Texts: map[string]string{"text": text}}
}

func TestConcurrentFirstImportsReplaceOneCompleteGeneration(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	run := func(label, prefix string) error {
		src := &fakeSource{metas: []importer.Meta{{ExternalID: prefix + "1", Path: "/data/x"}, {ExternalID: prefix + "2", Path: "/data/y"}}}
		_, err := importer.Run(ctx, w.pool, src, importer.Options{SourceID: w.sourceID, Label: label, Maps: []importer.PrefixMap{{From: "/data"}}})
		return err
	}
	// Hold the first run after replacement, immediately before publication.
	barrier := testdb.Hold(t, w.pool, `BEFORE UPDATE ON imports FOR EACH ROW WHEN (NEW.label = 'shared')`)
	results := make(chan error, 2)
	go func() { results <- run("shared", "A") }()
	barrier.Wait(1)
	go func() { results <- run("shared", "B") }()
	barrier.Wait(2)
	if err := run("other", "C"); err != nil {
		t.Fatal(err)
	}
	barrier.Release()
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var generations int
	var files string
	if err := w.pool.QueryRow(ctx, `SELECT count(DISTINCT i.id), string_agg(f.external_id, ',' ORDER BY f.external_id)
  FROM imports i JOIN imported_files f ON f.import_id=i.id WHERE i.finished_at IS NOT NULL`).Scan(&generations, &files); err != nil {
		t.Fatal(err)
	}
	if generations != 2 || files != "B1,B2,C1,C2" {
		t.Fatalf("published %d generations: %s", generations, files)
	}
}

func TestStatuses(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	bOK := w.index("docs/ok.txt", "b1", 10, 1000)
	w.index("docs/size.txt", "b2", 20, 1000)
	w.index("docs/mtime.txt", "b3", 30, 1000)
	w.index("docs/both.txt", "b4", 40, 1000)
	w.index("docs/nosize.txt", "b5", 50, 1000)
	w.index("gone.txt", "b6", 60, 1000)
	if err := w.d.MarkFileDeleted(ctx, w.sourceID, "", "gone.txt"); err != nil {
		t.Fatal(err)
	}
	w.index("top.txt", "b7", 70, 1000) // a file at the source root

	src := &fakeSource{
		metas: []importer.Meta{
			{ExternalID: "1", Path: "/data/docs/ok.txt", Size: 10, Mtime: 1000},
			{ExternalID: "2", Path: "/data/docs/size.txt", Size: 21, Mtime: 1000},
			{ExternalID: "3", Path: "/data/docs/mtime.txt", Size: 30, Mtime: 1001},
			{ExternalID: "4", Path: "/data/docs/both.txt", Size: 41, Mtime: 1001},
			{ExternalID: "5", Path: "/data/docs/nosize.txt", Size: -1, Mtime: 1000},
			{ExternalID: "6", Path: "/data/gone.txt", Size: 60, Mtime: 1000},
			{ExternalID: "7", Path: "/data/never-scanned.txt", Size: 5, Mtime: 1000},
			{ExternalID: "8", Path: "/data/top.txt", Size: 70, Mtime: 1000},
			{ExternalID: "9", Path: "/elsewhere/docs/ok.txt", Size: 10, Mtime: 1000},
		},
		details: map[string]importer.Detail{},
	}
	for _, id := range []string{"1", "2", "3", "4", "5", "6", "7", "8"} {
		src.details[id] = detail(id, "text of "+id)
	}
	rep := w.run(src, importer.PrefixMap{From: "/data", To: ""})

	if rep.Read != 9 || rep.OutsideMap != 1 || rep.Imported != 8 {
		t.Errorf("read/outside/imported = %d/%d/%d, want 9/1/8", rep.Read, rep.OutsideMap, rep.Imported)
	}
	if rep.Matched != 2 || rep.Stale != 4 || rep.Orphan != 2 {
		t.Errorf("matched/stale/orphan = %d/%d/%d, want 2/4/2", rep.Matched, rep.Stale, rep.Orphan)
	}
	for k, want := range map[string]int64{
		"matched/same_path_size_mtime": 2, "stale/size_changed": 1, "stale/mtime_changed": 1,
		"stale/size_and_mtime_changed": 1, "stale/unknown_size": 1, "orphan/deleted": 1, "orphan/not_indexed": 1,
	} {
		if rep.Reasons[k] != want {
			t.Errorf("reason %s = %d, want %d", k, rep.Reasons[k], want)
		}
	}
	// Details only for matched files: the other five texts were never stored.
	if rep.Texts["text"] != 2 {
		t.Errorf("texts stored for %d files, want 2 (matched only)", rep.Texts["text"])
	}
	if got := w.textsOfBlob(bOK); len(got) != 1 || got[0] != "text of 1" {
		t.Errorf("texts of the matched blob: %v", got)
	}
	var withBlob int
	if err := w.pool.QueryRow(ctx, `SELECT count(*) FROM imported_files WHERE blob_id IS NOT NULL AND status <> 'matched'`).Scan(&withBlob); err != nil {
		t.Fatal(err)
	}
	if withBlob != 0 {
		t.Errorf("%d unmatched records are attached to a blob", withBlob)
	}
	// By first-level folder: "docs" and the root.
	got := map[string]importer.TopLevel{}
	for _, tl := range rep.ByTopLevel {
		got[tl.Folder] = tl
	}
	if got["docs"].Matched != 1 || got["docs"].Stale != 4 || got["(root)"].Matched != 1 || got["(root)"].Orphan != 2 {
		t.Errorf("by top level: %+v", rep.ByTopLevel)
	}
}

// A file modified after the external tool saw it inherits nothing, whether
// the change reached Cafi before or after the import.
func TestModifiedFileInheritsNothing(t *testing.T) {
	w := newWorld(t)
	oldBlob := w.index("report.txt", "old", 10, 1000)
	src := &fakeSource{
		metas:   []importer.Meta{{ExternalID: "1", Path: "report.txt", Size: 10, Mtime: 1000, DuplicateGroup: "g"}},
		details: map[string]importer.Detail{"1": detail("1", "the old text")},
	}
	if rep := w.run(src); rep.Matched != 1 {
		t.Fatalf("first import: %+v", rep)
	}
	if got := w.textsOfBlob(oldBlob); len(got) != 1 {
		t.Fatalf("old blob should carry the text: %v", got)
	}

	// The file is modified and rescanned: new content, size and mtime.
	newBlob := w.index("report.txt", "new", 12, 2000)
	if newBlob == oldBlob {
		t.Fatal("test setup: the new content must be a new blob")
	}
	if got := w.textsOfBlob(newBlob); len(got) != 0 {
		t.Errorf("a blob created after the import inherited %v", got)
	}

	// Importing again: the same record no longer matches, and nothing is attached to the new blob.
	rep := w.run(src)
	if rep.Matched != 0 || rep.Stale != 1 || rep.Reasons["stale/size_and_mtime_changed"] != 1 {
		t.Errorf("second import: %+v", rep)
	}
	if got := w.textsOfBlob(newBlob); len(got) != 0 {
		t.Errorf("modified file inherited %v on re-import", got)
	}
	if got := w.textsOfBlob(oldBlob); len(got) != 0 {
		t.Errorf("the replaced import must not leave texts behind: %v", got)
	}
	var imports int
	if err := w.pool.QueryRow(context.Background(), `SELECT count(*) FROM imports`).Scan(&imports); err != nil {
		t.Fatal(err)
	}
	if imports != 1 {
		t.Errorf("%d imports kept, want 1 (a re-import replaces the previous one)", imports)
	}

	// Same path, same size, different mtime only: still no match.
	w.index("report.txt", "newer", 12, 3000)
	src.metas[0].Size, src.metas[0].Mtime = 12, 2000
	if rep := w.run(src); rep.Matched != 0 || rep.Reasons["stale/mtime_changed"] != 1 {
		t.Errorf("mtime-only change: %+v", rep)
	}
}

// Files scanned after a first import are picked up by the next one.
func TestLaterScanBecomesMatched(t *testing.T) {
	w := newWorld(t)
	src := &fakeSource{
		metas:   []importer.Meta{{ExternalID: "1", Path: "late.txt", Size: 3, Mtime: 5}},
		details: map[string]importer.Detail{"1": detail("1", "late text")},
	}
	if rep := w.run(src); rep.Orphan != 1 || rep.Reasons["orphan/not_indexed"] != 1 {
		t.Fatalf("before the scan: %+v", rep)
	}
	blob := w.index("late.txt", "x", 3, 5)
	if rep := w.run(src); rep.Matched != 1 {
		t.Fatalf("after the scan: %+v", rep)
	}
	if got := w.textsOfBlob(blob); len(got) != 1 {
		t.Errorf("texts: %v", got)
	}
}

// A failing source leaves the database as it was, previous import included.
func TestFailedImportChangesNothing(t *testing.T) {
	w := newWorld(t)
	blob := w.index("a.txt", "a", 1, 1)
	good := &fakeSource{
		metas:   []importer.Meta{{ExternalID: "1", Path: "a.txt", Size: 1, Mtime: 1}},
		details: map[string]importer.Detail{"1": detail("1", "kept")},
	}
	w.run(good)
	bad := &fakeSource{metas: []importer.Meta{{ExternalID: "1", Path: "a.txt", Size: 1, Mtime: 1}, {ExternalID: "2", Path: "b.txt", Size: 1, Mtime: 1}}, failAt: 1}
	if _, err := importer.Run(context.Background(), w.pool, bad, importer.Options{SourceID: w.sourceID}); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("want the source error, got %v", err)
	}
	if got := w.textsOfBlob(blob); len(got) != 1 || got[0] != "kept" {
		t.Errorf("previous import damaged: %v", got)
	}
	var files int
	if err := w.pool.QueryRow(context.Background(), `SELECT count(*) FROM imported_files`).Scan(&files); err != nil {
		t.Fatal(err)
	}
	if files != 1 {
		t.Errorf("%d imported_files after a failed run, want 1", files)
	}
}

// Another source (or label) is untouched by an import.
func TestImportsAreScoped(t *testing.T) {
	w := newWorld(t)
	blob := w.index("a.txt", "a", 1, 1)
	src := &fakeSource{
		metas:   []importer.Meta{{ExternalID: "1", Path: "a.txt", Size: 1, Mtime: 1}},
		details: map[string]importer.Detail{"1": detail("1", "labelled")},
	}
	if _, err := importer.Run(context.Background(), w.pool, src, importer.Options{SourceID: w.sourceID, Label: "one"}); err != nil {
		t.Fatal(err)
	}
	if _, err := importer.Run(context.Background(), w.pool, src, importer.Options{SourceID: w.sourceID, Label: "two"}); err != nil {
		t.Fatal(err)
	}
	if got := w.textsOfBlob(blob); len(got) != 2 {
		t.Errorf("two labels should coexist: %v", got)
	}
}
