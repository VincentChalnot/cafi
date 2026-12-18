package sist2_test

import (
	"context"
	"crypto/sha1"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode"

	_ "modernc.org/sqlite"

	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/importer"
	"github.com/VincentChalnot/cafi/internal/importer/importertest"
	"github.com/VincentChalnot/cafi/internal/importer/sist2"
)

// fixtureDir holds scan.sist2 and search.sist2, built by the official sist2
// image on the fixtures tree (scripts/gen-sist2-fixture.sh). CI regenerates
// them and points CAFI_SIST2_FIXTURE_DIR at the result.
func fixtureDir() string {
	if d := os.Getenv("CAFI_SIST2_FIXTURE_DIR"); d != "" {
		return d
	}
	return "testdata"
}

// tree generates the fixtures tree the sist2 fixtures were built from.
func tree(t *testing.T) (string, *fixtures.Manifest) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	return root, m
}

func run(t *testing.T, w *importertest.World, src importer.Source) *importer.Report {
	t.Helper()
	rep, err := importer.Run(context.Background(), w.Pool, src, importer.Options{SourceID: w.SourceID})
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

// The scan index of the official sist2 image: every fixture file is matched on
// path, size and mtime to its own blob, with its text, metadata and SHA-1.
func TestScanIndexOfficialImage(t *testing.T) {
	root, m := tree(t)
	w := importertest.New(t)
	blobs := w.IndexManifest(m)

	src, err := sist2.Open(filepath.Join(fixtureDir(), "scan.sist2"))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if src.Layout() != sist2.LayoutScanIndex || !strings.HasPrefix(src.Version(), "4.") {
		t.Fatalf("layout %s, version %s", src.Layout(), src.Version())
	}
	rep := run(t, w, src)

	if rep.Matched != int64(len(m.Files)) || rep.Stale != 0 || rep.Orphan != 0 {
		t.Fatalf("matched/stale/orphan = %d/%d/%d, want %d/0/0 (stale fixtures? run scripts/gen-sist2-fixture.sh)",
			rep.Matched, rep.Stale, rep.Orphan, len(m.Files))
	}
	if rep.Skipped["archive_member"] == 0 {
		t.Error("the files inside archives must be skipped, and counted")
	}

	// Text goes to the right blob.
	readme := "Projets/api-factures/README.md"
	texts := w.BlobTexts(blobs[readme])
	disk, err := os.ReadFile(filepath.Join(root, readme))
	if err != nil {
		t.Fatal(err)
	}
	if len(texts) != 1 || texts[0].Kind != "text" {
		t.Fatalf("README text: %+v", texts)
	}
	// sist2 normalises the text (markup, line breaks): every word of the file must be there.
	for _, word := range strings.FieldsFunc(string(disk), func(r rune) bool { return !unicode.IsLetter(r) }) {
		if len([]rune(word)) >= 4 && !strings.Contains(texts[0].Content, word) {
			t.Errorf("word %q of the file is missing from the imported text %q", word, texts[0].Content)
		}
	}
	// ...and only there: no other blob carries that text.
	var elsewhere int
	if err := w.Pool.QueryRow(context.Background(), `
SELECT count(*) FROM imported_texts t JOIN imported_files f ON f.id = t.imported_file_id
 WHERE f.blob_id <> $1 AND t.content = $2`, blobs[readme], texts[0].Content).Scan(&elsewhere); err != nil {
		t.Fatal(err)
	}
	if elsewhere != 0 {
		t.Errorf("the README text is attached to %d other blobs", elsewhere)
	}

	// The SHA-1 sist2 computed is the SHA-1 of the file.
	sum := sha1.Sum(disk)
	var algo, val string
	if err := w.Pool.QueryRow(context.Background(), `
SELECT hash_algo, hash_value FROM imported_files WHERE blob_id = $1`, blobs[readme]).Scan(&algo, &val); err != nil {
		t.Fatal(err)
	}
	if algo != "sha1" || val != hex.EncodeToString(sum[:]) {
		t.Errorf("hash %s %s", algo, val)
	}

	// Image metadata (width, height) is kept as metadata, and no text is dropped into metadata.
	var withMeta, contentInMeta int
	if err := w.Pool.QueryRow(context.Background(), `
SELECT count(*) FILTER (WHERE data ? 'width'), count(*) FILTER (WHERE data ? 'content') FROM imported_metadata`).Scan(&withMeta, &contentInMeta); err != nil {
		t.Fatal(err)
	}
	if withMeta == 0 || contentInMeta != 0 {
		t.Errorf("metadata with width %d, with content %d", withMeta, contentInMeta)
	}
}

// A file whose size or mtime differs from what sist2 saw inherits nothing,
// even though its path is the same.
func TestModifiedFileInheritsNothing(t *testing.T) {
	_, m := tree(t)
	w := importertest.New(t)
	blobs := w.IndexManifest(m)
	const target = "Projets/api-factures/README.md"
	// The file changed after the sist2 scan: new content, size and mtime, so a new blob.
	f := m.File(target)
	changed := w.Index(target, "ffff"+f.Blake3[4:], f.Size+7, f.Mtime+3600)
	if changed == blobs[target] {
		t.Fatal("setup: expected a new blob")
	}

	src, err := sist2.Open(filepath.Join(fixtureDir(), "scan.sist2"))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	rep := run(t, w, src)
	if rep.Stale != 1 || rep.Reasons["stale/size_and_mtime_changed"] != 1 || rep.Matched != int64(len(m.Files))-1 {
		t.Fatalf("report: %+v", rep)
	}
	if got := w.BlobTexts(changed); len(got) != 0 {
		t.Errorf("the modified file inherited %v", got)
	}
	if got := w.BlobTexts(blobs[target]); len(got) != 0 {
		t.Errorf("the superseded blob must not match either (its path now points elsewhere): %v", got)
	}
	// Its neighbours are unaffected.
	if got := w.BlobTexts(blobs["Projets/api-factures/Makefile"]); len(got) != 1 {
		t.Errorf("neighbour lost its text: %v", got)
	}
}

// The search index of sist2 4.2 holds no text: metadata and hashes only.
func TestSearchIndexOfficialImage(t *testing.T) {
	_, m := tree(t)
	w := importertest.New(t)
	w.IndexManifest(m)
	src, err := sist2.Open(filepath.Join(fixtureDir(), "search.sist2"))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if src.Layout() != sist2.LayoutSearchIndex {
		t.Fatalf("layout %s", src.Layout())
	}
	rep := run(t, w, src)
	if rep.Matched != int64(len(m.Files)) || rep.Orphan != 0 || rep.Stale != 0 {
		t.Errorf("report: %+v", rep)
	}
	if n := rep.Texts["text"] + rep.Texts["ocr"]; n != 0 {
		t.Errorf("%d texts from an index that has none", n)
	}
}

// realDumpDDL is the schema of a real sqlite-index file (sist2 4.0 era), where
// the text lives in json_data. Copied from the structure of such a dump.
const realDumpDDL = `
CREATE TABLE document_index (id INTEGER PRIMARY KEY, index_id INTEGER NOT NULL, size INTEGER NOT NULL, name TEXT NOT NULL, path TEXT NOT NULL, mtime INTEGER NOT NULL, mime TEXT, thumbnail_count INTEGER NOT NULL, json_data TEXT NOT NULL);
CREATE TABLE stats (mtime_min INTEGER, mtime_max INTEGER);
CREATE TABLE path_index (path TEXT, index_id INTEGER, count INTEGER NOT NULL, depth INTEGER NOT NULL, PRIMARY KEY (path, index_id));
CREATE TABLE mime_index (index_id INTEGER, mime TEXT, count INTEGER, PRIMARY KEY(index_id, mime));
CREATE TABLE tag (id INTEGER NOT NULL, index_id INTEGER NOT NULL, tag TEXT NOT NULL, PRIMARY KEY (id, tag));
CREATE TABLE embedding (id INTEGER REFERENCES document_index(id), model_id INTEGER NOT NULL REFERENCES model(id), start INTEGER NOT NULL, end INTEGER, embedding BLOB NOT NULL, PRIMARY KEY (id, model_id, start));
CREATE TABLE model (id INTEGER PRIMARY KEY CHECK (id > 0 AND id < 1000), size INTEGER NOT NULL);
`

// The layout of the real dump: name, path and extension are separate, the
// text is in json_data.content, archive members are skipped, a directory
// named "C#" is not an archive.
func TestRealDumpLayout(t *testing.T) {
	file := filepath.Join(t.TempDir(), "real.sist2")
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(realDumpDDL); err != nil {
		t.Fatal(err)
	}
	type doc struct {
		id                 int
		dir, name, ext     string
		size, mtime        int64
		mime, content, sum string
	}
	docs := []doc{
		{1, "Documents/Taxes", "avis", "pdf", 100, 1000, "application/pdf", "Avis d'imposition texte", strings.Repeat("a", 40)},
		{2, "Photos", "scan", "jpg", 200, 2000, "image/jpeg", "TEXTE LU PAR OCR", ""},
		{3, "", "top", "txt", 10, 3000, "text/plain", "at the root", ""},
		{4, "Dev/C#", "main", "cs", 30, 4000, "text/plain", "class A {}", ""},
		{5, "Downloads/a.zip#", "inner", "txt", 5, 5000, "text/plain", "inside an archive", ""},
		{6, "Documents", "LICENSE", "", 7, 6000, "text/plain", "no extension", ""},
		{7, "Documents", "stale", "txt", 8, 7000, "text/plain", "was larger", ""},
	}
	for _, d := range docs {
		js := fmt.Sprintf(`{"extension":%q,"name":%q,"path":%q,"content":%q`, d.ext, d.name, d.dir, d.content)
		if d.sum != "" {
			js += fmt.Sprintf(`,"checksum":%q`, d.sum)
		}
		js += `,"width":640}`
		if _, err := db.Exec(`INSERT INTO document_index (id, index_id, size, name, path, mtime, mime, thumbnail_count, json_data) VALUES (?,?,?,?,?,?,?,0,?)`,
			d.id, 1, d.size, d.name, d.dir, d.mtime, d.mime, js); err != nil {
			t.Fatal(err)
		}
	}
	_ = db.Close()

	w := importertest.New(t)
	b1 := w.Index("Documents/Taxes/avis.pdf", "h1", 100, 1000)
	b2 := w.Index("Photos/scan.jpg", "h2", 200, 2000)
	b3 := w.Index("top.txt", "h3", 10, 3000)
	b4 := w.Index("Dev/C#/main.cs", "h4", 30, 4000)
	b6 := w.Index("Documents/LICENSE", "h6", 7, 6000)
	b7 := w.Index("Documents/stale.txt", "h7", 9, 7000) // one byte larger than sist2 saw

	src, err := sist2.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	rep := run(t, w, src)
	if rep.Matched != 5 || rep.Stale != 1 || rep.Orphan != 0 || rep.Skipped["archive_member"] != 1 {
		t.Fatalf("report: %+v", rep)
	}
	want := map[int]importertest.Text{
		b1: {Kind: "text", Content: "Avis d'imposition texte"},
		b2: {Kind: "ocr", Content: "TEXTE LU PAR OCR"}, // sist2 only has text for an image through OCR
		b3: {Kind: "text", Content: "at the root"},
		b4: {Kind: "text", Content: "class A {}"},
		b6: {Kind: "text", Content: "no extension"},
	}
	for blob, x := range want {
		if got := w.BlobTexts(blob); len(got) != 1 || got[0] != x {
			t.Errorf("blob %d: %+v, want %+v", blob, got, x)
		}
	}
	if got := w.BlobTexts(b7); len(got) != 0 {
		t.Errorf("the stale file inherited %v", got)
	}
}

func TestNotASist2File(t *testing.T) {
	file := filepath.Join(t.TempDir(), "other.db")
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE document_index (id INTEGER PRIMARY KEY, path TEXT)`); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	if _, err := sist2.Open(file); err == nil || !strings.Contains(err.Error(), "unsupported sist2 index format") {
		t.Errorf("missing columns must be an explicit error, got %v", err)
	}
	empty := filepath.Join(t.TempDir(), "empty.db")
	db, _ = sql.Open("sqlite", empty)
	_, _ = db.Exec(`CREATE TABLE t (x)`)
	_ = db.Close()
	if _, err := sist2.Open(empty); err == nil || !strings.Contains(err.Error(), "not a sist2") {
		t.Errorf("got %v", err)
	}
}

// The index file is opened read-only: no journal is created and the bytes do not change.
func TestOpenDoesNotModifyTheFile(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(fixtureDir(), "scan.sist2")
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "scan.sist2")
	if err := os.WriteFile(file, data, 0o444); err != nil {
		t.Fatal(err)
	}
	s, err := sist2.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Scan(context.Background(), func(importer.Meta) error { return nil }); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	entries, _ := os.ReadDir(dir)
	after, _ := os.ReadFile(file)
	if len(entries) != 1 || string(after) != string(data) {
		t.Errorf("directory has %d entries, content changed: %v", len(entries), string(after) != string(data))
	}
}
