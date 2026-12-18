package indexer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/importer"
)

// importSource serves fixed records, as an importer reads them from Sist2 or Immich.
type importSource struct {
	metas []importer.Meta
	texts map[string]string // external id -> OCR text
}

func (importSource) Kind() string              { return importer.KindSist2 }
func (importSource) Version() string           { return "test" }
func (importSource) Skipped() map[string]int64 { return map[string]int64{} }
func (s importSource) Scan(_ context.Context, fn func(importer.Meta) error) error {
	for _, m := range s.metas {
		if err := fn(m); err != nil {
			return err
		}
	}
	return nil
}
func (s importSource) Details(_ context.Context, ids []string, fn func(importer.Detail) error) error {
	for _, id := range ids {
		if t, ok := s.texts[id]; ok {
			if err := fn(importer.Detail{ExternalID: id, Texts: map[string]string{"ocr": t}}); err != nil {
				return err
			}
		}
	}
	return nil
}

// The glue of C3 and C4 end to end: files are imported by the real importer
// (matched on path, size and mtime), then the real queue runs the OCR processor
// with skip_if_imported. OCR is spared where an import describes the file as it
// is, and runs where the file changed after the import (the import is "stale":
// it does not describe the current bytes) or was never imported.
func TestOCRIsSkippedWhenAnImportCoversTheFileAsItIs(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "ocr-runs")
	e := newEnv(t, fmt.Sprintf(`
[content]
skip_projects = false
min_text_chars = 20

[[processor]]
code = "text"
match_mime = ["text/*"]
priority = 10
builtin = "text"

[[processor]]
code = "ocr"
match_mime = ["text/*"]
priority = 90
command = ["sh", "-c", '''echo "$1" >> %s; echo "recognised text from the scan"''', "sh", "{blake3}"]
skip_if_content_from = ["text"]
skip_if_imported = ["text", "ocr"]
`, marker), func(o *Options) { o.Imported = DBImported{DB: o.DB} })

	// Blank "scans": the text layer gives nothing, so OCR is what would run.
	covered := e.index(e.write("scans/covered.txt", " \n \n"))
	changed := e.index(e.write("scans/changed.txt", "  \n  \n"))
	never := e.index(e.write("scans/never.txt", "   \n   \n"))

	stat := func(rel string) (int64, int64) {
		info, err := os.Stat(filepath.Join(e.root, rel))
		if err != nil {
			t.Fatal(err)
		}
		return info.Size(), info.ModTime().Unix()
	}
	cs, cm := stat("scans/covered.txt")
	hs, hm := stat("scans/changed.txt")
	src := importSource{
		metas: []importer.Meta{
			{ExternalID: "1", Path: "scans/covered.txt", Size: cs, Mtime: cm, Mime: "text/plain"},
			// What Sist2 read an hour before the file was modified.
			{ExternalID: "2", Path: "scans/changed.txt", Size: hs, Mtime: hm - 3600, Mime: "text/plain"},
		},
		texts: map[string]string{"1": "text recognised by sist2", "2": "older text of the file"},
	}
	rep, err := importer.Run(context.Background(), e.d.Pool, src, importer.Options{SourceID: e.source})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Matched != 1 || rep.Stale != 1 || rep.Reasons["stale/mtime_changed"] != 1 {
		t.Fatalf("import: %+v", rep)
	}

	e.run()
	runs := map[string]bool{}
	b, _ := os.ReadFile(marker)
	for _, h := range strings.Fields(string(b)) {
		runs[h] = true
	}
	for name, tc := range map[string]struct {
		blob int
		ocr  bool
	}{"imported and unchanged": {covered, false}, "changed after the import": {changed, true}, "never imported": {never, true}} {
		if got := runs[e.hashOf(tc.blob)]; got != tc.ocr {
			t.Errorf("%s: OCR ran = %v, want %v", name, got, tc.ocr)
		}
	}
}
