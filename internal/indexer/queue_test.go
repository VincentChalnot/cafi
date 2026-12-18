package indexer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/processors"
)

func TestContentPolicySkipsProjectsAndManagedSubtrees(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, strings.Replace(basicConfig, "skip_projects = false", "skip_projects = true\nskip_paths = [\"home:Photos\"]", 1))
	e.index(e.write("Projets/app/go.mod", "module app\n"))
	inProject := e.index(e.write("Projets/app/notes/design.txt", "inside a project\n"))
	inPhotos := e.index(e.write("Photos/2019/itineraire.txt", "Tokyo, Kyoto, Osaka\n"))
	plain := e.index(e.write("Documents/lettre.txt", "a letter, outside everything\n"))
	// A dependency directory with no project around it (at the root of the source: it
	// has no parent folder to become one) is as much left alone as a project.
	e.index(e.write("vendor/acme/lib/composer.json", "{}\n"))
	inVendor := e.index(e.write("vendor/acme/lib/readme.txt", "someone else's documentation\n"))
	// A folder that merely carries the name is not one.
	inSuppliers := e.index(e.write("Documents/Vendor/commande.txt", "an order form\n"))
	// The same content under Photos and under Documents: indexed through the latter.
	shared := e.index(e.write("Photos/2019/copy.txt", "shared bytes\n"))
	e.index(e.write("Documents/shared.txt", "shared bytes\n"))
	if _, err := e.d.RebuildFolders(ctx, e.source); err != nil {
		t.Fatal(err)
	}

	// Folders are known: the queue holds them back before any sweep.
	e.run()
	for blob, want := range map[int]string{plain: db.QueueDone, shared: db.QueueDone, inProject: db.QueuePending, inPhotos: db.QueuePending,
		inVendor: db.QueuePending, inSuppliers: db.QueueDone} {
		if r := e.row(blob); r.Status != want {
			t.Errorf("blob %d: %+v, want %s", blob, r, want)
		}
	}
	if got := e.content(inProject); len(got) != 0 {
		t.Errorf("project content indexed: %q", got)
	}
	if got := e.content(inVendor); len(got) != 0 {
		t.Errorf("dependency directory content indexed: %q", got)
	}
	if got := e.content(inSuppliers); len(got) != 1 {
		t.Errorf("a folder called Vendor holding documents was left alone: %q", got)
	}
	e.svc.Sweep(ctx)
	if r := e.row(inProject); r.Status != db.QueueSkipped || r.Reason != db.SkipPolicy {
		t.Errorf("project row: %+v", r)
	}
	if r := e.row(inPhotos); r.Status != db.QueueSkipped || r.Reason != db.SkipPolicy {
		t.Errorf("Photos row: %+v", r)
	}
	if r := e.row(inVendor); r.Status != db.QueueSkipped || r.Reason != db.SkipPolicy {
		t.Errorf("vendor row: %+v", r)
	}

	// The project marker goes away (the folder is no longer a project): the file
	// is indexable again.
	if err := e.d.MarkFileDeleted(ctx, e.source, "Projets/app", "go.mod"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.d.RebuildFolders(ctx, e.source); err != nil {
		t.Fatal(err)
	}
	e.svc.Sweep(ctx)
	if r := e.row(inProject); r.Status != db.QueuePending {
		t.Errorf("revived row: %+v", r)
	}
	e.run()
	if got := e.content(inProject); len(got) != 1 {
		t.Errorf("revived file not indexed: %q", got)
	}
	// A blob with no live path left is skipped, not retried forever.
	if err := e.d.MarkFileDeleted(ctx, e.source, "Photos/2019", "itineraire.txt"); err != nil {
		t.Fatal(err)
	}
	e.svc.Sweep(ctx)
	if r := e.row(inPhotos); r.Status != db.QueueSkipped {
		t.Errorf("row: %+v", r)
	}
}

func (e *env) hashOf(blob int) string {
	e.t.Helper()
	var h string
	if err := e.d.Pool.QueryRow(context.Background(), `SELECT blake3 FROM blobs WHERE id = $1`, blob).Scan(&h); err != nil {
		e.t.Fatal(err)
	}
	return h
}

func TestOCRRunsOnlyWhenNothingElseProducedText(t *testing.T) {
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
`, marker), func(o *Options) { o.Imported = nil })
	withText := e.index(e.write("a.txt", "A real text layer, long enough to count as one.\n"))
	blank := e.index(e.write("b.txt", "  \n \n"))
	tooShort := e.index(e.write("c.txt", "ab\n"))
	importedOCR := e.index(e.write("d.txt", "\n\n  \n"))
	importedText := e.index(e.write("e.txt", " \n \n \n"))
	e.svc.opts.Imported = StaticImported{importedOCR: {"ocr"}, importedText: {"text"}}

	e.run()
	runs := map[string]bool{}
	b, _ := os.ReadFile(marker)
	for _, h := range strings.Fields(string(b)) {
		runs[h] = true
	}
	for name, tc := range map[string]struct {
		blob int
		ocr  bool
	}{"text layer": {withText, false}, "blank": {blank, true}, "shorter than min_text_chars": {tooShort, true},
		"imported OCR": {importedOCR, false}, "imported text": {importedText, false}} {
		if got := runs[e.hashOf(tc.blob)]; got != tc.ocr {
			t.Errorf("%s: OCR ran = %v, want %v", name, got, tc.ocr)
		}
		status := "skipped"
		if tc.ocr {
			status = "ok"
		}
		if e.count(`SELECT count(*) FROM processor_runs WHERE blob_id = $1 AND processor_code = 'ocr' AND status = $2`, tc.blob, status) != 1 {
			t.Errorf("%s: OCR run not recorded as %s", name, status)
		}
	}
	if got := e.content(blank); len(got) != 1 || !strings.HasPrefix(got[0], "ocr#0:recognised text") {
		t.Errorf("OCR text of a blank file: %q", got)
	}
	if len(runs) != 2 {
		t.Errorf("OCR ran on %d blobs, want 2", len(runs))
	}
}

func TestMetadataProcessorsStepAsideForAClientProbe(t *testing.T) {
	e := newEnv(t, `
[content]
skip_projects = false

[[processor]]
code = "exif"
match_mime = ["text/*"]
output = "json"
metadata_prefix = "exif."
skip_if_metadata = ["exif."]
command = ["sh", "-c", 'echo {\"Make\":\"Canon\",\"ISO\":400}', "sh"]
`)
	probed := e.index(e.write("a.txt", "probed by the client\n"))
	plain := e.index(e.write("b.txt", "not probed\n"))
	// What a client probe stored.
	if err := e.d.StoreResult(context.Background(), probed, db.ProcessorResult{Code: "client-probe", ConfigHash: "x", Status: "ok",
		Metadata: []db.MetaValue{{Key: "exif.Make", Value: "Nikon"}}}); err != nil {
		t.Fatal(err)
	}
	e.run()
	var make1, make2 string
	_ = e.d.Pool.QueryRow(context.Background(), `SELECT value FROM blob_metadata WHERE blob_id = $1 AND code = 'exif.Make'`, probed).Scan(&make1)
	_ = e.d.Pool.QueryRow(context.Background(), `SELECT value FROM blob_metadata WHERE blob_id = $1 AND code = 'exif.Make'`, plain).Scan(&make2)
	if make1 != "Nikon" || make2 != "Canon" {
		t.Errorf("probed %q (want the client's Nikon), plain %q (want Canon)", make1, make2)
	}
	var num *float64
	if err := e.d.Pool.QueryRow(context.Background(), `SELECT value_num FROM blob_metadata WHERE blob_id = $1 AND code = 'exif.ISO'`, plain).Scan(&num); err != nil || num == nil || *num != 400 {
		t.Errorf("typed value: %v %v", num, err)
	}
}

func TestLeasesSurviveRestartsAndPoisonedBlobsFail(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, basicConfig)
	blob := e.index(e.write("a.txt", "hello world, hello\n"))
	claim := func() *db.Claim {
		c, err := e.d.ClaimLocal(ctx, "worker-1", e.svc.Policy())
		if err != nil || c == nil {
			t.Fatalf("claim: %v %v", c, err)
		}
		return c
	}
	claim()
	if r := e.row(blob); r.Status != db.QueueProcessing {
		t.Fatalf("not leased: %+v", r)
	}
	if c, _ := e.d.ClaimLocal(ctx, "worker-2", e.svc.Policy()); c != nil {
		t.Error("a leased row was claimed twice")
	}
	// A fresh lease is not reclaimed; a stale one is, counting the attempt.
	if n, _ := e.d.ReclaimStale(ctx, time.Minute, 3); n != 0 {
		t.Error("fresh lease reclaimed")
	}
	backdate := func() {
		if _, err := e.d.Pool.Exec(ctx, `UPDATE index_queue SET locked_at = now() - interval '1 hour' WHERE blob_id = $1`, blob); err != nil {
			t.Fatal(err)
		}
	}
	backdate()
	e.svc.Sweep(ctx)
	if r := e.row(blob); r.Status != db.QueuePending || r.Attempts != 1 {
		t.Errorf("after one reclaim: %+v", r)
	}
	// A restart: whatever was in flight starts over, a crash during processing counts.
	claim()
	if n, err := e.d.ResetInFlight(ctx, 3); err != nil || n != 1 {
		t.Fatalf("reset: %d %v", n, err)
	}
	if r := e.row(blob); r.Status != db.QueuePending || r.Attempts != 2 {
		t.Errorf("after a restart: %+v", r)
	}
	// Staged/staging rows start over without penalty.
	if _, err := e.d.Pool.Exec(ctx, `UPDATE index_queue SET status = 'staged' WHERE blob_id = $1`, blob); err != nil {
		t.Fatal(err)
	}
	if _, err := e.d.ResetInFlight(ctx, 3); err != nil {
		t.Fatal(err)
	}
	if r := e.row(blob); r.Status != db.QueuePending || r.Attempts != 2 {
		t.Errorf("after a restart with a staged row: %+v", r)
	}
	// A blob that keeps killing its worker ends up failed instead of looping.
	claim()
	backdate()
	e.svc.Sweep(ctx)
	if r := e.row(blob); r.Status != db.QueueFailed || !strings.Contains(r.LastError, "lease expired") {
		t.Errorf("poisoned blob: %+v", r)
	}
	// A running job renews its lease.
	e2 := newEnv(t, basicConfig)
	b2 := e2.index(e2.write("b.txt", "renewed\n"))
	c := func() *db.Claim { c, _ := e2.d.ClaimLocal(ctx, "w", e2.svc.Policy()); return c }()
	_, _ = e2.d.Pool.Exec(ctx, `UPDATE index_queue SET locked_at = now() - interval '1 hour' WHERE blob_id = $1`, b2)
	if err := e2.d.Touch(ctx, c); err != nil {
		t.Fatal(err)
	}
	if n, _ := e2.d.ReclaimStale(ctx, time.Minute, 3); n != 0 {
		t.Error("a touched lease was reclaimed")
	}
}

func TestStaleProcessorsAreReportedAndReindexIsExplicit(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, basicConfig)
	blob := e.index(e.write("a.txt", "hello world, hello\n"))
	e.run()
	hashes := func(c *processors.Config) map[string]string {
		m := map[string]string{}
		for i := range c.Processors {
			m[c.Processors[i].Code] = c.Processors[i].Hash()
		}
		return m
	}
	if stale, _ := e.d.StaleProcessors(ctx, hashes(e.svc.opts.Config)); len(stale) != 0 {
		t.Fatalf("fresh results reported stale: %v", stale)
	}
	changed, err := processors.Parse([]byte(strings.Replace(basicConfig, `builtin = "text"`, "builtin = \"text\"\nbuiltin_max_bytes = \"3B\"", 1)), "t")
	if err != nil {
		t.Fatal(err)
	}
	stale, _ := e.d.StaleProcessors(ctx, hashes(changed))
	if stale["plaintext"] != 1 || len(stale) != 1 {
		t.Fatalf("stale: %v", stale)
	}
	// Nothing re-runs by itself...
	e.svc.opts.Config = changed
	e.svc.runner.Config = changed
	e.svc.Sweep(ctx)
	if e.run() != 0 {
		t.Error("a configuration change re-ran processors on its own")
	}
	// ...only an explicit reindex does, and it can be rehearsed.
	var p *processors.Processor
	for i := range changed.Processors {
		if changed.Processors[i].Code == "plaintext" {
			p = &changed.Processors[i]
		}
	}
	if n, _ := e.d.Reindex(ctx, "plaintext", p.Hash(), true, true); n != 1 {
		t.Errorf("dry run counts %d", n)
	}
	if r := e.row(blob); r.Status != db.QueueDone {
		t.Errorf("dry run changed the queue: %+v", r)
	}
	if n, _ := e.d.Reindex(ctx, "codehead", "x", false, false); n != 0 {
		t.Errorf("reindex of a processor that never ran: %d", n)
	}
	if n, err := e.d.Reindex(ctx, "plaintext", p.Hash(), true, false); err != nil || n != 1 {
		t.Fatalf("reindex: %d %v", n, err)
	}
	e.run()
	if got := e.content(blob); len(got) != 1 || got[0] != "plaintext#0:hel" {
		t.Errorf("content after reindex: %q", got)
	}
	if stale, _ := e.d.StaleProcessors(ctx, hashes(changed)); len(stale) != 0 {
		t.Errorf("still stale: %v", stale)
	}
}

func TestBackfillQueuesOldBlobsAndMatchesAgainAfterAConfigChange(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, basicConfig)
	// A blob recorded before content indexation existed: no queue row.
	rel := e.write("old/a.txt", "an old blob\n")
	p := filepath.Join(e.root, rel)
	hash := e.hashOfFile(p)
	id, _ := e.d.UpsertBlob(ctx, e.source, hash, "text/plain; charset=utf-8", 12)
	_ = e.d.UpsertFilePath(ctx, e.source, "old", "a.txt", id, 1)
	pdf, _ := e.d.UpsertBlob(ctx, e.source, "pdfhash", "application/pdf", 100)
	_ = e.d.UpsertFilePath(ctx, e.source, "old", "a.pdf", pdf, 1)
	e.svc.backfill(ctx)
	if r := e.row(id); r.Status != db.QueuePending {
		t.Errorf("old blob: %+v", r)
	}
	if r := e.row(pdf); r.Status != db.QueueSkipped || r.Reason != db.SkipNoProcessor {
		t.Errorf("pdf without a processor: %+v", r)
	}
	// The configuration gains a PDF processor: the skipped blob is matched again.
	cfg, err := processors.Parse([]byte(basicConfig+"\n[[processor]]\ncode = \"pdf\"\nmatch_mime = [\"application/pdf\"]\ncommand = [\"true\"]\n"), "t")
	if err != nil {
		t.Fatal(err)
	}
	e.svc.opts.Config = cfg
	e.svc.backfill(ctx)
	if r := e.row(pdf); r.Status != db.QueuePending {
		t.Errorf("pdf after the change: %+v", r)
	}
}

func (e *env) hashOfFile(p string) string {
	e.t.Helper()
	h, err := scannerHash(p)
	if err != nil {
		e.t.Fatal(err)
	}
	return h
}

// DBImported reads what the importers stored: only matched files, only text that is not empty.
func TestDBImportedReadsMatchedImportTexts(t *testing.T) {
	e := newEnv(t, "[content]\nskip_projects = false\n")
	ctx := context.Background()
	matched := e.index(e.write("a.txt", "one\n"))
	stale := e.index(e.write("b.txt", "two\n"))
	empty := e.index(e.write("c.txt", "three\n"))
	never := e.index(e.write("d.txt", "four\n"))
	var importID int
	if err := e.d.Pool.QueryRow(ctx, `INSERT INTO imports (kind, source_id, label) VALUES ('sist2', $1, 'x') RETURNING id`, e.source).Scan(&importID); err != nil {
		t.Fatal(err)
	}
	add := func(blob int, status, kind string, chars int) {
		var id int64
		if err := e.d.Pool.QueryRow(ctx, `INSERT INTO imported_files (import_id, external_id, folder, filename, size, mtime, status, reason, blob_id)
			VALUES ($1, $2, '', 'f', 1, 1, $3, 'test', $4) RETURNING id`, importID, fmt.Sprint(blob), status, blob).Scan(&id); err != nil {
			t.Fatal(err)
		}
		if _, err := e.d.Pool.Exec(ctx, `INSERT INTO imported_texts (imported_file_id, kind, content, char_count) VALUES ($1, $2, 'x', $3)`, id, kind, chars); err != nil {
			t.Fatal(err)
		}
	}
	add(matched, "matched", "ocr", 40)
	add(stale, "stale", "ocr", 40)
	add(empty, "matched", "ocr", 0)
	imp := DBImported{DB: e.d}
	for name, tc := range map[string]struct {
		blob  int
		kinds []string
		want  bool
	}{"matched ocr": {matched, []string{"text", "ocr"}, true}, "wrong kind": {matched, []string{"text"}, false},
		"stale": {stale, []string{"ocr"}, false}, "empty text": {empty, []string{"ocr"}, false}, "no import": {never, []string{"ocr"}, false}} {
		got, err := imp.Has(ctx, tc.blob, tc.kinds)
		if err != nil || got != tc.want {
			t.Errorf("%s: Has = %v, %v; want %v", name, got, err, tc.want)
		}
	}
}
