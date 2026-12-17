package indexer

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

const basicConfig = `
[content]
skip_projects = false

[[processor]]
code = "plaintext"
match_mime = ["text/*"]
exclude_extension = [".go"]
builtin = "text"

[[processor]]
code = "codehead"
match_extension = [".go"]
builtin = "head"
builtin_lines = 2

[[processor]]
code = "docx"
match_extension = [".docx"]
builtin = "docx"

[[processor]]
code = "odt"
match_extension = [".odt"]
builtin = "odt"
`

func zipBytes(t *testing.T, entries map[string]string) string {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for n, c := range entries {
		w, _ := zw.Create(n)
		_, _ = w.Write([]byte(c))
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func TestLocalSourceIsExtractedWithNoClient(t *testing.T) {
	e := newEnv(t, basicConfig)
	txt := e.index(e.write("Notes/todo.txt", "- appeler le garage\n- renouveler passeport\n"))
	md := e.index(e.write("Recettes/tarte.md", "# Tarte aux pommes\n\nIngrédients : 6 pommes.\n"))
	code := e.index(e.write("src/main.go", "package main\n\nfunc main() {}\n// more\n"))
	docx := e.index(e.write("Lettres/resiliation.docx", zipBytes(t, map[string]string{
		"word/document.xml": `<w:document xmlns:w="x"><w:body><w:p><w:r><w:t>Madame, Monsieur,</w:t></w:r></w:p><w:p><w:r><w:t>Je souhaite résilier.</w:t></w:r></w:p></w:body></w:document>`})))
	odt := e.index(e.write("CV/cv.odt", zipBytes(t, map[string]string{
		"content.xml": `<office:document-content xmlns:office="o" xmlns:text="t"><office:body><office:text><text:p>Curriculum vitae</text:p></office:text></office:body></office:document-content>`})))
	fakeDocx := e.index(e.write("Lettres/lettre.docx", "Madame, Monsieur,\nJe souhaite résilier mon abonnement.\n"))
	image := e.index(e.write("Photos/x.jpg", "\xff\xd8\xff\xe0 not really a jpeg"))

	if n := e.run(); n != 6 {
		t.Fatalf("processed %d blobs, want 6 (the image matches nothing)", n)
	}
	for blob, want := range map[int]string{
		txt:  "plaintext#0:- appeler le garage\n- renouveler passeport",
		md:   "plaintext#0:# Tarte aux pommes\n\nIngrédients : 6 pommes.",
		code: "codehead#0:package main\n",
		docx: "docx#0:Madame, Monsieur,\nJe souhaite résilier.",
		odt:  "odt#0:Curriculum vitae",
		// A "docx" that is plain text: the text processor reads it, the docx one steps aside.
		fakeDocx: "plaintext#0:Madame, Monsieur,\nJe souhaite résilier mon abonnement.",
	} {
		got := e.content(blob)
		if len(got) != 1 || !strings.HasPrefix(got[0], strings.TrimRight(want, "\n")) {
			t.Errorf("blob %d: %q, want %q", blob, got, want)
		}
		if r := e.row(blob); r.Status != db.QueueDone {
			t.Errorf("blob %d: %+v", blob, r)
		}
		if errs := e.errorsOf(blob); len(errs) != 0 {
			t.Errorf("blob %d: errors %v", blob, errs)
		}
	}
	if r := e.row(image); r.Status != db.QueueSkipped || r.Reason != db.SkipNoProcessor {
		t.Errorf("image: %+v", r)
	}
	if e.count(`SELECT count(*) FROM processor_runs WHERE blob_id = $1 AND processor_code = 'docx' AND status = 'skipped'`, fakeDocx) != 1 {
		t.Error("the docx processor did not record that it stepped aside")
	}
	// The head processor kept only the header.
	if got := e.content(code)[0]; strings.Contains(got, "more") {
		t.Errorf("code header: %q", got)
	}
	// No snapshots remain after processing.
	if es, _ := os.ReadDir(e.staging.Dir()); len(es) != 0 {
		t.Errorf("staging not empty: %v", es)
	}
	// A second run finds nothing to do.
	if n := e.run(); n != 0 {
		t.Errorf("second run processed %d", n)
	}
}

func TestSmallInformativeFilesComeFirst(t *testing.T) {
	e := newEnv(t, basicConfig+`
[[processor]]
code = "any"
match_mime = ["image/*", "audio/*", "application/pdf"]
command = ["true"]
`)
	big := e.index(e.write("a/big.txt", strings.Repeat("x\n", 600<<10)))
	small := e.index(e.write("a/small.txt", "small\n"))
	medium := e.index(e.write("a/medium.txt", strings.Repeat("m\n", 100<<10)))
	img := e.index(e.write("a/p.png", "\x89PNG\r\n\x1a\n"))
	var order []int
	for {
		c, err := e.d.ClaimLocal(context.Background(), "t", e.svc.Policy())
		if err != nil {
			t.Fatal(err)
		}
		if c == nil {
			break
		}
		order = append(order, c.BlobID)
	}
	want := []int{small, medium, big, img}
	if len(order) != 4 || order[0] != want[0] || order[1] != want[1] || order[2] != want[2] || order[3] != want[3] {
		t.Errorf("claim order %v, want %v (small text, medium text, big text, then the image)", order, want)
	}
	if Priority("video/mp4", 1<<10) <= Priority("image/png", 1<<10) || Priority("image/png", 1<<10) <= Priority("application/pdf", 20<<20) {
		t.Error("documents must precede images, images video")
	}
}

func TestChangedFileIsNeverIndexedUnderTheWrongHash(t *testing.T) {
	e := newEnv(t, basicConfig)
	rel := e.write("Notes/a.txt", "original content\n")
	blob := e.index(rel)
	// The file changes after the scan (same size, newer mtime).
	p := filepath.Join(e.root, rel)
	if err := os.WriteFile(p, []byte("changed  content\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(time.Hour)
	if err := os.Chtimes(p, future, future); err != nil {
		t.Fatal(err)
	}
	e.run()
	r := e.row(blob)
	if r.Status != db.QueuePending || r.Attempts != 1 || !strings.Contains(r.LastError, "no longer matches the hash") {
		t.Errorf("row: %+v", r)
	}
	if got := e.content(blob); len(got) != 0 {
		t.Errorf("content stored for the wrong hash: %q", got)
	}
	if errs := e.errorsOf(blob); len(errs) != 1 || !strings.Contains(errs[0], "/4:") {
		t.Errorf("errors: %v", errs)
	}
	// Retried only after the delay.
	if e.run() != 0 {
		t.Error("retried at once")
	}
	// The mtime alone changing is not a change: the hash decides.
	rel2 := e.write("Notes/b.txt", "same\n")
	blob2 := e.index(rel2)
	if err := os.Chtimes(filepath.Join(e.root, rel2), future, future); err != nil {
		t.Fatal(err)
	}
	e.run()
	if got := e.content(blob2); len(got) != 1 {
		t.Errorf("touched file not indexed: %q (%+v)", got, e.row(blob2))
	}
}

// Two copies of one blob; one is replaced by other bytes of the same length
// and the same second-resolution mtime. The scan could not tell: nothing
// computed from the replacement may be stored under the original hash.
func TestAReplacementWithTheSameSizeAndMtimeNeverReachesTheSharedBlob(t *testing.T) {
	e := newEnv(t, basicConfig)
	first := e.write("Notes/a.txt", "original content\n")
	second := e.write("Copies/a.txt", "original content\n")
	blob := e.index(first)
	if other := e.index(second); other != blob {
		t.Fatalf("copies are two blobs: %d %d", blob, other)
	}
	for _, rel := range []string{first, second} {
		p := filepath.Join(e.root, rel)
		info, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("REPLACED content\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, info.ModTime(), info.ModTime()); err != nil {
			t.Fatal(err)
		}
		break // only one copy is replaced
	}
	e.run()
	for _, block := range e.content(blob) {
		if strings.Contains(block, "REPLACED") {
			t.Fatalf("the replacement was published under the original blob: %q", block)
		}
	}
}

func TestSymlinkOutOfTheSourceIsRefused(t *testing.T) {
	e := newEnv(t, basicConfig)
	secret := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(secret, []byte("top secret\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(e.root, "Notes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(e.root, "Notes", "link.txt")); err != nil {
		t.Fatal(err)
	}
	// As if a scan had indexed the target's content under this path.
	blob := e.record(e.source, "Notes", "link.txt", "deadbeef", "text/plain; charset=utf-8", 11, 1)
	e.run()
	if r := e.row(blob); r.Status != db.QueueFailed || !strings.Contains(r.LastError, "escapes the source root") {
		t.Errorf("row: %+v", r)
	}
	if got := e.content(blob); len(got) != 0 {
		t.Errorf("read through the symlink: %q", got)
	}
	// The same no-link rule applies inside the source.
	e.write("Notes/real.txt", "inside\n")
	if err := os.Symlink("real.txt", filepath.Join(e.root, "Notes", "inside.txt")); err != nil {
		t.Fatal(err)
	}
	ok := e.index("Notes/inside.txt")
	e.run()
	if got := e.content(ok); len(got) != 0 || e.row(ok).Status != db.QueueFailed {
		t.Errorf("inner symlink: %q %+v", got, e.row(ok))
	}
}

func TestOfflineSourceWaitsAndIsWoken(t *testing.T) {
	e := newEnv(t, basicConfig)
	blob := e.index(e.write("Notes/a.txt", "hello\n"))
	moved := e.root + ".away"
	if err := os.Rename(e.root, moved); err != nil {
		t.Fatal(err)
	}
	e.run()
	if r := e.row(blob); r.Status != db.QueueAwaitingSource || r.Attempts != 0 {
		t.Errorf("row: %+v (an unmounted disk must not burn attempts)", r)
	}
	if err := os.Rename(moved, e.root); err != nil {
		t.Fatal(err)
	}
	// Not woken before the grace period, woken after.
	if n, _ := e.d.WakeLocalAwaiting(context.Background(), time.Hour); n != 0 {
		t.Errorf("woken too early: %d", n)
	}
	if n, err := e.d.WakeLocalAwaiting(context.Background(), 0); err != nil || n != 1 {
		t.Fatalf("wake: %d %v", n, err)
	}
	e.run()
	if r := e.row(blob); r.Status != db.QueueDone {
		t.Errorf("row after wake: %+v", r)
	}
}

func TestFailingProcessorsAreContained(t *testing.T) {
	e := newEnv(t, basicConfig+`
[sandbox]
max_stdout = "1KiB"

[[processor]]
code = "boom"
match_mime = ["text/*"]
priority = 60
command = ["sh", "-c", "echo exploding >&2; exit 3", "sh"]

[[processor]]
code = "slow"
match_mime = ["text/*"]
priority = 61
timeout = "1s"
command = ["sleep", "30"]

[[processor]]
code = "flood"
match_mime = ["text/*"]
priority = 62
command = ["yes"]

[[processor]]
code = "missing"
match_mime = ["text/*"]
priority = 63
command = ["no-such-tool-xyz", "{input}"]
`)
	blob := e.index(e.write("a.txt", "readable text\n"))
	other := e.index(e.write("b.txt", "other text\n"))
	start := time.Now()
	e.run()
	if time.Since(start) > 20*time.Second {
		t.Errorf("a runaway processor stalled the queue for %s", time.Since(start))
	}
	// The healthy processor still stored its content; the failures are recorded.
	if got := e.content(blob); len(got) != 1 || !strings.HasPrefix(got[0], "plaintext#0:readable text") {
		t.Errorf("content: %q", got)
	}
	if r := e.row(blob); r.Status != db.QueueFailed {
		t.Errorf("row: %+v", r)
	}
	errs := strings.Join(e.errorsOf(blob), "\n")
	for _, want := range []string{"boom/2: ", "exploding", "slow/2: ", "timed out", "flood/2: ", "output limit", "missing/2: ", "executable not found"} {
		if !strings.Contains(errs, want) {
			t.Errorf("errors lack %q:\n%s", want, errs)
		}
	}
	if e.count(`SELECT count(*) FROM processor_runs WHERE blob_id = $1 AND status = 'failed'`, blob) != 4 ||
		e.count(`SELECT count(*) FROM processor_runs WHERE blob_id = $1 AND status = 'ok'`, blob) != 1 {
		t.Error("runs not recorded")
	}
	if got := e.content(other); len(got) != 1 {
		t.Errorf("the next blob was not processed: %q", got)
	}
}
