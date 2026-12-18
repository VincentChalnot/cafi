package scanner

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	ignore "github.com/sabhiram/go-gitignore"
	"github.com/zeebo/blake3"
)

func TestWalkDirectory_RelativePaths(t *testing.T) {
	tmpDir := t.TempDir()

	files := []string{
		"a.txt",
		"sub/b.txt",
	}

	for _, f := range files {
		path := filepath.Join(tmpDir, f)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("hello"), 0644); err != nil {
			t.Fatal(err)
		}
	}

	res, err := WalkDirectory("test", tmpDir, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	found := res.Files

	if len(found) != len(files) {
		t.Errorf("expected %d files, got %d", len(files), len(found))
	}

	for _, f := range files {
		if _, ok := found[f]; !ok {
			t.Errorf("expected to find %s in WalkDirectory results", f)
		}
	}
}

func TestWalkDirectory_Ignore(t *testing.T) {
	tmpDir := t.TempDir()

	files := []string{
		"a.txt",
		".hidden/b.txt",
		"sub/c.txt",
		"sub/.ignored_file",
		".dotfile",
	}

	for _, f := range files {
		path := filepath.Join(tmpDir, f)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("hello"), 0644); err != nil {
			t.Fatal(err)
		}
	}

	patterns := []string{
		".*/",
		".*",
	}
	gitIgnore := ignore.CompileIgnoreLines(patterns...)

	res, err := WalkDirectory("test", tmpDir, gitIgnore, false)
	if err != nil {
		t.Fatal(err)
	}
	found := res.Files

	expected := []string{"a.txt", "sub/c.txt"}
	if len(found) != len(expected) {
		t.Errorf("expected %d files, got %d: %v", len(expected), len(found), found)
	}

	for _, f := range expected {
		if _, ok := found[f]; !ok {
			t.Errorf("expected to find %s in WalkDirectory results", f)
		}
	}

	ignored := []string{".hidden/b.txt", "sub/.ignored_file", ".dotfile"}
	for _, f := range ignored {
		if _, ok := found[f]; ok {
			t.Errorf("did NOT expect to find %s in WalkDirectory results", f)
		}
	}
}

func TestProcessCandidates_RelativePaths(t *testing.T) {
	tmpDir := t.TempDir()
	relPath := "a.txt"
	absPath := filepath.Join(tmpDir, relPath)

	if err := os.WriteFile(absPath, []byte("hello world"), 0644); err != nil {
		t.Fatal(err)
	}

	candidates := []Candidate{
		{
			Type: CandidateNew,
			Path: relPath,
		},
	}

	ok, failed := ProcessCandidates(tmpDir, candidates)
	if len(failed) != 0 || len(ok) != 1 {
		t.Fatalf("ProcessCandidates: ok=%d failed=%v", len(ok), failed)
	}

	if ok[0].Blake3 == "" {
		t.Error("expected Blake3 to be computed")
	}
	if !strings.Contains(ok[0].MimeType, "text/plain") {
		t.Errorf("expected text/plain, got %s", ok[0].MimeType)
	}
}

// ---------- DetectChanges tests ----------

func TestDetectChanges_NewFile(t *testing.T) {
	current := map[string]FileStat{
		"a.txt": {Path: "a.txt", Mtime: 100, Size: 50},
	}
	state := map[string]*StateEntry{}

	candidates, deleted := DetectChanges(current, state)

	if len(candidates) != 1 {
		t.Fatalf("expected 1 candidate, got %d", len(candidates))
	}
	if candidates[0].Type != CandidateNew {
		t.Errorf("expected CandidateNew, got %d", candidates[0].Type)
	}
	if candidates[0].Path != "a.txt" {
		t.Errorf("expected path a.txt, got %s", candidates[0].Path)
	}
	if len(deleted) != 0 {
		t.Errorf("expected no deleted, got %d", len(deleted))
	}
}

func TestDetectChanges_ModifiedFile(t *testing.T) {
	current := map[string]FileStat{
		"a.txt": {Path: "a.txt", Mtime: 200, Size: 50},
	}
	state := map[string]*StateEntry{
		"a.txt": {Path: "a.txt", Mtime: 100, Size: 50},
	}

	candidates, deleted := DetectChanges(current, state)

	if len(candidates) != 1 {
		t.Fatalf("expected 1 candidate, got %d", len(candidates))
	}
	if candidates[0].Type != CandidateModified {
		t.Errorf("expected CandidateModified, got %d", candidates[0].Type)
	}
	if len(deleted) != 0 {
		t.Errorf("expected no deleted, got %d", len(deleted))
	}
}

func TestDetectChanges_ModifiedFileSize(t *testing.T) {
	current := map[string]FileStat{
		"a.txt": {Path: "a.txt", Mtime: 100, Size: 999},
	}
	state := map[string]*StateEntry{
		"a.txt": {Path: "a.txt", Mtime: 100, Size: 50},
	}

	candidates, _ := DetectChanges(current, state)

	if len(candidates) != 1 {
		t.Fatalf("expected 1 candidate, got %d", len(candidates))
	}
	if candidates[0].Type != CandidateModified {
		t.Errorf("expected CandidateModified, got %d", candidates[0].Type)
	}
}

func TestDetectChanges_UnchangedAndSent(t *testing.T) {
	sentAt := int64(300)
	hash := "abc123"
	current := map[string]FileStat{
		"a.txt": {Path: "a.txt", Mtime: 100, Size: 50},
	}
	state := map[string]*StateEntry{
		"a.txt": {Path: "a.txt", Mtime: 100, Size: 50, Blake3: &hash, SentAt: &sentAt},
	}

	candidates, deleted := DetectChanges(current, state)

	if len(candidates) != 0 {
		t.Errorf("expected 0 candidates (file already sent), got %d", len(candidates))
	}
	if len(deleted) != 0 {
		t.Errorf("expected no deleted, got %d", len(deleted))
	}
}

func TestDetectChanges_PendingRetry(t *testing.T) {
	hash := "abc123"
	current := map[string]FileStat{
		"a.txt": {Path: "a.txt", Mtime: 100, Size: 50},
	}
	state := map[string]*StateEntry{
		"a.txt": {Path: "a.txt", Mtime: 100, Size: 50, Blake3: &hash, SentAt: nil},
	}

	candidates, deleted := DetectChanges(current, state)

	if len(candidates) != 1 {
		t.Fatalf("expected 1 candidate, got %d", len(candidates))
	}
	if candidates[0].Type != CandidatePendingRetry {
		t.Errorf("expected CandidatePendingRetry, got %d", candidates[0].Type)
	}
	if candidates[0].Blake3 != hash {
		t.Errorf("expected blake3 %q, got %q", hash, candidates[0].Blake3)
	}
	if len(deleted) != 0 {
		t.Errorf("expected no deleted, got %d", len(deleted))
	}
}

// A state row without a digest is a deletion awaiting its ACK. A file that
// exists again with the same size and mtime is a fresh upsert to hash, not a
// retry of something already computed.
func TestDetectChanges_NilBlake3IsAFreshUpsert(t *testing.T) {
	current := map[string]FileStat{
		"a.txt": {Path: "a.txt", Mtime: 100, Size: 50},
	}
	state := map[string]*StateEntry{
		"a.txt": {Path: "a.txt", Mtime: 100, Size: 50, Blake3: nil, SentAt: nil},
	}

	candidates, _ := DetectChanges(current, state)

	if len(candidates) != 1 {
		t.Fatalf("expected 1 candidate, got %d", len(candidates))
	}
	if candidates[0].Type != CandidateModified {
		t.Errorf("expected CandidateModified, got %d", candidates[0].Type)
	}
	if candidates[0].Blake3 != "" {
		t.Errorf("expected empty blake3 for nil entry, got %q", candidates[0].Blake3)
	}
}

func TestDetectChanges_DeletedFile(t *testing.T) {
	current := map[string]FileStat{}
	state := map[string]*StateEntry{
		"gone.txt": {Path: "gone.txt", Mtime: 100, Size: 50},
	}

	candidates, deleted := DetectChanges(current, state)

	if len(candidates) != 0 {
		t.Errorf("expected 0 candidates, got %d", len(candidates))
	}
	if len(deleted) != 1 {
		t.Fatalf("expected 1 deleted, got %d", len(deleted))
	}
	if deleted[0] != "gone.txt" {
		t.Errorf("expected gone.txt in deleted, got %s", deleted[0])
	}
}

func TestDetectChanges_MixedScenarios(t *testing.T) {
	sentAt := int64(300)
	hash := "existinghash"
	retryHash := "retryhash"

	current := map[string]FileStat{
		"new.txt":       {Path: "new.txt", Mtime: 100, Size: 10},
		"modified.txt":  {Path: "modified.txt", Mtime: 200, Size: 20},
		"unchanged.txt": {Path: "unchanged.txt", Mtime: 100, Size: 50},
		"retry.txt":     {Path: "retry.txt", Mtime: 100, Size: 30},
	}
	state := map[string]*StateEntry{
		"modified.txt":  {Path: "modified.txt", Mtime: 100, Size: 20, Blake3: &hash},
		"unchanged.txt": {Path: "unchanged.txt", Mtime: 100, Size: 50, Blake3: &hash, SentAt: &sentAt},
		"retry.txt":     {Path: "retry.txt", Mtime: 100, Size: 30, Blake3: &retryHash, SentAt: nil},
		"deleted.txt":   {Path: "deleted.txt", Mtime: 100, Size: 40},
	}

	candidates, deleted := DetectChanges(current, state)

	// Build lookup maps for deterministic assertions
	byType := make(map[CandidateType][]Candidate)
	for _, c := range candidates {
		byType[c.Type] = append(byType[c.Type], c)
	}

	if len(byType[CandidateNew]) != 1 {
		t.Errorf("expected 1 new, got %d", len(byType[CandidateNew]))
	}
	if len(byType[CandidateModified]) != 1 {
		t.Errorf("expected 1 modified, got %d", len(byType[CandidateModified]))
	}
	if len(byType[CandidatePendingRetry]) != 1 {
		t.Errorf("expected 1 pending retry, got %d", len(byType[CandidatePendingRetry]))
	}
	if len(candidates) != 3 {
		t.Errorf("expected 3 total candidates (unchanged skipped), got %d", len(candidates))
	}

	sort.Strings(deleted)
	if len(deleted) != 1 || deleted[0] != "deleted.txt" {
		t.Errorf("expected deleted=[deleted.txt], got %v", deleted)
	}
}

// ---------- ComputeBLAKE3 tests ----------

func TestComputeBLAKE3_KnownContent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hello.txt")
	content := []byte("hello world")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}

	got, err := ComputeBLAKE3(path)
	if err != nil {
		t.Fatalf("ComputeBLAKE3 error: %v", err)
	}

	// Compute expected hash using the library directly
	h := blake3.New()
	_, _ = h.Write(content)
	expected := fmt.Sprintf("%x", h.Sum(nil))

	if got != expected {
		t.Errorf("hash mismatch: got %s, expected %s", got, expected)
	}
}

func TestComputeBLAKE3_EmptyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.txt")
	if err := os.WriteFile(path, []byte{}, 0644); err != nil {
		t.Fatal(err)
	}

	got, err := ComputeBLAKE3(path)
	if err != nil {
		t.Fatalf("ComputeBLAKE3 error: %v", err)
	}

	h := blake3.New()
	expected := fmt.Sprintf("%x", h.Sum(nil))

	if got != expected {
		t.Errorf("empty file hash mismatch: got %s, expected %s", got, expected)
	}
}

func TestComputeBLAKE3_LargerFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "large.bin")

	// Write 1MB of repeated content
	chunk := []byte("abcdefghijklmnopqrstuvwxyz0123456789\n")
	var content []byte
	for len(content) < 1<<20 {
		content = append(content, chunk...)
	}
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}

	got, err := ComputeBLAKE3(path)
	if err != nil {
		t.Fatalf("ComputeBLAKE3 error: %v", err)
	}

	h := blake3.New()
	_, _ = h.Write(content)
	expected := fmt.Sprintf("%x", h.Sum(nil))

	if got != expected {
		t.Errorf("large file hash mismatch: got %s, expected %s", got, expected)
	}

	// Sanity: hash should be a non-empty hex string
	if len(got) == 0 {
		t.Error("hash should not be empty")
	}
}

func TestComputeBLAKE3_NonexistentFile(t *testing.T) {
	_, err := ComputeBLAKE3("/nonexistent/path/file.txt")
	if err == nil {
		t.Error("expected error for nonexistent file, got nil")
	}
}

// ---------- DetectMIME tests ----------

func TestDetectMIME_PDF(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.pdf")
	// PDF magic bytes
	pdfContent := []byte("%PDF-1.4 fake pdf content here")
	if err := os.WriteFile(path, pdfContent, 0644); err != nil {
		t.Fatal(err)
	}

	mime, err := DetectMIME(path)
	if err != nil {
		t.Fatalf("DetectMIME error: %v", err)
	}

	if mime != "application/pdf" {
		t.Errorf("expected application/pdf, got %s", mime)
	}
}

func TestDetectMIME_PlainText(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.txt")
	if err := os.WriteFile(path, []byte("just some plain text content\n"), 0644); err != nil {
		t.Fatal(err)
	}

	mime, err := DetectMIME(path)
	if err != nil {
		t.Fatalf("DetectMIME error: %v", err)
	}

	if !strings.HasPrefix(mime, "text/plain") {
		t.Errorf("expected text/plain*, got %s", mime)
	}
}

func TestDetectMIME_NonexistentFile(t *testing.T) {
	_, err := DetectMIME("/nonexistent/path/file.txt")
	if err == nil {
		t.Error("expected error for nonexistent file, got nil")
	}
}

// An unusable root must fail loudly: an empty result would make every indexed
// file of the source look deleted.
func TestWalkDirectory_UnusableRoot(t *testing.T) {
	tmp := t.TempDir()
	file := filepath.Join(tmp, "plain.txt")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	dangling := filepath.Join(tmp, "dangling")
	if err := os.Symlink(filepath.Join(tmp, "nowhere"), dangling); err != nil {
		t.Fatal(err)
	}
	for name, root := range map[string]string{
		"missing":  filepath.Join(tmp, "nowhere"),
		"file":     file,
		"dangling": dangling,
	} {
		if res, err := WalkDirectory("test", root, nil, false); err == nil {
			t.Errorf("%s root: no error (files: %v)", name, res.Files)
		}
	}
}

func TestWalkDirectory_SymlinkRootIsFollowed(t *testing.T) {
	tmp := t.TempDir()
	real := filepath.Join(tmp, "real")
	if err := os.MkdirAll(filepath.Join(real, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(real, "sub", "a.txt"), []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(tmp, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	res, err := WalkDirectory("test", link, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	found := res.Files
	if _, ok := found["sub/a.txt"]; len(found) != 1 || !ok {
		t.Errorf("found %v, want only sub/a.txt", found)
	}
}

// skipIfRoot: file permissions do not apply to root, so the tests that rely on
// EACCES cannot run (they do in CI and as a normal user).
func skipIfRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("running as root: permission errors cannot be provoked")
	}
}

func lockDir(t *testing.T, dir string) {
	t.Helper()
	if err := os.Chmod(dir, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
}

// An unreadable sub-directory is reported with its error code, the rest of
// the walk goes on.
func TestWalkDirectory_UnreadableSubdirectory(t *testing.T) {
	skipIfRoot(t)
	root := t.TempDir()
	for _, f := range []string{"ok/a.txt", "locked/secret.txt", "locked/deep/b.txt", "top.txt"} {
		p := filepath.Join(root, f)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(f), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	lockDir(t, filepath.Join(root, "locked"))

	res, err := WalkDirectory("test", root, nil, false)
	if err != nil {
		t.Fatalf("an unreadable sub-directory must not fail the walk: %v", err)
	}
	if len(res.Files) != 2 || res.Files["ok/a.txt"].Path == "" || res.Files["top.txt"].Path == "" {
		t.Errorf("files: %v", res.Files)
	}
	if len(res.Unreadable) != 1 || res.Unreadable[0] != (Unreadable{Path: "locked", Code: "EACCES", IsDir: true}) {
		t.Errorf("unreadable: %+v", res.Unreadable)
	}
}

// An unreadable root is a failure, not a partial result.
func TestWalkDirectory_UnlistableRootFails(t *testing.T) {
	skipIfRoot(t)
	root := filepath.Join(t.TempDir(), "root")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	lockDir(t, root)
	if _, err := WalkDirectory("test", root, nil, false); err == nil {
		t.Error("unlistable root accepted")
	}
}

func TestProcessCandidates_UnreadableFileIsReportedNotFatal(t *testing.T) {
	skipIfRoot(t)
	root := t.TempDir()
	for _, f := range []string{"good.txt", "bad.txt", "also-good.txt"} {
		if err := os.WriteFile(filepath.Join(root, f), []byte(f), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(filepath.Join(root, "bad.txt"), 0o000); err != nil {
		t.Fatal(err)
	}
	ok, failed := ProcessCandidates(root, []Candidate{
		{Type: CandidateNew, Path: "good.txt"}, {Type: CandidateNew, Path: "bad.txt"}, {Type: CandidateNew, Path: "also-good.txt"},
	})
	if len(ok) != 2 || ok[0].Blake3 == "" || ok[1].Blake3 == "" {
		t.Errorf("processed: %+v", ok)
	}
	if len(failed) != 1 || failed[0].Path != "bad.txt" || failed[0].Code != "EACCES" {
		t.Errorf("failed: %+v", failed)
	}
}

func TestFilterDeleted(t *testing.T) {
	unreadable := []Unreadable{{Path: "locked", Code: "EACCES", IsDir: true}, {Path: "x/y", Code: "EIO"}}
	deleted := []string{"locked/a.txt", "locked/deep/b.txt", "lockedother/c.txt", "x/y", "x/y/z.txt", "x/yy", "gone.txt"}
	kept, shielded := FilterDeleted(deleted, unreadable)
	if shielded != 4 {
		t.Errorf("shielded %d, want 4", shielded)
	}
	want := []string{"lockedother/c.txt", "x/yy", "gone.txt"}
	if strings.Join(kept, ",") != strings.Join(want, ",") {
		t.Errorf("kept %v, want %v", kept, want)
	}
	if kept, n := FilterDeleted(deleted, nil); len(kept) != len(deleted) || n != 0 {
		t.Error("no unreadable paths must keep everything")
	}
	if got := SummarizeCodes([]Unreadable{{Code: "EIO"}, {Code: "EACCES"}, {Code: "EACCES"}}); got != "EACCES 2, EIO 1" {
		t.Errorf("summary %q", got)
	}
}

func TestErrCode(t *testing.T) {
	_, err := os.Open(filepath.Join(t.TempDir(), "missing"))
	if got := ErrCode(err); got != "ENOENT" {
		t.Errorf("ErrCode = %s", got)
	}
	if got := ErrCode(fmt.Errorf("plain")); got != "ERR" {
		t.Errorf("ErrCode = %s", got)
	}
}
