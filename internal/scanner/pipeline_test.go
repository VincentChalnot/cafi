package scanner

import (
	"bytes"
	"context"
	"fmt"
	ignore "github.com/sabhiram/go-gitignore"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// HashFile must give exactly what the two separate steps give, for empty,
// small and multi-buffer files.
func TestHashFile_MatchesSeparateSteps(t *testing.T) {
	dir := t.TempDir()
	contents := map[string][]byte{
		"empty":  {},
		"text":   []byte("hello world\n"),
		"pdf":    []byte("%PDF-1.4 fake"),
		"binary": bytes.Repeat([]byte{0x00, 0x01, 0xfe, 0xff}, 3*hashBufSize/4+17), // spans several buffers
	}
	for name, data := range contents {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		wantHash, err := ComputeBLAKE3(path)
		if err != nil {
			t.Fatal(err)
		}
		wantMime, err := DetectMIME(path)
		if err != nil {
			t.Fatal(err)
		}
		gotHash, gotMime, err := HashFile(context.Background(), path)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if gotHash != wantHash || gotMime != wantMime {
			t.Errorf("%s: got (%s, %s) want (%s, %s)", name, gotHash, gotMime, wantHash, wantMime)
		}
	}
}

// Whatever the number of workers, the same candidates come out with the same
// hashes; the unreadable ones are reported once, and the progress counters add up.
func TestProcessCandidatesStream_ParallelEqualsSequential(t *testing.T) {
	skipIfRoot(t)
	root := t.TempDir()
	var cands []Candidate
	for i := 0; i < 200; i++ {
		name := fmt.Sprintf("f%03d.txt", i)
		if err := os.WriteFile(filepath.Join(root, name), []byte(strings.Repeat(name, i+1)), 0o644); err != nil {
			t.Fatal(err)
		}
		cands = append(cands, Candidate{Type: CandidateNew, Path: name, Size: int64(len(name) * (i + 1))})
	}
	if err := os.Chmod(filepath.Join(root, "f007.txt"), 0o000); err != nil {
		t.Fatal(err)
	}
	// A pending retry keeps its known hash and only gets a MIME type.
	cands = append(cands, Candidate{Type: CandidatePendingRetry, Path: "f001.txt", Blake3: "known"})

	collect := func(workers int) (map[string]Candidate, []Unreadable, *Progress) {
		p := NewProgress(cands)
		got := map[string]Candidate{}
		failed := ProcessCandidatesStream(context.Background(), root, cands, workers, p, func(c Candidate) { got[c.Path+"/"+fmt.Sprint(c.Type)] = c })
		return got, failed, p
	}
	seq, seqFailed, _ := collect(1)
	par, parFailed, p := collect(16)

	if len(seq) != 200 || len(par) != len(seq) { // 199 readable new files + 1 retry
		t.Fatalf("processed %d sequentially, %d in parallel, want 200", len(seq), len(par))
	}
	keys := func(m map[string]Candidate) string {
		var k []string
		for key, c := range m {
			k = append(k, key+"="+c.Blake3+"|"+c.MimeType)
		}
		sort.Strings(k)
		return strings.Join(k, ",")
	}
	if keys(seq) != keys(par) {
		t.Error("parallel and sequential results differ")
	}
	if len(parFailed) != 1 || parFailed[0].Path != "f007.txt" || parFailed[0].Code != "EACCES" || len(seqFailed) != 1 {
		t.Errorf("failed: %+v / %+v", parFailed, seqFailed)
	}
	if got := par["f001.txt/"+fmt.Sprint(CandidatePendingRetry)]; got.Blake3 != "known" || got.MimeType == "" {
		t.Errorf("pending retry: %+v", got)
	}
	files, bytesDone, failedN, _ := p.Snapshot()
	if files != 201 || failedN != 1 || bytesDone <= 0 || !strings.Contains(p.Line(), "201/201 files (1 unreadable)") {
		t.Errorf("progress: files=%d failed=%d bytes=%d line=%q", files, failedN, bytesDone, p.Line())
	}
}

// The parallel walk finds exactly the files of a deep, wide tree, honours the
// ignore rules at every level and reports an unlistable directory.
func TestWalkDirectory_ParallelTree(t *testing.T) {
	skipIfRoot(t)
	root := t.TempDir()
	want := map[string]bool{}
	for a := 0; a < 8; a++ {
		for b := 0; b < 8; b++ {
			for c := 0; c < 4; c++ {
				dir := filepath.Join(root, fmt.Sprintf("a%d", a), fmt.Sprintf("b%d", b), fmt.Sprintf("c%d", c))
				if err := os.MkdirAll(filepath.Join(dir, "@eaDir"), 0o755); err != nil {
					t.Fatal(err)
				}
				for _, name := range []string{"x.txt", "y.dat", "@eaDir/thumb.jpg"} {
					if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o644); err != nil {
						t.Fatal(err)
					}
				}
				rel := fmt.Sprintf("a%d/b%d/c%d", a, b, c)
				want[rel+"/x.txt"], want[rel+"/y.dat"] = true, true
			}
		}
	}
	locked := filepath.Join(root, "a3", "locked")
	if err := os.MkdirAll(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(locked, "hidden.txt"), []byte("h"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })

	res, err := WalkDirectory("t", root, ignore.CompileIgnoreLines("@eaDir"), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Files) != len(want) {
		t.Fatalf("found %d files, want %d", len(res.Files), len(want))
	}
	for p := range want {
		if _, ok := res.Files[p]; !ok {
			t.Fatalf("missing %s", p)
		}
	}
	if len(res.Unreadable) != 1 || res.Unreadable[0].Path != "a3/locked" || !res.Unreadable[0].IsDir || res.Unreadable[0].Code != "EACCES" {
		t.Errorf("unreadable: %+v", res.Unreadable)
	}
}

// A reader that returns short reads (as NFS can) must not change the sniffed MIME type.
func TestHashFile_MimeIndependentOfShortReads(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "doc.pdf")
	data := append([]byte("%PDF-1.7\n"), bytes.Repeat([]byte("x"), 4096)...)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	want, _ := DetectMIME(path)
	got, mime, err := HashFile(context.Background(), path)
	if err != nil || mime != want || mime != "application/pdf" {
		t.Fatalf("mime %q (want %q), err %v", mime, want, err)
	}
	wantHash, _ := ComputeBLAKE3(path)
	if got != wantHash {
		t.Error("hash differs")
	}
}
