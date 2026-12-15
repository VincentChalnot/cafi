package scanner

import (
	"bytes"
	"fmt"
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
		gotHash, gotMime, err := HashFile(path)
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
		failed := ProcessCandidatesStream(root, cands, workers, p, func(c Candidate) { got[c.Path+"/"+fmt.Sprint(c.Type)] = c })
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
