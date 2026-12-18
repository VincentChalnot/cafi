package main

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/zeebo/blake3"
)

type sent struct {
	mu   sync.Mutex
	msgs []*cafiv1.ClientMessage
}

func (s *sent) send(m *cafiv1.ClientMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := m.GetBlobChunk(); c != nil {
		// The sender reuses its buffer once Send returns, as gRPC allows it to.
		c.Data = append([]byte(nil), c.Data...)
	}
	s.msgs = append(s.msgs, m)
	return nil
}

func (s *sent) byRequest(id string) (chunks [][]byte, end *cafiv1.BlobEnd, fail *cafiv1.BlobError) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.msgs {
		switch x := m.Message.(type) {
		case *cafiv1.ClientMessage_BlobChunk:
			if x.BlobChunk.GetRequestId() == id {
				chunks = append(chunks, append([]byte(nil), x.BlobChunk.GetData()...))
			}
		case *cafiv1.ClientMessage_BlobEnd:
			if x.BlobEnd.GetRequestId() == id {
				end = x.BlobEnd
			}
		case *cafiv1.ClientMessage_BlobError:
			if x.BlobError.GetRequestId() == id {
				fail = x.BlobError
			}
		}
	}
	return
}

func b3(data string) string {
	h := blake3.Sum256([]byte(data))
	return hex.EncodeToString(h[:])
}

func TestPullServer(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	write := func(rel, content string) {
		p := filepath.Join(root, filepath.FromSlash(rel))
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	content := strings.Repeat("0123456789", 100) // 1000 bytes
	write("Documents/a.txt", content)
	write("Documents/big.bin", strings.Repeat("x", 5000))
	_ = os.WriteFile(filepath.Join(outside, "secret"), []byte("secret"), 0o644)
	if err := os.Symlink(filepath.Join(outside, "secret"), filepath.Join(root, "Documents", "link")); err != nil {
		t.Fatal(err)
	}

	out := &sent{}
	p := newPullServer([]sourceEntry{{Code: "home", Path: root}}, out.send, 2, 4000, false)
	pull := func(id, source, hint, hash string, size uint64, chunk uint32) {
		p.handle(&cafiv1.PullRequest{RequestId: id, SourceCode: source, PathHint: hint, Blake3: hash, Size: size, ChunkSize: chunk})
	}

	// A normal transfer: chunks in order, then the end with the hash computed on the way.
	pull("r1", "home", "Documents/a.txt", b3(content), 1000, 300)
	p.wait()
	chunks, end, fail := out.byRequest("r1")
	if fail != nil || end == nil || len(chunks) != 4 || strings.Join(func() []string {
		var s []string
		for _, c := range chunks {
			s = append(s, string(c))
		}
		return s
	}(), "") != content {
		t.Fatalf("transfer: %d chunks, end %v, error %v", len(chunks), end, fail)
	}
	if end.GetTotalSize() != 1000 || end.GetBlake3() != b3(content) {
		t.Errorf("end: %v", end)
	}

	for _, tc := range []struct {
		name, source, hint, hash string
		size                     uint64
		want                     cafiv1.PullErrorCode
	}{
		{"missing file", "home", "Documents/none.txt", "", 0, cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND},
		{"unknown source", "other", "Documents/a.txt", "", 0, cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND},
		{"traversal", "home", "../" + filepath.Base(outside) + "/secret", "", 0, cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND},
		{"absolute", "home", filepath.Join(outside, "secret"), "", 0, cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND},
		{"symlink", "home", "Documents/link", "", 0, cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND},
		{"directory", "home", "Documents", "", 0, cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND},
		{"above the client limit", "home", "Documents/big.bin", "", 0, cafiv1.PullErrorCode_PULL_ERROR_TOO_LARGE},
		{"size changed", "home", "Documents/a.txt", b3(content), 999, cafiv1.PullErrorCode_PULL_ERROR_CHANGED},
		{"content changed", "home", "Documents/a.txt", b3("something else, same length"), 1000, cafiv1.PullErrorCode_PULL_ERROR_CHANGED},
	} {
		id := "e-" + tc.name
		pull(id, tc.source, tc.hint, tc.hash, tc.size, 0)
		p.wait()
		chunks, end, fail := out.byRequest(id)
		if end != nil || fail == nil || fail.GetCode() != tc.want {
			t.Errorf("%s: end %v error %v, want %s", tc.name, end, fail, tc.want)
		}
		if tc.name != "content changed" && len(chunks) != 0 {
			t.Errorf("%s: %d chunks sent before refusing", tc.name, len(chunks))
		}
	}
}

func TestPullServerBusyAndCancel(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f"), []byte(strings.Repeat("y", 1<<20)), 0o644); err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	out := &sent{}
	// Chunks wait for the gate (the transfer is "in progress"); errors do not.
	slow := func(m *cafiv1.ClientMessage) error {
		if m.GetBlobChunk() != nil {
			<-gate
		}
		return out.send(m)
	}
	p := newPullServer([]sourceEntry{{Code: "home", Path: root}}, slow, 1, 0, false)
	p.handle(&cafiv1.PullRequest{RequestId: "a", SourceCode: "home", PathHint: "f", ChunkSize: 1024})
	time.Sleep(50 * time.Millisecond)
	// The second transfer is refused, not queued.
	p.handle(&cafiv1.PullRequest{RequestId: "b", SourceCode: "home", PathHint: "f"})
	p.cancel("a")
	close(gate)
	p.wait()
	if _, _, fail := out.byRequest("b"); fail == nil || fail.GetCode() != cafiv1.PullErrorCode_PULL_ERROR_BUSY {
		t.Errorf("second transfer: %v", fail)
	}
	if _, end, fail := out.byRequest("a"); end != nil || fail == nil || fail.GetCode() != cafiv1.PullErrorCode_PULL_ERROR_CANCELLED {
		t.Errorf("cancelled transfer: end %v error %v", end, fail)
	}
}

// The opt-out and the containment of a source hold where the file is read, not
// where the request is trusted: none of these may produce a data chunk.
func TestPullServerNeverSendsOutsideItsPromises(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	content := strings.Repeat("original!", 200)
	must(os.MkdirAll(filepath.Join(root, "A", "deep"), 0o755))
	must(os.WriteFile(filepath.Join(root, "A", "deep", "f.txt"), []byte(content), 0o644))
	must(os.MkdirAll(filepath.Join(outside, "deep"), 0o755))
	must(os.WriteFile(filepath.Join(outside, "deep", "f.txt"), []byte(strings.Repeat("SECRET!!!", 200)), 0o644))
	sources := []sourceEntry{{Code: "home", Path: root}}
	req := func(id string) *cafiv1.PullRequest {
		return &cafiv1.PullRequest{RequestId: id, SourceCode: "home", PathHint: "A/deep/f.txt", Blake3: b3(content), Size: uint64(len(content)), ChunkSize: 100}
	}

	t.Run("pulls disabled", func(t *testing.T) {
		out := &sent{}
		for _, max := range []int{0, -1} {
			p := newPullServer(sources, out.send, max, 0, false)
			p.handle(req("off"))
			p.wait()
			chunks, end, fail := out.byRequest("off")
			if len(chunks) != 0 || end != nil || fail == nil || fail.GetCode() != cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED {
				t.Fatalf("max %d: %d chunks, end %v, error %v", max, len(chunks), end, fail)
			}
		}
	})

	t.Run("ordinary nested file", func(t *testing.T) {
		out := &sent{}
		p := newPullServer(sources, out.send, 1, 0, false)
		p.handle(req("ok"))
		p.wait()
		if chunks, end, fail := out.byRequest("ok"); fail != nil || end == nil || len(chunks) != 18 {
			t.Fatalf("%d chunks, end %v, error %v", len(chunks), end, fail)
		}
	})

	t.Run("ancestor replaced by a link after the scan", func(t *testing.T) {
		out := &sent{}
		p := newPullServer(sources, out.send, 1, 0, false)
		must(os.Rename(filepath.Join(root, "A", "deep"), filepath.Join(root, "A", "deep.moved")))
		must(os.Symlink(filepath.Join(outside, "deep"), filepath.Join(root, "A", "deep")))
		defer func() {
			must(os.Remove(filepath.Join(root, "A", "deep")))
			must(os.Rename(filepath.Join(root, "A", "deep.moved"), filepath.Join(root, "A", "deep")))
		}()
		p.handle(req("link"))
		p.wait()
		if chunks, end, fail := out.byRequest("link"); len(chunks) != 0 || end != nil || fail == nil {
			t.Fatalf("%d chunks, end %v, error %v", len(chunks), end, fail)
		}
		if _, _, fail := out.byRequest("link"); strings.Contains(fail.GetMessage(), root) {
			t.Errorf("the error tells the server the client's paths: %q", fail.GetMessage())
		}
	})

	t.Run("parent swapped between open and read", func(t *testing.T) {
		out := &sent{}
		p := newPullServer(sources, out.send, 1, 0, false)
		pullAfterOpen = func() {
			must(os.Rename(filepath.Join(root, "A", "deep"), filepath.Join(root, "A", "deep.moved")))
			must(os.Symlink(filepath.Join(outside, "deep"), filepath.Join(root, "A", "deep")))
		}
		defer func() {
			pullAfterOpen = nil
			must(os.Remove(filepath.Join(root, "A", "deep")))
			must(os.Rename(filepath.Join(root, "A", "deep.moved"), filepath.Join(root, "A", "deep")))
		}()
		p.handle(req("swap"))
		p.wait()
		chunks, end, fail := out.byRequest("swap")
		var all []byte
		for _, c := range chunks {
			all = append(all, c...)
		}
		if strings.Contains(string(all), "SECRET") || (fail == nil && string(all) != content) {
			t.Fatalf("bytes from outside the source were sent: %q (error %v, end %v)", all[:min(len(all), 20)], fail, end)
		}
	})
}
