package staging

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zeebo/blake3"
)

func sum(b []byte) string {
	h := blake3.New()
	_, _ = h.Write(b)
	return hexOf(h.Sum(nil))
}

func hexOf(b []byte) string {
	const d = "0123456789abcdef"
	out := make([]byte, 0, len(b)*2)
	for _, c := range b {
		out = append(out, d[c>>4], d[c&15])
	}
	return string(out)
}

func entries(t *testing.T, dir string) []string {
	t.Helper()
	es, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range es {
		out = append(out, e.Name())
	}
	return out
}

func TestUploadCommitAndDiscard(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "staging")
	s, err := Open(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("hello staging")
	u, err := s.TryBegin("req-1", int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = u.Write(data[:5])
	_, _ = u.Write(data[5:])
	if u.Written() != int64(len(data)) || u.Sum() != sum(data) || s.Used() != int64(len(data)) {
		t.Fatalf("written %d sum %s used %d", u.Written(), u.Sum(), s.Used())
	}
	if _, ok := s.Path(sum(data)); ok {
		t.Fatal("visible before commit")
	}
	if err := u.Commit(sum(data)); err != nil {
		t.Fatal(err)
	}
	p, ok := s.Path(sum(data))
	if !ok || filepath.Base(p) != sum(data) {
		t.Fatalf("path %q %v", p, ok)
	}
	if got, _ := os.ReadFile(p); string(got) != string(data) {
		t.Errorf("content %q", got)
	}
	if es := entries(t, dir); len(es) != 1 {
		t.Errorf("directory: %v", es)
	}
	s.Discard(sum(data))
	s.Discard(sum(data)) // idempotent
	if _, ok := s.Path(sum(data)); ok || s.Used() != 0 || len(entries(t, dir)) != 0 {
		t.Errorf("not discarded: used %d %v", s.Used(), entries(t, dir))
	}
}

func TestBytesAreNeverStagedUnderTheWrongHash(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir, 0)
	u, _ := s.TryBegin("r", 10)
	_, _ = u.Write([]byte("changed"))
	if err := u.Commit(sum([]byte("original"))); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("commit: %v", err)
	}
	if es := entries(t, dir); len(es) != 0 || s.Used() != 0 {
		t.Errorf("leftovers after a mismatch: %v used %d", es, s.Used())
	}
}

func TestAbortAndPurgeLeaveNothing(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir, 50)
	u, _ := s.TryBegin("a", 30)
	_, _ = u.Write([]byte("partial"))
	u.Abort()
	u.Abort()
	if len(entries(t, dir)) != 0 || s.Used() != 0 {
		t.Errorf("abort: %v %d", entries(t, dir), s.Used())
	}
	// A crash mid-transfer leaves a .part and a staged file: the next start empties the directory.
	_ = os.WriteFile(filepath.Join(dir, "x.part"), []byte("junk"), 0o600)
	_ = os.WriteFile(filepath.Join(dir, "deadbeef"), []byte("junk"), 0o600)
	_ = os.MkdirAll(filepath.Join(dir, "sub", "deep"), 0o700)
	s2, err := Open(dir, 50)
	if err != nil || len(entries(t, dir)) != 0 || s2.Used() != 0 {
		t.Errorf("startup purge: %v %v", err, entries(t, dir))
	}
}

func TestCapAndBlocking(t *testing.T) {
	s, _ := Open(t.TempDir(), 100)
	a, err := s.TryBegin("a", 60)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.TryBegin("b", 60); !errors.Is(err, ErrFull) {
		t.Errorf("over the cap: %v", err)
	}
	if _, err := s.TryBegin("c", 101); !errors.Is(err, ErrTooLarge) {
		t.Errorf("larger than the area: %v", err)
	}
	// Begin waits for room, and gets it when an upload is aborted.
	got := make(chan error, 1)
	go func() {
		u, err := s.Begin(context.Background(), "b", 60)
		if err == nil {
			u.Abort()
		}
		got <- err
	}()
	select {
	case err := <-got:
		t.Fatalf("returned while full: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	a.Abort()
	select {
	case err := <-got:
		if err != nil {
			t.Errorf("Begin: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("still blocked after space was freed")
	}
	// Context cancellation.
	b, _ := s.TryBegin("d", 100)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.Begin(ctx, "e", 10); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("deadline: %v", err)
	}
	b.Abort()
	// An upload cannot exceed what it announced.
	u, _ := s.TryBegin("f", 4)
	if _, err := u.Write([]byte("12345")); err == nil {
		t.Error("write beyond the announced size accepted")
	}
	u.Abort()
	// Request ids are file names: no traversal.
	if _, err := s.TryBegin("../x", 1); err == nil {
		t.Error("path traversal in request id")
	}
}
