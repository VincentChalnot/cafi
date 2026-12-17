package staging

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// A same-length replacement carrying the original mtime is what size and
// second-resolution mtime cannot see: only the bytes tell.
func TestLocalSnapshotRefusesAReplacementWithTheSameSizeAndMtime(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "D"), 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(root, "D", "f.txt")
	original := []byte("original bytes!!")
	if err := os.WriteFile(p, original, 0o644); err != nil {
		t.Fatal(err)
	}
	st, _ := os.Stat(p)
	want := sum(original)
	replacement := []byte("REPLACED BYTES!!")
	if err := os.WriteFile(p, replacement, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(p, st.ModTime(), st.ModTime()); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	snap, err := SnapshotLocal(context.Background(), dir, root, "D", "f.txt", int64(len(original)), want, 1<<20)
	if !errors.Is(err, ErrChanged) || snap != nil {
		t.Fatalf("replacement accepted: %v %v", snap, err)
	}
	if got := entries(t, dir); len(got) != 0 {
		t.Errorf("the unverified bytes were left behind: %v", got)
	}
	var out bytes.Buffer
	if err := CopyLocal(context.Background(), &out, root, "D", "f.txt", int64(len(original)), want); !errors.Is(err, ErrChanged) {
		t.Errorf("CopyLocal: %v", err)
	}
}

// Whoever reads the snapshot reads the verified bytes, whatever happens to the
// path afterwards.
func TestLocalSnapshotIsNotAffectedByALaterSwap(t *testing.T) {
	root := t.TempDir()
	p := filepath.Join(root, "f.txt")
	original := []byte("original bytes!!")
	if err := os.WriteFile(p, original, 0o644); err != nil {
		t.Fatal(err)
	}
	snap, err := SnapshotLocal(context.Background(), t.TempDir(), root, "", "f.txt", int64(len(original)), sum(original), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("REPLACED BYTES!!"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(snap.Path); !bytes.Equal(got, original) {
		t.Errorf("snapshot reads %q", got)
	}
	if info, _ := os.Stat(snap.Path); info.Mode().Perm() != 0o400 {
		t.Errorf("snapshot mode %v", info.Mode())
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(snap.Path); !os.IsNotExist(err) {
		t.Errorf("snapshot not removed: %v", err)
	}
}

func TestLocalSnapshotRefusesLinksSizeAndQuota(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "secret")
	data := []byte("outside the source")
	if err := os.WriteFile(outside, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := SnapshotLocal(ctx, t.TempDir(), root, "", "link", int64(len(data)), sum(data), 1<<20); !errors.Is(err, ErrUnsafePath) {
		t.Errorf("link: %v", err)
	}
	if err := os.Symlink(filepath.Dir(outside), filepath.Join(root, "dirlink")); err != nil {
		t.Fatal(err)
	}
	if _, err := SnapshotLocal(ctx, t.TempDir(), root, "dirlink", "secret", int64(len(data)), sum(data), 1<<20); !errors.Is(err, ErrUnsafePath) {
		t.Errorf("folder link: %v", err)
	}
	if _, err := SnapshotLocal(ctx, t.TempDir(), root, "", "link", int64(len(data)), sum(data), 3); !errors.Is(err, ErrTooLarge) {
		t.Errorf("limit: %v", err)
	}
	// Space is reserved in the shared store without waiting, and returned on close.
	s, err := Open(filepath.Join(t.TempDir(), "staging"), 20)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := os.WriteFile(filepath.Join(root, "f"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	snap, err := s.Local(ctx, root, "", "f", int64(len(data)), sum(data), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Local(ctx, root, "", "f", int64(len(data)), sum(data), 1<<20); !errors.Is(err, ErrFull) {
		t.Errorf("second snapshot: %v", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if s.Used() != 0 {
		t.Errorf("used %d", s.Used())
	}
	snap, err = s.Local(ctx, root, "", "f", int64(len(data)), sum(data), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	_ = snap.Close()
}
