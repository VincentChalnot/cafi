package download

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/VincentChalnot/cafi/internal/staging"
)

func localService(t *testing.T, root string, quota int64) (*Local, *staging.Transient) {
	t.Helper()
	store := newStore(t, quota)
	resolve := func(_ context.Context, id int) (string, bool, error) { return root, id == 1, nil }
	return NewLocal(resolve, store, nil, tGroup, tWindow), store
}

func writeFile(t *testing.T, root, rel string, b []byte) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestLocalSourceIsVerifiedLikeARemoteOne(t *testing.T) {
	root := t.TempDir()
	content := randomBytes(40*tGroup+9, 21)
	writeFile(t, root, "docs/a.bin", content)
	l, store := localService(t, root, 5*tGroup)

	rc, err := l.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	// Seek like http.ServeContent does, then read a middle range and the end.
	if n, _ := rc.Seek(0, io.SeekEnd); n != int64(len(content)) {
		t.Fatalf("size %d", n)
	}
	for _, rg := range [][2]int{{0, 10}, {7*tGroup - 5, 20}, {len(content) - 100, 100}, {3 * tGroup, tGroup}} {
		_, _ = rc.Seek(int64(rg[0]), io.SeekStart)
		b := make([]byte, rg[1])
		if _, err := io.ReadFull(rc, b); err != nil || !bytes.Equal(b, content[rg[0]:rg[0]+rg[1]]) {
			t.Fatalf("range %v: %v", rg, err)
		}
	}
	_, _ = rc.Seek(0, io.SeekStart)
	all, err := io.ReadAll(rc)
	if err != nil || !bytes.Equal(all, content) {
		t.Fatalf("whole file: %v", err)
	}
	_ = rc.Close()
	empty(t, store)
}

func TestLocalSourceRefusesWhatIsNotTheIndexedFile(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	content := randomBytes(12*tGroup, 22)
	writeFile(t, root, "docs/a.bin", content)
	same := bytes.Clone(content)
	same[5*tGroup] ^= 1
	writeFile(t, root, "docs/swapped.bin", same)
	writeFile(t, root, "docs/short.bin", content[:len(content)-1])
	writeFile(t, outside, "secret", content)
	if err := os.Symlink(filepath.Join(outside, "secret"), filepath.Join(root, "docs", "link.bin")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, root, "docs/empty.bin", nil)
	l, store := localService(t, root, 1<<20)
	for name, tg := range map[string]Target{
		"same size, other bytes":  {SourceID: 1, Path: "docs/swapped.bin", Blake3: sumBytes(content), Size: int64(len(content))},
		"other size":              {SourceID: 1, Path: "docs/short.bin", Blake3: sumBytes(content), Size: int64(len(content))},
		"deleted":                 {SourceID: 1, Path: "docs/gone.bin", Blake3: sumBytes(content), Size: int64(len(content))},
		"a link out of the root":  {SourceID: 1, Path: "docs/link.bin", Blake3: sumBytes(content), Size: int64(len(content))},
		"traversal":               {SourceID: 1, Path: "../" + filepath.Base(outside) + "/secret", Blake3: sumBytes(content), Size: int64(len(content))},
		"indexed empty, now not":  {SourceID: 1, Path: "docs/a.bin", Blake3: sumBytes(nil), Size: 0},
		"indexed full, now empty": {SourceID: 1, Path: "docs/empty.bin", Blake3: sumBytes(content), Size: int64(len(content))},
		"wrong digest":            {SourceID: 1, Path: "docs/a.bin", Blake3: sumBytes(content[1:]), Size: int64(len(content))},
	} {
		if rc, err := l.Open(t.Context(), tg); !errors.Is(err, ErrChanged) || rc != nil {
			t.Errorf("%s: %v %v", name, rc, err)
		}
	}
	// Another source is not this server's to read: offline, never a substitute.
	if _, err := l.Open(t.Context(), Target{SourceID: 2, Path: "docs/a.bin", Blake3: sumBytes(content), Size: int64(len(content))}); !errors.Is(err, ErrOffline) {
		t.Fatalf("a source the server does not read: %v", err)
	}
	// The indexed empty file that is still empty is served, from the live file.
	rc, err := l.Open(t.Context(), Target{SourceID: 1, Path: "docs/empty.bin", Blake3: sumBytes(nil), Size: 0})
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(rc); err != nil || len(b) != 0 {
		t.Fatalf("empty: %q %v", b, err)
	}
	_ = rc.Close()
	empty(t, store)
}

// The file is modified after the download started: the bytes already released
// are all of the indexed version, and the stream stops before any of the new one.
func TestLocalSourceModifiedMidStreamNeverMixesVersions(t *testing.T) {
	root := t.TempDir()
	content := randomBytes(60*tGroup, 23)
	writeFile(t, root, "docs/a.bin", content)
	l, store := localService(t, root, 1<<20)
	rc, err := l.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 3*tGroup)
	if _, err := io.ReadFull(rc, first); err != nil || !bytes.Equal(first, content[:len(first)]) {
		t.Fatal(err)
	}
	changed := bytes.Clone(content)
	for i := 30 * tGroup; i < len(changed); i++ { // in place: same inode, same size
		changed[i] ^= 0x5a
	}
	f, err := os.OpenFile(filepath.Join(root, "docs/a.bin"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(changed[30*tGroup:], 30*tGroup); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	rest, err := io.ReadAll(rc)
	got := append(first, rest...)
	if !errors.Is(err, ErrChanged) {
		t.Fatalf("got %v, want ErrChanged", err)
	}
	if len(got) != 30*tGroup || !bytes.Equal(got, content[:len(got)]) {
		t.Fatalf("released %d bytes, want the 30 unchanged groups of the indexed version", len(got))
	}
	_ = rc.Close()
	empty(t, store)
}

func TestLocalFallsBackToTheRelayForOtherSources(t *testing.T) {
	store := newStore(t, 1<<20)
	relay := chunkedRelay(t, store)
	l := NewLocal(func(context.Context, int) (string, bool, error) { return "", false, nil }, store, relay, tGroup, tWindow)
	if ok, _ := l.Available(t.Context(), Target{SourceID: 1}); ok {
		t.Fatal("available with nobody attached")
	}
	c := newFakeClient()
	defer c.cancel()
	attach(t, relay, map[string]int{"home": 1}, c, chunkedHandshake("home"), 1)
	if ok, _ := l.Available(t.Context(), Target{SourceID: 1}); !ok {
		t.Fatal("an attached holder is not reported")
	}
	content := randomBytes(3*tGroup, 24)
	serveChunks(t, c, content)
	rc, err := l.Open(t.Context(), targetFor(content))
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(rc); err != nil || !bytes.Equal(b, content) {
		t.Fatal(err)
	}
	_ = rc.Close()
	empty(t, store)
}
