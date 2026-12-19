package main

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zeebo/blake3"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

// `duplicates phash --skip-local-prefix`: the owner is needed with two owners, the flag is checked before any
// file is read, and only the files under the prefix are left alone (roots included); the same run without the
// flag hashes them.
func TestPhashSkipLocalPrefix(t *testing.T) {
	pool, dsn := testdb.PoolDSN(t)
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("CAFI_JWT_SECRET", strings.Repeat("s", 40))
	ctx := context.Background()
	d := db.New(pool)
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	blobs := map[string]int{} // owner/path -> blob
	for n, u := range []string{"vincent", "alice"} {
		uid, err := d.CreateUser(ctx, u)
		if err != nil {
			t.Fatal(err)
		}
		src, err := d.CreateSource(ctx, uid, "home", 2, nil)
		if err != nil {
			t.Fatal(err)
		}
		for i, rel := range []string{"Photos/a.jpg", "Photos2/b.jpg", "Docs/c.jpg"} {
			var buf bytes.Buffer
			img := image.NewRGBA(image.Rect(0, 0, 100, 80))
			for y := 0; y < 80; y++ {
				for x := 0; x < 100; x++ {
					v := uint8((x*(3+n+i) + y*(2+2*i)) % 256)
					img.Set(x, y, color.RGBA{v, v / 2, 255 - v, 255})
				}
			}
			if err := jpeg.Encode(&buf, img, nil); err != nil {
				t.Fatal(err)
			}
			// One tree per owner, different bytes, both under the source code "home".
			sum := blake3.Sum256(buf.Bytes())
			blob, err := d.UpsertBlob(ctx, src, fmt.Sprintf("%x", sum[:]), "image/jpeg", int64(buf.Len()))
			if err != nil {
				t.Fatal(err)
			}
			folder, name := filepath.ToSlash(filepath.Dir(rel)), filepath.Base(rel)
			if err := d.UpsertFilePath(ctx, src, folder, name, blob, 1); err != nil {
				t.Fatal(err)
			}
			blobs[u+"/"+rel] = blob
			if err := os.MkdirAll(filepath.Join(root, "x", u, folder), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, "x", u, rel), buf.Bytes(), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	hashed := func(u string) map[string]bool {
		out := map[string]bool{}
		for k, id := range blobs {
			if !strings.HasPrefix(k, u+"/") {
				continue
			}
			var n int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM blob_phash WHERE blob_id = $1`, id).Scan(&n); err != nil {
				t.Fatal(err)
			}
			out[strings.TrimPrefix(k, u+"/")] = n == 1
		}
		return out
	}
	reset := func() {
		if _, err := pool.Exec(ctx, `DELETE FROM blob_phash`); err != nil {
			t.Fatal(err)
		}
	}
	phash := func(u string, args ...string) error {
		a := append([]string{"--root", "home=" + filepath.Join(root, "x", u)}, args...)
		_, err := run(t, phashCmd(), a...)
		return err
	}

	// Two owners with a source "home": the owner is required, and nothing is read without it.
	if err := phash("alice", "--skip-local-prefix", "home:Photos"); err == nil || !strings.Contains(err.Error(), "--user") {
		t.Errorf("no owner: %v", err)
	}
	// Malformed values: refused before any file is read.
	for _, spec := range []string{"home", "home:", "home:Photos/", "home:/Photos", "home:..", "nobody:Photos", "home:a\\b"} {
		if err := phash("alice", "--user", "alice", "--skip-local-prefix", "home:Docs", "--skip-local-prefix", spec); err == nil || !strings.Contains(err.Error(), "--skip-local-prefix") {
			t.Errorf("%q: %v", spec, err)
		}
	}
	for _, u := range []string{"alice", "vincent"} {
		for p, ok := range hashed(u) {
			if ok {
				t.Errorf("%s/%s hashed by a refused run", u, p)
			}
		}
	}

	// The prefix is whole elements and belongs to the owner given.
	if err := phash("alice", "--user", "alice", "--skip-local-prefix", "home:Photos"); err != nil {
		t.Fatal(err)
	}
	if got := hashed("alice"); got["Photos/a.jpg"] || !got["Photos2/b.jpg"] || !got["Docs/c.jpg"] {
		t.Errorf("alice: %v", got)
	}
	if got := hashed("vincent"); got["Photos/a.jpg"] || got["Photos2/b.jpg"] || got["Docs/c.jpg"] {
		t.Errorf("another owner was hashed: %v", got)
	}

	// Without the flag the same command hashes the whole subtree.
	reset()
	if err := phash("alice", "--user", "alice"); err != nil {
		t.Fatal(err)
	}
	if got := hashed("alice"); !got["Photos/a.jpg"] || !got["Photos2/b.jpg"] || !got["Docs/c.jpg"] {
		t.Errorf("alice, no flag: %v", got)
	}
}
