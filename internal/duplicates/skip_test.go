package duplicates_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/VincentChalnot/cafi/internal/duplicates"
	"github.com/VincentChalnot/cafi/internal/importer/importertest"
)

// place writes data under root and indexes it as one more path of its blob, with an explicit mtime
// (LocalFiles tries the oldest paths first).
func place(t *testing.T, w *importertest.World, root, rel string, data []byte, mtime int64) int {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return w.IndexMime(rel, b3(data), "image/jpeg", int64(len(data)), mtime)
}

func ownerOf(t *testing.T, w *importertest.World) int {
	t.Helper()
	var id int
	if err := w.Pool.QueryRow(context.Background(), `SELECT user_id FROM sources WHERE id = $1`, w.SourceID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func skipFor(t *testing.T, w *importertest.World, specs ...string) []duplicates.SkipPrefix {
	t.Helper()
	skip, err := duplicates.ParseSkipPrefixes(context.Background(), w.Pool, ownerOf(t, w), specs)
	if err != nil {
		t.Fatal(err)
	}
	return skip
}

func hashedBlobs(t *testing.T, w *importertest.World) map[int]string {
	t.Helper()
	rows, err := w.Pool.Query(context.Background(), `SELECT blob_id, origin FROM blob_phash`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[int]string{}
	for rows.Next() {
		var id int
		var origin string
		if err := rows.Scan(&id, &origin); err != nil {
			t.Fatal(err)
		}
		out[id] = origin
	}
	return out
}

// The excluded subtree is the prefix, whole path elements: the files of its descendants and a file named
// like the prefix itself are never read; siblings that merely start with the same letters, other case and files
// elsewhere are untouched.
func TestSkipLocalPrefixMatchesWholePathElements(t *testing.T) {
	w := importertest.New(t)
	root := t.TempDir()
	img := func(shift int) []byte { return encodeJPEG(t, gradient(120, 90, shift)) }
	skipped := map[string]int{
		"Photos/a.jpg":          place(t, w, root, "Photos/a.jpg", img(1), 10),
		"Photos/2020/b.jpg":     place(t, w, root, "Photos/2020/b.jpg", img(2), 10),
		"Photos/2020/x/y/c.jpg": place(t, w, root, "Photos/2020/x/y/c.jpg", img(3), 10),
	}
	kept := map[string]int{
		"Photos2/d.jpg":     place(t, w, root, "Photos2/d.jpg", img(4), 10),
		"Photos-old/e.jpg":  place(t, w, root, "Photos-old/e.jpg", img(5), 10),
		"PhotosX.jpg":       place(t, w, root, "PhotosX.jpg", img(6), 10),
		"photos/f.jpg":      place(t, w, root, "photos/f.jpg", img(7), 10),
		"Docs/Photos/g.jpg": place(t, w, root, "Docs/Photos/g.jpg", img(8), 10),
		"Docs/h.jpg":        place(t, w, root, "Docs/h.jpg", img(9), 10),
		"Photos_/i.jpg":     place(t, w, root, "Photos_/i.jpg", img(10), 10),
		"PhotosAx/j.jpg":    place(t, w, root, "PhotosAx/j.jpg", img(11), 10),
		"Photos 2/k.jpg":    place(t, w, root, "Photos 2/k.jpg", img(12), 10),
		"top.jpg":           place(t, w, root, "top.jpg", img(13), 10),
		"Photoss/l.jpg":     place(t, w, root, "Photoss/l.jpg", img(14), 10),
		"Photos.bak/m.jpg":  place(t, w, root, "Photos.bak/m.jpg", img(15), 10),
		"Photos%/n.jpg":     place(t, w, root, "Photos%/n.jpg", img(16), 10),
	}
	rep, err := duplicates.ComputePHashes(context.Background(), w.Pool,
		&duplicates.LocalFiles{Pool: w.Pool, Roots: map[string]string{"home": root}, Skip: skipFor(t, w, "home:Photos")}, duplicates.PHashOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got := hashedBlobs(t, w)
	for rel, id := range skipped {
		if _, ok := got[id]; ok {
			t.Errorf("%s was hashed from the excluded subtree", rel)
		}
	}
	for rel, id := range kept {
		if got[id] != duplicates.OriginServer {
			t.Errorf("%s was not hashed from the file (%q)", rel, got[id])
		}
	}
	if rep.Unavailable != int64(len(skipped)) || rep.Hashed != int64(len(kept)) {
		t.Errorf("report %+v", rep)
	}
}

// A file whose whole path is the prefix is excluded too.
func TestSkipLocalPrefixOfAFile(t *testing.T) {
	w := importertest.New(t)
	root := t.TempDir()
	only := place(t, w, root, "Docs/only.jpg", encodeJPEG(t, gradient(120, 90, 1)), 10)
	sib := place(t, w, root, "Docs/only.jpg.bak", encodeJPEG(t, gradient(120, 90, 2)), 10)
	if _, err := duplicates.ComputePHashes(context.Background(), w.Pool,
		&duplicates.LocalFiles{Pool: w.Pool, Roots: map[string]string{"home": root}, Skip: skipFor(t, w, "home:Docs/only.jpg")}, duplicates.PHashOptions{}); err != nil {
		t.Fatal(err)
	}
	got := hashedBlobs(t, w)
	if _, ok := got[only]; ok || got[sib] == "" {
		t.Errorf("hashed: %v", got)
	}
}

// The exclusion holds for the root of the source as for an override of it, and when the preview cannot be had
// the original is still not read: the blob is "unavailable", with no hash. When the preview exists it is the origin.
func TestSkippedOriginalIsNeverReadWhenThePreviewIsMissing(t *testing.T) {
	for _, override := range []bool{true, false} {
		w := importertest.New(t)
		root := t.TempDir()
		if !override {
			if _, err := w.Pool.Exec(context.Background(), `UPDATE sources SET path = $1 WHERE id = $2`, root, w.SourceID); err != nil {
				t.Fatal(err)
			}
		}
		roots := map[string]string{}
		if override {
			roots["home"] = root
		}
		orig := encodeJPEG(t, gradient(160, 120, 2))
		blob := place(t, w, root, "Photos/a.jpg", orig, 10)
		if _, err := w.Pool.Exec(context.Background(), `INSERT INTO imports (kind, source_id) VALUES ('immich', $1)`, w.SourceID); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Pool.Exec(context.Background(), `
INSERT INTO imported_files (import_id, external_id, folder, filename, size, mtime, status, reason, blob_id)
SELECT id, 'asset-1', 'Photos', 'a.jpg', $2, 10, 'matched', 'same_path_size_mtime', $1 FROM imports WHERE kind = 'immich'`, blob, len(orig)); err != nil {
			t.Fatal(err)
		}
		// Control: with no exclusion the original would be read.
		var calls, status atomic.Int32
		status.Store(404)
		srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if st := int(status.Load()); st != 200 {
				rw.WriteHeader(st)
				return
			}
			_, _ = rw.Write(encodeJPEG(t, gradient(80, 60, 2)))
		}))
		chain := duplicates.Chain{
			&duplicates.LocalFiles{Pool: w.Pool, Roots: roots, Skip: skipFor(t, w, "home:Photos")},
			&duplicates.ImmichPreviews{Pool: w.Pool, BaseURL: srv.URL, APIKey: "k"},
		}
		rep, err := duplicates.ComputePHashes(context.Background(), w.Pool, chain, duplicates.PHashOptions{})
		if err != nil || rep.Hashed != 0 || rep.Unavailable != 1 || rep.Changed != 0 || rep.Transient != 0 || calls.Load() != 1 || len(hashedBlobs(t, w)) != 0 {
			t.Fatalf("override=%v: %v %+v, %d preview calls", override, err, rep, calls.Load())
		}
		status.Store(200)
		rep, err = duplicates.ComputePHashes(context.Background(), w.Pool, chain, duplicates.PHashOptions{})
		if err != nil || rep.Hashed != 1 || rep.ByOrigin[duplicates.OriginPreview] != 1 {
			t.Fatalf("override=%v: %v %+v", override, err, rep)
		}
		srv.Close()
	}
}

// The paths are filtered before the LIMIT 5: with more skipped copies than the limit sorting first, the copy
// outside the subtree is still found. Content under a skipped path whose copy elsewhere is gone is not read either.
func TestEligibleAlternatePathIsFoundPastManySkippedCopies(t *testing.T) {
	w := importertest.New(t)
	root := t.TempDir()
	data := encodeJPEG(t, gradient(120, 90, 3))
	var blob int
	for i := range 7 {
		blob = place(t, w, root, "Photos/copy"+string(rune('a'+i))+".jpg", data, int64(10+i))
	}
	// The same bytes on disk under the only eligible path, the newest of all.
	if got := place(t, w, root, "Backup/keep.jpg", data, 1000); got != blob {
		t.Fatal("not one blob")
	}
	// A second blob whose eligible copy is not on disk: its skipped copy is on disk and must stay unread.
	other := encodeJPEG(t, gradient(120, 90, 8))
	ob := place(t, w, root, "Photos/only.jpg", other, 10)
	w.IndexMime("Backup/missing.jpg", b3(other), "image/jpeg", int64(len(other)), 1000)

	rep, err := duplicates.ComputePHashes(context.Background(), w.Pool,
		&duplicates.LocalFiles{Pool: w.Pool, Roots: map[string]string{"home": root}, Skip: skipFor(t, w, "home:Photos")}, duplicates.PHashOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got := hashedBlobs(t, w)
	if got[blob] != duplicates.OriginServer {
		t.Errorf("the eligible copy was not used: %v", got)
	}
	if _, ok := got[ob]; ok || rep.Unavailable != 1 || rep.Hashed != 1 {
		t.Errorf("hashed %v, report %+v", got, rep)
	}
	// Without the exclusion the oldest copy would be used (the control that the paths are all readable).
	if _, err := w.Pool.Exec(context.Background(), `DELETE FROM blob_phash`); err != nil {
		t.Fatal(err)
	}
	rep, err = duplicates.ComputePHashes(context.Background(), w.Pool,
		&duplicates.LocalFiles{Pool: w.Pool, Roots: map[string]string{"home": root}}, duplicates.PHashOptions{})
	if err != nil || rep.Hashed != 2 {
		t.Errorf("without exclusion: %v %+v", err, rep)
	}
}

// Exclusions are those of one owner: another owner's source with the same code and the same subtree is not
// affected, and another owner's source cannot be named.
func TestSkipLocalPrefixBelongsToItsOwner(t *testing.T) {
	w := importertest.New(t)
	ctx := context.Background()
	root := t.TempDir()
	mine := place(t, w, root, "Photos/mine.jpg", encodeJPEG(t, gradient(120, 90, 1)), 10)

	uid, err := w.DB.CreateUser(ctx, "v")
	if err != nil {
		t.Fatal(err)
	}
	sid, err := w.DB.CreateSource(ctx, uid, "home", 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.DB.CreateSource(ctx, uid, "vonly", 2, nil); err != nil {
		t.Fatal(err)
	}
	theirsData := encodeJPEG(t, gradient(120, 90, 6))
	if err := os.MkdirAll(filepath.Join(root, "Photos"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "Photos", "theirs.jpg"), theirsData, 0o644); err != nil {
		t.Fatal(err)
	}
	theirs, err := w.DB.UpsertBlob(ctx, sid, b3(theirsData), "image/jpeg", int64(len(theirsData)))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.DB.UpsertFilePath(ctx, sid, "Photos", "theirs.jpg", theirs, 10); err != nil {
		t.Fatal(err)
	}

	skip := skipFor(t, w, "home:Photos") // owner "u"
	if _, err := duplicates.ParseSkipPrefixes(ctx, w.Pool, ownerOf(t, w), []string{"vonly:Photos"}); err == nil {
		t.Error("the source of another owner can be named")
	}
	if _, err := duplicates.ComputePHashes(ctx, w.Pool,
		&duplicates.LocalFiles{Pool: w.Pool, Roots: map[string]string{"home": root}, Skip: skip}, duplicates.PHashOptions{}); err != nil {
		t.Fatal(err)
	}
	got := hashedBlobs(t, w)
	if _, ok := got[mine]; ok || got[theirs] != duplicates.OriginServer {
		t.Errorf("hashed: %v (mine %d, theirs %d)", got, mine, theirs)
	}
}

// Every malformed or ambiguous value is refused, with no partial effect; the accepted ones are canonical.
func TestSkipLocalPrefixValuesAreValidated(t *testing.T) {
	w := importertest.New(t)
	ctx := context.Background()
	uid := ownerOf(t, w)
	if _, err := w.DB.CreateSource(ctx, uid, "home:x", 2, nil); err != nil {
		t.Fatal(err)
	}
	retired, err := w.DB.CreateSource(ctx, uid, "old", 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Pool.Exec(ctx, `UPDATE sources SET retired_at = now() WHERE id = $1`, retired); err != nil {
		t.Fatal(err)
	}
	bad := []string{
		"", "Photos", ":Photos", "home", "home:", "home:/", "home:/Photos", "home:Photos/", "home: Photos", "home:Photos ",
		"home:Photos//a", "home:Photos/./a", "home:.", "home:..", "home:Photos/../Other", "home:a\\b", "home:Photos\\",
		"nobody:Photos", "Home:Photos", "old:Photos",
		"home:x:Photos", // "home" and "home:x" are both codes of the owner: ambiguous
	}
	for _, spec := range bad {
		if skip, err := duplicates.ParseSkipPrefixes(ctx, w.Pool, uid, []string{"home:Keep", spec}); err == nil || skip != nil {
			t.Errorf("%q accepted: %v %v", spec, skip, err)
		}
	}
	if _, err := duplicates.ParseSkipPrefixes(ctx, w.Pool, 0, []string{"home:Photos"}); err == nil {
		t.Error("accepted without an owner")
	}
	skip, err := duplicates.ParseSkipPrefixes(ctx, w.Pool, uid, []string{"home:Photos", "home:Photos", "home:a/b c", "home:x"})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, s := range skip {
		got = append(got, s.String())
	}
	if strings.Join(got, ",") != "home:Photos,home:a/b c,home:x" {
		t.Errorf("parsed %v", got)
	}
	if skip, err := duplicates.ParseSkipPrefixes(ctx, w.Pool, uid, nil); skip != nil || err != nil {
		t.Errorf("no flag: %v %v", skip, err)
	}
}
