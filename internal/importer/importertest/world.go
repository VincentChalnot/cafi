// Package importertest provides a database with an indexed source for the
// importer tests.
package importertest

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/paths"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

// World is a migrated database with one user and one source ("home").
type World struct {
	T        testing.TB
	Pool     *pgxpool.Pool
	DSN      string // same private schema, for code that opens its own connection
	DB       *db.DB
	SourceID int
}

// New returns a World on an empty private schema.
func New(t testing.TB) *World {
	t.Helper()
	pool, dsn := testdb.PoolDSN(t)
	d := db.New(pool)
	ctx := context.Background()
	if err := d.Up(ctx); err != nil {
		t.Fatal(err)
	}
	uid, err := d.CreateUser(ctx, "u")
	if err != nil {
		t.Fatal(err)
	}
	sid, err := d.CreateSource(ctx, uid, "home", 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	return &World{T: t, Pool: pool, DSN: dsn, DB: d, SourceID: sid}
}

// Index records a file as a scan would: the blob by content hash, then the path.
func (w *World) Index(rel, blake3 string, size, mtime int64) int {
	return w.IndexMime(rel, blake3, "application/octet-stream", size, mtime)
}

// IndexMime is Index with the MIME type the client would have sniffed.
func (w *World) IndexMime(rel, blake3, mime string, size, mtime int64) int {
	w.T.Helper()
	ctx := context.Background()
	blob, err := w.DB.UpsertBlob(ctx, w.SourceID, blake3, mime, size)
	if err != nil {
		w.T.Fatal(err)
	}
	folder, name := paths.SplitPath(rel)
	if err := w.DB.UpsertFilePath(ctx, w.SourceID, folder, name, blob, mtime); err != nil {
		w.T.Fatal(err)
	}
	return blob
}

// IndexManifest indexes every file of a fixtures manifest, and returns blob ids by path.
func (w *World) IndexManifest(m *fixtures.Manifest) map[string]int {
	w.T.Helper()
	blobs := make(map[string]int, len(m.Files))
	for _, f := range m.Files {
		blobs[f.Path] = w.IndexMime(f.Path, f.Blake3, f.MimeSniffed, f.Size, f.Mtime)
	}
	return blobs
}

// Text is an imported text as a consumer sees it.
type Text struct{ Kind, Content string }

// BlobTexts returns the imported texts a consumer sees for a blob: those of
// matched imported files only.
func (w *World) BlobTexts(blob int) []Text {
	w.T.Helper()
	rows, err := w.Pool.Query(context.Background(), `
SELECT t.kind, t.content FROM imported_texts t JOIN imported_files f ON f.id = t.imported_file_id
 WHERE f.blob_id = $1 AND f.status = 'matched' ORDER BY t.kind, t.content`, blob)
	if err != nil {
		w.T.Fatal(err)
	}
	defer rows.Close()
	var out []Text
	for rows.Next() {
		var x Text
		if err := rows.Scan(&x.Kind, &x.Content); err != nil {
			w.T.Fatal(err)
		}
		out = append(out, x)
	}
	return out
}
