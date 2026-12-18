package indexer

import (
	"context"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/processors"
	"github.com/VincentChalnot/cafi/internal/scanner"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

func TestMain(m *testing.M) {
	processors.RunSandboxChild()
	os.Exit(m.Run())
}

type env struct {
	t        *testing.T
	d        *db.DB
	svc      *Service
	root     string // local source root
	source   int
	user     int
	staging  *staging.Transient
	stageDir string
}

// newEnv creates a database, a local source "home" rooted in a temporary
// directory, and a service configured with the given processors TOML.
func newEnv(t *testing.T, toml string, mutate ...func(*Options)) *env {
	t.Helper()
	ctx := context.Background()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, d: d, root: t.TempDir(), stageDir: filepath.Join(t.TempDir(), "staging")}
	var err error
	if e.user, err = d.CreateUser(ctx, "vincent"); err != nil {
		t.Fatal(err)
	}
	if e.source, err = d.CreateSource(ctx, e.user, "home", db.StrategyLocal, &e.root); err != nil {
		t.Fatal(err)
	}
	cfg, err := processors.Parse([]byte(toml), "test")
	if err != nil {
		t.Fatal(err)
	}
	if e.staging, err = staging.Open(e.stageDir, 1<<30); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.staging.Close() })
	opts := Options{DB: d, Config: cfg, Staging: e.staging, WorkDir: t.TempDir(), Workers: 1, MaxAttempts: 3}
	for _, m := range mutate {
		m(&opts)
	}
	if e.svc, err = New(opts); err != nil {
		t.Fatal(err)
	}
	return e
}

// write creates a file under the source root and returns its relative path.
func (e *env) write(rel, content string) string {
	e.t.Helper()
	p := filepath.Join(e.root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		e.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		e.t.Fatal(err)
	}
	return rel
}

// index records a file of the source root the way a sync session would (blob,
// path) and queues it. It returns the blob id.
func (e *env) index(rel string) int {
	e.t.Helper()
	p := filepath.Join(e.root, filepath.FromSlash(rel))
	hash, err := scanner.ComputeBLAKE3(p)
	if err != nil {
		e.t.Fatal(err)
	}
	mime, err := scanner.DetectMIME(p)
	if err != nil {
		e.t.Fatal(err)
	}
	info, err := os.Stat(p)
	if err != nil {
		e.t.Fatal(err)
	}
	return e.record(e.source, path.Dir(rel), path.Base(rel), hash, mime, info.Size(), info.ModTime().Unix())
}

func (e *env) record(source int, folder, name, hash, mime string, size, mtime int64) int {
	e.t.Helper()
	ctx := context.Background()
	if folder == "." {
		folder = ""
	}
	id, err := e.d.UpsertBlob(ctx, source, hash, mime, size)
	if err != nil {
		e.t.Fatal(err)
	}
	if err := e.d.UpsertFilePath(ctx, source, folder, name, id, mtime); err != nil {
		e.t.Fatal(err)
	}
	if err := e.svc.Enqueue(ctx, id, mime, size, name); err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *env) run() int {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	n, err := e.svc.DrainLocal(ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	return n
}

type queueRow struct {
	Status, Reason, LastError string
	Attempts                  int
}

func (e *env) row(blob int) queueRow {
	e.t.Helper()
	var r queueRow
	err := e.d.Pool.QueryRow(context.Background(),
		`SELECT status, coalesce(reason, ''), coalesce(last_error, ''), attempts FROM index_queue WHERE blob_id = $1`, blob).
		Scan(&r.Status, &r.Reason, &r.LastError, &r.Attempts)
	if err != nil {
		e.t.Fatalf("queue row of blob %d: %v", blob, err)
	}
	return r
}

// content returns the stored blocks of a blob as "code#index:text".
func (e *env) content(blob int) []string {
	e.t.Helper()
	rows, err := e.d.Pool.Query(context.Background(),
		`SELECT processor_code, block_index, block_kind, coalesce(block_label, ''), content FROM blob_content WHERE blob_id = $1 ORDER BY processor_code, block_index`, blob)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var code, kind, label, text string
		var idx int
		if err := rows.Scan(&code, &idx, &kind, &label, &text); err != nil {
			e.t.Fatal(err)
		}
		s := code + "#" + itoa(idx) + ":" + text
		out = append(out, s)
		_, _ = kind, label
	}
	return out
}

func (e *env) count(query string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.d.Pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) errorsOf(blob int) []string {
	e.t.Helper()
	rows, err := e.d.Pool.Query(context.Background(), `SELECT coalesce(processor, '') || '/' || step || ': ' || message FROM errors WHERE blob_id = $1 ORDER BY id`, blob)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, s)
	}
	return out
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func scannerHash(p string) (string, error) { return scanner.ComputeBLAKE3(p) }

func stagingWithCap(dir string, max int64) (*staging.Transient, error) { return staging.Open(dir, max) }
