package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/auth"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/folders"
	"github.com/VincentChalnot/cafi/internal/indexer"
	"github.com/VincentChalnot/cafi/internal/processors"
	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/server"
	"github.com/VincentChalnot/cafi/internal/staging"
	"github.com/VincentChalnot/cafi/internal/testdb"
	"google.golang.org/grpc"
)

func TestMain(m *testing.M) {
	processors.RunSandboxChild() // processors re-run this test binary as the sandbox helper
	os.Exit(m.Run())
}

// referenceProcessors loads config/processors.toml, switching off the processors
// whose tool is not installed (the tests that need them skip themselves).
func referenceProcessors(t *testing.T) (*processors.Config, map[string]bool) {
	t.Helper()
	cfg, err := processors.Load("../../config/processors.toml")
	if err != nil {
		t.Fatal(err)
	}
	have := map[string]bool{}
	for i := range cfg.Processors {
		p := &cfg.Processors[i]
		if p.Builtin != "" {
			have[p.Code] = true
			continue
		}
		if _, err := exec.LookPath(p.Command[0]); err != nil {
			off := false
			p.Enabled = &off
			continue
		}
		have[p.Code] = true
	}
	return cfg, have
}

type contentStack struct {
	db      *db.DB
	svc     *indexer.Service
	addr    string
	token   string
	staging string
	store   *staging.Transient
	sources []int
}

// startContentStack runs the real gRPC server with content indexation wired
// in, on a fresh database. The "home" source has the given strategy.
func startContentStack(t *testing.T, strategy int, sourcePath *string, cfg *processors.Config, tune ...func(*indexer.Options)) *contentStack {
	t.Helper()
	ctx := context.Background()
	database := db.New(testdb.Pool(t))
	if err := database.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	userID, err := database.CreateUser(ctx, "vincent")
	if err != nil {
		t.Fatal(err)
	}
	sourceID, err := database.CreateSource(ctx, userID, "home", strategy, sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	secret, hash, err := auth.GenerateSecret()
	if err != nil {
		t.Fatal(err)
	}
	tokenID, err := database.CreateToken(ctx, userID, "t", hash, "9999-12-31T23:59:59Z")
	if err != nil {
		t.Fatal(err)
	}
	if err := database.AddTokenSources(ctx, tokenID, []int{sourceID}); err != nil {
		t.Fatal(err)
	}
	stageDir := filepath.Join(t.TempDir(), "staging")
	store, err := staging.Open(stageDir, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	exe, _ := os.Executable()
	work := t.TempDir()
	opts := indexer.Options{DB: database, Config: cfg, Staging: store, WorkDir: work, SandboxExe: exe, Workers: 2,
		Logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))}
	for _, f := range tune {
		f(&opts)
	}
	svc, err := indexer.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.StreamInterceptor(auth.NewInterceptor(database).StreamInterceptor()))
	grpcIndexer := server.NewIndexerServer(database, false)
	grpcIndexer.Content = svc
	worker := folders.NewMaintainer(database, 50*time.Millisecond)
	workerCtx, stopWorker := context.WithCancel(ctx)
	t.Cleanup(stopWorker)
	go worker.Run(workerCtx)
	grpcIndexer.Folders = worker
	cafiv1.RegisterIndexerServer(srv, grpcIndexer)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	t.Cleanup(func() { _ = store.Close() })
	return &contentStack{db: database, svc: svc, addr: lis.Addr().String(), token: auth.FormatToken(tokenID, secret), staging: store.Dir(), store: store, sources: []int{sourceID}}
}

// inProject: the file is inside a marker-detectable project of the manifest.
func inProject(m *fixtures.Manifest, p string) bool {
	d := m.Dir(path.Dir(p))
	if d == nil {
		return false
	}
	if d.Project != nil && d.Project.MarkerDetectable {
		return true
	}
	if d.InsideProject != "" {
		if root := m.Dir(d.InsideProject); root != nil && root.Project != nil && root.Project.MarkerDetectable {
			return true
		}
	}
	return false
}

// eligible: what content indexation must treat, by the plan's policy: not in a
// project, not under Photos/, not excluded.
func eligible(m *fixtures.Manifest, f *fixtures.FileLabel) bool {
	return !f.Excluded && !inProject(m, f.Path) && !strings.HasPrefix(f.Path, "Photos/")
}

func contentOf(t *testing.T, database *db.DB, blob string, codes ...string) string {
	t.Helper()
	rows, err := database.Pool.Query(context.Background(), `
		SELECT c.content FROM blob_content c JOIN blobs b ON b.id = c.blob_id
		 WHERE b.blake3 = $1 AND c.processor_code = ANY($2) ORDER BY c.processor_code, c.block_index`, blob, codes)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var parts []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, s)
	}
	return strings.Join(parts, "\n")
}

func runCount(t *testing.T, database *db.DB, code, status string) int {
	t.Helper()
	var n int
	if err := database.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM processor_runs WHERE processor_code = $1 AND status = $2`, code, status).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// The acceptance criterion of milestone C4: the text the fixtures are known to
// contain is extracted, OCR runs only where there is no text layer, and the
// staging area is empty afterwards. Both strategies: the server reads a local
// source from disk, and pulls a remote one from the real client over gRPC.
func TestContentIsExtractedFromTheFixtures(t *testing.T) {
	for _, tc := range []struct {
		name     string
		strategy int
	}{{"local", db.StrategyLocal}, {"remote", db.StrategyRemote}} {
		t.Run(tc.name, func(t *testing.T) { contentAcceptance(t, tc.strategy) })
	}
}

func contentAcceptance(t *testing.T, strategy int) {
	cfg, have := referenceProcessors(t)
	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	var srcPath *string
	if strategy == db.StrategyLocal {
		srcPath = &root
	}
	stack := startContentStack(t, strategy, srcPath, cfg)
	ctx := context.Background()

	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), stack.addr, stack.token)
	ignore := filepath.Join(t.TempDir(), "ignore.txt")
	if err := os.WriteFile(ignore, []byte(strings.Join(fixtures.ExclusionPatterns(), "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CAFI_IGNORE_FILE", ignore)
	runCLI(t, sourceAddCmd(), "home", root)
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}

	// Detection of projects tells the policy which files are not worth indexing.
	if _, err := stack.db.RebuildFolders(ctx, stack.sources[0]); err != nil {
		t.Fatal(err)
	}
	staged := func() int {
		var n int
		_ = stack.db.Pool.QueryRow(ctx, `SELECT count(*) FROM index_queue WHERE status = 'staged'`).Scan(&n)
		return n
	}
	if strategy == db.StrategyRemote {
		// The scan session ended with the server pulling what it wanted from
		// this client: the bytes wait in staging, verified.
		if staged() == 0 {
			t.Fatal("nothing was pulled from the client during the session")
		}
	} else if staged() != 0 {
		t.Fatal("a local source was pulled")
	}

	stack.svc.Sweep(ctx)
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	n, err := stack.svc.DrainLocal(runCtx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s: %d blobs processed", map[int]string{db.StrategyLocal: "local", db.StrategyRemote: "remote"}[strategy], n)

	// Staging is purged, nothing is left half-way, nothing failed.
	if left, _ := os.ReadDir(stack.staging); len(left) != 0 {
		var names []string
		for _, e := range left {
			names = append(names, e.Name())
		}
		t.Errorf("staging not purged: %v", names)
	}
	counts, err := stack.db.QueueCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, st := range []string{db.QueuePending, db.QueueStaging, db.QueueStaged, db.QueueProcessing, db.QueueAwaitingSource, db.QueueFailed} {
		if counts[st] != 0 {
			rows, _ := stack.db.Pool.Query(ctx, `SELECT blob_id, last_error FROM index_queue WHERE status = $1 LIMIT 5`, st)
			for rows.Next() {
				var id int
				var e *string
				_ = rows.Scan(&id, &e)
				t.Logf("  %s: blob %d %v", st, id, e)
			}
			rows.Close()
			t.Errorf("%d queue rows %s; counts %v", counts[st], st, counts)
		}
	}

	var plain, pdfText, pdfScan, checked int
	for i := range m.Files {
		f := m.Files[i]
		if !eligible(m, f) {
			continue
		}
		var count int
		if err := stack.db.Pool.QueryRow(ctx, `SELECT count(*) FROM blob_content c JOIN blobs b ON b.id = c.blob_id WHERE b.blake3 = $1`, f.Blake3).Scan(&count); err != nil {
			t.Fatal(err)
		}
		switch {
		case f.PDF != nil && f.PDF.TextLayer:
			if !have["pdftext"] {
				continue
			}
			pdfText++
			text := strings.ToLower(contentOf(t, stack.db, f.Blake3, "pdftext", "pdf2md"))
			for _, w := range f.PDF.ExpectedWords {
				if !strings.Contains(text, w) {
					t.Errorf("%s: expected word %q not extracted from the text layer", f.Path, w)
				}
			}
		case f.PDF != nil:
			if !have["ocrmypdf"] {
				continue
			}
			pdfScan++
			text := strings.ToLower(contentOf(t, stack.db, f.Blake3, "ocrmypdf"))
			found := 0
			for _, w := range f.PDF.ExpectedWords {
				if strings.Contains(text, w) {
					found++
				}
			}
			// Tesseract reads the 5x7 bitmap font with a few errors.
			if len(f.PDF.ExpectedWords) == 0 || found*100 < len(f.PDF.ExpectedWords)*60 {
				t.Errorf("%s: OCR recovered %d of %d expected words: %q", f.Path, found, len(f.PDF.ExpectedWords), text)
			}
		case strings.HasPrefix(f.MimeSniffed, "text/") && !isCode(f.Path):
			plain++
			want := strings.TrimSpace(readFile(t, filepath.Join(root, f.Path)))
			if want == "" {
				continue
			}
			got := strings.TrimSpace(contentOf(t, stack.db, f.Blake3, "plaintext"))
			if got != want {
				t.Errorf("%s: extracted %q, file holds %q", f.Path, got, want)
			}
		default:
			continue
		}
		checked++
	}
	if checked == 0 || plain == 0 {
		t.Fatalf("nothing was checked (plain %d)", plain)
	}
	// Files of projects and of Photos/ were left alone (unless their content also
	// lives somewhere that is indexed).
	indexable := map[string]bool{}
	for _, f := range m.Files {
		if eligible(m, f) {
			indexable[f.Blake3] = true
		}
	}
	for _, f := range m.Files {
		if f.Excluded || indexable[f.Blake3] {
			continue
		}
		var n int
		if err := stack.db.Pool.QueryRow(ctx, `SELECT count(*) FROM blob_content c JOIN blobs b ON b.id = c.blob_id WHERE b.blake3 = $1`, f.Blake3).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Errorf("%s is in a project or under Photos/ but was indexed", f.Path)
		}
	}
	var inPolicy int
	if err := stack.db.Pool.QueryRow(ctx, `SELECT count(*) FROM index_queue WHERE status = 'skipped' AND reason = 'policy'`).Scan(&inPolicy); err != nil {
		t.Fatal(err)
	}
	if inPolicy == 0 {
		t.Error("no blob was left alone for being in a project or under Photos/")
	}

	// OCR ran only where there is no text layer: once per scan, never for a PDF
	// with a text layer.
	if have["ocrmypdf"] && have["pdftext"] {
		scans := map[string]bool{}
		for i := range m.Files {
			if f := m.Files[i]; eligible(m, f) && f.PDF != nil && !f.PDF.TextLayer {
				scans[f.Blake3] = true
			}
		}
		if got := runCount(t, stack.db, "ocrmypdf", "ok"); got != len(scans) {
			t.Errorf("OCR ran %d times, there are %d distinct scans", got, len(scans))
		}
		if got := runCount(t, stack.db, "ocrmypdf", "skipped"); got != pdfText-duplicatesOfPDFText(m) {
			t.Errorf("OCR skipped %d times, there are %d distinct PDFs with a text layer", got, pdfText-duplicatesOfPDFText(m))
		}
		if runCount(t, stack.db, "ocrmypdf", "failed") != 0 {
			t.Error("OCR failed on a fixture")
		}
	}
	if have["magika"] {
		var label string
		_ = stack.db.Pool.QueryRow(ctx, `SELECT m.value FROM blob_metadata m JOIN blobs b ON b.id = m.blob_id
			WHERE b.mime_type = 'application/pdf' AND m.code = 'magika.output.label' LIMIT 1`).Scan(&label)
		if label != "pdf" {
			t.Errorf("magika label of a PDF: %q", label)
		}
	}
	t.Logf("checked %d files: %d plain text, %d text-layer PDFs, %d scans", checked, plain, pdfText, pdfScan)
	var errs []string
	rows, _ := stack.db.Pool.Query(ctx, `SELECT coalesce(processor, ''), step, left(message, 200) FROM errors`)
	for rows.Next() {
		var p, msg string
		var step int
		_ = rows.Scan(&p, &step, &msg)
		errs = append(errs, fmt.Sprintf("%s/%d: %s", p, step, msg))
	}
	rows.Close()
	sort.Strings(errs)
	if len(errs) > 0 {
		t.Errorf("errors recorded:\n%s", strings.Join(errs, "\n"))
	}
}

func duplicatesOfPDFText(m *fixtures.Manifest) int {
	seen := map[string]bool{}
	dups := 0
	for i := range m.Files {
		f := m.Files[i]
		if eligible(m, f) && f.PDF != nil && f.PDF.TextLayer {
			if seen[f.Blake3] {
				dups++
			}
			seen[f.Blake3] = true
		}
	}
	return dups
}

func isCode(p string) bool {
	switch strings.ToLower(path.Ext(p)) {
	case ".go", ".py", ".js", ".ts", ".rs", ".java", ".c", ".h", ".cs", ".php", ".rb", ".sh", ".sql", ".css":
		return true
	}
	return false
}

func readFile(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A client that does not serve pulls (--max-pulls 0) is never asked for
// anything: the session ends at once, the rows wait for a client that can.
func TestClientThatDoesNotPullIsNeverAsked(t *testing.T) {
	cfg, _ := referenceProcessors(t)
	root := filepath.Join(t.TempDir(), "home")
	if _, err := fixtures.Generate(root, 42); err != nil {
		t.Fatal(err)
	}
	stack := startContentStack(t, db.StrategyRemote, nil, cfg)
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), stack.addr, stack.token)
	runCLI(t, sourceAddCmd(), "home", root)
	old := pullOptions.MaxConcurrent
	pullOptions.MaxConcurrent = 0
	defer func() { pullOptions.MaxConcurrent = old }()
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	counts, _ := stack.db.QueueCounts(context.Background())
	if counts[db.QueueStaged] != 0 || counts[db.QueuePending] == 0 {
		t.Errorf("queue: %v", counts)
	}
}

// The per-session budget holds with the real client: only that many blobs are
// pulled, smallest informative files first, then the server says Stop and the
// scan returns; the next session continues.
func TestSessionPullBudgetWithTheRealClient(t *testing.T) {
	cfg, _ := referenceProcessors(t)
	cfg.Pull.MaxTransfers = 3
	root := filepath.Join(t.TempDir(), "home")
	if _, err := fixtures.Generate(root, 42); err != nil {
		t.Fatal(err)
	}
	stack := startContentStack(t, db.StrategyRemote, nil, cfg)
	useMachine(t, filepath.Join(t.TempDir(), "cafi.db"), stack.addr, stack.token)
	runCLI(t, sourceAddCmd(), "home", root)
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	counts, _ := stack.db.QueueCounts(ctx)
	if counts[db.QueueStaged] != 3 {
		t.Fatalf("first session: %v", counts)
	}
	// The workers purge what they process; the next session pulls three more.
	if _, err := stack.svc.DrainLocal(ctx); err != nil {
		t.Fatal(err)
	}
	if err := runScan(context.Background(), scanOptions{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	if counts, _ = stack.db.QueueCounts(ctx); counts[db.QueueStaged] != 3 || counts[db.QueueDone] < 3 {
		t.Errorf("second session: %v", counts)
	}
}
