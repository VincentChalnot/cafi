package classify

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/embed"
	"github.com/VincentChalnot/cafi/internal/fakellm"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/llm"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

var (
	manifestOnce sync.Once
	manifest     *fixtures.Manifest
	manifestErr  error
)

// fixtureManifest generates the fixtures tree once per test binary and returns
// its manifest: the classification tests load its files into the database as if
// a scan had indexed them.
func fixtureManifest(t *testing.T) *fixtures.Manifest {
	t.Helper()
	manifestOnce.Do(func() {
		root, err := os.MkdirTemp("", "cafi-classify-fixtures-")
		if err != nil {
			manifestErr = err
			return
		}
		defer func() { _ = os.RemoveAll(root) }()
		manifest, manifestErr = fixtures.Generate(root+"/tree", 42)
	})
	if manifestErr != nil {
		t.Fatal(manifestErr)
	}
	return manifest
}

type stack struct {
	t    *testing.T
	d    *db.DB
	src  int
	fake *fakellm.Server
	svc  *Service
	cfg  *aiconfig.Config
	m    *fixtures.Manifest
}

func quietLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

func testConfig(t *testing.T, url string, extra string) *aiconfig.Config {
	t.Helper()
	cfg, err := aiconfig.Parse([]byte(fmt.Sprintf("[llm]\nendpoint = %q\ntimeout = \"2s\"\npoll_interval = \"50ms\"\n%s", url, extra)), "test")
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// newEmpty makes a stack with an empty source and no files.
func newEmpty(t *testing.T, extra string, withEmb bool, opts ...fakellm.Option) *stack {
	t.Helper()
	ctx := context.Background()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	user, _ := d.CreateUser(ctx, "vincent")
	src, err := d.CreateSource(ctx, user, "home", db.StrategyLocal, nil)
	if err != nil {
		t.Fatal(err)
	}
	fake := fakellm.New(opts...)
	ts := httptest.NewServer(fake.Handler())
	t.Cleanup(ts.Close)
	cfg := testConfig(t, ts.URL, extra)
	var emb Embedder
	if withEmb {
		emb = fastEmbedder(t, d, ts.URL)
	}
	svc, err := New(d, llm.New(cfg.LLM, ""), emb, cfg, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	return &stack{t: t, d: d, src: src, fake: fake, svc: svc, cfg: cfg}
}

type seed struct {
	folder, name string
	mtime        int64
	size         int64
	mime         string
}

func (s *stack) add(files ...seed) {
	s.t.Helper()
	ctx := context.Background()
	for _, f := range files {
		mime := f.mime
		if mime == "" {
			mime = "text/plain"
		}
		id, err := s.d.UpsertBlob(ctx, s.src, fmt.Sprintf("h-%s-%s", f.folder, f.name), mime, max(f.size, 10))
		if err != nil {
			s.t.Fatal(err)
		}
		if err := s.d.UpsertFilePath(ctx, s.src, f.folder, f.name, id, f.mtime); err != nil {
			s.t.Fatal(err)
		}
	}
	if _, err := s.d.RebuildFolders(ctx, s.src); err != nil {
		s.t.Fatal(err)
	}
}

// newFixtures makes a stack holding the fixtures tree.
func newFixtures(t *testing.T, extra string, withEmb bool, opts ...fakellm.Option) *stack {
	t.Helper()
	s := newEmpty(t, extra, withEmb, opts...)
	s.m = fixtureManifest(t)
	ctx := context.Background()
	for _, f := range s.m.Files {
		if f.Excluded {
			continue
		}
		id, err := s.d.UpsertBlob(ctx, s.src, f.Blake3, f.MimeSniffed, f.Size)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.d.UpsertFilePath(ctx, s.src, folderOf(f.Path), path.Base(f.Path), id, f.Mtime); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.d.RebuildFolders(ctx, s.src); err != nil {
		t.Fatal(err)
	}
	return s
}

func folderOf(p string) string {
	if d := path.Dir(p); d != "." {
		return d
	}
	return ""
}

func (s *stack) enqueue(prefix string, force bool) int64 {
	s.t.Helper()
	n, err := s.d.EnqueueClassification(context.Background(), s.src, prefix, force)
	if err != nil {
		s.t.Fatal(err)
	}
	return n
}

func (s *stack) drain() int {
	s.t.Helper()
	n, err := s.svc.Drain(context.Background(), false)
	if err != nil {
		s.t.Fatal(err)
	}
	return n
}

func (s *stack) current(folder string) *db.Decision {
	s.t.Helper()
	d, err := s.d.CurrentDecision(context.Background(), s.src, db.NodeFolder, folder)
	if err != nil {
		s.t.Fatal(err)
	}
	return d
}

// owner is the owner of the stack's source.
func (s *stack) owner() int {
	s.t.Helper()
	id, err := s.d.SourceOwner(context.Background(), s.src)
	if err != nil {
		s.t.Fatal(err)
	}
	return id
}

func (s *stack) chatCount() int { return len(s.fake.ChatRequests()) }

func (s *stack) decisionRows() int {
	var n int
	if err := s.d.Pool.QueryRow(context.Background(), `SELECT count(*) FROM decisions`).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

// summaryOf decodes the folder summary out of a request to the model.
type reqView struct {
	Path []Segment `json:"path"`
}

func folderPathOf(req *fakellm.ChatRequest) (string, bool) {
	var user string
	for _, m := range req.Messages {
		if m.Role == "user" {
			user = m.Content
		}
	}
	if i := strings.Index(user, "\n\nYour previous answer"); i >= 0 {
		user = user[:i]
	}
	var v reqView
	if err := json.Unmarshal([]byte(user), &v); err != nil {
		return "", false
	}
	var parts []string
	for _, s := range v.Path {
		parts = append(parts, s.Name)
	}
	return strings.Join(parts, "/"), true
}

func isFolderRequest(req *fakellm.ChatRequest) bool {
	return strings.Contains(req.Messages[0].Content, "You classify folders")
}

// oracle stands for a competent model: it answers from the manifest. wrong maps
// a folder to a kind to answer instead, to make the model fail on purpose.
func oracle(m *fixtures.Manifest, wrong map[string]string) func(*fakellm.ChatRequest) fakellm.Reply {
	return func(req *fakellm.ChatRequest) fakellm.Reply {
		if !isFolderRequest(req) {
			return filesReply(req)
		}
		p, ok := folderPathOf(req)
		if !ok {
			return fakellm.Invalid()
		}
		dir := m.Dir(p)
		if dir == nil || dir.Kind == "" {
			return fakellm.Reply{JSON: map[string]any{"kind": "mixed", "theme": "", "confidence": 0.3, "reasons": []string{"oracle does not know this folder"}}}
		}
		kind, theme := dir.Kind, dir.Theme
		if w, ok := wrong[p]; ok {
			kind = w
			if kind != "mixed" && theme == "" {
				theme = "Divers"
			}
		}
		return fakellm.Reply{JSON: map[string]any{"kind": kind, "theme": theme, "confidence": 0.9, "reasons": []string{"oracle: " + path.Base(p)}}}
	}
}

func fastEmbedder(t *testing.T, d *db.DB, url string) *embed.Service {
	t.Helper()
	on := true
	cfg := aiconfig.Embedder{Enabled: &on, Endpoint: url, Api: "openai", Model: "intfloat/multilingual-e5-small", Dimension: 64,
		BatchSize: 16, Concurrency: 1, Timeout: aiconfig.Duration(2 * time.Second), QueryPrefix: "query: ", PassagePrefix: "passage: ", LabelPrefix: "query: "}
	svc, err := embed.New(context.Background(), d, embed.NewClient(cfg, ""), quietLog())
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func osWriteFile(p, content string) error { return os.WriteFile(p, []byte(content), 0o644) }

// filesReply answers a batch of files: everything is "Divers".
func filesReply(req *fakellm.ChatRequest) fakellm.Reply {
	var in struct {
		Files []struct {
			Index int `json:"index"`
		} `json:"files"`
	}
	var user string
	for _, msg := range req.Messages {
		if msg.Role == "user" {
			user = msg.Content
		}
	}
	if i := strings.Index(user, "\n\nYour previous answer"); i >= 0 {
		user = user[:i]
	}
	_ = json.Unmarshal([]byte(user), &in)
	files := []map[string]any{}
	for _, f := range in.Files {
		files = append(files, map[string]any{"index": f.Index, "theme": "Divers", "confidence": 0.6, "reason": "oracle"})
	}
	return fakellm.Reply{JSON: map[string]any{"files": files}}
}

// folderOnly answers folder requests with f and file batches with filesReply.
func folderOnly(f func(*fakellm.ChatRequest) fakellm.Reply) func(*fakellm.ChatRequest) fakellm.Reply {
	return func(req *fakellm.ChatRequest) fakellm.Reply {
		if !isFolderRequest(req) {
			return filesReply(req)
		}
		return f(req)
	}
}
