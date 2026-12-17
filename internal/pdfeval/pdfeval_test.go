package pdfeval

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/fakellm"
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/VincentChalnot/cafi/internal/llm"
	"github.com/VincentChalnot/cafi/internal/processors"
	"github.com/VincentChalnot/cafi/internal/scanner"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

// stack is a database holding the PDFs of the fixtures tree on a local source,
// the classifier on the fake model, and the manifest for the oracle.
type stack struct {
	t    *testing.T
	d    *db.DB
	root string
	m    *fixtures.Manifest
	fake *fakellm.Server
	svc  *classify.Service
	pdfs int
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

func newStack(t *testing.T) *stack { return newStackOn(t, true) }

// newStackOn indexes the PDFs on a local source (the bytes are readable in place)
// or, with local false, on a remote one that has no path on this machine.
func newStackOn(t *testing.T, local bool) *stack {
	t.Helper()
	ctx := context.Background()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "home")
	m, err := fixtures.Generate(root, 42)
	if err != nil {
		t.Fatal(err)
	}
	uid, _ := d.CreateUser(ctx, "vincent")
	strategy, srcPath := db.StrategyLocal, &root
	if !local {
		strategy, srcPath = db.StrategyRemote, nil
	}
	src, err := d.CreateSource(ctx, uid, "home", strategy, srcPath)
	if err != nil {
		t.Fatal(err)
	}
	s := &stack{t: t, d: d, root: root, m: m}
	distinct := map[string]bool{}
	for _, f := range m.Files {
		if f.Excluded || f.MimeSniffed != "application/pdf" {
			continue
		}
		id, err := d.UpsertBlob(ctx, src, f.Blake3, f.MimeSniffed, f.Size)
		if err != nil {
			t.Fatal(err)
		}
		folder, name := filepath.Dir(f.Path), filepath.Base(f.Path)
		if folder == "." {
			folder = ""
		}
		if err := d.UpsertFilePath(ctx, src, filepath.ToSlash(folder), name, id, f.Mtime); err != nil {
			t.Fatal(err)
		}
		distinct[f.Blake3] = true
	}
	s.pdfs = len(distinct)
	if _, err := d.RebuildFolders(ctx, src); err != nil {
		t.Fatal(err)
	}
	s.fake = fakellm.New()
	// The model: the theme is the first word of the excerpt it is given (what a
	// real model would call the subject), a low confidence when there is none.
	s.fake.SetDefault(func(req *fakellm.ChatRequest) fakellm.Reply {
		var in struct {
			Files []struct {
				Excerpt string `json:"excerpt"`
			} `json:"files"`
		}
		for _, msg := range req.Messages {
			if msg.Role == "user" {
				_ = json.Unmarshal([]byte(msg.Content), &in)
			}
		}
		theme, conf := "Divers", 0.3
		if len(in.Files) == 1 {
			if w := strings.Fields(in.Files[0].Excerpt); len(w) > 0 {
				theme, conf = strings.ToUpper(w[0][:1])+w[0][1:], 0.9
			}
		}
		return fakellm.Reply{JSON: map[string]any{"files": []map[string]any{{"index": 0, "theme": theme, "confidence": conf, "reason": "test"}}}}
	})
	ts := httptest.NewServer(s.fake.Handler())
	t.Cleanup(ts.Close)
	cfg, err := aiconfig.Parse([]byte(fmt.Sprintf("[llm]\nendpoint = %q\ntimeout = \"5s\"\npoll_interval = \"50ms\"\n", ts.URL)), "test")
	if err != nil {
		t.Fatal(err)
	}
	if s.svc, err = classify.New(d, llm.New(cfg.LLM, ""), nil, cfg, logger); err != nil {
		t.Fatal(err)
	}
	return s
}

// words is what a text-layer PDF of the fixtures says (the manifest's expected
// words); a scan has no text layer, so a text extractor finds nothing in it.
func (s *stack) words(path string) string {
	hash, err := scanner.ComputeBLAKE3(path)
	if err != nil {
		s.t.Fatal(err)
	}
	for _, f := range s.m.Files {
		if f.Blake3 == hash && f.PDF != nil && f.PDF.TextLayer {
			return strings.Join(f.PDF.ExpectedWords, " ")
		}
	}
	return ""
}

type fake struct {
	name        string
	unavailable string
	calls       atomic.Int32
	fn          func(n int, path string) (string, error)
	delay       time.Duration
}

func (f *fake) Name() string                     { return f.name }
func (f *fake) Available(context.Context) string { return f.unavailable }
func (f *fake) Extract(_ context.Context, path string) (string, error) {
	n := int(f.calls.Add(1))
	time.Sleep(f.delay)
	return f.fn(n, path)
}

func (s *stack) run(t *testing.T, sample int, seed int64, methods []Extractor, mutate ...func(*Options)) *Report {
	t.Helper()
	res, err := classify.LoadResolver(context.Background(), s.d)
	if err != nil {
		t.Fatal(err)
	}
	opt := Options{DB: s.d, Judge: s.svc, Methods: methods, Resolver: res, Seed: seed, Sample: sample, ExcerptChars: 300, MinTextChars: 20, PromptVersion: s.svc.Prompts.Files.Version}
	for _, m := range mutate {
		m(&opt)
	}
	rep, err := Run(context.Background(), opt)
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

func (r *Report) method(name string) MethodReport {
	for _, m := range r.Methods {
		if m.Name == name {
			return m
		}
	}
	panic("no method " + name)
}

func (r *Report) pair(a, b string) PairReport {
	for _, p := range r.Pairs {
		if p.A == a && p.B == b {
			return p
		}
	}
	panic("no pair " + a + " " + b)
}

func TestTheSampleIsSeededAndReproducible(t *testing.T) {
	s := newStack(t)
	ctx := context.Background()
	a, pop, remote, err := s.d.PDFSample(ctx, "", "7", 8, nil)
	if err != nil || len(a) != 8 || pop != s.pdfs || remote != 0 {
		t.Fatalf("sample: %d refs, population %d (want %d), remote %d, %v", len(a), pop, s.pdfs, remote, err)
	}
	b, _, _, _ := s.d.PDFSample(ctx, "", "7", 8, nil)
	c, _, _, _ := s.d.PDFSample(ctx, "", "8", 8, nil)
	same := func(x, y []db.PDFRef) bool {
		for i := range x {
			if x[i].BlobID != y[i].BlobID {
				return false
			}
		}
		return true
	}
	if !same(a, b) || same(a, c) {
		t.Errorf("the same seed must draw the same PDFs and another seed others")
	}
	// A bigger sample starts with the smaller one: sampling is an order, not a shuffle per call.
	big, _, _, _ := s.d.PDFSample(ctx, "", "7", 12, nil)
	if !same(a, big[:8]) {
		t.Error("a bigger sample must contain the smaller one")
	}
	if other, pop, _, _ := s.d.PDFSample(ctx, "nope", "7", 8, nil); len(other) != 0 || pop != 0 {
		t.Errorf("another source: %d", len(other))
	}
}

func TestAgreementTimesAndFailuresAreAggregated(t *testing.T) {
	s := newStack(t)
	good := func(_ int, p string) (string, error) { return s.words(p), nil }
	methods := []Extractor{
		&fake{name: "words", fn: good, delay: 3 * time.Millisecond},
		&fake{name: "words-again", fn: good, delay: 6 * time.Millisecond},
		// Says something else on every second PDF.
		&fake{name: "noisy", fn: func(n int, p string) (string, error) {
			if n%2 == 0 {
				return "Zzz qqq unrelated extract", nil
			}
			return s.words(p), nil
		}},
		// Fails on the first five PDFs, differently.
		&fake{name: "flaky", fn: func(n int, p string) (string, error) {
			switch {
			case n <= 3:
				return "", processors.ErrTimeout
			case n <= 5:
				return "", &exec.ExitError{}
			}
			return s.words(p), nil
		}},
		&fake{name: "gone", unavailable: "service not reachable", fn: nil},
	}
	rep := s.run(t, 16, 3, methods)

	if rep.Sampled != 16 || rep.Unavailable != 0 || rep.Population != s.pdfs {
		t.Fatalf("sample: %+v", rep)
	}
	w, a := rep.method("words"), rep.method("words-again")
	if w.Status != "ok" || w.Attempted != 16 || w.Succeeded != 16 || w.Failed != 0 || w.Classified != 16 {
		t.Errorf("words: %+v", w)
	}
	if w.Seconds.N != 16 || w.Seconds.Mean < 0.003 || w.Seconds.P95 < w.Seconds.Mean || a.Seconds.Mean <= w.Seconds.Mean {
		t.Errorf("times: %+v vs %+v", w.Seconds, a.Seconds)
	}
	// Scans have no text layer: their extract is empty, and the model is unsure.
	if w.Empty == 0 || w.ToReview != w.Empty || w.Unusable != 0 {
		t.Errorf("empty extracts of the scans: %+v", w)
	}
	f := rep.method("flaky")
	if f.Failed != 5 || f.Succeeded != 11 || f.FailedBy[FailTimeout] != 3 || f.FailedBy[FailTool] != 2 || f.Classified != 11 {
		t.Errorf("flaky: %+v", f)
	}
	g := rep.method("gone")
	if g.Status != "skipped" || g.SkipReason != "service not reachable" || g.Attempted != 0 {
		t.Errorf("gone: %+v", g)
	}
	for _, p := range rep.Pairs {
		if p.A == "gone" || p.B == "gone" {
			t.Errorf("a skipped method is in a pair: %+v", p)
		}
	}
	if len(rep.Pairs) != 6 {
		t.Errorf("pairs of four methods: %d", len(rep.Pairs))
	}
	same := rep.pair("words", "words-again")
	if same.Kind.Share != 1 || same.Theme.Share != 1 || same.Kind.N != 16 {
		t.Errorf("identical extracts must agree: %+v", same)
	}
	noisy := rep.pair("words", "noisy")
	if noisy.Theme.Share >= 1 || noisy.Theme.Share <= 0 || noisy.Theme.N != 16 || noisy.Kind.Share >= 1 {
		// Every second extract says something else: the themes differ there.
		t.Errorf("noisy: %+v", noisy)
	}
	if fl := rep.pair("words", "flaky"); fl.Kind.N != 11 || fl.Kind.Share != 1 {
		t.Errorf("pairs count the PDFs both extracted: %+v", fl)
	}

	// Aggregates only: nothing that names a file, a folder or quotes a document.
	var out bytes.Buffer
	rep.Print(&out)
	var js bytes.Buffer
	if err := rep.PrintJSON(&js); err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{out.String(), js.String()} {
		for _, f := range s.m.Files {
			if f.MimeSniffed != "application/pdf" {
				continue
			}
			if strings.Contains(text, filepath.Base(f.Path)) || strings.Contains(text, f.Blake3) {
				t.Fatalf("the report leaks %s", filepath.Base(f.Path))
			}
			if f.PDF != nil {
				for _, w := range f.PDF.ExpectedWords {
					if len(w) >= 5 && strings.Contains(text, w) {
						t.Fatalf("the report quotes a document: %q", w)
					}
				}
			}
		}
		for _, d := range s.m.Dirs {
			if d.Path != "" && len(filepath.Base(d.Path)) >= 5 && strings.Contains(text, filepath.Base(d.Path)) && !strings.Contains(filepath.Base(d.Path), "pdf") {
				t.Fatalf("the report names a folder: %s", filepath.Base(d.Path))
			}
		}
	}
	for _, want := range []string{"skipped: service not reachable", "timeout 3", "tool_error 2", "words ~ words-again", "TIME P95"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("the text report lacks %q:\n%s", want, out.String())
		}
	}
}

func TestWhatTheClassifierSeesIsBoundedAndCanHideNames(t *testing.T) {
	s := newStack(t)
	text := func(int, string) (string, error) { return strings.Repeat("alpha beta gamma ", 40), nil }
	methods := []Extractor{&fake{name: "a", fn: text}, &fake{name: "b", fn: text}}
	s.run(t, 4, 1, methods, func(o *Options) { o.ExcerptChars = 25; o.BlindNames = true })
	var seen int
	for _, r := range s.fake.ChatRequests() {
		var in struct {
			Files []struct {
				Name    string `json:"name"`
				Excerpt string `json:"excerpt"`
				Type    string `json:"type"`
			} `json:"files"`
		}
		for _, msg := range r.Messages {
			if msg.Role == "user" {
				_ = json.Unmarshal([]byte(msg.Content), &in)
			}
		}
		for _, f := range in.Files {
			seen++
			if f.Name != "document.pdf" || len([]rune(f.Excerpt)) > 25 || f.Type != "application/pdf" {
				t.Errorf("entry: %+v", f)
			}
		}
	}
	if seen != 8 { // 4 PDFs x 2 methods
		t.Errorf("requests: %d", seen)
	}
}

func TestAPDFThatCannotBeReadIsUnavailableNotAFailure(t *testing.T) {
	s := newStack(t)
	refs, _, _, _ := s.d.PDFSample(context.Background(), "", "1", 5, nil)
	if err := os.Remove(filepath.Join(s.root, refs[0].Folder, refs[0].Filename)); err != nil {
		t.Fatal(err)
	}
	// Another one changed since it was indexed.
	if err := os.WriteFile(filepath.Join(s.root, refs[1].Folder, refs[1].Filename), []byte("%PDF-1.4 not the same"), 0o644); err != nil {
		t.Fatal(err)
	}
	text := func(int, string) (string, error) { return "some words here for the model", nil }
	rep := s.run(t, 5, 1, []Extractor{&fake{name: "a", fn: text}, &fake{name: "b", fn: text}})
	if rep.Sampled != 5 || rep.Unavailable != 2 || rep.method("a").Attempted != 3 || rep.method("a").Failed != 0 {
		t.Errorf("%+v", rep)
	}
}

func TestSummarizeIsMeanAndNearestRankP95(t *testing.T) {
	var ds []time.Duration
	for i := 1; i <= 20; i++ {
		ds = append(ds, time.Duration(i)*time.Second)
	}
	if s := Summarize(ds); s.N != 20 || s.Mean != 10.5 || s.P95 != 19 {
		t.Errorf("%+v", s)
	}
	if s := Summarize([]time.Duration{4 * time.Second}); s.Mean != 4 || s.P95 != 4 {
		t.Errorf("%+v", s)
	}
	if s := Summarize(nil); s.N != 0 || s.Mean != 0 {
		t.Errorf("%+v", s)
	}
}

// ---- the real extractor types ---------------------------------------------------

func doclingServer(t *testing.T, status int) (*httptest.Server, *atomic.Int32) {
	var posts atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{"status":"ok"}`)) })
	mux.HandleFunc("POST /v1/convert/file", func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		mr, err := r.MultipartReader()
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		var file []byte
		form := map[string]string{}
		for {
			p, err := mr.NextPart()
			if err != nil {
				break
			}
			b, _ := io.ReadAll(p)
			if p.FormName() == "files" {
				file = b
			} else {
				form[p.FormName()] = string(b)
			}
		}
		if status != 200 {
			http.Error(w, "boom", status)
			return
		}
		if form["to_formats"] != "md" || !bytes.HasPrefix(file, []byte("%PDF")) {
			http.Error(w, "bad request", 400)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "document": map[string]any{"md_content": "# Converted\n\nby the service"}})
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts, &posts
}

func TestDoclingOverHTTPAndTheCommandMethodsOnRealPDFs(t *testing.T) {
	s := newStack(t)
	ts, posts := doclingServer(t, 200)
	bad, _ := doclingServer(t, 500)
	pc, err := processors.Parse(nil, "t")
	if err != nil {
		t.Fatal(err)
	}
	runner := &processors.Runner{Config: pc, WorkDir: t.TempDir()}
	cfg, err := aiconfig.Parse([]byte(fmt.Sprintf(`
[pdf_eval]
[[pdf_eval.method]]
name = "tool"
command = ["sh", "-c", "printf 'text read by a command'; cat \"$1\" > /dev/null", "sh", "{input}"]
[[pdf_eval.method]]
name = "docling"
url = %q
[[pdf_eval.method]]
name = "docling-down"
url = "http://127.0.0.1:1"
[[pdf_eval.method]]
name = "docling-broken"
url = %q
[[pdf_eval.method]]
name = "absent-tool"
command = ["no-such-pdf-tool-here", "{input}"]
[[pdf_eval.method]]
name = "failing"
command = ["sh", "-c", "exit 3"]
[[pdf_eval.method]]
name = "slow"
command = ["sleep", "5"]
timeout = "300ms"
[[pdf_eval.method]]
name = "docling-later"
`, ts.URL, bad.URL)), "t")
	if err != nil {
		t.Fatal(err)
	}
	rep := s.run(t, 6, 5, Methods(cfg.PDFEval, runner, nil))

	if m := rep.method("tool"); m.Status != "ok" || m.Succeeded != 6 || m.MeanChars < 20 {
		t.Errorf("command method: %+v", m)
	}
	if m := rep.method("docling"); m.Status != "ok" || m.Succeeded != 6 || posts.Load() != 6 {
		t.Errorf("docling: %+v (%d posts)", m, posts.Load())
	}
	for name, reason := range map[string]string{"docling-down": "service not reachable", "absent-tool": "tool not installed", "docling-later": "not configured"} {
		if m := rep.method(name); m.Status != "skipped" || m.SkipReason != reason {
			t.Errorf("%s: %+v", name, m)
		}
	}
	if m := rep.method("docling-broken"); m.Failed != 6 || m.FailedBy[FailTool] != 6 {
		t.Errorf("a service that answers 500: %+v", m)
	}
	if m := rep.method("failing"); m.Failed != 6 || m.FailedBy[FailTool] != 6 {
		t.Errorf("a command that exits 3: %+v", m)
	}
	if m := rep.method("slow"); m.Failed != 6 || m.FailedBy[FailTimeout] != 6 {
		t.Errorf("a command that times out: %+v", m)
	}
	// Same text from "tool" and "docling" is not the same theme: the model's first
	// word of the extract differs ("Text" vs "Converted").
	if p := rep.pair("tool", "docling"); p.Kind.N != 6 || p.Theme.Share != 0 {
		t.Errorf("tool ~ docling: %+v", p)
	}
}

func TestTheDefaultMethodsAndTheirValidation(t *testing.T) {
	cfg, err := aiconfig.Parse(nil, "t")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, m := range cfg.PDFEval.Methods {
		names = append(names, m.Name)
	}
	if strings.Join(names, ",") != "pdftotext-2p,pdf2md,docling" || cfg.PDFEval.Sample != 30 {
		t.Errorf("defaults: %v", names)
	}
	if got := strings.Join(cfg.PDFEval.Methods[0].Command, " "); !strings.Contains(got, "-f 1 -l 2") {
		t.Errorf("pdftotext must read two pages: %s", got)
	}
	for name, doc := range map[string]string{
		"one method":     "[pdf_eval]\n[[pdf_eval.method]]\nname = \"a\"\ncommand = [\"x\"]\n",
		"duplicate":      "[pdf_eval]\n[[pdf_eval.method]]\nname = \"a\"\n[[pdf_eval.method]]\nname = \"a\"\n",
		"bad name":       "[pdf_eval]\n[[pdf_eval.method]]\nname = \"A b\"\n[[pdf_eval.method]]\nname = \"b\"\n",
		"command + url":  "[pdf_eval]\n[[pdf_eval.method]]\nname = \"a\"\ncommand = [\"x\"]\nurl = \"http://x\"\n[[pdf_eval.method]]\nname = \"b\"\n",
		"url not http":   "[pdf_eval]\n[[pdf_eval.method]]\nname = \"a\"\nurl = \"ftp://x\"\n[[pdf_eval.method]]\nname = \"b\"\n",
		"negative chars": "[pdf_eval]\nexcerpt_chars = -1\n",
	} {
		if _, err := aiconfig.Parse([]byte(doc), "t"); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// With the real tool, when it is installed (the CI integration job installs poppler):
// the first two pages of a text-layer PDF contain what the manifest says they do.
func TestRealPdftotextReadsTheFixtures(t *testing.T) {
	if _, err := exec.LookPath("pdftotext"); err != nil {
		t.Skip("pdftotext is not installed")
	}
	s := newStack(t)
	cfg, _ := aiconfig.Parse(nil, "t")
	pc, _ := processors.Parse(nil, "t")
	ex := Methods(cfg.PDFEval, &processors.Runner{Config: pc, WorkDir: t.TempDir()}, nil)[0]
	if reason := ex.Available(context.Background()); reason != "" {
		t.Fatal(reason)
	}
	checked := 0
	for _, f := range s.m.Files {
		if f.PDF == nil || !f.PDF.TextLayer || len(f.PDF.ExpectedWords) == 0 {
			continue
		}
		text, err := ex.Extract(context.Background(), filepath.Join(s.root, f.Path))
		if err != nil {
			t.Fatalf("%s: %v", f.Path, err)
		}
		low := strings.ToLower(text)
		found := 0
		for _, w := range f.PDF.ExpectedWords {
			if strings.Contains(low, w) {
				found++
			}
		}
		if found*2 < len(f.PDF.ExpectedWords) {
			t.Errorf("a text-layer PDF: %d of %d expected words in the first two pages", found, len(f.PDF.ExpectedWords))
		}
		checked++
	}
	if checked == 0 {
		t.Fatal("no text-layer PDF in the fixtures")
	}
}

// On demand, with the real tools and a real model: CAFI_EVAL_LLM_URL=http://host:8080
// (LLM_API_KEY for a bearer token), pdftotext and pdf2md installed (the toolchain
// image). Runs the harness on the fixtures' PDFs and prints the report with -v.
func TestRealToolsAndModel(t *testing.T) {
	url := os.Getenv("CAFI_EVAL_LLM_URL")
	if url == "" {
		t.Skip("set CAFI_EVAL_LLM_URL to run the harness with a real model")
	}
	for _, tool := range []string{"pdftotext", "pdf2md"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " is not installed")
		}
	}
	s := newStack(t)
	cfg, err := aiconfig.Parse([]byte(fmt.Sprintf("[llm]\nendpoint = %q\ntimeout = \"10m\"\n[llm.extra_body.chat_template_kwargs]\nenable_thinking = false\n", url)), "t")
	if err != nil {
		t.Fatal(err)
	}
	if s.svc, err = classify.New(s.d, llm.New(cfg.LLM, aiconfig.LLMKey()), nil, cfg, logger); err != nil {
		t.Fatal(err)
	}
	pc, _ := processors.Parse(nil, "t")
	runner := &processors.Runner{Config: pc, WorkDir: t.TempDir()}
	pe, _ := aiconfig.Parse(nil, "t")
	rep := s.run(t, 12, 1, Methods(pe.PDFEval, runner, nil), func(o *Options) { o.BlindNames = true })
	var out bytes.Buffer
	rep.Print(&out)
	t.Log("\n" + out.String())
	for _, name := range []string{"pdftotext-2p", "pdf2md"} {
		if m := rep.method(name); m.Succeeded == 0 {
			t.Errorf("%s extracted nothing: %+v", name, m)
		}
	}
	if m := rep.method("docling"); m.Status != "skipped" {
		t.Errorf("docling is not configured and must be reported skipped: %+v", m)
	}
}

// A remote source has no path on this machine: its PDFs are not sampled, unless
// --root says where a copy is mounted, and then every file must hash to the blob.
func TestARemoteSourceCanBeReadFromAMountedDirectory(t *testing.T) {
	s := newStackOn(t, false)
	ctx := context.Background()
	if refs, pop, remote, err := s.d.PDFSample(ctx, "", "1", 10, nil); err != nil || len(refs) != 0 || pop != 0 || remote != s.pdfs {
		t.Fatalf("without a root: %d refs, population %d, remote-only %d (want %d), %v", len(refs), pop, remote, s.pdfs, err)
	}
	if refs, pop, remote, _ := s.d.PDFSample(ctx, "", "1", 10, []string{"home"}); len(refs) != 10 || pop != s.pdfs || remote != 0 {
		t.Fatalf("with the source rooted: %d refs, population %d, remote-only %d", len(refs), pop, remote)
	}
	// Another code in the list changes nothing for this source.
	if _, pop, remote, _ := s.d.PDFSample(ctx, "", "1", 10, []string{"elsewhere"}); pop != 0 || remote != s.pdfs {
		t.Errorf("an unrelated root: population %d, remote-only %d", pop, remote)
	}

	text := func(int, string) (string, error) { return "some words here for the model", nil }
	methods := func() []Extractor { return []Extractor{&fake{name: "a", fn: text}, &fake{name: "b", fn: text}} }
	rep := s.run(t, 10, 1, methods())
	if rep.Sampled != 0 || rep.RemoteOnly != s.pdfs || rep.method("a").Attempted != 0 {
		t.Errorf("no root: %+v", rep)
	}

	// The mount: a copy of the tree, as another machine would export it.
	mount := t.TempDir()
	if err := copyTree(s.root, mount); err != nil {
		t.Fatal(err)
	}
	rep = s.run(t, 10, 1, methods(), func(o *Options) { o.Roots = map[string]string{"home": mount} })
	if rep.Sampled != 10 || rep.Unavailable != 0 || rep.RemoteOnly != 0 || rep.method("a").Succeeded != 10 || rep.Population != s.pdfs {
		t.Fatalf("with the mount: %+v", rep)
	}

	// A file that is not the indexed one is never used, even with the same size and mtime
	// (a mount can show other mtimes, and a copy can be corrupt).
	refs, _, _, _ := s.d.PDFSample(ctx, "", "1", 10, []string{"home"})
	victim := filepath.Join(mount, refs[0].Folder, refs[0].Filename)
	info, err := os.Stat(victim)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(victim)
	data[len(data)/2] ^= 0xff
	if err := os.WriteFile(victim, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(victim, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	// A missing one, and a root that is not there.
	if err := os.Remove(filepath.Join(mount, refs[1].Folder, refs[1].Filename)); err != nil {
		t.Fatal(err)
	}
	rep = s.run(t, 10, 1, methods(), func(o *Options) { o.Roots = map[string]string{"home": mount} })
	if rep.Unavailable != 2 || rep.method("a").Attempted != 8 || rep.method("a").Failed != 0 {
		t.Errorf("a corrupt copy and a missing file: %+v", rep)
	}
	rep = s.run(t, 10, 1, methods(), func(o *Options) { o.Roots = map[string]string{"home": filepath.Join(mount, "nope")} })
	if rep.Unavailable != 10 || rep.method("a").Attempted != 0 {
		t.Errorf("a root that does not exist: %+v", rep)
	}
}

func copyTree(from, to string) error {
	return filepath.WalkDir(from, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(from, p)
		dst := filepath.Join(to, rel)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(dst, b, 0o644)
	})
}
