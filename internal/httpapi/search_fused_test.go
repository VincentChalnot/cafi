package httpapi

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/embed"
	"github.com/VincentChalnot/cafi/internal/fakellm"
	"net/http/httptest"
)

const fusedDim = 32

type fusedEnv struct {
	*env
	fake *fakellm.Server
	svc  *embed.Service
}

// newFusedEnv is an API with an embedding service (the fake, which knows that
// "car" and "vehicle", "policy" and "guidelines" mean the same) and a small
// extracted and embedded corpus.
func newFusedEnv(t *testing.T) *fusedEnv {
	t.Helper()
	fake := fakellm.New(fakellm.WithEmbeddingDim(fusedDim), fakellm.WithEmbeddingConcepts(
		[]string{"car", "vehicle", "voiture"}, []string{"policy", "guidelines", "politique"}, []string{"holidays", "leave", "congés"}))
	fs := httptest.NewServer(fake.Handler())
	t.Cleanup(fs.Close)
	on := true
	cfg := aiconfig.Embedder{Enabled: &on, Endpoint: fs.URL, Api: "openai", Model: "fake-e5", Dimension: fusedDim, BatchSize: 16,
		Concurrency: 1, Timeout: aiconfig.Duration(2 * time.Second), PassagePrefix: "passage: ", QueryPrefix: "query: ", MaxChunksPerBlob: 100,
		PollInterval: aiconfig.Duration(50 * time.Millisecond), MaxAttempts: 3, IndexMaxRows: 100000,
		Chunking: aiconfig.Chunking{MaxChars: 400, Overlap: 40}}
	var svc *embed.Service
	e := newEnv(t, func(c *Config) {
		var err error
		svc, err = embed.New(context.Background(), c.DB, embed.NewClient(cfg, ""), slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
		c.Embedder = svc
	})
	fe := &fusedEnv{env: e, fake: fake, svc: svc}

	ctx := context.Background()
	add := func(source int, folder, name, hash, mime, text string) {
		addFiles(t, e.d, source, []file{{folder, name, hash, mime, int64(len(text)), ts("2024-01-01T00:00:00Z")}})
		var id int
		if err := e.d.Pool.QueryRow(ctx, `SELECT id FROM blobs WHERE blake3 = $1`, hash).Scan(&id); err != nil {
			t.Fatal(err)
		}
		if err := e.d.StoreResult(ctx, id, db.ProcessorResult{Code: "pdf2md", ConfigHash: "h", Status: "ok",
			Blocks: []db.Block{{Index: 0, Kind: "page", Label: "page 1", Text: text}}}); err != nil {
			t.Fatal(err)
		}
	}
	add(e.home, "RH", "note-17.pdf", "h-allowance", "application/pdf", "Vehicle allowance guidelines for staff members. The vehicle allowance is paid monthly with the payslip.")
	add(e.home, "RH", "conges.pdf", "h-leave", "application/pdf", "Holidays and paid leave days: how many days a year staff members can take.")
	add(e.home, "Finance", "company-car-policy.txt", "h-ccp", "text/plain; charset=utf-8", "Notes on the company car policy renewal for next year.")
	for i := range 60 {
		src, folder := e.nas, "Archive"
		if i%2 == 0 {
			src, folder = e.home, "Archive"
		}
		mime := "text/plain; charset=utf-8"
		if i%3 == 0 {
			mime = "application/pdf"
		}
		add(src, folder, fmt.Sprintf("record-%02d.dat", i), fmt.Sprintf("h-rec-%d", i), mime, fmt.Sprintf("Archive record number %d: invoices, receipts and other administrative paperwork of the year.", i))
	}
	if _, err := svc.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	return fe
}

func filenames(r resp) []string {
	var out []string
	for _, x := range list(r.body["results"]) {
		paths := list(x.(map[string]any)["paths"])
		out = append(out, paths[0].(map[string]any)["filename"].(string))
	}
	return out
}

func (e *fusedEnv) search(body string) resp { return e.post("/api/v1/search", body) }

func TestSemanticSearchFindsWhatSharesNoWord(t *testing.T) {
	e := newFusedEnv(t)
	// "company car policy" against "Vehicle allowance guidelines": no word in common.
	r := e.search(`{"q": "car policy", "mode": "semantic"}`)
	e.expect(r, 200, "")
	got := filenames(r)
	if len(got) == 0 || got[0] != "note-17.pdf" {
		t.Fatalf("results: %v", got)
	}
	top := list(r.body["results"])[0].(map[string]any)
	hl := list(top["highlights"])
	if r.body["mode_used"] != "semantic" || len(hl) == 0 || len(list(top["matched_on"])) != 1 || list(top["matched_on"])[0] != "semantic" {
		t.Fatalf("hit: %v", top)
	}
	h := hl[0].(map[string]any)
	if h["arm"] != "semantic" || h["processor_code"] != "pdf2md" || h["block_kind"] != "page" || h["block_index"] != float64(0) ||
		h["char_start"] != float64(0) || h["char_end"].(float64) < 50 || !strings.HasPrefix(h["snippet"].(string), "Vehicle allowance") {
		t.Errorf("highlight: %v", h)
	}
	// The same query by keywords does not find it: BM25 has nothing to match.
	r = e.search(`{"q": "car policy", "mode": "content"}`)
	e.expect(r, 200, "")
	for _, n := range filenames(r) {
		if n == "note-17.pdf" {
			t.Errorf("content mode found the document without a shared word: %v", filenames(r))
		}
	}
}

func TestHybridKeepsTheExactFilenameFirst(t *testing.T) {
	e := newFusedEnv(t)
	r := e.search(`{"q": "company car policy"}`) // auto: hybrid
	e.expect(r, 200, "")
	got := filenames(r)
	if r.body["mode_used"] != "hybrid" || len(got) < 2 || got[0] != "company-car-policy.txt" {
		t.Fatalf("auto mode: %v %v", r.body["mode_used"], got)
	}
	// Semantic recall does not displace it, and still brings the paraphrase.
	var found bool
	for _, n := range got {
		found = found || n == "note-17.pdf"
	}
	if !found {
		t.Errorf("the semantic arm did not contribute: %v", got)
	}
	top := list(r.body["results"])[0].(map[string]any)
	arms := fmt.Sprint(top["matched_on"])
	if !strings.Contains(arms, "filename") || !strings.Contains(arms, "content") {
		t.Errorf("matched_on: %v", arms)
	}
	// Content highlights mark the matching terms.
	var marked bool
	for _, h := range list(top["highlights"]) {
		hm := h.(map[string]any)
		if hm["arm"] == "content" && strings.Contains(hm["snippet"].(string), "<mark>") {
			marked = true
		}
	}
	if !marked {
		t.Errorf("no marked snippet: %v", top["highlights"])
	}
	// A pure filename query (no content match) still returns the file.
	r = e.search(`{"q": "conges", "mode": "hybrid"}`)
	e.expect(r, 200, "")
	if got := filenames(r); len(got) == 0 || got[0] != "conges.pdf" {
		t.Errorf("filename-only hit: %v", got)
	}
}

func TestSelectiveFiltersStillReturnAFullPage(t *testing.T) {
	e := newFusedEnv(t)
	body := `{"q": "invoices receipts paperwork", "mode": "semantic", "limit": 20, "filters": {"sources": ["nas"], "mime_prefixes": ["text/"]}}`
	check := func(label string) {
		t.Helper()
		r := e.search(body)
		e.expect(r, 200, "")
		got := list(r.body["results"])
		if len(got) != 20 {
			t.Errorf("%s: %d results on a page of 20 (the filter leaves 20 blobs)", label, len(got))
		}
		for _, x := range got {
			m := x.(map[string]any)
			if !strings.HasPrefix(m["mime_type"].(string), "text/") || m["paths"].([]any)[0].(map[string]any)["source"] != "nas" {
				t.Errorf("%s: a result outside the filter: %v", label, m)
			}
		}
	}
	check("exact scan")
	// Through the HNSW index: iterative scans keep going until the filter is satisfied.
	if _, err := e.d.EnsureVectorIndex(context.Background(), e.svc.Model, 0); err != nil {
		t.Fatal(err)
	}
	old := db.ExactScanBelow
	db.ExactScanBelow = 0
	defer func() { db.ExactScanBelow = old }()
	check("index scan")
}

func TestHybridDegradesWhenTheEmbedderIsDown(t *testing.T) {
	e := newFusedEnv(t)
	e.fake.SetAvailable(false)
	r := e.search(`{"q": "company car policy", "mode": "hybrid"}`)
	e.expect(r, 200, "")
	if d := list(r.body["degraded"]); len(d) != 1 || d[0] != "semantic" {
		t.Errorf("degraded: %v", r.body["degraded"])
	}
	if got := filenames(r); len(got) == 0 || got[0] != "company-car-policy.txt" {
		t.Errorf("the other arms still answer: %v", got)
	}
	e.expect(e.search(`{"q": "company car policy", "mode": "semantic"}`), 503, CodeEmbedderDown)
	// Back: no longer degraded.
	e.fake.SetAvailable(true)
	if r := e.search(`{"q": "company car policy", "mode": "hybrid"}`); len(list(r.body["degraded"])) != 0 {
		t.Errorf("still degraded: %v", r.body["degraded"])
	}
}

func TestFusedSearchValidationFiltersAndFacets(t *testing.T) {
	e := newFusedEnv(t)
	e.expect(e.search(`{"mode": "semantic"}`), 422, CodeInvalidQuery) // q is required
	e.expect(e.search(`{"mode": "content", "q": ""}`), 422, CodeInvalidQuery)
	e.expect(e.search(`{"q": "x", "mode": "hybrid", "filters": {"sources": ["nope"]}}`), 422, CodeUnknownSource)

	r := e.search(`{"q": "staff members", "mode": "hybrid", "facets": ["mime_type", "source", "mtime_year"], "filters": {"path_prefix": "RH"}}`)
	e.expect(r, 200, "")
	if got := filenames(r); len(got) != 2 {
		t.Errorf("path filter: %v", got)
	}
	f := r.body["facets"].(map[string]any)
	if len(list(f["mime_type"])) == 0 || len(list(f["source"])) == 0 || len(list(f["mtime_year"])) == 0 || r.body["facets_approximate"] != true {
		t.Errorf("facets: %v", f)
	}
	// Paging over the fused list.
	r1 := e.search(`{"q": "archive record paperwork", "mode": "hybrid", "limit": 5}`)
	r2 := e.search(`{"q": "archive record paperwork", "mode": "hybrid", "limit": 5, "offset": 5}`)
	a, b := filenames(r1), filenames(r2)
	if len(a) != 5 || len(b) != 5 {
		t.Fatalf("pages: %v %v", a, b)
	}
	for _, x := range a {
		for _, y := range b {
			if x == y {
				t.Errorf("%s on both pages", x)
			}
		}
	}
	if r1.body["total"].(float64) < 10 {
		t.Errorf("total: %v", r1.body["total"])
	}
	// has_content=false would contradict a content search: no results, no error.
	if r := e.search(`{"q": "staff", "mode": "content", "filters": {"mime_prefixes": ["image/"]}}`); len(list(r.body["results"])) != 0 {
		t.Errorf("mime filter on content mode: %v", filenames(r))
	}
}

func TestCapabilitiesFollowTheEmbedder(t *testing.T) {
	plain := newEnv(t, nil)
	r := plain.get("/api/v1/session")
	caps := fmt.Sprint(r.body["server"].(map[string]any)["capabilities"])
	if !strings.Contains(caps, "search.content") || strings.Contains(caps, "search.semantic") || strings.Contains(caps, "search.hybrid") {
		t.Errorf("without an embedder: %s", caps)
	}
	// auto stays the filename search there, and the new modes are refused.
	r = plain.post("/api/v1/search", `{"q": "invoice"}`)
	plain.expect(r, 200, "")
	if r.body["mode_used"] != "filename" {
		t.Errorf("auto without an embedder: %v", r.body["mode_used"])
	}
	plain.expect(plain.post("/api/v1/search", `{"q": "invoice", "mode": "hybrid"}`), 422, CodeModeUnavailable)
	// content works without one.
	r = plain.post("/api/v1/search", `{"q": "invoice", "mode": "content"}`)
	plain.expect(r, 200, "")

	e := newFusedEnv(t)
	caps = fmt.Sprint(e.get("/api/v1/session").body["server"].(map[string]any)["capabilities"])
	for _, want := range []string{"search.content", "search.semantic", "search.hybrid"} {
		if !strings.Contains(caps, want) {
			t.Errorf("capabilities lack %s: %s", want, caps)
		}
	}
}
