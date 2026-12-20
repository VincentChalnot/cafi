package httpapi

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/embed"
	"github.com/VincentChalnot/cafi/internal/fakellm"
	"github.com/VincentChalnot/cafi/internal/webauth"
)

func (e *env) folderID(source, path string) int {
	e.t.Helper()
	return int(e.folder(source, path)["id"].(float64))
}

func (e *env) patch(path, body string) resp { e.t.Helper(); return e.do("PATCH", path, body, e.token) }

// decide records a model decision on a folder of home.
func (e *env) decide(path, kind, theme string, conf float64, hash string) {
	e.t.Helper()
	_, _, err := e.d.InsertDecision(context.Background(), db.Decision{SourceID: e.home, NodeType: db.NodeFolder, Path: path, Kind: kind, Theme: theme,
		Confidence: conf, Reasons: []string{"because of " + path}, Source: db.SrcLLM, PromptVersion: "folder.test", Model: "m", InputHash: hash})
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) readToken() string {
	e.t.Helper()
	tok, _, err := webauth.Issue(context.Background(), e.d, jwtSecret, e.userID, "reader", "read", time.Hour, *e.clock)
	if err != nil {
		e.t.Fatal(err)
	}
	return tok
}

func TestFoldersCarryTheirClassification(t *testing.T) {
	e := newEnv(t, nil)
	if c := e.folder("home", "docs/Impôts")["classification"]; c != nil {
		t.Fatalf("a folder nobody classified: %v", c)
	}
	e.decide("docs/Impôts", "thematic_block", "Impôts", 0.9, "a")
	c := e.folder("home", "docs/Impôts")["classification"].(map[string]any)
	if c["kind"] != "thematic_block" || c["theme"] != "Impôts" || c["confidence"] != 0.9 || c["source"] != "llm" || c["needs_review"] != false ||
		c["score"] != nil || c["candidate"] != false || c["disagreement"] != nil {
		t.Errorf("classification: %v", c)
	}
	// The listing of children carries it too (the tree is coloured from it).
	docs := e.folderID("home", "docs")
	r := e.get(fmt.Sprintf("/api/v1/folders/%d/children", docs))
	found := false
	for _, k := range list(r.body["folders"]) {
		k := k.(map[string]any)
		if k["name"] == "Impôts" {
			found = k["classification"] != nil
		} else if k["classification"] != nil {
			t.Errorf("%v is not classified", k["name"])
		}
	}
	if !found {
		t.Error("children do not carry the classification")
	}
	// A human decision wins, whatever came later.
	id := e.folderID("home", "docs/Impôts")
	r = e.post(fmt.Sprintf("/api/v1/folders/%d/classification", id), `{"kind":"project","theme":"Fiscalité","note":"it is one dossier"}`)
	e.expect(r, 201, "")
	e.decide("docs/Impôts", "mixed", "", 0.9, "b")
	c = e.folder("home", "docs/Impôts")["classification"].(map[string]any)
	if c["kind"] != "project" || c["theme"] != "Fiscalité" || c["source"] != "human" || c["confidence"] != 1.0 {
		t.Errorf("after a correction: %v", c)
	}
}

// The review list carries the reasons of each verdict (or the note of a human decision), and only there.
func TestReviewListCarriesTheReasons(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	e.decide("docs/2024", "thematic_block", "Factures", 0.4, "a")
	if _, _, err := e.d.InsertDecision(ctx, db.Decision{SourceID: e.home, NodeType: db.NodeFolder, Path: "docs/Impôts", Kind: db.KindBlock, Theme: "Impôts", Confidence: 0.3,
		Reasons: []string{"first reason", "second reason"}, Source: db.SrcLLM, PromptVersion: "x", InputHash: "b"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.d.InsertDecision(ctx, db.Decision{SourceID: e.home, NodeType: db.NodeFolder, Path: "docs/2023", Kind: db.KindBlock, Theme: "Factures", Confidence: 0.2,
		Source: db.SrcLLM, PromptVersion: "x", InputHash: "c"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.curatorFor(t).Correct(ctx, e.userID, e.home, db.NodeFolder, "Photos/2020/Corse", db.KindBlock, "Voyage", "my own note"); err != nil {
		t.Fatal(err)
	}
	r := e.get("/api/v1/classification/review?filter=all")
	e.expect(r, 200, "")
	got := map[string]any{}
	for _, f := range list(r.body["folders"]) {
		fm := f.(map[string]any)
		if c, ok := fm["classification"].(map[string]any); ok {
			got[fm["path"].(string)] = c["reasons"]
		}
	}
	for path, want := range map[string]string{"docs/2024": "because of docs/2024", "docs/Impôts": "first reason|second reason", "Photos/2020/Corse": "my own note"} {
		var rs []string
		for _, x := range list(got[path]) {
			rs = append(rs, x.(string))
		}
		if strings.Join(rs, "|") != want {
			t.Errorf("%s: reasons %v, want %s", path, got[path], want)
		}
	}
	if v, present := got["docs/2023"]; !present || v != nil {
		t.Errorf("a verdict without reasons: %v (present: %v)", v, present)
	}
	// Elsewhere the classification stays as it was.
	if c := e.folder("home", "docs/2024")["classification"].(map[string]any); c["reasons"] != nil {
		t.Errorf("folder lookup carries reasons: %v", c)
	}
}

func TestReviewFiltersAndCounts(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	e.decide("docs/2024", "thematic_block", "Factures", 0.4, "a") // low confidence
	e.decide("docs/2023", "thematic_block", "Factures", 0.9, "b") // fine
	e.decide("docs/Factures EDF", "mixed", "", 0.9, "c")          // disagrees with the score
	e.decide("docs/Impôts", "unknown", "", 0, "d")                // marked to review
	_, _, _ = e.d.InsertDecision(ctx, db.Decision{SourceID: e.home, NodeType: db.NodeFolder, Path: "docs/Impôts", Kind: db.KindUnknown, Confidence: 0, Source: db.SrcLLM, NeedsReview: true, PromptVersion: "x", InputHash: "e"})
	dis := "candidate_vs_llm"
	if err := e.d.UpsertCoherence(ctx, db.Coherence{SourceID: e.home, Path: "docs/Factures EDF", Score: 0.9, Candidate: true, Disagreement: &dis}); err != nil {
		t.Fatal(err)
	}
	// Photos/2020/Corse is decided by a human: out of every filter.
	if _, err := e.curatorFor(t).Correct(ctx, e.userID, e.home, db.NodeFolder, "Photos/2020/Corse", db.KindBlock, "Voyage", ""); err != nil {
		t.Fatal(err)
	}

	paths := func(q string) string {
		r := e.get("/api/v1/classification/review?" + q)
		e.expect(r, 200, "")
		var out []string
		for _, f := range list(r.body["folders"]) {
			out = append(out, f.(map[string]any)["path"].(string))
		}
		return strings.Join(out, "|")
	}
	if got := paths("filter=low_confidence"); got != "docs/Impôts|docs/2024" {
		t.Errorf("low confidence (least confident first): %s", got)
	}
	if got := paths("filter=low_confidence&max_confidence=0.2"); got != "docs/Impôts" {
		t.Errorf("max_confidence: %s", got)
	}
	if got := paths("filter=disagreement"); got != "docs/Factures EDF" {
		t.Errorf("disagreement: %s", got)
	}
	if got := paths("filter=needs_review"); got != "docs/Impôts" {
		t.Errorf("needs review: %s", got)
	}
	if got := paths("filter=candidates"); got != "docs/Factures EDF" {
		t.Errorf("candidates (score says block, verdict says mixed): %s", got)
	}
	un := paths("filter=unclassified")
	for _, p := range []string{"docs/2024", "docs/2023", "docs/Factures EDF", "docs/Impôts", "Photos/2020/Corse"} {
		if strings.Contains("|"+un+"|", "|"+p+"|") {
			t.Errorf("%s is classified but listed as unclassified", p)
		}
	}
	if !strings.Contains(un, "Photos/2020") || !strings.Contains(un, "code/myApp") {
		t.Errorf("unclassified: %s", un)
	}
	if got := paths("filter=all&path=docs&kind=mixed"); got != "docs/Factures EDF" {
		t.Errorf("kind filter within a path: %s", got)
	}
	r := e.get("/api/v1/classification/review?source=home&path=docs")
	counts := r.body["counts"].(map[string]any)
	if counts["low_confidence"] != float64(2) || counts["disagreement"] != float64(1) || counts["needs_review"] != float64(1) || counts["candidates"] != float64(1) ||
		counts["all"] != r.body["total"] {
		t.Errorf("counts: %v", counts)
	}
	e.expect(e.get("/api/v1/classification/review?filter=bogus"), 422, "invalid_query")
	e.expect(e.get("/api/v1/classification/review?max_confidence=2"), 422, "invalid_query")
	e.expect(e.get("/api/v1/classification/review?nope=1"), 400, "bad_request")
	// The nas source is a different scope.
	if got := paths("source=nas&filter=unclassified"); !strings.Contains(got, "backup") || strings.Contains(got, "docs") {
		t.Errorf("source scope: %s", got)
	}
}

func (e *env) curatorFor(t *testing.T) *classify.Curator {
	t.Helper()
	d, _ := aiconfig.Parse(nil, "d")
	c, err := classify.NewCurator(e.d, nil, d.Classify, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestClassificationDetailAndActions(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	id := e.folderID("home", "docs/2024")
	path := fmt.Sprintf("/api/v1/folders/%d/classification", id)

	r := e.get(path)
	e.expect(r, 200, "")
	if r.body["current"] != nil || len(list(r.body["history"])) != 0 || r.body["coherence"] != nil || r.body["queue"] != nil {
		t.Errorf("nothing yet: %s", r.raw)
	}
	// Nothing to validate before a verdict.
	e.expect(e.post(path+"/validate", ``), 409, "nothing_to_validate")

	e.decide("docs/2024", "thematic_block", "Factures", 0.55, "a")
	share, date := 0.8, 0.9
	_ = e.d.UpsertCoherence(ctx, db.Coherence{SourceID: e.home, Path: "docs/2024", Score: 0.7, ThemeShare: &share, DateScore: &date, ChildrenDecided: 2})
	if _, err := e.d.EnqueueClassification(ctx, e.home, "docs/2024", false); err != nil {
		t.Fatal(err)
	}
	r = e.get(path)
	cur := r.body["current"].(map[string]any)
	coh := r.body["coherence"].(map[string]any)
	q := r.body["queue"].(map[string]any)
	if cur["kind"] != "thematic_block" || cur["prompt_version"] != "folder.test" || list(cur["reasons"])[0] != "because of docs/2024" ||
		coh["score"] != 0.7 || coh["theme_share"] != 0.8 || coh["prefix_score"] != nil || q["status"] != "pending" || q["priority"] != float64(100) {
		t.Errorf("detail: %s", r.raw)
	}

	// Validate: the model's verdict becomes a human one; history is append-only.
	r = e.post(path+"/validate", `{"note":"checked"}`)
	e.expect(r, 201, "")
	if r.body["source"] != "human" || r.body["theme"] != "Factures" || r.body["note"] != "checked" || r.body["confidence"] != 1.0 {
		t.Errorf("validated: %s", r.raw)
	}
	e.expect(e.post(path+"/validate", ``), 409, "nothing_to_validate")
	if h := list(e.get(path).body["history"]); len(h) != 2 || h[0].(map[string]any)["source"] != "human" || h[1].(map[string]any)["source"] != "llm" {
		t.Errorf("history: %v", h)
	}

	// Correct: validation of the body.
	for _, bad := range []string{`{"kind":"nonsense","theme":"x"}`, `{"kind":"thematic_block"}`, `{"kind":"mixed","theme":"` + strings.Repeat("x", 81) + `"}`} {
		e.expect(e.post(path, bad), 422, "invalid_query")
	}
	e.expect(e.post(path, `{"kind":"mixed","bogus":1}`), 400, "bad_request")
	r = e.post(path, `{"kind":"mixed","theme":"left over from the form"}`)
	e.expect(r, 201, "")
	if r.body["kind"] != "mixed" || r.body["theme"] != "" {
		t.Errorf("mixed correction: %s", r.raw)
	}
	e.expect(e.post("/api/v1/folders/999999/classification", `{"kind":"mixed"}`), 404, "folder_not_found")
}

func TestReadTokensCannotChangeAnything(t *testing.T) {
	e := newEnv(t, nil)
	id := e.folderID("home", "docs/2024")
	read := e.readToken()
	for _, c := range []struct{ method, path, body string }{
		{"POST", fmt.Sprintf("/api/v1/folders/%d/classification", id), `{"kind":"mixed"}`},
		{"POST", fmt.Sprintf("/api/v1/folders/%d/classification/validate", id), ``},
		{"POST", fmt.Sprintf("/api/v1/folders/%d/classification/prioritize", id), ``},
		{"POST", "/api/v1/taxonomy/consolidate", ``},
		{"PATCH", "/api/v1/taxonomy/categories/1", `{"status":"validated"}`},
		{"POST", "/api/v1/taxonomy/categories/1/merge", `{"into":2}`},
		{"POST", "/api/v1/taxonomy/labels/move", `{"label":"x"}`},
	} {
		r := e.do(c.method, c.path, c.body, read)
		if r.status != 403 || errCode(r) != "forbidden" {
			t.Errorf("%s %s with a read token: %d %s", c.method, c.path, r.status, r.raw)
		}
	}
	for _, p := range []string{fmt.Sprintf("/api/v1/folders/%d/classification", id), "/api/v1/classification/review", "/api/v1/taxonomy", "/api/v1/dashboard", fmt.Sprintf("/api/v1/folders/%d/export", id)} {
		if r := e.do("GET", p, "", read); r.status != 200 {
			t.Errorf("GET %s with a read token: %d", p, r.status)
		}
	}
	if n := e.count(`SELECT count(*) FROM decisions`); n != 0 {
		t.Errorf("a refused request recorded %d decisions", n)
	}
}

func (e *env) count(q string) int {
	e.t.Helper()
	var n int
	if err := e.d.Pool.QueryRow(context.Background(), q).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func TestPrioritizeQueuesASubtreeAheadOfTheRest(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	if _, err := e.d.EnqueueClassification(ctx, e.home, "", false); err != nil {
		t.Fatal(err)
	}
	id := e.folderID("home", "docs")
	r := e.post(fmt.Sprintf("/api/v1/folders/%d/classification/prioritize", id), `{"priority":5}`)
	e.expect(r, 200, "")
	if r.body["priority"] != float64(5) || r.body["prioritized"] != float64(5) { // docs + 4 sub-folders with files
		t.Errorf("prioritize: %s", r.raw)
	}
	if n := e.count(`SELECT count(*) FROM classify_queue WHERE priority = 5 AND (path = 'docs' OR path LIKE 'docs/%')`); n != 5 {
		t.Errorf("subtree rows at priority 5: %d", n)
	}
	if n := e.count(`SELECT count(*) FROM classify_queue WHERE priority = 100`); n == 0 {
		t.Error("the rest of the queue changed priority")
	}
	// The next folder claimed is in the subtree, and a child before its parent.
	claim, err := e.d.ClaimClassification(ctx, "t")
	if err != nil || claim == nil || !strings.HasPrefix(claim.Path, "docs/") {
		t.Fatalf("claim: %+v %v", claim, err)
	}
	// Not yet queued folders get queued, and the default priority is 10.
	if _, err := e.d.Pool.Exec(ctx, `DELETE FROM classify_queue`); err != nil {
		t.Fatal(err)
	}
	id = e.folderID("home", "Photos")
	r = e.post(fmt.Sprintf("/api/v1/folders/%d/classification/prioritize", id), ``)
	e.expect(r, 200, "")
	if r.body["queued"].(float64) < 1 || r.body["priority"] != float64(10) {
		t.Errorf("prioritize on an empty queue: %s", r.raw)
	}
	e.expect(e.post(fmt.Sprintf("/api/v1/folders/%d/classification/prioritize", id), `{"priority":500}`), 422, "invalid_query")
}

// newCuratedEnv is an environment whose curator has a (fake) embedding service, with the themes of four folders
// decided: two names for invoices (three folders) and one for trips.
func newCuratedEnv(t *testing.T) *env {
	fake := fakellm.New(fakellm.WithEmbeddingDim(32), fakellm.WithEmbeddingConcepts([]string{"factures", "facture", "invoices"}, []string{"voyages", "voyage", "trip"}))
	fs := httptest.NewServer(fake.Handler())
	t.Cleanup(fs.Close)
	on := true
	ecfg := aiconfig.Embedder{Enabled: &on, Endpoint: fs.URL, Api: "openai", Model: "fake", Dimension: 32, BatchSize: 16, Concurrency: 1,
		Timeout: aiconfig.Duration(2 * time.Second), MaxChunksPerBlob: 10, PollInterval: aiconfig.Duration(time.Second), MaxAttempts: 3, IndexMaxRows: 1000,
		Chunking: aiconfig.Chunking{MaxChars: 400, Overlap: 40}}
	e := newEnv(t, func(c *Config) {
		svc, err := embed.New(context.Background(), c.DB, embed.NewClient(ecfg, ""), slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
		d, _ := aiconfig.Parse(nil, "d")
		c.Curator, err = classify.NewCurator(c.DB, svc, d.Classify, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
	})
	e.decide("docs/2024", "thematic_block", "Factures", 0.9, "a")
	e.decide("docs/2023", "thematic_block", "Invoices", 0.9, "b")
	e.decide("docs/Factures EDF", "thematic_block", "Factures", 0.9, "c")
	e.decide("Photos/2020/Corse", "thematic_block", "Voyages", 0.9, "d")
	return e
}

func TestTaxonomyCuration(t *testing.T) {
	e := newCuratedEnv(t)

	r := e.get("/api/v1/taxonomy")
	e.expect(r, 200, "")
	if len(list(r.body["categories"])) != 0 || len(list(r.body["unassigned"])) != 3 || r.body["can_consolidate"] != true {
		t.Fatalf("before consolidation: %s", r.raw)
	}
	e.expect(e.post("/api/v1/taxonomy/consolidate", ``), 200, "")
	r = e.get("/api/v1/taxonomy")
	cats := list(r.body["categories"])
	if len(cats) != 2 || len(list(r.body["unassigned"])) != 0 {
		t.Fatalf("after consolidation: %s", r.raw)
	}
	var fact, voy map[string]any
	for _, c := range cats {
		c := c.(map[string]any)
		switch c["canonical"] {
		case "Factures":
			fact = c
		case "Voyages":
			voy = c
		}
	}
	if fact == nil || voy == nil || fact["status"] != "pending" || fact["uses"] != float64(3) || len(list(fact["labels"])) != 2 {
		t.Fatalf("categories: %s", r.raw)
	}
	fid, vid := int(fact["id"].(float64)), int(voy["id"].(float64))
	cat := func(id int) string { return fmt.Sprintf("/api/v1/taxonomy/categories/%d", id) }

	// Validating offers the name to the model; renaming and rejecting.
	e.expect(e.patch(cat(fid), `{"status":"validated"}`), 204, "")
	if v := list(e.get("/api/v1/taxonomy").body["vocabulary"]); len(v) != 1 || v[0] != "Factures" {
		t.Errorf("vocabulary: %v", v)
	}
	e.expect(e.patch(cat(vid), `{"canonical":"Factures"}`), 409, "conflict")
	e.expect(e.patch(cat(vid), `{"canonical":"Déplacements"}`), 204, "")
	e.expect(e.patch(cat(vid), `{"status":"bogus"}`), 422, "invalid_query")
	e.expect(e.patch(cat(vid), `{}`), 422, "invalid_query")
	e.expect(e.patch(cat(99999), `{"status":"validated"}`), 404, "not_found")
	e.expect(e.patch(cat(vid), `{"status":"rejected"}`), 204, "")

	// A label can be moved by hand (it is pinned there), or taken out.
	e.expect(e.post("/api/v1/taxonomy/labels/move", fmt.Sprintf(`{"label":"Voyages","category_id":%d}`, fid)), 200, "")
	var moved map[string]any
	for _, c := range list(e.get("/api/v1/taxonomy").body["categories"]) {
		if c.(map[string]any)["id"] == float64(fid) {
			for _, l := range list(c.(map[string]any)["labels"]) {
				if l.(map[string]any)["label"] == "voyages" {
					moved = l.(map[string]any)
				}
			}
		}
	}
	if moved == nil || moved["pinned"] != true {
		t.Errorf("moved label: %v", moved)
	}
	e.expect(e.post("/api/v1/taxonomy/labels/move", `{"label":"Voyages","category_id":null}`), 200, "")
	e.expect(e.post("/api/v1/taxonomy/labels/move", `{"label":"Voyages","category_id":99999}`), 404, "not_found")
	e.expect(e.post("/api/v1/taxonomy/labels/move", `{"label":" "}`), 422, "invalid_query")

	// Merge.
	e.expect(e.post(cat(vid)+"/merge", fmt.Sprintf(`{"into":%d}`, vid)), 422, "invalid_query")
	e.expect(e.post(cat(vid)+"/merge", fmt.Sprintf(`{"into":%d}`, fid)), 200, "")
	if n := len(list(e.get("/api/v1/taxonomy").body["categories"])); n != 1 {
		t.Errorf("categories after the merge: %d", n)
	}
	e.expect(e.post(cat(vid)+"/merge", fmt.Sprintf(`{"into":%d}`, fid)), 404, "not_found")

	// Without an embedder consolidation says so.
	plain := newEnv(t, nil)
	plain.expect(plain.post("/api/v1/taxonomy/consolidate", ``), 422, "mode_unavailable")
	if plain.get("/api/v1/taxonomy").body["can_consolidate"] != false {
		t.Error("can_consolidate without an embedder")
	}
}

func TestExportIsMarkdownWithoutFilesOrContent(t *testing.T) {
	e := newEnv(t, nil)
	e.decide("docs", "mixed", "", 0.8, "a")
	e.decide("docs/2024", "thematic_block", "Factures *clients*", 0.3, "b")
	_, _, _ = e.d.InsertDecision(context.Background(), db.Decision{SourceID: e.home, NodeType: db.NodeFolder, Path: "docs/Impôts", Kind: db.KindUnknown, Source: db.SrcLLM, NeedsReview: true, PromptVersion: "x", InputHash: "z"})
	id := e.folderID("home", "docs")
	req, _ := newGet(e, fmt.Sprintf("/api/v1/folders/%d/export", id))
	r := e.send(req)
	e.expect(r, 200, "")
	md := string(r.raw)
	if !strings.HasPrefix(r.header.Get("Content-Type"), "text/markdown") || !strings.Contains(r.header.Get("Content-Disposition"), "attachment") {
		t.Errorf("headers: %v", r.header)
	}
	for _, want := range []string{"# Structure of home:docs", "- **docs/**", "`mixed` (0.80, llm)", "`thematic_block` “Factures \\*clients\\*” (0.30, llm)", "to review",
		"  - **2024/**", "because of docs/2024", "5 folders listed", "not classified"} {
		if !strings.Contains(md, want) {
			t.Errorf("export lacks %q:\n%s", want, md)
		}
	}
	for _, bad := range []string{"invoice-acme-2024.pdf", "facture-edf", "avis-imposition", "Photos"} {
		if strings.Contains(md, bad) {
			t.Errorf("export leaks %q", bad)
		}
	}
	// depth and reasons options.
	req, _ = newGet(e, fmt.Sprintf("/api/v1/folders/%d/export?depth=1&reasons=false", e.folderID("home", "")))
	md = string(e.send(req).raw)
	if !strings.Contains(md, "**docs/**") || strings.Contains(md, "2024/") || strings.Contains(md, "because of") {
		t.Errorf("depth/reasons ignored:\n%s", md)
	}
	e.expect(e.get(fmt.Sprintf("/api/v1/folders/%d/export?depth=99", id)), 422, "invalid_query")
}

func TestDashboardShowsTheWholePipeline(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	e.decide("docs/2024", "thematic_block", "Factures", 0.9, "a")
	_, _ = e.curatorFor(t).Correct(ctx, e.userID, e.home, db.NodeFolder, "docs/2023", db.KindBlock, "Factures", "")
	if _, err := e.d.EnqueueClassification(ctx, e.home, "docs", false); err != nil {
		t.Fatal(err)
	}

	r := e.get("/api/v1/dashboard")
	e.expect(r, 200, "")
	cl := r.body["classification"].(map[string]any)
	if cl["decided"] != float64(2) || cl["eligible"].(float64) < 5 || cl["unclassified"] != cl["eligible"].(float64)-2 ||
		cl["by_source"].(map[string]any)["human"] != float64(1) || cl["by_kind"].(map[string]any)["thematic_block"] != float64(2) ||
		cl["queue"].(map[string]any)["pending"] == nil || cl["prompts"].(map[string]any)["folder.test"] != float64(1) {
		t.Errorf("classification: %s", r.raw)
	}
	inv := r.body["inventory"].(map[string]any)
	if inv["paths"] != float64(len(homeFiles)+1) || inv["folders"].(float64) < 8 {
		t.Errorf("inventory: %v", inv)
	}
	llm := r.body["llm"].(map[string]any)
	if llm["state"] != "unknown" || llm["configured"] != false || r.body["embedding"].(map[string]any)["enabled"] != false {
		t.Errorf("llm/embedding: %v %v", llm, r.body["embedding"])
	}

	if err := e.d.SetLLMState(ctx, e.userID, false, "qwen", "http://llm:8080", "connection refused"); err != nil {
		t.Fatal(err)
	}
	llm = e.get("/api/v1/dashboard").body["llm"].(map[string]any)
	if llm["state"] != "down" || llm["last_error"] != "connection refused" || llm["endpoint"] != "http://llm:8080" || llm["last_ok_at"] != nil {
		t.Errorf("down: %v", llm)
	}
	if err := e.d.SetLLMState(ctx, e.userID, true, "", "", ""); err != nil {
		t.Fatal(err)
	}
	llm = e.get("/api/v1/dashboard").body["llm"].(map[string]any)
	if llm["state"] != "up" || llm["last_error"] != nil || llm["model"] != "qwen" || llm["last_ok_at"] == nil {
		t.Errorf("up: %v", llm)
	}
	// A source filter narrows the classification, an unknown one is a 404.
	if n := e.get("/api/v1/dashboard?source=nas").body["classification"].(map[string]any)["decided"]; n != float64(0) {
		t.Errorf("nas decided: %v", n)
	}
	e.expect(e.get("/api/v1/dashboard?source=nope"), 404, "source_not_found")
}

func newGet(e *env, path string) (*http.Request, error) {
	req, err := http.NewRequest("GET", e.ts.URL+path, nil)
	if err == nil {
		req.Header.Set("Authorization", "Bearer "+e.token)
	}
	return req, err
}

func TestAFlaggedHumanDecisionIsReportedAndCanBeConfirmedAgain(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	id := e.folderID("home", "docs/2024")
	path := fmt.Sprintf("/api/v1/folders/%d/classification", id)
	e.expect(e.post(path, `{"kind":"thematic_block","theme":"Factures"}`), 201, "")
	// Nothing to confirm while the decision stands unchallenged.
	e.expect(e.post(path+"/validate", ``), 409, "nothing_to_validate")

	if _, err := e.d.Pool.Exec(ctx, `INSERT INTO review_flags (source_id, path, reason, change_ratio) VALUES ($1, 'docs/2024', 'content_changed', 0.5)`, e.home); err != nil {
		t.Fatal(err)
	}
	c := e.folder("home", "docs/2024")["classification"].(map[string]any)
	if c["source"] != "human" || c["needs_review"] != true || c["review_reason"] != "content_changed" {
		t.Fatalf("flagged: %v", c)
	}
	r := e.get("/api/v1/classification/review?filter=needs_review")
	if r.body["total"] != float64(1) || list(r.body["folders"])[0].(map[string]any)["path"] != "docs/2024" {
		t.Errorf("review list: %s", r.raw)
	}
	if cl := e.get("/api/v1/dashboard").body["classification"].(map[string]any); cl["needs_review"] != float64(1) {
		t.Errorf("dashboard: %v", cl)
	}
	req, _ := newGet(e, fmt.Sprintf("/api/v1/folders/%d/export?depth=1", e.folderID("home", "docs")))
	if md := string(e.send(req).raw); !strings.Contains(md, "content changed since you decided") {
		t.Errorf("export:\n%s", md)
	}

	r = e.post(path+"/validate", `{"note":"still right"}`)
	e.expect(r, 201, "")
	if r.body["source"] != "human" || r.body["note"] != "still right" {
		t.Errorf("confirmed again: %s", r.raw)
	}
	c = e.folder("home", "docs/2024")["classification"].(map[string]any)
	if c["needs_review"] != false || c["review_reason"] != nil {
		t.Errorf("the flag must close: %v", c)
	}
	e.expect(e.post(path+"/validate", ``), 409, "nothing_to_validate")

	// The dashboard tells what the last rescan did.
	if _, err := e.d.Rescan(ctx, e.home, 0.3); err != nil {
		t.Fatal(err)
	}
	rs := e.get("/api/v1/dashboard").body["rescan"].(map[string]any)
	if rs["at"] == nil || rs["flagged"] != float64(0) {
		t.Errorf("rescan: %v", rs)
	}
}

// category_id and label list the folders carrying a theme, paged, within what the caller sees; the counts follow.
func TestReviewByCategoryAndLabel(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	e.decide("docs/2024", "thematic_block", "Factures", 0.9, "a")
	e.decide("docs/2023", "thematic_block", "factures", 0.4, "b")         // another spelling of the same label
	e.decide("docs/Factures EDF", "thematic_block", "FACTURES", 0.8, "c") // case folds
	e.decide("Photos/2020", "thematic_block", "Voyage", 0.9, "d")
	cat, err := e.d.CreateCategory(ctx, e.userID, "Comptabilité")
	if err != nil {
		t.Fatal(err)
	}
	if err := e.d.AssignLabel(ctx, e.userID, classify.Normalize("Factures"), "Factures", &cat, nil, true); err != nil {
		t.Fatal(err)
	}
	paths := func(q string) (string, resp) {
		r := e.get("/api/v1/classification/review?" + q)
		e.expect(r, 200, "")
		var out []string
		for _, f := range list(r.body["folders"]) {
			out = append(out, f.(map[string]any)["path"].(string))
		}
		sort.Strings(out)
		return strings.Join(out, "|"), r
	}
	want := "docs/2023|docs/2024|docs/Factures EDF"
	if got, r := paths(fmt.Sprintf("category_id=%d", cat)); got != want || r.body["total"] != float64(3) {
		t.Errorf("by category: %s (%v)", got, r.body["total"])
	}
	if got, _ := paths("label=FACTURES"); got != want {
		t.Errorf("by label, folded: %s", got)
	}
	if got, _ := paths("label=voyage"); got != "Photos/2020" {
		t.Errorf("a label in no category: %s", got)
	}
	if got, _ := paths("label=nothing"); got != "" {
		t.Errorf("an unknown label lists nothing: %q", got)
	}
	// Paging counts the folders of the theme, and the counts follow the theme.
	r := e.get(fmt.Sprintf("/api/v1/classification/review?category_id=%d&limit=2&offset=2", cat))
	e.expect(r, 200, "")
	if r.body["total"] != float64(3) || len(list(r.body["folders"])) != 1 || r.body["counts"].(map[string]any)["all"] != float64(3) {
		t.Errorf("page: %v", r.body)
	}
	// It combines with the other filters.
	if got, _ := paths(fmt.Sprintf("category_id=%d&filter=low_confidence", cat)); got != "docs/2023" {
		t.Errorf("with low_confidence: %s", got)
	}
	// A human decision changes the theme the folder carries.
	if _, err := e.curatorFor(t).Correct(ctx, e.userID, e.home, db.NodeFolder, "docs/2023", db.KindBlock, "Voyage", ""); err != nil {
		t.Fatal(err)
	}
	if got, _ := paths(fmt.Sprintf("category_id=%d", cat)); got != "docs/2024|docs/Factures EDF" {
		t.Errorf("after a correction: %s", got)
	}
	e.expect(e.get("/api/v1/classification/review?category_id=999"), 404, "not_found")
	e.expect(e.get(fmt.Sprintf("/api/v1/classification/review?category_id=%d&label=x", cat)), 422, "invalid_query")
	e.expect(e.get("/api/v1/classification/review?category_id=0"), 422, "invalid_query")
	// Somebody else's category does not exist for the caller.
	stranger, err := e.d.CreateUser(ctx, "stranger")
	if err != nil {
		t.Fatal(err)
	}
	other, err := e.d.CreateCategory(ctx, stranger, "Autre")
	if err != nil {
		t.Fatal(err)
	}
	e.expect(e.get(fmt.Sprintf("/api/v1/classification/review?category_id=%d", other)), 404, "not_found")
}
