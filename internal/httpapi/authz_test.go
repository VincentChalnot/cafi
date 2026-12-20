package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/duplicates"
	"github.com/VincentChalnot/cafi/internal/webauth"
)

// The household case: Vincent owns "home" (with hidden-looking subtrees Perso and docs/Confidentiel);
// his partner owns "pnas" and a stranger owns nothing. Nobody sees another person's sources, taxonomy,
// duplicates or decisions: what the partner gets can only be his own, on every endpoint, even when his
// files have the same digests as Vincent's. Vincent shares chosen files through spaces (see the space tests).

// words that exist only in the hidden subtrees.
var secrets = []string{"Perso", "divorce", "Avocat", "SECRET", "Confidentiel", "contrat", "H1", "H2", "H3", "H4", "Juridique", "mot de passe"}

var hiddenFiles = []file{
	{"Perso/Avocat", "dossier-divorce.pdf", "blobH1", "application/pdf", 50000, ts("2018-01-05T10:00:00Z")},
	{"Perso/Avocat", "SECRET-lettre.txt", "blobH2", "text/plain; charset=utf-8", 700, ts("2018-02-05T10:00:00Z")},
	{"Perso/Photos", "copie-corse.jpg", "blobD", "image/jpeg", 3000, ts("2018-03-05T10:00:00Z")}, // a copy of a visible photo, inside the hole
	{"Perso/Photos", "copie-3001.jpg", hexD, "image/jpeg", 4000, ts("2018-03-06T10:00:00Z")},
	{"Perso/Avocat", "copie-extra.pdf", hexA, "application/pdf", 6000, ts("2018-03-07T10:00:00Z")}, // a copy of a visible document
	{"Perso/Avocat", "notes-h.bin", hexH, "application/octet-stream", 100, ts("2018-03-08T10:00:00Z")},
	{"Perso/projet/.git", "HEAD", "blobH3", "text/plain", 20, ts("2018-04-05T10:00:00Z")},
	{"Perso/projet", "main.go", "blobH4", "text/plain", 300, ts("2018-04-06T10:00:00Z")},
	{"docs/Confidentiel", "contrat.pdf", "blobH5", "application/pdf", 8000, ts("2031-01-01T10:00:00Z")}, // the newest file of the source, below a visible folder
	{"docs/Confidentiel/sous", "annexe.pdf", "blobH6", "application/pdf", 9000, ts("2031-02-01T10:00:00Z")},
}

var visibleExtra = []file{
	{"docs/site/.git", "HEAD", "blobV1", "text/plain", 20, ts("2023-04-05T10:00:00Z")},
	{"docs/site", "package.json", "blobV2", "text/plain", 50, ts("2023-04-06T10:00:00Z")},
	{"docs/site", "index.html", "blobV3", "text/html", 900, ts("2023-04-07T10:00:00Z")},
	// Blobs with real-looking hashes, for the endpoints that take one: a photo twice, a document once.
	{"Photos/2021", "IMG_3001.jpg", hexD, "image/jpeg", 4000, ts("2021-05-01T10:00:00Z")},
	{"Downloads", "IMG_3001.jpg", hexD, "image/jpeg", 4000, ts("2022-05-01T10:00:00Z")},
	{"docs/2024", "extra.pdf", hexA, "application/pdf", 6000, ts("2024-05-01T10:00:00Z")},
}

func h64(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

var hexA, hexD, hexH = h64("A"), h64("D"), h64("H")

type world struct {
	*env
	partner, stranger string // web tokens
	partnerID         int
	strangerID        int
	pnas              int // the partner's own source
	hidden            bool
}

// partnerFiles are the partner's own: one has the digest of a photo of the owner, which proves nothing to anybody.
var partnerFiles = []file{
	{"Pics", "mine.jpg", hexD, "image/jpeg", 4000, ts("2022-05-01T10:00:00Z")},
	{"private", "partner-notes.txt", "blobP1", "text/plain", 120, ts("2022-06-01T10:00:00Z")},
}

func (w *world) storeContent(hash, text string) {
	w.t.Helper()
	var id int
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT id FROM blobs WHERE blake3 = $1`, hash).Scan(&id); err != nil {
		w.t.Fatal(err)
	}
	if err := w.d.StoreResult(context.Background(), id, db.ProcessorResult{Code: "pdftext", ConfigHash: "h", Status: "ok",
		Blocks: []db.Block{{Index: 0, Kind: "page", Label: "page 1", Text: text}}}); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) issue(user int, scope string, narrow []authz.Narrow) string {
	w.t.Helper()
	tok, wt, err := webauth.Issue(context.Background(), w.d, jwtSecret, user, fmt.Sprintf("t%d", time.Now().UnixNano()), scope, time.Hour, *w.clock)
	if err != nil {
		w.t.Fatal(err)
	}
	if narrow != nil {
		if err := w.d.SetWebTokenNarrow(context.Background(), wt.ID, narrow); err != nil {
			w.t.Fatal(err)
		}
	}
	return tok
}

func buildWorld(t *testing.T, hidden bool) *world { return buildWorldWith(t, hidden, nil) }

func buildWorldWith(t *testing.T, hidden bool, cfg func(*Config)) *world {
	t.Helper()
	e := newEnv(t, func(c *Config) {
		c.RateLimit, c.RateBurst = 1e6, 1_000_000
		if cfg != nil {
			cfg(c)
		}
	})
	w := &world{env: e, hidden: hidden}
	ctx := context.Background()
	// The second source of the base environment is nobody's business here.
	if err := e.d.DeleteSource(ctx, e.userID, "nas"); err != nil {
		t.Fatal(err)
	}
	addFiles(t, e.d, e.home, visibleExtra)
	if hidden {
		addFiles(t, e.d, e.home, hiddenFiles)
	}
	if _, err := e.d.RebuildFolders(ctx, e.home); err != nil {
		t.Fatal(err)
	}
	w.storeContent("blobA", "invoice total 120 euros")
	w.storeContent(hexA, "extra invoice details")
	e.decide("docs/2024", "thematic_block", "Factures", 0.9, "a")
	cat, err := e.d.CreateCategory(ctx, e.userID, "Comptabilité")
	if err != nil {
		t.Fatal(err)
	}
	_ = e.d.AssignLabel(ctx, e.userID, "factures", "Factures", &cat, nil, true)
	_ = e.d.SetCategoryStatus(ctx, e.userID, cat, db.CategoryValidated)
	if hidden {
		w.storeContent("blobH2", "mot de passe SECRET du coffre")
		e.decide("Perso/Avocat", "project", "divorce", 0.8, "h")
		jur, err := e.d.CreateCategory(ctx, e.userID, "Juridique")
		if err != nil {
			t.Fatal(err)
		}
		_ = e.d.AssignLabel(ctx, e.userID, "divorce", "divorce", &jur, nil, true)
		_ = e.d.SetCategoryStatus(ctx, e.userID, jur, db.CategoryValidated)
	}
	if _, err := duplicates.BuildClusters(ctx, e.d.Pool, duplicates.BuildOptions{}); err != nil {
		t.Fatal(err)
	}
	if hidden {
		// Failures the pipeline recorded inside the hidden subtrees: their errors quote what they are about.
		for _, q := range []string{
			`INSERT INTO index_queue (blob_id, status, attempts, last_error) SELECT id, 'failed', 3, 'cannot read Perso/projet/.git/HEAD: SECRET' FROM blobs WHERE blake3 = 'blobH3'`,
			`INSERT INTO classify_queue (source_id, path, depth, status, attempts, last_error) VALUES (` + fmt.Sprint(e.home) + `, 'Perso/Avocat', 2, 'failed', 2, 'the model refused Perso/Avocat: divorce')`,
		} {
			if _, err := e.d.Pool.Exec(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
	}

	pid, err := e.d.CreateUser(ctx, "partner")
	if err != nil {
		t.Fatal(err)
	}
	sid, err := e.d.CreateUser(ctx, "stranger")
	if err != nil {
		t.Fatal(err)
	}
	pnas, err := e.d.CreateSource(ctx, pid, "pnas", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	addFiles(t, e.d, pnas, partnerFiles)
	if _, err := e.d.RebuildFolders(ctx, pnas); err != nil {
		t.Fatal(err)
	}
	w.partnerID, w.strangerID, w.pnas = pid, sid, pnas
	w.partner = w.issue(pid, "admin", nil)
	w.stranger = w.issue(sid, "admin", nil)
	return w
}

// volatile keys: identifiers and timestamps differ between two databases that hold the same thing.
var volatile = map[string]bool{
	"request_id": true,
	"id":         true, "folder_id": true, "parent_id": true, "root_id": true, "score": true, "built_at": true,
	"updated_at": true, "computed_at": true, "last_seen_at": true, "folders_built_at": true, "at": true, "since": true,
	"seen_at": true, "last_ok_at": true, "decided_at": true, "available_after": true, "took_ms": true, "created_at": true, "first_seen_at": true,
}

func normalize(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, c := range x {
			if !volatile[k] {
				out[k] = normalize(c)
			}
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, c := range x {
			out[i] = normalize(c)
		}
		return out
	}
	return v
}

// exportedAt is the line of a Markdown export that names the minute it was made in: two worlds exported a second
// apart can straddle a minute and must still compare equal.
var exportedAt = regexp.MustCompile(`Exported \d{4}-\d\d-\d\d \d\d:\d\d UTC`)

func (r resp) normalized() string {
	if r.body == nil {
		return exportedAt.ReplaceAllString(string(r.raw), "Exported <time>")
	}
	b, _ := json.Marshal(normalize(r.body))
	return string(b)
}

type probe struct {
	name   string
	method string
	path   func(w *world) string
	body   string
}

func fixed(p string) func(*world) string { return func(*world) string { return p } }

func folderPath(suffix, source, path string) func(*world) string {
	return func(w *world) string {
		return fmt.Sprintf("/api/v1/folders/%d%s", w.folderID(source, path), suffix)
	}
}

func probes() []probe {
	var ps []probe
	get := func(name string, p func(*world) string) { ps = append(ps, probe{name: name, method: "GET", path: p}) }
	post := func(name, path, body string) {
		ps = append(ps, probe{name: name, method: "POST", path: fixed(path), body: body})
	}
	get("sources", fixed("/api/v1/sources"))
	get("stats", fixed("/api/v1/stats"))
	get("dashboard", fixed("/api/v1/dashboard"))
	get("dashboard of a source", fixed("/api/v1/dashboard?source=home"))
	for _, p := range []string{"", "docs", "docs/2024", "Photos"} {
		get("folder "+p, func(w *world) string { return "/api/v1/sources/home/folder?path=" + url.QueryEscape(p) })
		get("chain to "+p, func(w *world) string { return "/api/v1/sources/home/folder/chain?path=" + url.QueryEscape(p) })
	}
	for _, p := range []string{"", "docs"} {
		for _, order := range []string{"name", "-size", "-file_count", "-mtime"} {
			get("children of "+p+" by "+order, folderPath("/children?order="+order, "home", p))
		}
		get("files of "+p, folderPath("/files", "home", p))
		for _, qs := range []string{"?order=-size", "?order=-mtime", "?mime_prefix=application/", "?q=2", "?q=a&mime_prefix=image/&order=-size&limit=1&offset=0"} {
			get("files of "+p+qs, folderPath("/files"+qs, "home", p))
		}
		get("export of "+p, folderPath("/export?depth=6", "home", p))
		get("export with reasons of "+p, folderPath("/export?depth=6&reasons=true", "home", p))
	}
	get("classification of docs/2024", folderPath("/classification", "home", "docs/2024"))
	for _, q := range []string{"a", "perso", "doc", "conf", "sous", "avocat", "projet", "site"} {
		get("folder search "+q, fixed("/api/v1/folders?q="+q))
	}
	for _, q := range []string{"", "?role=any", "?source=home", "?order=-size", "?type=git", "?category=code", "?review=true"} {
		get("projects"+q, fixed("/api/v1/projects"+q))
	}
	for _, f := range []string{"all", "unclassified", "low_confidence", "disagreement", "needs_review", "candidates"} {
		get("review "+f, fixed("/api/v1/classification/review?filter="+f))
	}
	get("review of a source", fixed("/api/v1/classification/review?source=home&path=docs"))
	for _, q := range []string{"", "?stage=extraction", "?stage=classification", "?stage=embedding", "?source=home", "?limit=1"} {
		get("index failures"+q, fixed("/api/v1/index/failures"+q))
	}
	for _, q := range []string{"category_id=1", "category_id=2", "label=divorce", "label=Factures"} {
		get("review by theme "+q, fixed("/api/v1/classification/review?"+q))
	}
	get("taxonomy", fixed("/api/v1/taxonomy"))
	get("duplicates", fixed("/api/v1/duplicates"))
	get("duplicates of a source", fixed("/api/v1/duplicates?source=home"))
	get("clusters", fixed("/api/v1/duplicates/clusters"))
	get("exact clusters", fixed("/api/v1/duplicates/clusters?kind=exact&order=members"))
	for _, st := range []string{"unresolved", "decided"} {
		get("clusters "+st, fixed("/api/v1/duplicates/clusters?state="+st))
	}
	get("duplicates of a blob", fixed("/api/v1/blobs/"+hexD+"/duplicates"))
	get("duplicates of a document", fixed("/api/v1/blobs/"+hexA+"/duplicates"))
	for _, q := range []string{"", "?who=all", "?min_bytes=5000", "?recheck=true", "?kind=thematic_block", "?path=docs", "?limit=2"} {
		get("triage queue"+q, fixed("/api/v1/triage/queue"+q))
	}
	for _, p := range []string{"docs", "docs/2024", "code", "Photos/2020"} {
		get("triage card of "+p, func(w *world) string { return fmt.Sprintf("/api/v1/triage/cards/%d", w.folderID("home", p)) })
		get("similar siblings of "+p, func(w *world) string { return fmt.Sprintf("/api/v1/triage/cards/%d/similar", w.folderID("home", p)) })
	}
	get("triage stats", fixed("/api/v1/triage/stats"))
	get("blob detail", fixed("/api/v1/blobs/"+hexD))
	get("blob detail with content", fixed("/api/v1/blobs/"+hexA))
	for _, q := range []string{`{}`, `{"q":"divorce"}`, `{"q":"lettre"}`, `{"q":"avocat"}`, `{"q":"projet"}`, `{"q":"pdf"}`, `{"q":"IMG_2041"}`, `{"q":"copie"}`,
		`{"facets":["mime_type","source","mtime_year"]}`, `{"q":"pdf","facets":["mime_type","source","mtime_year"],"limit":2}`,
		`{"filters":{"path_prefix":"docs"},"facets":["mime_type"]}`, `{"filters":{"mime_prefixes":["image/"]},"facets":["mtime_year"]}`,
		`{"filters":{"size":{"min":5000}}}`, `{"filters":{"has_content":true}}`, `{"filters":{"has_content":false}}`,
		`{"q":"invoice","mode":"content"}`, `{"q":"secret","mode":"content"}`, `{"q":"passe","mode":"content"}`, `{"q":"coffre","mode":"content"}`, `{"q":"coffre"}`} {
		post("search "+q, "/api/v1/search", q)
	}
	return ps
}

func hasSecret(s string) string {
	for _, w := range secrets {
		if strings.Contains(s, w) {
			return w
		}
	}
	return ""
}

// What the partner and a stranger get from every endpoint can only be their own: nothing of the owner's names,
// folders, categories, decisions, contents or figures, whether or not their files share digests with his.
func TestAnotherPersonSeesNothingOfTheOwnersWorld(t *testing.T) {
	w := buildWorld(t, true)
	foreign := []string{"invoice", "IMG_2041", "docs", "Photos", "Downloads", "facture", "avis-imposition", "README", "Comptabilité", "Factures"}
	for name, tok := range map[string]string{"partner": w.partner, "stranger": w.stranger} {
		for _, p := range probes() {
			got := w.do(p.method, p.path(w), p.body, tok)
			raw := string(got.raw)
			if s := hasSecret(raw); s != "" {
				t.Errorf("%s, %s: the answer mentions %q", name, p.name, s)
			}
			for _, f := range foreign {
				if strings.Contains(raw, f) {
					t.Errorf("%s, %s: the answer mentions %q: %s", name, p.name, f, trunc(raw))
				}
			}
		}
	}
	// Each reads figures of their own inventory only.
	r := w.do("GET", "/api/v1/dashboard", "", w.stranger)
	inv := r.body["inventory"].(map[string]any)
	if inv["paths"] != float64(0) || inv["blobs"] != float64(0) || inv["total_bytes"] != float64(0) || inv["folders"] != float64(0) {
		t.Errorf("stranger's dashboard: %s", r.raw)
	}
	r = w.do("GET", "/api/v1/dashboard", "", w.partner)
	if inv := r.body["inventory"].(map[string]any); inv["paths"] != float64(len(partnerFiles)) {
		t.Errorf("partner's dashboard: %s", r.raw)
	}
	if r := w.do("GET", "/api/v1/sources", "", w.partner); len(list(r.body["sources"])) != 1 || list(r.body["sources"])[0].(map[string]any)["code"] != "pnas" {
		t.Errorf("partner's sources: %s", r.raw)
	}
	// The owner does have all of it: the comparison proves something.
	if r := w.get("/api/v1/folders?q=avocat"); len(list(r.body["folders"])) == 0 {
		t.Error("the owner cannot see the folders")
	}
	if r := w.get("/api/v1/duplicates/clusters?kind=exact&order=members"); r.body["total"] != float64(3) || list(r.body["clusters"])[0].(map[string]any)["member_count"] != float64(3) {
		t.Errorf("the owner's duplicate clusters: %s", r.raw)
	}
}

func trunc(s string) string {
	if len(s) > 700 {
		return s[:700] + "…"
	}
	return s
}

// The same digest in two inventories is two blobs: the partner's page of it is his own copy, and the owner's
// duplicates never include a file of the partner's.
func TestTheSameDigestInTwoInventoriesLeaksNothing(t *testing.T) {
	w := buildWorld(t, true)
	pb := w.do("GET", "/api/v1/blobs/"+hexD, "", w.partner)
	w.expect(pb, 200, "")
	paths := list(pb.body["paths"])
	if len(paths) != 1 || paths[0].(map[string]any)["source"] != "pnas" || paths[0].(map[string]any)["owner"] != "partner" {
		t.Errorf("the partner's page of the digest: %s", pb.raw)
	}
	if d := w.do("GET", "/api/v1/blobs/"+hexD+"/duplicates", "", w.partner); d.status == 200 && strings.Contains(string(d.raw), "Photos") {
		t.Errorf("duplicates: %s", d.raw)
	}
	ob := w.get("/api/v1/blobs/" + hexD)
	for _, p := range list(ob.body["paths"]) {
		if p.(map[string]any)["source"] == "pnas" || p.(map[string]any)["owner"] != "vincent" {
			t.Errorf("the owner sees a path of the partner's: %s", ob.raw)
		}
	}
	// The partner's file of that digest never matches an owner's search.
	if n := w.searchTotal(w.token, `{"q":"mine"}`); n != 0 {
		t.Errorf("the owner finds the partner's file: %v", n)
	}
	w.expect(w.do("GET", "/api/v1/blobs/"+hexH, "", w.partner), 404, CodeBlobNotFound)
}

// Addressing the owner's folders and taxonomy directly is a plain "not found" for anyone else, for reading and acting.
func TestAnotherOwnersFoldersAreNotFound(t *testing.T) {
	w := buildWorld(t, true)
	for _, path := range []string{"", "docs", "Perso", "Perso/Avocat", "docs/Confidentiel"} {
		id := w.folderID("home", path)
		for _, c := range []struct{ method, suffix, body string }{
			{"GET", "", ""}, {"GET", "/children", ""}, {"GET", "/files", ""}, {"GET", "/files?order=-size&mime_prefix=application/&q=a", ""}, {"GET", "/classification", ""}, {"GET", "/export", ""},
			{"POST", "/classification", `{"kind":"project","theme":"x"}`}, {"POST", "/classification/validate", ``}, {"POST", "/classification/prioritize", `{}`},
		} {
			r := w.do(c.method, fmt.Sprintf("/api/v1/folders/%d%s", id, c.suffix), c.body, w.partner)
			w.expect(r, 404, CodeFolderNotFound)
		}
	}
	w.expect(w.do("GET", "/api/v1/sources/home/folder?path=docs", "", w.partner), 404, CodeSourceNotFound)
	if n := w.count(`SELECT count(*) FROM decisions WHERE source = 'human' AND decided_by = ` + fmt.Sprint(w.partnerID)); n != 0 {
		t.Errorf("%d human decisions by the partner", n)
	}
	var jur int
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT id FROM theme_categories WHERE canonical = 'Juridique'`).Scan(&jur); err != nil {
		t.Fatal(err)
	}
	w.expect(w.do("PATCH", fmt.Sprintf("/api/v1/taxonomy/categories/%d", jur), `{"status":"rejected"}`, w.partner), 404, CodeNotFound)
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/taxonomy/categories/%d/merge", jur), `{"into":1}`, w.partner), 404, CodeNotFound)
	var status string
	_ = w.d.Pool.QueryRow(context.Background(), `SELECT status FROM theme_categories WHERE id = $1`, jur).Scan(&status)
	if status != db.CategoryValidated {
		t.Errorf("the owner's category was changed: %s", status)
	}
	w.expect(w.do("GET", "/api/v1/sources/home/folder", "", w.stranger), 404, CodeSourceNotFound)
	w.expect(w.do("POST", "/api/v1/search", `{"q":"invoice","filters":{"sources":["home"]}}`, w.stranger), 422, CodeUnknownSource)
}

func (w *world) searchTotal(token, body string) float64 {
	w.t.Helper()
	r := w.do("POST", "/api/v1/search", body, token)
	w.expect(r, 200, "")
	return r.body["total"].(float64)
}

// A web token can only reduce what its user has; a disabled user's tokens stop working.
func TestNarrowedAndDisabledTokens(t *testing.T) {
	w := buildWorld(t, true)
	ctx := context.Background()
	narrow := w.issue(w.userID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "docs/2024", Perms: []authz.Perm{authz.Browse}}})
	if r := w.do("GET", "/api/v1/sources/home/folder?path=docs/2024", "", narrow); r.status != 200 {
		t.Errorf("docs/2024: %d", r.status)
	}
	w.expect(w.do("GET", "/api/v1/sources/home/folder?path=Photos", "", narrow), 404, CodeFolderNotFound)
	w.expect(w.do("GET", "/api/v1/sources/home/folder?path=docs", "", narrow), 404, CodeFolderNotFound)
	// The chain of a narrowed token starts at the top of its subtree and names nothing above it.
	if r := w.do("GET", "/api/v1/sources/home/folder/chain?path=docs/2024", "", narrow); r.status != 200 || len(list(r.body["levels"])) != 1 ||
		list(r.body["levels"])[0].(map[string]any)["folder"].(map[string]any)["path"] != "docs/2024" {
		t.Errorf("narrowed chain: %s", r.raw)
	}
	w.expect(w.do("GET", "/api/v1/sources/home/folder/chain?path=docs", "", narrow), 404, CodeFolderNotFound)
	w.expect(w.do("GET", "/api/v1/sources/home/folder/chain?path=Photos", "", narrow), 404, CodeFolderNotFound)
	if n := w.searchTotal(narrow, `{"q":"IMG_2041"}`); n != 0 {
		t.Errorf("the narrowed token finds %v outside its subtree", n)
	}
	w.expect(w.do("POST", "/api/v1/search", `{"q":"invoice","mode":"content"}`, narrow), 403, CodeForbidden)
	id := w.folderID("home", "docs/2024")
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/folders/%d/classification", id), `{"kind":"project","theme":"x"}`, narrow), 403, CodeForbidden)
	// A narrowing onto somebody else's source gives nothing: it can never add.
	wide := w.issue(w.partnerID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "", Perms: authz.All}})
	w.expect(w.do("GET", "/api/v1/sources/home/folder?path=docs", "", wide), 404, CodeSourceNotFound)
	if r := w.do("GET", "/api/v1/sources", "", wide); len(list(r.body["sources"])) != 0 {
		t.Errorf("a narrowing added a source: %s", r.raw)
	}
	// A narrowing with no entry at all is the narrowest, not the widest.
	none := w.issue(w.userID, "admin", []authz.Narrow{})
	if r := w.do("GET", "/api/v1/sources", "", none); len(list(r.body["sources"])) != 0 {
		t.Errorf("an empty narrowing shows %s", r.raw)
	}
	// Disabling the user stops their tokens, at once (the verdict on a token is cached for a minute).
	if _, err := w.d.Pool.Exec(ctx, `UPDATE users SET disabled_at = now() WHERE id = $1`, w.partnerID); err != nil {
		t.Fatal(err)
	}
	*w.clock = w.clock.Add(webauth.CacheTTL + time.Second)
	w.expect(w.do("GET", "/api/v1/sources", "", w.partner), 401, CodeInvalidToken)
}

// The leak matrix compares two exports made seconds apart: the minute named in the header must not matter.
func TestTheExportMinuteDoesNotMakeTwoExportsDiffer(t *testing.T) {
	a := resp{raw: []byte("# Structure of home\n\nExported 2026-12-17 02:25 UTC by Cafi.\n")}
	b := resp{raw: []byte("# Structure of home\n\nExported 2026-12-17 02:26 UTC by Cafi.\n")}
	c := resp{raw: []byte("# Structure of home\n\nExported 2026-12-17 02:26 UTC by Cafi. One folder more.\n")}
	if a.normalized() != b.normalized() || a.normalized() == c.normalized() {
		t.Fatalf("%q\n%q\n%q", a.normalized(), b.normalized(), c.normalized())
	}
}
