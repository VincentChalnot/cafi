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

// The household case of spec 11 §5: Vincent owns "home"; his partner is in a group allowed
// to browse, read and curate everything, and is denied the subtrees Perso and
// docs/Confidentiel. Two worlds are built from the same files: the main one holds those
// subtrees (and a copy of a visible photo inside Perso), the control one never had them.
// What the partner sees of the main world must be exactly what the owner sees of the control
// world, endpoint by endpoint: no row, no count, no size, no date, no label, no ordering and no
// error message tells that anything is hidden.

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
	hidden            bool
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

func buildWorld(t *testing.T, hidden bool) *world {
	t.Helper()
	e := newEnv(t, func(c *Config) { c.RateLimit, c.RateBurst = 1e6, 1_000_000 })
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
	for _, s := range []int{e.home, e.nas} {
		if _, err := e.d.RebuildFolders(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	w.storeContent("blobA", "invoice total 120 euros")
	w.storeContent(hexA, "extra invoice details")
	e.decide("docs/2024", "thematic_block", "Factures", 0.9, "a")
	cat, err := e.d.CreateCategory(ctx, "Comptabilité")
	if err != nil {
		t.Fatal(err)
	}
	_ = e.d.AssignLabel(ctx, "factures", "Factures", &cat, nil, true)
	_ = e.d.SetCategoryStatus(ctx, cat, db.CategoryValidated)
	if hidden {
		w.storeContent("blobH2", "mot de passe SECRET du coffre")
		e.decide("Perso/Avocat", "project", "divorce", 0.8, "h")
		jur, err := e.d.CreateCategory(ctx, "Juridique")
		if err != nil {
			t.Fatal(err)
		}
		_ = e.d.AssignLabel(ctx, "divorce", "divorce", &jur, nil, true)
		_ = e.d.SetCategoryStatus(ctx, jur, db.CategoryValidated)
	}
	if _, err := duplicates.BuildClusters(ctx, e.d.Pool, duplicates.BuildOptions{}); err != nil {
		t.Fatal(err)
	}

	// The household: a partner in a group that may do everything but admin, with two holes; a stranger.
	pid, err := e.d.CreateUser(ctx, "partner")
	if err != nil {
		t.Fatal(err)
	}
	sid, err := e.d.CreateUser(ctx, "stranger")
	if err != nil {
		t.Fatal(err)
	}
	gid, err := e.d.EnsureGroup(ctx, "household", "local")
	if err != nil {
		t.Fatal(err)
	}
	if err := e.d.SetMember(ctx, gid, pid, true); err != nil {
		t.Fatal(err)
	}
	if _, err := e.d.AddGrant(ctx, db.NewGrant{GroupID: &gid, SourceID: e.home, Perms: authz.Roles["curator"]}); err != nil {
		t.Fatal(err)
	}
	for _, hole := range []string{"Perso", "docs/Confidentiel"} {
		if _, err := e.d.AddGrant(ctx, db.NewGrant{UserID: &pid, SourceID: e.home, Prefix: hole, Deny: true, Perms: authz.All}); err != nil {
			t.Fatal(err)
		}
	}
	w.partnerID = pid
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
	}
	for _, p := range []string{"", "docs"} {
		for _, order := range []string{"name", "-size", "-file_count", "-mtime"} {
			get("children of "+p+" by "+order, folderPath("/children?order="+order, "home", p))
		}
		get("files of "+p, folderPath("/files", "home", p))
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
	get("taxonomy", fixed("/api/v1/taxonomy"))
	get("duplicates", fixed("/api/v1/duplicates"))
	get("duplicates of a source", fixed("/api/v1/duplicates?source=home"))
	get("clusters", fixed("/api/v1/duplicates/clusters"))
	get("exact clusters", fixed("/api/v1/duplicates/clusters?kind=exact&order=members"))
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

// The partner's view of the main world is the owner's view of the world without the hidden
// subtrees, on every endpoint that returns data.
func TestAHiddenSubtreeLeavesNoTraceOnAnyEndpoint(t *testing.T) {
	main, control := buildWorld(t, true), buildWorld(t, false)
	for _, p := range probes() {
		got := main.do(p.method, p.path(main), p.body, main.partner)
		want := control.do(p.method, p.path(control), p.body, control.token)
		if got.status != want.status || got.normalized() != want.normalized() {
			t.Errorf("%s: the partner's view differs from the control's\n  partner: %d %s\n  control: %d %s", p.name, got.status, trunc(got.normalized()), want.status, trunc(want.normalized()))
		}
		if w := hasSecret(string(got.raw)); w != "" {
			t.Errorf("%s: the answer mentions %q", p.name, w)
		}
	}
	// A control of the control: the owner does see the hidden subtrees in the main world.
	if r := main.get("/api/v1/folders?q=avocat"); len(list(r.body["folders"])) == 0 {
		t.Error("the owner cannot see the folders: the comparison proves nothing")
	}
	if r := main.get("/api/v1/duplicates/clusters?kind=exact&order=members"); r.body["total"] != float64(3) || list(r.body["clusters"])[0].(map[string]any)["member_count"] != float64(3) {
		t.Errorf("the owner's duplicate clusters: %s", r.raw)
	}
}

func trunc(s string) string {
	if len(s) > 700 {
		return s[:700] + "…"
	}
	return s
}

// Addressing the hidden folders directly is a plain "not found", the same as for a folder that
// does not exist, for reading and for acting.
func TestHiddenFoldersAreNotFound(t *testing.T) {
	w := buildWorld(t, true)
	for _, path := range []string{"Perso", "Perso/Avocat", "Perso/projet", "docs/Confidentiel", "docs/Confidentiel/sous"} {
		id := w.folderID("home", path)
		for _, c := range []struct{ method, suffix, body string }{
			{"GET", "", ""}, {"GET", "/children", ""}, {"GET", "/files", ""}, {"GET", "/classification", ""}, {"GET", "/export", ""},
			{"POST", "/classification", `{"kind":"project","theme":"x"}`}, {"POST", "/classification/validate", ``}, {"POST", "/classification/prioritize", `{}`},
		} {
			r := w.do(c.method, fmt.Sprintf("/api/v1/folders/%d%s", id, c.suffix), c.body, w.partner)
			w.expect(r, 404, CodeFolderNotFound)
		}
		w.expect(w.do("GET", "/api/v1/sources/home/folder?path="+url.QueryEscape(path), "", w.partner), 404, CodeFolderNotFound)
	}
	// No decision was recorded by the refused attempts.
	if n := w.count(`SELECT count(*) FROM decisions WHERE path LIKE 'Perso%' AND source = 'human'`); n != 0 {
		t.Errorf("%d human decisions on the hidden folders", n)
	}
	// Blobs only the hidden subtrees hold do not exist either.
	for _, h := range []string{hexH} {
		w.expect(w.do("GET", "/api/v1/blobs/"+h, "", w.partner), 404, CodeBlobNotFound)
		w.expect(w.do("GET", "/api/v1/blobs/"+h+"/duplicates", "", w.partner), 404, "blob_not_found")
	}
	// A taxonomy label or category that only the hidden folders use cannot be addressed.
	var jur int
	if err := w.d.Pool.QueryRow(context.Background(), `SELECT id FROM theme_categories WHERE canonical = 'Juridique'`).Scan(&jur); err != nil {
		t.Fatal(err)
	}
	w.expect(w.do("PATCH", fmt.Sprintf("/api/v1/taxonomy/categories/%d", jur), `{"status":"rejected"}`, w.partner), 404, CodeNotFound)
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/taxonomy/categories/%d/merge", jur), `{"into":1}`, w.partner), 404, CodeNotFound)
	w.expect(w.do("POST", "/api/v1/taxonomy/labels/move", `{"label":"divorce","category_id":null}`, w.partner), 404, CodeNotFound)
	var status string
	_ = w.d.Pool.QueryRow(context.Background(), `SELECT status FROM theme_categories WHERE id = $1`, jur).Scan(&status)
	if status != db.CategoryValidated {
		t.Errorf("the hidden category was changed: %s", status)
	}
}

// Someone with no grant sees nothing at all.
func TestAStrangerSeesNothing(t *testing.T) {
	w := buildWorld(t, true)
	for _, p := range probes() {
		got := w.do(p.method, p.path(w), p.body, w.stranger)
		if hasSecret(string(got.raw)) != "" || strings.Contains(string(got.raw), "invoice") || strings.Contains(string(got.raw), "IMG_2041") || strings.Contains(string(got.raw), "docs") {
			t.Errorf("%s: a stranger gets something: %d %s", p.name, got.status, trunc(string(got.raw)))
		}
	}
	r := w.do("GET", "/api/v1/sources", "", w.stranger)
	if len(list(r.body["sources"])) != 0 {
		t.Errorf("sources: %s", r.raw)
	}
	r = w.do("GET", "/api/v1/dashboard", "", w.stranger)
	inv := r.body["inventory"].(map[string]any)
	if inv["paths"] != float64(0) || inv["blobs"] != float64(0) || inv["total_bytes"] != float64(0) || inv["folders"] != float64(0) {
		t.Errorf("dashboard: %s", r.raw)
	}
	w.expect(w.do("GET", "/api/v1/sources/home/folder", "", w.stranger), 404, CodeSourceNotFound)
	w.expect(w.do("GET", fmt.Sprintf("/api/v1/folders/%d", w.folderID("home", "docs")), "", w.stranger), 404, CodeFolderNotFound)
	w.expect(w.do("POST", "/api/v1/search", `{"q":"invoice","filters":{"sources":["home"]}}`, w.stranger), 422, CodeUnknownSource)
}

func (w *world) searchTotal(token, body string) float64 {
	w.t.Helper()
	r := w.do("POST", "/api/v1/search", body, token)
	w.expect(r, 200, "")
	return r.body["total"].(float64)
}

// The permissions other than browse: what each one opens.
func TestPermissionsOpenWhatTheyShould(t *testing.T) {
	w := buildWorld(t, false)
	ctx := context.Background()
	viewerID, _ := w.d.CreateUser(ctx, "viewer")
	readerID, _ := w.d.CreateUser(ctx, "reader")
	for u, role := range map[int]string{viewerID: "viewer", readerID: "reader"} {
		uid := u
		if _, err := w.d.AddGrant(ctx, db.NewGrant{UserID: &uid, SourceID: w.home, Perms: authz.Roles[role]}); err != nil {
			t.Fatal(err)
		}
	}
	viewer, reader := w.issue(viewerID, "admin", nil), w.issue(readerID, "admin", nil)
	docs := w.folderID("home", "docs/2024")

	// decide: a viewer and a reader read the classification but cannot change it.
	for name, tok := range map[string]string{"viewer": viewer, "reader": reader} {
		w.expect(w.do("GET", fmt.Sprintf("/api/v1/folders/%d/classification", docs), "", tok), 200, "")
		w.expect(w.do("POST", fmt.Sprintf("/api/v1/folders/%d/classification", docs), `{"kind":"project","theme":"x"}`, tok), 403, CodeForbidden)
		w.expect(w.do("POST", fmt.Sprintf("/api/v1/folders/%d/classification/validate", docs), ``, tok), 403, CodeForbidden)
		w.expect(w.do("POST", fmt.Sprintf("/api/v1/folders/%d/classification/prioritize", docs), `{}`, tok), 403, CodeForbidden)
		w.expect(w.do("PATCH", "/api/v1/taxonomy/categories/1", `{"status":"rejected"}`, tok), 403, CodeForbidden)
		w.expect(w.do("POST", "/api/v1/taxonomy/consolidate", ``, tok), 403, CodeForbidden)
		_ = name
	}
	// ...the curator can.
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/folders/%d/classification", docs), `{"kind":"project","theme":"Factures"}`, w.partner), 201, "")

	// content: a viewer neither searches inside files nor reads what was extracted from them.
	w.expect(w.do("POST", "/api/v1/search", `{"q":"invoice","mode":"content"}`, viewer), 403, CodeForbidden)
	if n := w.searchTotal(reader, `{"q":"invoice","mode":"content"}`); n != 2 { // the two blobs whose text says invoice
		t.Errorf("the reader's content search: %v", n)
	}
	if n := w.searchTotal(viewer, `{"q":"invoice"}`); n != 2 {
		t.Errorf("the viewer's filename search: %v", n)
	}
	vb := w.do("GET", "/api/v1/blobs/"+hexA, "", viewer)
	rb := w.do("GET", "/api/v1/blobs/"+hexA, "", reader)
	w.expect(vb, 200, "")
	if len(list(vb.body["content_blocks"])) != 0 || len(list(vb.body["metadata"])) != 0 {
		t.Errorf("a viewer reads extracted content: %s", vb.raw)
	}
	if len(list(rb.body["content_blocks"])) == 0 {
		t.Errorf("a reader does not: %s", rb.raw)
	}
}

// Content can be hidden while names stay visible.
func TestADenyOnContentKeepsNamesVisible(t *testing.T) {
	w := buildWorld(t, true)
	ctx := context.Background()
	if _, err := w.d.AddGrant(ctx, db.NewGrant{UserID: &w.partnerID, SourceID: w.home, Prefix: "docs/2024", Deny: true, Perms: []authz.Perm{authz.Content}}); err != nil {
		t.Fatal(err)
	}
	if n := w.searchTotal(w.partner, `{"q":"invoice","mode":"content"}`); n != 0 {
		t.Errorf("content of a folder denied for content: %v", n)
	}
	if n := w.searchTotal(w.partner, `{"q":"invoice"}`); n != 2 {
		t.Errorf("its name is still searchable: %v", n)
	}
	b := w.do("GET", "/api/v1/blobs/"+hexA, "", w.partner)
	w.expect(b, 200, "")
	if len(list(b.body["content_blocks"])) != 0 {
		t.Errorf("content summary: %s", b.raw)
	}
}

// A grant on a subtree shows that subtree as the whole tree: no parent, totals of its own.
func TestAPrefixGrantShowsASubtreeAsTheTree(t *testing.T) {
	w := buildWorld(t, true)
	ctx := context.Background()
	uid, _ := w.d.CreateUser(ctx, "accountant")
	if _, err := w.d.AddGrant(ctx, db.NewGrant{UserID: &uid, SourceID: w.home, Prefix: "docs", Perms: authz.Roles["reader"]}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.d.AddGrant(ctx, db.NewGrant{UserID: &uid, SourceID: w.home, Prefix: "docs/Confidentiel", Deny: true, Perms: authz.All}); err != nil {
		t.Fatal(err)
	}
	tok := w.issue(uid, "admin", nil)
	r := w.do("GET", "/api/v1/sources", "", tok)
	src := list(r.body["sources"])[0].(map[string]any)
	roots := list(src["roots"])
	if len(roots) != 1 || roots[0] != "docs" || src["path"] != nil || src["owner"] != "vincent" {
		t.Errorf("source: %v", src)
	}
	// The totals are those of docs, less the hole.
	var files, size int64
	if err := w.d.Pool.QueryRow(ctx, `SELECT count(*), coalesce(sum(b.size), 0) FROM file_paths fp JOIN blobs b ON b.id = fp.blob_id
		WHERE fp.source_id = $1 AND fp.deleted_at IS NULL AND fp.folder LIKE 'docs%' AND fp.folder NOT LIKE 'docs/Confidentiel%'`, w.home).Scan(&files, &size); err != nil {
		t.Fatal(err)
	}
	if src["file_count"] != float64(files) || src["total_size"] != float64(size) {
		t.Errorf("totals %v/%v, want %d/%d", src["file_count"], src["total_size"], files, size)
	}
	// The root of the source is not theirs; docs is, and it has no parent.
	w.expect(w.do("GET", "/api/v1/sources/home/folder", "", tok), 404, CodeFolderNotFound)
	d := w.do("GET", "/api/v1/sources/home/folder?path=docs", "", tok)
	w.expect(d, 200, "")
	if d.body["parent_id"] != nil {
		t.Errorf("the top of the tree has a parent: %v", d.body["parent_id"])
	}
	if d.body["file_count"] != float64(files) {
		t.Errorf("docs: %v", d.body["file_count"])
	}
	// Search and review stay inside.
	for _, q := range []string{`{"q":"IMG_2041"}`, `{"q":"notes"}`, `{"q":"divorce"}`} {
		if n := w.searchTotal(tok, q); n != 0 {
			t.Errorf("%s found %v outside the grant", q, n)
		}
	}
	rv := w.do("GET", "/api/v1/classification/review", "", tok)
	for _, f := range list(rv.body["folders"]) {
		if p := f.(map[string]any)["path"].(string); p != "docs" && !strings.HasPrefix(p, "docs/") || strings.HasPrefix(p, "docs/Confidentiel") {
			t.Errorf("review lists %s", p)
		}
	}
}

// A web token can only reduce what its user has; a disabled user's tokens stop working.
func TestNarrowedAndDisabledTokens(t *testing.T) {
	w := buildWorld(t, true)
	ctx := context.Background()
	// The owner's token, narrowed to docs/2024 with browse only.
	narrow := w.issue(w.userID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "docs/2024", Perms: []authz.Perm{authz.Browse}}})
	if r := w.do("GET", "/api/v1/sources/home/folder?path=docs/2024", "", narrow); r.status != 200 {
		t.Errorf("docs/2024: %d", r.status)
	}
	w.expect(w.do("GET", "/api/v1/sources/home/folder?path=Photos", "", narrow), 404, CodeFolderNotFound)
	w.expect(w.do("GET", "/api/v1/sources/home/folder?path=docs", "", narrow), 404, CodeFolderNotFound)
	if n := w.searchTotal(narrow, `{"q":"IMG_2041"}`); n != 0 {
		t.Errorf("the narrowed token finds %v outside its subtree", n)
	}
	w.expect(w.do("POST", "/api/v1/search", `{"q":"invoice","mode":"content"}`, narrow), 403, CodeForbidden)
	id := w.folderID("home", "docs/2024")
	w.expect(w.do("POST", fmt.Sprintf("/api/v1/folders/%d/classification", id), `{"kind":"project","theme":"x"}`, narrow), 403, CodeForbidden)
	// A narrowing outside what the user has gives nothing: the partner's token "narrowed" onto a hole.
	wide := w.issue(w.partnerID, "admin", []authz.Narrow{{SourceID: w.home, Prefix: "", Perms: authz.All}})
	w.expect(w.do("GET", "/api/v1/sources/home/folder?path=Perso", "", wide), 404, CodeFolderNotFound)
	if r := w.do("GET", "/api/v1/sources/home/folder?path=docs", "", wide); r.status != 200 {
		t.Errorf("the widest narrowing hides what the user has: %d", r.status)
	}
	// Disabling the user stops their tokens, at once (the verdict on a token is cached for a minute).
	if _, err := w.d.Pool.Exec(ctx, `UPDATE users SET disabled_at = now() WHERE id = $1`, w.partnerID); err != nil {
		t.Fatal(err)
	}
	*w.clock = w.clock.Add(webauth.CacheTTL + time.Second)
	w.expect(w.do("GET", "/api/v1/sources", "", w.partner), 401, CodeInvalidToken)
}

// Folders above a hole: the figures are exactly the visible ones, in every place they appear.
func TestFiguresAboveAHoleAreAdjusted(t *testing.T) {
	w := buildWorld(t, true)
	docs := w.do("GET", "/api/v1/sources/home/folder?path=docs", "", w.partner).body
	root := w.do("GET", "/api/v1/sources/home/folder", "", w.partner).body
	owner := w.get("/api/v1/sources/home/folder?path=docs").body
	if docs["file_count"] == owner["file_count"] || docs["total_size"] == owner["total_size"] {
		t.Fatalf("the owner and the partner see the same totals: the hole changes nothing?\n%v\n%v", docs, owner)
	}
	// docs holds 8 visible files (2024: invoice and extra, 2023, Factures EDF, Impôts, site: 3); Confidentiel holds 2 more.
	if docs["file_count"] != float64(8) || owner["file_count"] != float64(10) {
		t.Errorf("docs file counts: partner %v, owner %v", docs["file_count"], owner["file_count"])
	}
	// The newest and oldest dates of the source leave with the hidden files.
	ownerRoot := w.get("/api/v1/sources/home/folder").body
	if docs["max_mtime"] == owner["max_mtime"] || root["min_mtime"] == ownerRoot["min_mtime"] {
		t.Errorf("modification range: docs %v/%v root %v", docs["min_mtime"], docs["max_mtime"], root["min_mtime"])
	}
	if docs["max_mtime"] != "2024-05-01T10:00:00Z" {
		t.Errorf("docs max_mtime = %v", docs["max_mtime"])
	}
	// The MIME distribution adds up to the visible files.
	var sum float64
	for _, m := range list(docs["mime_types"]) {
		sum += m.(map[string]any)["count"].(float64)
	}
	if sum != 8 {
		t.Errorf("mime types add up to %v: %v", sum, docs["mime_types"])
	}
	// The count of sub-folders is the number of children listed.
	kids := w.do("GET", fmt.Sprintf("/api/v1/folders/%d/children", w.folderID("home", "docs")), "", w.partner)
	if int(docs["folder_count"].(float64)) != len(list(kids.body["folders"])) {
		t.Errorf("folder_count %v but %d children", docs["folder_count"], len(list(kids.body["folders"])))
	}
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
