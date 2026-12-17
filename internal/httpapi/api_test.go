package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
	"github.com/VincentChalnot/cafi/internal/webauth"
	"github.com/jackc/pgx/v5/pgconn"
)

const jwtSecret = "an-api-test-secret-of-at-least-32-bytes!!"

type env struct {
	t        *testing.T
	d        *db.DB
	ts       *httptest.Server
	verifier *webauth.Verifier
	token    string
	userID   int
	home     int // source ids
	nas      int
	clock    *time.Time
}

type file struct {
	folder, name, hash, mime string
	size, mtime              int64
}

func ts(s string) int64 {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t.Unix()
}

var homeFiles = []file{
	{"docs/2024", "invoice-acme-2024.pdf", "blobA", "application/pdf", 284719, ts("2024-03-11T14:22:31Z")},
	{"docs/2023", "invoice-acme-2023.pdf", "blobB", "application/pdf", 250000, ts("2023-03-12T10:00:00Z")},
	{"docs/Factures EDF", "facture-edf-2021-03.pdf", "blobC", "application/pdf", 90000, ts("2021-03-05T10:00:00Z")},
	{"docs/Impôts", "avis-imposition-2022.pdf", "blobF", "application/pdf", 120000, ts("2022-05-01T10:00:00Z")},
	{"Photos/2020/Corse", "IMG_2041.jpg", "blobD", "image/jpeg", 3000, ts("2020-08-10T10:00:00Z")},
	{"Downloads", "IMG_2041.jpg", "blobD", "image/jpeg", 3000, ts("2022-01-02T10:00:00Z")},
	{"code/myApp", "README.md", "blobE", "text/plain; charset=utf-8", 500, ts("2022-06-01T10:00:00Z")},
	{"", "notes.txt", "blobG", "text/plain; charset=utf-8", 40, ts("2019-01-01T00:00:00Z")},
}

func addFiles(t *testing.T, d *db.DB, sourceID int, files []file) {
	t.Helper()
	ctx := context.Background()
	for _, f := range files {
		blob, err := d.UpsertBlob(ctx, sourceID, f.hash, f.mime, f.size)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.UpsertFilePath(ctx, sourceID, f.folder, f.name, blob, f.mtime); err != nil {
			t.Fatal(err)
		}
	}
}

// newEnv starts the API on a fresh database holding user "vincent" with the
// sources "home" and "nas", their folders computed, and one admin token.
func newEnv(t *testing.T, cfg func(*Config)) *env {
	t.Helper()
	ctx := context.Background()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, err := d.CreateUser(ctx, "vincent")
	if err != nil {
		t.Fatal(err)
	}
	home, _ := d.CreateSource(ctx, uid, "home", 0, nil)
	nas, _ := d.CreateSource(ctx, uid, "nas", 2, nil)
	addFiles(t, d, home, homeFiles)
	addFiles(t, d, nas, []file{{"backup", "invoice-acme-2024.pdf", "blobA", "application/pdf", 284719, ts("2024-03-12T00:00:00Z")}})
	for _, s := range []int{home, nas} {
		if _, err := d.RebuildFolders(ctx, s); err != nil {
			t.Fatal(err)
		}
	}

	clock := time.Now().Truncate(time.Second)
	v, err := webauth.NewVerifier(d, jwtSecret)
	if err != nil {
		t.Fatal(err)
	}
	v.Now = func() time.Time { return clock }
	c := Config{
		DB: d, Verifier: v, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		CORSOrigins: []string{"https://cafi.example.org"}, Now: func() time.Time { return clock },
	}
	if cfg != nil {
		cfg(&c)
	}
	srv := httptest.NewServer(New(c).Handler())
	t.Cleanup(srv.Close)
	tok, _, err := webauth.Issue(ctx, d, jwtSecret, uid, "test", "admin", 24*time.Hour, clock)
	if err != nil {
		t.Fatal(err)
	}
	return &env{t: t, d: d, ts: srv, verifier: v, token: tok, userID: uid, home: home, nas: nas, clock: &clock}
}

type resp struct {
	status int
	header http.Header
	body   map[string]any
	raw    []byte
}

func (e *env) do(method, path, body, token string) resp {
	e.t.Helper()
	req, err := http.NewRequest(method, e.ts.URL+path, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	return e.send(req)
}

func (e *env) send(req *http.Request) resp {
	e.t.Helper()
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	r := resp{status: res.StatusCode, header: res.Header, raw: raw}
	if len(raw) > 0 && strings.HasPrefix(res.Header.Get("Content-Type"), "application/json") {
		if err := json.Unmarshal(raw, &r.body); err != nil {
			e.t.Fatalf("%s %s: invalid JSON %q: %v", req.Method, req.URL.Path, raw, err)
		}
	}
	return r
}

func (e *env) get(path string) resp        { e.t.Helper(); return e.do("GET", path, "", e.token) }
func (e *env) post(path, body string) resp { e.t.Helper(); return e.do("POST", path, body, e.token) }

func errCode(r resp) string {
	if m, ok := r.body["error"].(map[string]any); ok {
		s, _ := m["code"].(string)
		return s
	}
	return ""
}

func (e *env) expect(r resp, status int, code string) {
	e.t.Helper()
	if r.status != status || (code != "" && errCode(r) != code) {
		e.t.Fatalf("status %d code %q, want %d %q: %s", r.status, errCode(r), status, code, r.raw)
	}
}

func list(v any) []any { l, _ := v.([]any); return l }

func (r resp) results() []map[string]any {
	var out []map[string]any
	for _, x := range list(r.body["results"]) {
		out = append(out, x.(map[string]any))
	}
	return out
}

func (r resp) blakes() []string {
	var out []string
	for _, h := range r.results() {
		out = append(out, h["blake3"].(string))
	}
	return out
}

func TestUnauthenticatedEndpoints(t *testing.T) {
	e := newEnv(t, nil)
	for _, p := range []string{"/healthz", "/readyz"} {
		if r := e.do("GET", p, "", ""); r.status != 200 {
			t.Errorf("%s: %d", p, r.status)
		}
	}
}

func TestAuthentication(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()

	e.expect(e.do("GET", "/api/v1/session", "", ""), 401, CodeMissingToken)
	e.expect(e.do("GET", "/api/v1/session", "", "garbage"), 401, CodeInvalidToken)
	// A machine token is not a web token, on every endpoint.
	machine := "cafi_7_abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQ"
	for _, path := range []string{"/api/v1/session", "/api/v1/sources", "/api/v1/stats", "/api/v1/folders?q=a", "/api/v1/blobs/blobA", "/api/v1/sources/home/folder", "/api/v1/duplicates", "/api/v1/duplicates/clusters"} {
		r := e.do("GET", path, "", machine)
		e.expect(r, 401, CodeInvalidToken)
	}
	e.expect(e.do("POST", "/api/v1/search", `{}`, machine), 401, CodeInvalidToken)
	// The Authorization scheme must be Bearer.
	req, _ := http.NewRequest("GET", e.ts.URL+"/api/v1/session", nil)
	req.Header.Set("Authorization", "Basic "+e.token)
	e.expect(e.send(req), 401, CodeMissingToken)

	r := e.get("/api/v1/session")
	e.expect(r, 200, "")
	user := r.body["user"].(map[string]any)
	server := r.body["server"].(map[string]any)
	if user["username"] != "vincent" || r.body["scope"] != "admin" || r.body["expires_at"] == nil ||
		len(list(server["capabilities"])) == 0 || server["version"] == "" {
		t.Errorf("session: %s", r.raw)
	}

	// Revocation: effective once the verifier's cache expires, no restart.
	if err := e.d.RevokeWebToken(ctx, e.userID, "test"); err != nil {
		t.Fatal(err)
	}
	e.expect(e.get("/api/v1/session"), 200, "") // still cached
	*e.clock = e.clock.Add(webauth.CacheTTL + time.Second)
	e.expect(e.get("/api/v1/session"), 401, CodeInvalidToken)
}

func TestRequestStrictness(t *testing.T) {
	e := newEnv(t, nil)
	e.expect(e.get("/api/v1/sources?bogus=1"), 400, CodeBadRequest)
	e.expect(e.get("/api/v1/stats?x=y"), 400, CodeBadRequest)
	e.expect(e.get("/api/v1/nowhere"), 404, CodeNotFound)
	// Unknown route and wrong method come back as JSON, not text.
	r := e.do("DELETE", "/api/v1/sources", "", e.token)
	e.expect(r, 405, CodeMethodNotAllowed)
	if r.header.Get("Allow") == "" {
		t.Error("405 without an Allow header")
	}
	e.expect(e.post("/api/v1/search", `{"q": "x", "typo": 1}`), 400, CodeBadRequest)
	e.expect(e.post("/api/v1/search", `{"q": "x"} {"q": "y"}`), 400, CodeBadRequest)
	e.expect(e.post("/api/v1/search", `not json`), 400, CodeBadRequest)
	e.expect(e.post("/api/v1/search", `{"filters": {"surprise": true}}`), 400, CodeBadRequest)
	e.expect(e.do("POST", "/api/v1/search?x=1", `{}`, e.token), 400, CodeBadRequest)

	r = e.get("/api/v1/nowhere")
	body := r.body["error"].(map[string]any)
	if body["message"] == "" || !strings.HasPrefix(r.header.Get("Content-Type"), "application/json") {
		t.Errorf("error envelope: %s", r.raw)
	}
}

func TestPrivateHTTPDiagnostics(t *testing.T) {
	var logs bytes.Buffer
	e := newEnv(t, func(c *Config) {
		c.Logger = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		var now time.Time
		c.Now = func() time.Time {
			now = now.Add(time.Second) // every search crosses the slow threshold
			return now
		}
	})
	const secret = "private-sentinel"     // sent in the URL and the body: may be echoed to its sender, never logged
	const supplied = "caller-supplied-id" // a request ID from the caller is ignored everywhere
	seen := map[string]bool{}
	check := func(method, path, body string, status int, code string) {
		t.Helper()
		logs.Reset()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+e.token)
		req.Header.Set("X-Request-ID", supplied)
		rec := httptest.NewRecorder()
		e.ts.Config.Handler.ServeHTTP(rec, req)
		id := rec.Header().Get("X-Request-ID")
		if rec.Code != status || id == "" || seen[id] || !strings.Contains(logs.String(), id) {
			t.Fatalf("status=%d, request ID %q not unique or not logged: %s", rec.Code, id, logs.String())
		}
		seen[id] = true
		if code != "" {
			var out errorBody
			if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Error.Code != code || out.Error.RequestID != id {
				t.Fatalf("uncorrelated error: %s", rec.Body.String())
			}
		}
		if method == "POST" && !strings.Contains(logs.String(), "slow search") {
			t.Fatal("missing slow-search metrics")
		}
		for _, leak := range []string{secret, supplied, e.token, `"jti"`, "blob_content", "SQLSTATE"} {
			if strings.Contains(logs.String(), leak) {
				t.Errorf("%q in the logs of %s", leak, path)
			}
			if leak != secret && strings.Contains(rec.Body.String(), leak) {
				t.Errorf("%q in the answer of %s", leak, path)
			}
		}
	}
	check("GET", "/api/v1/blobs/"+secret, "", 404, CodeBlobNotFound)
	check("GET", "/api/v1/duplicates?unexpected=true", "", 400, CodeBadRequest)
	check("POST", "/api/v1/search", `{"q":"private-sentinel","filters":{"path_prefix":"private-sentinel"}}`, 200, "")
	if _, err := e.d.Pool.Exec(t.Context(), `ALTER TABLE blob_content RENAME TO missing_content`); err != nil {
		t.Fatal(err)
	}
	check("POST", "/api/v1/search", `{"filters":{"has_content":true}}`, 500, CodeInternal)
	// The cause is still diagnosable: the type chain and the SQLSTATE (undefined_table), not the SQL.
	if l := logs.String(); !strings.Contains(l, `"sqlstate":"42P01"`) || !strings.Contains(l, "pgconn.PgError") || !strings.Contains(l, `"level":"ERROR"`) {
		t.Errorf("the 500 is not logged with its redacted cause: %s", l)
	}
}

func TestInternalErrorCauseIsRedacted(t *testing.T) {
	const secret = "secret-sentinel"
	cause := fmt.Errorf("open /home/vincent/%s.pdf: %w", secret, errors.Join(context.DeadlineExceeded,
		&pgconn.PgError{Code: "23505", ConstraintName: "uq_paths", Message: `duplicate key value (` + secret + `)`}))
	serve := func(sensitive bool) (logs, body string) {
		var buf bytes.Buffer
		s := New(Config{Logger: slog.New(slog.NewJSONHandler(&buf, nil)), LogSensitive: sensitive})
		h := s.accessLog(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { writeAPIError(w, internalErr(cause)) }))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/x/"+secret, nil))
		id := rec.Header().Get("X-Request-ID")
		if rec.Code != 500 || !strings.Contains(buf.String(), id) || !strings.Contains(rec.Body.String(), id) {
			t.Fatalf("request ID missing: %s / %s", buf.String(), rec.Body.String())
		}
		return buf.String(), rec.Body.String()
	}
	logs, body := serve(false)
	for _, want := range []string{`"sqlstate":"23505"`, `"constraint":"uq_paths"`, `"deadline_exceeded":true`, "pgconn.PgError", `"level":"ERROR"`} {
		if !strings.Contains(logs, want) {
			t.Errorf("log lacks %s: %s", want, logs)
		}
	}
	if strings.Contains(logs+body, secret) || strings.Contains(logs, "/home/vincent") || strings.Contains(body, "sqlstate") {
		t.Errorf("a secret or path leaked: %s | %s", logs, body)
	}
	// Opt-in, dangerous: the full text is logged, still never sent to the caller.
	logs, body = serve(true)
	if !strings.Contains(logs, secret+".pdf") || strings.Contains(body, secret) {
		t.Errorf("CAFI_LOG_SENSITIVE: %s | %s", logs, body)
	}
}

func TestPanicDiagnosticsArePrivate(t *testing.T) {
	var logs bytes.Buffer
	s := New(Config{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	h := s.accessLog(s.recoverer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("private-sentinel")
	})))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/private-sentinel", nil))
	id := rec.Header().Get("X-Request-ID")
	if rec.Code != 500 || id == "" || !strings.Contains(rec.Body.String(), id) || !strings.Contains(logs.String(), id) ||
		strings.Contains(logs.String()+rec.Body.String(), "private-sentinel") {
		t.Fatalf("panic diagnostics: %s %s", logs.String(), rec.Body.String())
	}
}

func TestSourcesAndStats(t *testing.T) {
	e := newEnv(t, nil)
	r := e.get("/api/v1/sources")
	e.expect(r, 200, "")
	srcs := list(r.body["sources"])
	if len(srcs) != 2 {
		t.Fatalf("sources: %s", r.raw)
	}
	home, nas := srcs[0].(map[string]any), srcs[1].(map[string]any) // ordered by code: home, nas
	if home["code"] != "home" || home["strategy"] != "none" || home["file_count"] != float64(len(homeFiles)) ||
		home["online"] != false || home["folders_stale"] != false || home["folders_built_at"] == nil || home["path"] != nil {
		t.Errorf("home: %v", home)
	}
	if nas["code"] != "nas" || nas["strategy"] != "remote" || nas["file_count"] != float64(1) {
		t.Errorf("nas: %v", nas)
	}
	var sum float64
	for _, f := range homeFiles {
		sum += float64(f.size)
	}
	if home["total_size"] != sum {
		t.Errorf("home total_size %v, want %v", home["total_size"], sum)
	}

	r = e.get("/api/v1/stats")
	e.expect(r, 200, "")
	// 9 paths (8 + 1 on nas), 7 distinct blobs; blobA and blobD each exist at 2 paths.
	if r.body["paths"] != float64(9) || r.body["blobs"] != float64(7) {
		t.Errorf("stats: %s", r.raw)
	}
	if r.body["total_bytes"].(float64) <= r.body["dedup_bytes"].(float64) {
		t.Errorf("deduplicated bytes must be smaller than total bytes: %s", r.raw)
	}
	if r.body["index_queue"] == nil || r.body["extraction"] == nil {
		t.Errorf("stats: %s", r.raw)
	}

	// A sync session that changes the index makes the counters stale until the
	// folders are recomputed.
	if err := e.d.MarkIndexChanged(context.Background(), e.home); err != nil {
		t.Fatal(err)
	}
	r = e.get("/api/v1/sources")
	if list(r.body["sources"])[0].(map[string]any)["folders_stale"] != true {
		t.Errorf("stale flag not raised: %s", r.raw)
	}
}

func TestSearchFilename(t *testing.T) {
	e := newEnv(t, nil)
	search := func(body string) resp {
		t.Helper()
		r := e.post("/api/v1/search", body)
		e.expect(r, 200, "")
		return r
	}

	// Blob-centric: blobA lives at two paths (two sources) and is returned once.
	r := search(`{"q": "acme"}`)
	if got := r.blakes(); len(got) != 2 || r.body["total"] != float64(2) || r.body["mode_used"] != "filename" || r.body["fuzzy"] != false {
		t.Fatalf("acme: %s", r.raw)
	}
	var a map[string]any
	for _, h := range r.results() {
		if h["blake3"] == "blobA" {
			a = h
		}
	}
	if a == nil || a["path_count"] != float64(2) || len(list(a["paths"])) != 2 || a["score"].(float64) <= 0 ||
		list(a["matched_on"])[0] != "filename" {
		t.Fatalf("blobA hit: %v", a)
	}
	p0 := list(a["paths"])[0].(map[string]any)
	if p0["path"] != p0["folder"].(string)+"/"+p0["filename"].(string) || !strings.HasSuffix(p0["mtime"].(string), "Z") {
		t.Errorf("path shape: %v", p0)
	}

	// Terms are ANDed, and each may match the filename or the folder.
	for body, want := range map[string][]string{
		`{"q": "invoice 2024"}`:      {"blobA"},
		`{"q": "factures 2021"}`:     {"blobC"}, // folder + filename
		`{"q": "edf"}`:               {"blobC"},
		`{"q": "impots"}`:            {"blobF"}, // folder "Impôts", accent-insensitive
		`{"q": "app"}`:               {"blobE"}, // camelCase folder "myApp"
		`{"q": "IMG_2041"}`:          {"blobD"},
		`{"q": "invoice 2025"}`:      nil,
		`{"q": "   facture-EDF!! "}`: {"blobC"},
	} {
		if got := search(body).blakes(); strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("%s: %v, want %v", body, got, want)
		}
	}

	// Typos: an exact search that finds nothing is retried with one typo allowed.
	r = search(`{"q": "invoce"}`)
	if r.body["fuzzy"] != true || r.body["total"] != float64(2) {
		t.Errorf("fuzzy fallback: %s", r.raw)
	}

	// An empty q browses, newest first.
	r = search(`{"filters": {"sources": ["home"]}}`)
	got := r.blakes()
	want := []string{"blobA", "blobB", "blobE", "blobF", "blobD", "blobC", "blobG"}
	if strings.Join(got, ",") != strings.Join(want, ",") || r.body["mode_used"] != "browse" {
		t.Errorf("browse order: %v, want %v", got, want)
	}
}

func TestSearchFilters(t *testing.T) {
	e := newEnv(t, nil)
	if _, err := e.d.Pool.Exec(context.Background(),
		`INSERT INTO blob_content (blob_id, processor_code, block_index, content, char_count) SELECT id, 'text', 0, 'facture', 7 FROM blobs WHERE blake3 = 'blobC'`); err != nil {
		t.Fatal(err)
	}
	for body, want := range map[string]string{
		`{"filters": {"sources": ["nas"]}}`:                                   "blobA",
		`{"filters": {"mime_prefixes": ["image/"]}}`:                          "blobD",
		`{"filters": {"mime_prefixes": ["image/", "text/"]}}`:                 "blobD,blobE,blobG",
		`{"filters": {"path_prefix": "docs"}}`:                                "blobA,blobB,blobF,blobC",
		`{"filters": {"path_prefix": "/docs/2024/"}}`:                         "blobA",
		`{"filters": {"path_prefix": "doc"}}`:                                 "", // segments, not characters
		`{"filters": {"path_prefix": "docs", "sources": ["nas"]}}`:            "",
		`{"filters": {"size": {"min": 200000}}}`:                              "blobA,blobB",
		`{"filters": {"size": {"max": 600}}}`:                                 "blobE,blobG",
		`{"filters": {"mtime": {"from": "2024-01-01T00:00:00Z"}}}`:            "blobA",
		`{"filters": {"mtime": {"to": "2020-01-01T00:00:00Z"}}}`:              "blobG",
		`{"filters": {"has_content": true}}`:                                  "blobC",
		`{"q": "invoice", "filters": {"mime_prefixes": ["application/pdf"]}}`: "blobA,blobB",
		`{"q": "invoice", "filters": {"mime_prefixes": ["image/"]}}`:          "",
	} {
		r := e.post("/api/v1/search", body)
		e.expect(r, 200, "")
		got := r.blakes()
		sorted := func(s []string) string { c := append([]string{}, s...); sortStrings(c); return strings.Join(c, ",") }
		if sorted(got) != sorted(strings.FieldsFunc(want, func(r rune) bool { return r == ',' })) {
			t.Errorf("%s: %v, want %s", body, got, want)
		}
	}
	// has_content false: every blob but blobC.
	r := e.post("/api/v1/search", `{"filters": {"has_content": false}}`)
	if r.body["total"] != float64(6) {
		t.Errorf("has_content=false: %s", r.raw)
	}
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func TestSearchFacetsAndPaging(t *testing.T) {
	e := newEnv(t, nil)
	r := e.post("/api/v1/search", `{"facets": ["mime_type", "source", "mtime_year"], "limit": 3}`)
	e.expect(r, 200, "")
	facets := r.body["facets"].(map[string]any)
	count := func(facet, value string) float64 {
		for _, v := range list(facets[facet]) {
			m := v.(map[string]any)
			if m["value"] == value {
				return m["count"].(float64)
			}
		}
		return -1
	}
	if count("mime_type", "application/pdf") != 4 || count("mime_type", "image/jpeg") != 1 || count("mime_type", "text/plain; charset=utf-8") != 2 {
		t.Errorf("mime_type facet: %v", facets["mime_type"])
	}
	if count("source", "home")+count("source", "nas") != 7 {
		t.Errorf("source facet: %v", facets["source"])
	}
	if count("mtime_year", "2024") < 1 || count("mtime_year", "2019") != 1 {
		t.Errorf("mtime_year facet: %v", facets["mtime_year"])
	}
	if r.body["facets_approximate"] != false || len(r.results()) != 3 || r.body["total"] != float64(7) {
		t.Errorf("paging: total %v, %d results", r.body["total"], len(r.results()))
	}
	// Requested facets always appear, even when empty.
	r = e.post("/api/v1/search", `{"q": "nothingmatchesthis", "facets": ["source"]}`)
	if len(list(r.body["facets"].(map[string]any)["source"])) != 0 || r.body["total"] != float64(0) {
		t.Errorf("empty search: %s", r.raw)
	}

	// Pages do not overlap and cover everything.
	seen := map[string]bool{}
	for off := 0; off < 7; off += 3 {
		page := e.post("/api/v1/search", `{"limit": 3, "offset": `+itoa(off)+`}`)
		for _, b := range page.blakes() {
			if seen[b] {
				t.Errorf("blob %s on two pages", b)
			}
			seen[b] = true
		}
	}
	if len(seen) != 7 {
		t.Errorf("pages covered %d blobs, want 7", len(seen))
	}
}

func itoa(n int) string { b, _ := json.Marshal(n); return string(b) }

func TestSearchValidation(t *testing.T) {
	e := newEnv(t, nil)
	for _, mode := range []string{"semantic", "hybrid"} {
		r := e.post("/api/v1/search", `{"q": "x", "mode": "`+mode+`"}`)
		e.expect(r, 422, CodeModeUnavailable)
		d := r.body["error"].(map[string]any)["details"].(map[string]any)
		if d["mode"] != mode || len(list(d["available"])) == 0 {
			t.Errorf("details: %v", d)
		}
	}
	for body, code := range map[string]string{
		`{"mode": "telepathy"}`:                         CodeInvalidQuery,
		`{"limit": 0}`:                                  CodeInvalidQuery,
		`{"limit": 201}`:                                CodeInvalidQuery,
		`{"offset": -1}`:                                CodeInvalidQuery,
		`{"offset": 10001}`:                             CodeWindowExceeded,
		`{"facets": ["colour"]}`:                        CodeInvalidQuery,
		`{"q": "!!! ???"}`:                              CodeInvalidQuery,
		`{"filters": {"sources": ["nowhere"]}}`:         CodeUnknownSource,
		`{"filters": {"mtime": {"from": "yesterday"}}}`: CodeInvalidQuery,
		`{"filters": {"size": {"min": -5}}}`:            CodeInvalidQuery,
		`{"filters": {"path_prefix": "a/../b"}}`:        CodeInvalidQuery,
		`{"filters": {"mime_prefixes": [""]}}`:          CodeInvalidQuery,
	} {
		e.expect(e.post("/api/v1/search", body), 422, code)
	}
	// The boundaries themselves are fine.
	e.expect(e.post("/api/v1/search", `{"limit": 200, "offset": 10000}`), 200, "")
	e.expect(e.post("/api/v1/search", `{"mode": "filename", "q": "acme"}`), 200, "")
}

func TestBlobDetail(t *testing.T) {
	e := newEnv(t, nil)
	r := e.get("/api/v1/blobs/blobA")
	e.expect(r, 200, "")
	av := r.body["availability"].(map[string]any)
	if r.body["blake3"] != "blobA" || r.body["size"] != float64(284719) || len(list(r.body["paths"])) != 2 ||
		len(list(av["holding_sources"])) != 2 || len(list(av["online_sources"])) != 0 || len(list(av["local_sources"])) != 0 ||
		r.body["index_status"] != nil || r.body["first_seen_at"] == nil {
		t.Errorf("blob: %s", r.raw)
	}
	e.expect(e.get("/api/v1/blobs/nope"), 404, CodeBlobNotFound)

	// What the processors extracted: blocks with their page, typed metadata.
	n := 2.5
	if err := e.d.StoreResult(context.Background(), blobID(t, e, "blobA"), db.ProcessorResult{Code: "pdftext", ConfigHash: "h", Status: "ok",
		Blocks:   []db.Block{{Index: 0, Kind: "page", Label: "page 1", Text: "Facture EDF"}, {Index: 6, Kind: "page", Label: "page 7", Text: "Total à payer"}},
		Metadata: []db.MetaValue{{Key: "pdf.pages", Value: "2.5", Num: &n}}}); err != nil {
		t.Fatal(err)
	}
	r = e.get("/api/v1/blobs/blobA")
	e.expect(r, 200, "")
	blocks := list(r.body["content_blocks"])
	if len(blocks) != 2 {
		t.Fatalf("blocks: %s", r.raw)
	}
	b7 := blocks[1].(map[string]any)
	if b7["code"] != "pdftext" || b7["index"] != float64(6) || b7["kind"] != "page" || b7["label"] != "page 7" || b7["length"] != float64(13) {
		t.Errorf("block: %v", b7)
	}
	if m := list(r.body["metadata"]); len(m) != 1 || m[0].(map[string]any)["code"] != "pdf.pages" || m[0].(map[string]any)["processor"] != "pdftext" {
		t.Errorf("metadata: %s", r.raw)
	}

	// Another user's blobs are invisible.
	ctx := context.Background()
	other, _ := e.d.CreateUser(ctx, "other")
	src, _ := e.d.CreateSource(ctx, other, "theirs", 0, nil)
	addFiles(t, e.d, src, []file{{"", "secret.txt", "blobSecret", "text/plain", 1, 1}})
	e.expect(e.get("/api/v1/blobs/blobSecret"), 404, CodeBlobNotFound)
	if r := e.post("/api/v1/search", `{"q": "secret"}`); r.body["total"] != float64(0) {
		t.Errorf("search leaked another user's file: %s", r.raw)
	}
	e.expect(e.post("/api/v1/search", `{"filters": {"sources": ["theirs"]}}`), 422, CodeUnknownSource)
}

func TestRateLimit(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.RateLimit, c.RateBurst = 1, 3 })
	for i := 0; i < 3; i++ {
		e.expect(e.get("/api/v1/session"), 200, "")
	}
	r := e.get("/api/v1/session")
	e.expect(r, 429, CodeRateLimited)
	if r.header.Get("Retry-After") != "1" {
		t.Errorf("Retry-After = %q", r.header.Get("Retry-After"))
	}
	// Unauthenticated probes are not rate limited, and do not spend the budget.
	e.expect(e.do("GET", "/healthz", "", ""), 200, "")
	*e.clock = e.clock.Add(1100 * time.Millisecond)
	e.expect(e.get("/api/v1/session"), 200, "")
}

func TestCORS(t *testing.T) {
	e := newEnv(t, nil)
	preflight := func(origin string) resp {
		req, _ := http.NewRequest("OPTIONS", e.ts.URL+"/api/v1/search", nil)
		req.Header.Set("Origin", origin)
		req.Header.Set("Access-Control-Request-Method", "POST")
		req.Header.Set("Access-Control-Request-Headers", "authorization, content-type")
		return e.send(req)
	}
	r := preflight("https://cafi.example.org")
	if r.status != 204 || r.header.Get("Access-Control-Allow-Origin") != "https://cafi.example.org" ||
		!strings.Contains(r.header.Get("Access-Control-Allow-Headers"), "Authorization") || r.header.Get("Access-Control-Max-Age") != "86400" {
		t.Errorf("allowed preflight: %d %v", r.status, r.header)
	}
	if r := preflight("https://evil.example.com"); r.status != 204 || r.header.Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("foreign preflight: %d %v", r.status, r.header)
	}
	req, _ := http.NewRequest("GET", e.ts.URL+"/api/v1/session", nil)
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("Origin", "https://cafi.example.org")
	if r := e.send(req); r.header.Get("Access-Control-Allow-Origin") != "https://cafi.example.org" || r.header.Get("Vary") != "Origin" {
		t.Errorf("actual request headers: %v", r.header)
	}
	req.Header.Set("Origin", "https://evil.example.com")
	if r := e.send(req); r.header.Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("foreign origin allowed: %v", r.header)
	}
}

func blobID(t *testing.T, e *env, blake3 string) int {
	t.Helper()
	var id int
	if err := e.d.Pool.QueryRow(context.Background(), `SELECT id FROM blobs WHERE blake3 = $1`, blake3).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}
