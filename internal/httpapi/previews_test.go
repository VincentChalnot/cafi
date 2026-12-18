package httpapi

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zeebo/blake3"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/previews"
	"github.com/VincentChalnot/cafi/internal/processors"
)

type previewEnv struct {
	*env
	root  string
	clock *time.Time
	logs  *bytes.Buffer
}

func newPreviewEnv(t *testing.T) *previewEnv {
	t.Helper()
	pe := &previewEnv{root: t.TempDir(), logs: &bytes.Buffer{}}
	now := time.Now()
	pe.clock = &now
	pe.env = newEnv(t, func(c *Config) {
		c.Logger = slog.New(slog.NewTextHandler(pe.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		pc, err := processors.Parse(nil, "test")
		if err != nil {
			t.Fatal(err)
		}
		svc, err := previews.New(c.DB.Pool, previews.Config{CacheDir: t.TempDir(), Key: []byte("0123456789abcdef0123456789abcdef"), Now: func() time.Time { return *pe.clock },
			Runner: &processors.Runner{Config: pc, WorkDir: t.TempDir()}, MaxInput: 100_000, RequestPull: c.DB.EnqueuePreview})
		if err != nil {
			t.Fatal(err)
		}
		c.Previews = svc
		c.RateLimit, c.RateBurst = 1e6, 1_000_000
	})
	if _, err := pe.d.Pool.Exec(context.Background(), `UPDATE sources SET path = $1 WHERE id = $2`, pe.root, pe.home); err != nil {
		t.Fatal(err)
	}
	return pe
}

func (pe *previewEnv) picture(folder, name string, w, h int) string {
	pe.t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.Set(x, y, color.RGBA{uint8(x), uint8(y), 99, 255})
		}
	}
	var b bytes.Buffer
	if err := jpeg.Encode(&b, img, nil); err != nil {
		pe.t.Fatal(err)
	}
	return pe.write(folder, name, b.Bytes(), "image/jpeg")
}

func (pe *previewEnv) write(folder, name string, data []byte, mime string) string {
	pe.t.Helper()
	dir := filepath.Join(pe.root, folder)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		pe.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
		pe.t.Fatal(err)
	}
	h := blake3.Sum256(data)
	b3 := fmt.Sprintf("%x", h[:])
	id, err := pe.d.UpsertBlob(context.Background(), pe.home, b3, mime, int64(len(data)))
	if err != nil {
		pe.t.Fatal(err)
	}
	if err := pe.d.UpsertFilePath(context.Background(), pe.home, folder, name, id, 1700000000); err != nil {
		pe.t.Fatal(err)
	}
	if _, err := pe.d.RebuildFolders(context.Background(), pe.home); err != nil {
		pe.t.Fatal(err)
	}
	return b3
}

func (pe *previewEnv) raw(method, path, token string, hdr map[string]string) resp {
	pe.t.Helper()
	req, err := http.NewRequest(method, pe.ts.URL+path, nil)
	if err != nil {
		pe.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	return pe.send(req)
}

func TestPreviewRoute(t *testing.T) {
	pe := newPreviewEnv(t)
	b3 := pe.picture("Docs", "secret-name-IMG_0001.jpg", 600, 400)
	if caps := list(pe.get("/api/v1/session").body["server"].(map[string]any)["capabilities"]); !containsAny(caps, "previews") {
		t.Fatalf("capabilities: %v", caps)
	}
	url := "/api/v1/blobs/" + b3 + "/preview?kind=thumb"
	r := pe.raw("GET", url, pe.token, nil)
	if r.status != 200 || r.header.Get("Content-Type") != "image/jpeg" || r.header.Get("X-Content-Type-Options") != "nosniff" ||
		r.header.Get("Content-Security-Policy") != "sandbox; default-src 'none'" || r.header.Get("Content-Disposition") != "inline" ||
		!strings.Contains(r.header.Get("Cache-Control"), "immutable") || r.header.Get("ETag") == "" {
		t.Fatalf("%d %v", r.status, r.header)
	}
	if cfg, _, err := image.DecodeConfig(bytes.NewReader(r.raw)); err != nil || cfg.Width != 256 {
		t.Fatalf("%v %v", cfg, err)
	}
	// Revalidation by ETag.
	if r2 := pe.raw("GET", url, pe.token, map[string]string{"If-None-Match": r.header.Get("ETag")}); r2.status != 304 {
		t.Fatalf("%d", r2.status)
	}
	// A reading token is enough: a preview changes nothing.
	if r3 := pe.raw("GET", url, pe.readToken(), nil); r3.status != 200 {
		t.Fatalf("%d", r3.status)
	}
	// Errors.
	pe.expect(pe.get("/api/v1/blobs/"+strings.Repeat("0", 64)+"/preview?kind=thumb"), 403, CodePreviewForbidden)
	pe.expect(pe.get("/api/v1/blobs/notahash/preview?kind=thumb"), 403, CodePreviewForbidden)
	pe.expect(pe.get("/api/v1/blobs/"+b3+"/preview?kind=banana"), 422, CodeInvalidQuery)
	pe.expect(pe.get("/api/v1/blobs/"+b3+"/preview"), 422, CodeInvalidQuery)
	pe.expect(pe.get("/api/v1/blobs/"+b3+"/preview?kind=thumb&colour=red"), 400, CodeBadRequest)
	un := pe.get("/api/v1/blobs/" + b3 + "/preview?kind=page")
	pe.expect(un, 404, CodePreviewUnavailable)
	if un.body["error"].(map[string]any)["details"].(map[string]any)["reason"] != "unsupported" {
		t.Fatalf("%s", un.raw)
	}
	big := pe.write("Docs", "big.jpg", append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, make([]byte, 200_000)...), "image/jpeg")
	pe.expect(pe.get("/api/v1/blobs/"+big+"/preview?kind=thumb"), 413, CodePreviewTooLarge)
	bad := pe.write("Docs", "bad.jpg", append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte{3}, 300)...), "image/jpeg")
	f := pe.get("/api/v1/blobs/" + bad + "/preview?kind=thumb")
	pe.expect(f, 422, CodePreviewFailed)
	if rr := pe.raw("GET", "/api/v1/blobs/"+bad+"/preview?kind=thumb", pe.token, nil); rr.header.Get("Retry-After") == "" {
		t.Errorf("a failure says when to retry")
	}
	pe.expect(pe.do("GET", url, "", ""), 401, CodeMissingToken)

	// Nothing about content, names or paths is logged: the blob's hash prefix at most.
	logs := pe.logs.String()
	for _, leak := range []string{"secret-name", "IMG_0001", "Docs/", pe.root} {
		if strings.Contains(logs, leak) {
			t.Errorf("the log mentions %q", leak)
		}
	}
	if !strings.Contains(logs, "preview served") || !strings.Contains(logs, b3[:12]) {
		t.Errorf("a serve is not logged by blob prefix:\n%s", logs)
	}
}

func TestSignedPreviewLinksCarryTheirOwnAuthority(t *testing.T) {
	pe := newPreviewEnv(t)
	b3 := pe.picture("Docs", "a.jpg", 400, 300)
	pe.decide("Docs", db.KindBlock, "Divers", 0.5, "h")
	card := pe.get(fmt.Sprintf("/api/v1/triage/cards/%d", pe.folderID("home", "Docs")))
	pe.expect(card, 200, "")
	previewsOf := list(card.body["previews"])
	if len(previewsOf) != 1 {
		t.Fatalf("%s", card.raw)
	}
	url := previewsOf[0].(map[string]any)["preview_url"].(string)
	if !strings.HasPrefix(url, "/api/v1/blobs/"+b3+"/preview?kind=thumb&u=") {
		t.Fatalf("%s", url)
	}
	// No credential at all: the link is the credential.
	r := pe.raw("GET", url, "", nil)
	if r.status != 200 || r.header.Get("Content-Type") != "image/jpeg" {
		t.Fatalf("%d %s", r.status, r.raw)
	}
	// Bound to its user and its blob, signed, short-lived.
	swapped := strings.Replace(url, "u=1&", "u=2&", 1)
	pe.expect(pe.raw2("GET", swapped), 401, CodeInvalidToken)
	pe.expect(pe.raw2("GET", url[:len(url)-3]+"000"), 401, CodeInvalidToken)
	pe.expect(pe.raw2("GET", strings.Replace(url, b3[:6], strings.Repeat("0", 6), 1)), 401, CodeInvalidToken)
	pe.expect(pe.raw2("GET", url+"&extra=1"), 400, CodeBadRequest)
	// The rights are checked when it is used, not when it was handed out.
	if _, err := pe.d.Pool.Exec(context.Background(), `UPDATE users SET disabled_at = now() WHERE id = $1`, pe.userID); err != nil {
		t.Fatal(err)
	}
	pe.expect(pe.raw2("GET", url), 403, CodePreviewForbidden)
	if _, err := pe.d.Pool.Exec(context.Background(), `UPDATE users SET disabled_at = NULL WHERE id = $1`, pe.userID); err != nil {
		t.Fatal(err)
	}
	if r := pe.raw2("GET", url); r.status != 200 {
		t.Fatalf("%d", r.status)
	}
	*pe.clock = pe.clock.Add(6 * time.Minute)
	pe.expect(pe.raw2("GET", url), 401, CodeInvalidToken)
}

func (pe *previewEnv) raw2(method, path string) resp { return pe.raw(method, path, "", nil) }

func TestPreviewsOffByDefault(t *testing.T) {
	e := newEnv(t, nil)
	if caps := list(e.get("/api/v1/session").body["server"].(map[string]any)["capabilities"]); containsAny(caps, "previews") {
		t.Fatalf("%v", caps)
	}
	r := e.get("/api/v1/blobs/" + strings.Repeat("0", 64) + "/preview?kind=thumb")
	e.expect(r, 404, CodePreviewUnavailable)
	if r.body["error"].(map[string]any)["details"].(map[string]any)["reason"] != "disabled" {
		t.Fatalf("%s", r.raw)
	}
}

func TestPreviewsArePerUserRateLimited(t *testing.T) {
	pe := newPreviewEnv(t)
	b3 := pe.picture("Docs", "a.jpg", 100, 100)
	url := "/api/v1/blobs/" + b3 + "/preview?kind=thumb"
	pe.expect(pe.get(url), 200, "")
	limited := 0
	for i := 0; i < 140; i++ {
		if pe.get(url).status == 429 {
			limited++
		}
	}
	if limited == 0 {
		t.Fatal("no limit on previews")
	}
}

func TestAPreviewOfAFileOfARemoteSourceIsAskedForAndAnswersPending(t *testing.T) {
	pe := newPreviewEnv(t)
	ctx := context.Background()
	data := []byte("\xFF\xD8\xFF\xE0 a picture the server has never seen the bytes of")
	h := blake3.Sum256(data)
	b3 := fmt.Sprintf("%x", h[:])
	id, err := pe.d.UpsertBlob(ctx, pe.nas, b3, "image/jpeg", int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if err := pe.d.UpsertFilePath(ctx, pe.nas, "Docs", "remote.jpg", id, 1700000000); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ { // asking twice is asking once
		r := pe.raw("GET", "/api/v1/blobs/"+b3+"/preview?kind=thumb", pe.token, nil)
		pe.expect(r, 404, CodePreviewUnavailable)
		if r.header.Get("Retry-After") != "300" || r.body["error"].(map[string]any)["details"].(map[string]any)["reason"] != "pending" {
			t.Fatalf("%v %s", r.header, r.raw)
		}
	}
	if n := pe.count(fmt.Sprintf(`SELECT count(*) FROM index_queue WHERE blob_id = %d AND status = 'pending' AND preview_only`, id)); n != 1 {
		t.Fatalf("%d queue rows", n)
	}
}
