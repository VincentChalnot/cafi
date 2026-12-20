package httpapi

import (
	"net/http"
	"strings"
	"testing"
)

func (e *env) revalidate(path, token, inm string) resp {
	e.t.Helper()
	req, err := http.NewRequest("GET", e.ts.URL+path, nil)
	if err != nil {
		e.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if inm != "" {
		req.Header.Set("If-None-Match", inm)
	}
	return e.send(req)
}

// The dashboard and the source list can be polled cheaply: they carry an ETag of what the caller is shown, and a
// request that names it gets 304 until the answer changes. The tag is never shared by two answers that differ.
func TestDashboardAndSourcesRevalidateByETag(t *testing.T) {
	w := buildWorld(t, true)
	for _, path := range []string{"/api/v1/dashboard", "/api/v1/sources"} {
		first := w.revalidate(path, w.token, "")
		if first.status != 200 {
			t.Fatalf("%s: %d %s", path, first.status, first.raw)
		}
		tag := first.header.Get("ETag")
		if !strings.HasPrefix(tag, `"`) || first.header.Get("Cache-Control") != "private, no-cache" {
			t.Fatalf("%s headers: %v", path, first.header)
		}
		if second := w.revalidate(path, w.token, ""); second.header.Get("ETag") != tag {
			t.Errorf("%s: the same answer got another tag", path)
		}
		for _, inm := range []string{tag, "W/" + tag, `"other", ` + tag, "*"} {
			r := w.revalidate(path, w.token, inm)
			if r.status != 304 || len(r.raw) != 0 || r.header.Get("ETag") != tag {
				t.Errorf("%s with If-None-Match %s: %d %q", path, inm, r.status, r.raw)
			}
		}
		if r := w.revalidate(path, w.token, `"stale"`); r.status != 200 || len(r.raw) == 0 {
			t.Errorf("%s with a stale tag: %d", path, r.status)
		}
		// Somebody else's tag never opens a 304: their answer is not this caller's.
		other := w.revalidate(path, w.partner, tag)
		if other.status != 200 || other.header.Get("ETag") == tag {
			t.Errorf("%s: the partner got %d with the owner's tag (%s)", path, other.status, other.header.Get("ETag"))
		}
		// Credentials still come first.
		if r := w.revalidate(path, "", tag); r.status != 401 {
			t.Errorf("%s without credentials: %d", path, r.status)
		}
	}

	// The tag follows the data: a new file changes the dashboard's and the sources'.
	dash := w.revalidate("/api/v1/dashboard", w.token, "").header.Get("ETag")
	src := w.revalidate("/api/v1/sources", w.token, "").header.Get("ETag")
	if _, err := w.d.Pool.Exec(t.Context(), `UPDATE sources SET last_seen_at = now() + interval '1 hour' WHERE id = $1`, w.home); err != nil {
		t.Fatal(err)
	}
	if r := w.revalidate("/api/v1/sources", w.token, src); r.status != 200 || r.header.Get("ETag") == src {
		t.Errorf("sources after a change: %d", r.status)
	}
	if _, err := w.d.Pool.Exec(t.Context(), `INSERT INTO index_queue (blob_id, status) SELECT id, 'failed' FROM blobs WHERE blake3 = 'blobA'`); err != nil {
		t.Fatal(err)
	}
	if r := w.revalidate("/api/v1/dashboard", w.token, dash); r.status != 200 || r.header.Get("ETag") == dash {
		t.Errorf("dashboard after a change: %d", r.status)
	}
}
