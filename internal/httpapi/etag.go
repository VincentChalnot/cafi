package httpapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
)

// writeJSONRevalidated answers 200 with v, tagged with an ETag of the exact body, and `Cache-Control: private,
// no-cache` (a client may keep the body but must ask again); a request whose If-None-Match names that tag gets
// 304 and no body. The tag is a digest of what this caller is shown, so two callers never share one unless their
// answers are the same bytes, and nothing about the data behind it is revealed by the tag.
func writeJSONRevalidated(w http.ResponseWriter, r *http.Request, v any) *apiError {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(v); err != nil {
		return internalErr(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	tag := `"` + hex.EncodeToString(sum[:16]) + `"`
	h := w.Header()
	h.Set("ETag", tag)
	h.Set("Cache-Control", "private, no-cache")
	if matchesETag(r.Header.Values("If-None-Match"), tag) {
		w.WriteHeader(http.StatusNotModified)
		return nil
	}
	h.Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
	return nil
}

// matchesETag implements the weak comparison of If-None-Match (RFC 9110 §13.1.2): `*`, or any listed tag equal to
// tag once a `W/` prefix is dropped.
func matchesETag(header []string, tag string) bool {
	for _, line := range header {
		for _, t := range strings.Split(line, ",") {
			t = strings.TrimSpace(t)
			if t == "*" || strings.TrimPrefix(t, "W/") == tag {
				return true
			}
		}
	}
	return false
}
