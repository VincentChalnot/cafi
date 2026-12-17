package httpapi

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/previews"
)

// Error codes of the previews route (spec 10 §G.2).
const (
	CodePreviewForbidden   = "preview_forbidden"   // 403
	CodePreviewUnavailable = "preview_unavailable" // 404
	CodePreviewTooLarge    = "preview_too_large"   // 413
	CodePreviewFailed      = "preview_failed"      // 422
)

// previewRoute serves GET /api/v1/blobs/{blake3}/preview. A browser cannot send an Authorization header on an <img>,
// so besides the usual credentials the route accepts the signed URLs the cards carry: the signature replaces the
// bearer, never the check of the user's rights, which runs on every request.
func (s *Server) previewRoute() route {
	return route{pattern: "GET /api/v1/blobs/{blake3}/preview", plain: func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Header.Get("Authorization") == "" && q.Get("sig") != "" {
			s.signedPreview(w, r)
			return
		}
		s.authenticated(func(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
			if e := s.previewLimit(w, "user:"+strconv.Itoa(p.UserID)); e != nil {
				return e
			}
			return s.servePreview(w, r, p.Access, p.UserID, p, false)
		})(w, r)
	}}
}

func (s *Server) previewLimit(w http.ResponseWriter, key string) *apiError {
	if ok, wait := s.previewLimiter.allow(key); !ok {
		w.Header().Set("Retry-After", strconv.Itoa(int((wait+time.Second-1)/time.Second)))
		return errf(http.StatusTooManyRequests, CodeRateLimited, "too many previews: slow down")
	}
	return nil
}

func (s *Server) signedPreview(w http.ResponseWriter, r *http.Request) {
	fail := func(e *apiError) { writeAPIError(w, e) }
	if s.cfg.Previews == nil {
		fail(errf(http.StatusNotFound, CodePreviewUnavailable, "previews are not enabled").with("reason", "disabled"))
		return
	}
	q := newQuery(r, "kind", "u", "exp", "sig")
	if q.err != nil {
		fail(q.err)
		return
	}
	kind, ok := previews.ParseKind(q.str("kind"))
	user, err1 := strconv.Atoi(q.str("u"))
	exp, err2 := strconv.ParseInt(q.str("exp"), 10, 64)
	if !ok || err1 != nil || err2 != nil || !s.cfg.Previews.VerifySigned(r.PathValue("blake3"), kind, user, exp, q.str("sig")) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="cafi", error="invalid_token"`)
		fail(errf(http.StatusUnauthorized, CodeInvalidToken, "the preview link is invalid or has expired"))
		return
	}
	// The link names a user; whether that user may still see the file is decided now.
	u, err := s.cfg.DB.GetUser(r.Context(), user)
	if err != nil || u.DisabledAt != nil {
		fail(errf(http.StatusForbidden, CodePreviewForbidden, "preview not allowed"))
		return
	}
	sc, err := s.cfg.DB.LoadScope(r.Context(), user, nil, true)
	if err != nil {
		fail(internalErr(err))
		return
	}
	if e := s.previewLimit(w, "user:"+strconv.Itoa(user)); e != nil {
		fail(e)
		return
	}
	if e := s.servePreview(w, r, sc, user, nil, true); e != nil {
		fail(e)
	}
}

func (s *Server) servePreview(w http.ResponseWriter, r *http.Request, sc authz.Scope, userID int, p *authn.Principal, signed bool) *apiError {
	if s.cfg.Previews == nil {
		return errf(http.StatusNotFound, CodePreviewUnavailable, "previews are not enabled").with("reason", "disabled")
	}
	var q *query
	if signed {
		q = newQuery(r, "kind", "u", "exp", "sig")
	} else {
		q = newQuery(r, "kind")
	}
	if q.err != nil {
		return q.err
	}
	kind, ok := previews.ParseKind(q.str("kind"))
	if !ok {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "kind must be thumb, page, poster or preview").with("parameter", "kind")
	}
	b3 := r.PathValue("blake3")
	img, err := s.cfg.Previews.Serve(r.Context(), sc, userID, b3, kind)
	if err != nil {
		var un *previews.UnavailableError
		var failed *previews.FailedError
		switch {
		case errors.Is(err, previews.ErrForbidden):
			s.audit(r, p, "preview_denied", 0, "", map[string]any{"blob": prefix(b3)})
			return errf(http.StatusForbidden, CodePreviewForbidden, "preview not allowed")
		case errors.As(err, &un):
			if un.Reason == "pending" {
				w.Header().Set("Retry-After", "300")
			}
			return errf(http.StatusNotFound, CodePreviewUnavailable, "no preview can be made of this file").with("reason", un.Reason)
		case errors.Is(err, previews.ErrTooLarge):
			return errf(http.StatusRequestEntityTooLarge, CodePreviewTooLarge, "the file is over the preview limits")
		case errors.As(err, &failed):
			w.Header().Set("Retry-After", strconv.Itoa(int(failed.RetryAfter.Seconds())+1))
			return errf(http.StatusUnprocessableEntity, CodePreviewFailed, "the preview could not be made").with("retry_after", int(failed.RetryAfter.Seconds())+1)
		}
		return internalErr(err)
	}
	s.log.Debug("preview served", "blob", prefix(b3), "kind", kind, "bytes", len(img.Data))
	h := w.Header()
	h.Set("Content-Type", img.ContentType)
	h.Set("ETag", img.ETag)
	h.Set("Cache-Control", "private, max-age=31536000, immutable")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Security-Policy", "sandbox; default-src 'none'")
	h.Set("Content-Disposition", "inline")
	if r.Header.Get("If-None-Match") == img.ETag {
		w.WriteHeader(http.StatusNotModified)
		return nil
	}
	_, _ = w.Write(img.Data)
	return nil
}

// prefix is what identifies a blob in a log or an audit row: the start of its hash, never a path or a name.
func prefix(b3 string) string {
	if len(b3) > 12 {
		return b3[:12]
	}
	return b3
}
