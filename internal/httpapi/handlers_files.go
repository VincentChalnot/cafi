package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/download"
	"github.com/VincentChalnot/cafi/internal/paths"
	"github.com/VincentChalnot/cafi/internal/previews"
)

// Files addressed by their version id (docs/spaces.md): availability, the
// original, and previews, for the caller's own files and for the files of spaces
// shared with them as content. The id is an address: each request resolves it
// again under the caller's rights, so access never rests on the id, on the hash
// or on an earlier answer.

const (
	CodeSourceOffline    = "source_offline"    // 503 the machine holding the original is not reachable
	CodeOriginalChanged  = "original_changed"  // 409 the original no longer is what was indexed
	CodeDownloadBusy     = "download_busy"     // 429 the transfer capacity is used up
	CodeDownloadTimeout  = "download_timeout"  // 504 the machine did not answer in time
	CodeContentForbidden = "content_forbidden" // 403 shared as metadata only, or no content permission
	CodeDownloadDisabled = "download_disabled" // 503 this server relays no originals
)

func (s *Server) fileRoutes() []route {
	return []route{
		{pattern: "GET /api/v1/files/{file_id}/availability", h: s.fileAvailability},
		{pattern: "GET /api/v1/files/{file_id}/download", h: s.fileDownload},
		{pattern: "GET /api/v1/files/{file_id}/previews/{variant}", h: s.filePreview},
	}
}

// contentFile resolves the file of the request for its content, or says why not.
func (s *Server) contentFile(r *http.Request, p *authn.Principal) (*db.File, *apiError) {
	f, err := s.cfg.DB.FileFor(r.Context(), p.Access, r.PathValue("file_id"), true)
	switch {
	case err == nil:
		return f, nil
	case errors.Is(err, db.ErrNoContentAccess):
		return nil, errf(http.StatusForbidden, CodeContentForbidden, "you may see this file's metadata, not its content")
	case errors.Is(err, db.ErrNotFound):
		return nil, errf(http.StatusNotFound, CodeFileNotFound, "no such file")
	}
	return nil, internalErr(err)
}

func targetOf(f *db.File) download.Target {
	return download.Target{SourceID: f.SourceID, Path: paths.JoinPath(f.Folder, f.Filename), Blake3: f.Blake3, Size: f.Size}
}

// GET /api/v1/files/{file_id}/availability
func (s *Server) fileAvailability(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	f, e := s.contentFile(r, p)
	if e != nil {
		return e
	}
	ok := false
	if s.cfg.Downloads != nil {
		var err error
		switch ok, err = s.cfg.Downloads.Available(r.Context(), targetOf(f)); {
		case errors.Is(err, download.ErrOffline), errors.Is(err, download.ErrChanged), errors.Is(err, download.ErrBusy), errors.Is(err, download.ErrTimeout):
			ok = false
		case err != nil:
			return internalErr(err)
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]bool{"available": ok})
	return nil
}

// GET /api/v1/files/{file_id}/download
func (s *Server) fileDownload(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	f, e := s.contentFile(r, p)
	if e != nil {
		return e
	}
	if s.cfg.Downloads == nil {
		return errf(http.StatusServiceUnavailable, CodeDownloadDisabled, "this server does not relay originals")
	}
	if ok, wait := s.downloadLimiter.allow("user:" + strconv.Itoa(p.UserID)); !ok {
		w.Header().Set("Retry-After", strconv.Itoa(int((wait+time.Second-1)/time.Second)))
		return errf(http.StatusTooManyRequests, CodeRateLimited, "too many downloads: slow down")
	}
	// The rights are those of the moment bytes leave: checked once the file is open and again, by the
	// stream itself, while a long transfer runs.
	stillAllowed := func(ctx context.Context) error {
		again, err := s.cfg.DB.FileFor(ctx, p.Access, f.FileID, true)
		if err == nil && (again.Blake3 != f.Blake3 || again.SourceID != f.SourceID) {
			err = db.ErrNotFound
		}
		return err
	}
	rc, err := s.cfg.Downloads.Open(download.WithCheck(r.Context(), stillAllowed), targetOf(f))
	switch {
	case err == nil:
	case errors.Is(err, download.ErrOffline):
		return errf(http.StatusServiceUnavailable, CodeSourceOffline, "the machine that holds this file is not reachable")
	case errors.Is(err, download.ErrChanged):
		return errf(http.StatusConflict, CodeOriginalChanged, "the file changed since it was indexed")
	case errors.Is(err, download.ErrBusy):
		w.Header().Set("Retry-After", "30")
		return errf(http.StatusTooManyRequests, CodeDownloadBusy, "downloads are at capacity: try again shortly")
	case errors.Is(err, download.ErrTimeout):
		return errf(http.StatusGatewayTimeout, CodeDownloadTimeout, "the machine that holds this file did not answer in time")
	default:
		return internalErr(err)
	}
	defer func() { _ = rc.Close() }()
	if aerr := stillAllowed(r.Context()); aerr != nil {
		if !errors.Is(aerr, db.ErrNotFound) && !errors.Is(aerr, db.ErrNoContentAccess) {
			return internalErr(aerr)
		}
		s.audit(r, p, "download_denied", f.SourceID, "", map[string]any{"file": f.FileID})
		return errf(http.StatusNotFound, CodeFileNotFound, "no such file")
	}
	s.audit(r, p, "file_downloaded", f.SourceID, paths.JoinPath(f.Folder, f.Filename), map[string]any{
		"file": f.FileID, "access": f.Access, "space": f.SpaceID, "blob": prefix(f.Blake3), "bytes": f.Size,
	})
	h := w.Header()
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Content-Disposition", attachment(f.Filename))
	h.Set("Cache-Control", "private, no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Security-Policy", "sandbox; default-src 'none'")
	// The bytes of a digest never change: a validator derived from it lets a browser resume an
	// interrupted download (If-Range) without being told the digest itself.
	h.Set("ETag", downloadETag(f.Blake3))
	http.ServeContent(w, r, "", time.Time{}, rc)
	// ServeContent cannot report a failure after its headers left: the connection is cut short of
	// the length it announced, which is what a truncated download must look like.
	if e, ok := rc.(interface{ Err() error }); ok && e.Err() != nil {
		s.log.Warn("download interrupted", "request_id", requestID(r), "file", f.FileID, "error", e.Err().Error())
	}
	return nil
}

func downloadETag(blake3 string) string {
	sum := sha256.Sum256([]byte("cafi-download-etag:" + blake3))
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}

// attachment is a Content-Disposition that cannot be turned into a path or a header injection.
func attachment(name string) string {
	clean := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == '/' || r == '\\' || r == '"' {
			return '_'
		}
		return r
	}, name)
	if clean == "" || clean == "." || clean == ".." {
		clean = "download"
	}
	if v := mime.FormatMediaType("attachment", map[string]string{"filename": clean}); v != "" {
		return v
	}
	return "attachment"
}

// GET /api/v1/files/{file_id}/previews/{variant}
func (s *Server) filePreview(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	if s.cfg.Previews == nil {
		return errf(http.StatusNotFound, CodePreviewUnavailable, "previews are not enabled").with("reason", "disabled")
	}
	kind, ok := previews.ParseKind(r.PathValue("variant"))
	if !ok {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "variant must be thumb, page, poster or preview").with("parameter", "variant")
	}
	if e := s.previewLimit(w, "user:"+strconv.Itoa(p.UserID)); e != nil {
		return e
	}
	f, e := s.contentFile(r, p)
	if e != nil {
		if e.Code == CodeContentForbidden {
			s.audit(r, p, "preview_denied", 0, "", map[string]any{"file": r.PathValue("file_id")})
			return errf(http.StatusForbidden, CodePreviewForbidden, "preview not allowed")
		}
		return e
	}
	img, err := s.cfg.Previews.ServeFile(r.Context(), p.UserID, previews.File{
		OwnerID: f.OwnerID, BlobID: f.BlobID, Blake3: f.Blake3, Size: f.Size, Mime: f.MimeType,
		SourceID: f.SourceID, SourceCode: f.Source, Folder: f.Folder, Filename: f.Filename,
	}, kind)
	if err != nil {
		return previewFailure(w, err)
	}
	h := w.Header()
	h.Set("Content-Type", img.ContentType)
	h.Set("ETag", img.ETag)
	h.Set("Cache-Control", "private, no-cache")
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

// previewFailure maps the errors of the previews service to the codes of spec 10 §G.2.
func previewFailure(w http.ResponseWriter, err error) *apiError {
	var un *previews.UnavailableError
	var failed *previews.FailedError
	switch {
	case errors.Is(err, previews.ErrForbidden):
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
