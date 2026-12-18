package httpapi

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/webauth"
)

func (s *Server) folderFromID(r *http.Request, p *webauth.Principal) (*db.Folder, *apiError) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		return nil, errf(http.StatusBadRequest, CodeBadRequest, "folder id must be a positive integer")
	}
	f, err := s.cfg.DB.GetFolderByID(r.Context(), p.UserID, id)
	switch {
	case errors.Is(err, db.ErrNotFound):
		return nil, errf(http.StatusNotFound, CodeFolderNotFound, "no such folder").with("id", id)
	case err != nil:
		return nil, internalErr(err)
	}
	return f, nil
}

// GET /api/v1/sources/{code}/folder?path=
//
// Resolves a path to its folder (the source root when path is empty).
func (s *Server) sourceFolder(w http.ResponseWriter, r *http.Request, p *webauth.Principal) *apiError {
	q := newQuery(r, "path")
	if q.err != nil {
		return q.err
	}
	path, perr := normalizePath(q.str("path"))
	if perr != nil {
		return perr
	}
	code := r.PathValue("code")
	f, err := s.cfg.DB.GetFolderByPath(r.Context(), p.UserID, code, path)
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, s.toFolderDTO(*f))
		return nil
	case !errors.Is(err, db.ErrNotFound):
		return internalErr(err)
	}
	// Distinguish "unknown source", "folders not computed yet" and "no such folder".
	st, err := s.cfg.DB.GetSourceFolderState(r.Context(), p.UserID, code)
	switch {
	case errors.Is(err, db.ErrNotFound):
		return errf(http.StatusNotFound, CodeSourceNotFound, "no such source").with("source", code)
	case err != nil:
		return internalErr(err)
	case st.FoldersBuiltAt == nil:
		return errf(http.StatusConflict, CodeFoldersNotBuilt, "the folder statistics of this source are not computed yet; retry shortly").
			with("source", code)
	}
	return errf(http.StatusNotFound, CodeFolderNotFound, "no such folder").with("source", code).with("path", path)
}

// GET /api/v1/folders/{id}
func (s *Server) folderByID(w http.ResponseWriter, r *http.Request, p *webauth.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, s.toFolderDTO(*f))
	return nil
}

// GET /api/v1/folders/{id}/children?order=&limit=&offset=
//
// The direct sub-folders, with their statistics.
func (s *Server) folderChildren(w http.ResponseWriter, r *http.Request, p *webauth.Principal) *apiError {
	q := newQuery(r, "order", "limit", "offset")
	order := q.enum("order", "name", "name", "-size", "-file_count", "-mtime")
	limit := q.integer("limit", 100, 1, 500)
	offset := q.integer("offset", 0, 0, 1_000_000)
	if q.err != nil {
		return q.err
	}
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	kids, err := s.cfg.DB.ListChildFolders(r.Context(), f.ID, order, limit, offset)
	if err != nil {
		return internalErr(err)
	}
	out := make([]folderDTO, 0, len(kids))
	for _, k := range kids {
		out = append(out, s.toFolderDTO(k))
	}
	writeJSON(w, http.StatusOK, map[string]any{"total": f.FolderCount, "order": order, "folders": out})
	return nil
}

// GET /api/v1/folders/{id}/files?limit=&offset=
//
// The files directly inside a folder, ordered by filename (byte order).
func (s *Server) folderFiles(w http.ResponseWriter, r *http.Request, p *webauth.Principal) *apiError {
	q := newQuery(r, "limit", "offset")
	limit := q.integer("limit", 100, 1, 500)
	offset := q.integer("offset", 0, 0, 1_000_000)
	if q.err != nil {
		return q.err
	}
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	files, err := s.cfg.DB.ListFolderFiles(r.Context(), f, limit, offset)
	if err != nil {
		return internalErr(err)
	}
	type fileDTO struct {
		Filename string  `json:"filename"`
		Blake3   string  `json:"blake3"`
		Size     int64   `json:"size"`
		MimeType *string `json:"mime_type"`
		Mtime    string  `json:"mtime"`
	}
	out := make([]fileDTO, 0, len(files))
	for _, ff := range files {
		out = append(out, fileDTO{Filename: ff.Filename, Blake3: ff.Blake3, Size: ff.Size, MimeType: ff.MimeType, Mtime: rfc3339(ff.Mtime)})
	}
	writeJSON(w, http.StatusOK, map[string]any{"total": f.DirectFileCount, "order": "filename", "files": out})
	return nil
}

// GET /api/v1/folders?q=&source=&limit=&offset=
//
// Folders whose name contains q (case-insensitive), the biggest first.
func (s *Server) folderSearch(w http.ResponseWriter, r *http.Request, p *webauth.Principal) *apiError {
	q := newQuery(r, "q", "source", "limit", "offset")
	limit := q.integer("limit", 50, 1, 200)
	offset := q.integer("offset", 0, 0, 10_000)
	text := q.str("q")
	if q.err != nil {
		return q.err
	}
	if text == "" {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "q is required: list the children of a folder with /folders/{id}/children").with("parameter", "q")
	}
	folders, err := s.cfg.DB.SearchFolders(r.Context(), p.UserID, q.str("source"), text, limit, offset)
	if err != nil {
		return internalErr(err)
	}
	out := make([]folderDTO, 0, len(folders))
	for _, f := range folders {
		out = append(out, s.toFolderDTO(f))
	}
	writeJSON(w, http.StatusOK, map[string]any{"order": "-file_count", "folders": out})
	return nil
}

// GET /api/v1/projects
//
// The detected projects, topmost ones by default. Filters: source, q (path
// contains), type, category, confidence, role (root | subproject | any),
// root_id (the subprojects of one root), review (only those flagged for
// review). Facets count the source's projects by type, category and confidence.
func (s *Server) projects(w http.ResponseWriter, r *http.Request, p *webauth.Principal) *apiError {
	q := newQuery(r, "source", "q", "type", "category", "confidence", "role", "root_id", "review", "order", "limit", "offset")
	order := q.enum("order", "path", "path", "-size", "-file_count", "-mtime", "type", "-subprojects")
	role := q.enum("role", "root", "root", "subproject", "any")
	category := q.enum("category", "", "code", "creative", "other")
	confidence := q.enum("confidence", "", "high", "low")
	review := q.enum("review", "", "true", "false")
	limit := q.integer("limit", 100, 1, 500)
	offset := q.integer("offset", 0, 0, 1_000_000)
	rootID := int64(q.integer("root_id", 0, 0, 1<<31-1))
	if q.err != nil {
		return q.err
	}
	list, total, facets, err := s.cfg.DB.ListProjects(r.Context(), db.ProjectFilter{
		UserID: p.UserID, Source: q.str("source"), Text: q.str("q"), Type: q.str("type"), Category: category,
		Confidence: confidence, Role: role, RootID: rootID, ReviewOnly: review == "true", Order: order,
		Limit: limit, Offset: offset, WithFacets: true,
	})
	if err != nil {
		return internalErr(err)
	}
	out := make([]folderDTO, 0, len(list))
	for _, f := range list {
		out = append(out, s.toFolderDTO(f))
	}
	conv := func(in []db.FacetValue) []countDTO {
		res := make([]countDTO, 0, len(in))
		for _, v := range in {
			res = append(res, countDTO{Value: v.Value, Count: v.Count})
		}
		return res
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total": total, "order": order, "projects": out,
		"facets": map[string]any{
			"type": conv(facets.Type), "category": conv(facets.Category), "confidence": conv(facets.Confidence),
			"needs_review": facets.NeedsReview,
		},
	})
	return nil
}
