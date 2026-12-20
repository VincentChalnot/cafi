package httpapi

import (
	"errors"
	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/authz"
	"net/http"
	"strconv"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/tidy"
)

func (s *Server) folderFromID(r *http.Request, p *authn.Principal) (*db.Folder, *apiError) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		return nil, errf(http.StatusBadRequest, CodeBadRequest, "folder id must be a positive integer")
	}
	f, err := s.cfg.DB.GetFolderByID(r.Context(), p.Access, id)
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
func (s *Server) sourceFolder(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "path", "source_id")
	sid := q.integer("source_id", 0, 1, 1<<31-1)
	if q.err != nil {
		return q.err
	}
	path, perr := normalizePath(q.str("path"))
	if perr != nil {
		return perr
	}
	f, e := s.folderAtPath(r, p, r.PathValue("code"), path, sid)
	if e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, s.toFolderDTO(*f))
	return nil
}

// folderAtPath resolves a source code and a normalised path to a folder the caller may see (sid, when not 0, must
// be the id of its source).
func (s *Server) folderAtPath(r *http.Request, p *authn.Principal, code, path string, sid int) (*db.Folder, *apiError) {
	f, err := s.cfg.DB.GetFolderByPath(r.Context(), p.Access, code, path)
	switch {
	case err == nil:
		if sid != 0 && sid != f.SourceID {
			return nil, errf(404, CodeFolderNotFound, "no such folder")
		}
		return f, nil
	case !errors.Is(err, db.ErrNotFound):
		return nil, internalErr(err)
	}
	// Distinguish "unknown source", "folders not computed yet" and "no such folder".
	st, err := s.cfg.DB.GetSourceFolderState(r.Context(), p.Access, code)
	switch {
	case errors.Is(err, db.ErrNotFound):
		return nil, errf(http.StatusNotFound, CodeSourceNotFound, "no such source").with("source", code)
	case err != nil:
		return nil, internalErr(err)
	case st.FoldersBuiltAt == nil:
		return nil, errf(http.StatusConflict, CodeFoldersNotBuilt, "the folder statistics of this source are not computed yet; retry shortly").
			with("source", code)
	}
	return nil, errf(http.StatusNotFound, CodeFolderNotFound, "no such folder").with("source", code).with("path", path)
}

// GET /api/v1/sources/{code}/folder/chain?path=&order=&limit=
//
// The folders from the top of what the caller sees down to the folder at path, each with its direct sub-folders
// (the first limit in order): everything a client needs to draw a tree opened on a deep path, in one request.
func (s *Server) sourceFolderChain(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "path", "source_id", "order", "limit")
	sid := q.integer("source_id", 0, 1, 1<<31-1)
	order := q.enum("order", "name", "name", "-size", "-file_count", "-mtime")
	limit := q.integer("limit", 100, 1, 500)
	if q.err != nil {
		return q.err
	}
	path, perr := normalizePath(q.str("path"))
	if perr != nil {
		return perr
	}
	f, e := s.folderAtPath(r, p, r.PathValue("code"), path, sid)
	if e != nil {
		return e
	}
	ancestors, err := s.cfg.DB.FolderAncestors(r.Context(), p.Access, f)
	if err != nil {
		return internalErr(err)
	}
	type level struct {
		Folder   folderDTO   `json:"folder"`
		Children []folderDTO `json:"children"`
		Total    int         `json:"total"`
	}
	levels := make([]level, 0, len(ancestors)+1)
	for _, fo := range append(ancestors, *f) {
		kids, err := s.cfg.DB.ListChildFolders(r.Context(), p.Access, &fo, order, limit, 0)
		if err != nil {
			return internalErr(err)
		}
		lv := level{Folder: s.toFolderDTO(fo), Children: make([]folderDTO, 0, len(kids)), Total: fo.FolderCount}
		for _, k := range kids {
			lv.Children = append(lv.Children, s.toFolderDTO(k))
		}
		levels = append(levels, lv)
	}
	writeJSON(w, http.StatusOK, map[string]any{"order": order, "levels": levels})
	return nil
}

// GET /api/v1/folders/{id}
func (s *Server) folderByID(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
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
func (s *Server) folderChildren(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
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
	kids, err := s.cfg.DB.ListChildFolders(r.Context(), p.Access, f, order, limit, offset)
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

// GET /api/v1/folders/{id}/files?order=&mime_prefix=&q=&limit=&offset=
//
// The files directly inside a folder, by filename (byte order) unless order says otherwise,
// narrowed to a MIME type prefix and to a filename substring (case-insensitive). total counts
// the files that match, not the whole folder.
func (s *Server) folderFiles(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "order", "mime_prefix", "q", "limit", "offset")
	order := q.enum("order", "name", "name", "-size", "-mtime")
	flt := db.FolderFileFilter{MimePrefix: q.str("mime_prefix"), Name: q.str("q")}
	limit := q.integer("limit", 100, 1, 500)
	offset := q.integer("offset", 0, 0, 1_000_000)
	if q.err != nil {
		return q.err
	}
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	files, err := s.cfg.DB.ListFolderFiles(r.Context(), p.Access, f, flt, order, limit, offset)
	if err != nil {
		return internalErr(err)
	}
	total := f.DirectFileCount
	if flt.Any() {
		if total, err = s.cfg.DB.CountFolderFiles(r.Context(), p.Access, f, flt); err != nil {
			return internalErr(err)
		}
	}
	type fileDTO struct {
		FileID   string  `json:"file_id"`
		Filename string  `json:"filename"`
		Blake3   string  `json:"blake3"`
		Size     int64   `json:"size"`
		MimeType *string `json:"mime_type"`
		Mtime    string  `json:"mtime"`
	}
	out := make([]fileDTO, 0, len(files))
	for _, ff := range files {
		out = append(out, fileDTO{FileID: ff.FileID, Filename: ff.Filename, Blake3: ff.Blake3, Size: ff.Size, MimeType: ff.MimeType, Mtime: rfc3339(ff.Mtime)})
	}
	writeJSON(w, http.StatusOK, map[string]any{"total": total, "order": order, "files": out})
	return nil
}

// GET /api/v1/folders?q=&source=&limit=&offset=
//
// Folders whose name contains q (case-insensitive), the biggest first.
func (s *Server) folderSearch(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "q", "source", "source_id", "limit", "offset")
	sid := q.integer("source_id", 0, 1, 1<<31-1)
	limit := q.integer("limit", 50, 1, 200)
	offset := q.integer("offset", 0, 0, 10_000)
	text := q.str("q")
	if q.err != nil {
		return q.err
	}
	if text == "" {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "q is required: list the children of a folder with /folders/{id}/children").with("parameter", "q")
	}
	code := q.str("source")
	if sid != 0 {
		var name string
		if len(p.Access.Roots(authz.Browse, sid)) == 0 {
			return errf(404, CodeSourceNotFound, "no such source")
		}
		if err := s.cfg.DB.Pool.QueryRow(r.Context(), "SELECT code FROM sources WHERE id=$1 AND retired_at IS NULL", sid).Scan(&name); err != nil || code != "" && code != name {
			return errf(404, CodeSourceNotFound, "no such source")
		}
		code = name
	}
	folders, err := s.cfg.DB.SearchFolders(r.Context(), p.Access, code, text, limit, offset)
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
// The detected projects, topmost ones by default: the project catalogue (spec 10 §C). Filters: source, q (path
// contains), type, category, confidence, role (root | subproject | any), root_id (the subprojects of one root), review
// (only those flagged for review), state (active | archived | abandoned | unsure | none) and idle_for (no change for
// that long: 90d, 18m, 2y). Each project carries what a person said about it and what the index suggests. order=review puts the
// flagged ones first, then the idlest. Facets count the source's projects by type, category and confidence.
func (s *Server) projects(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "source", "q", "type", "category", "confidence", "role", "root_id", "review", "state", "idle_for", "order", "limit", "offset")
	order := q.enum("order", "path", "path", "-size", "-file_count", "-mtime", "type", "-subprojects", "review", "idle")
	role := q.enum("role", "root", "root", "subproject", "any")
	category := q.enum("category", "", "code", "creative", "other")
	confidence := q.enum("confidence", "", "high", "low")
	review := q.enum("review", "", "true", "false")
	state := q.enum("state", "", append([]string{"none"}, db.ProjectStates...)...)
	limit := q.integer("limit", 100, 1, 500)
	offset := q.integer("offset", 0, 0, 1_000_000)
	rootID := int64(q.integer("root_id", 0, 0, 1<<31-1))
	var idleBefore *int64
	if v := q.str("idle_for"); v != "" {
		d, err := tidy.ParseDuration(v)
		if err != nil || d.Days == 0 {
			return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "idle_for must be a duration such as 90d, 18m or 2y").with("parameter", "idle_for")
		}
		cut := d.Before(s.now()).Unix()
		idleBefore = &cut
	}
	if q.err != nil {
		return q.err
	}
	list, total, facets, err := s.cfg.DB.ListProjects(r.Context(), db.ProjectFilter{
		Scope: p.Access, Source: q.str("source"), Text: q.str("q"), Type: q.str("type"), Category: category,
		Confidence: confidence, Role: role, RootID: rootID, ReviewOnly: review == "true", State: state, IdleBefore: idleBefore, Order: order,
		Limit: limit, Offset: offset, WithFacets: true,
	})
	if err != nil {
		return internalErr(err)
	}
	cat, err := s.catalogue(r.Context(), list)
	if err != nil {
		return internalErr(err)
	}
	out := make([]projectRowDTO, 0, len(list))
	for i, f := range list {
		out = append(out, projectRowDTO{folderDTO: s.toFolderDTO(f), Catalogue: cat[i]})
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
