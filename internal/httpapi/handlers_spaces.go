package httpapi

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/db"
)

// Spaces (docs/spaces.md): named selections of the caller's own files shared to
// individual members, as metadata or as content. Only the owner writes; a member
// reads what the access says; there is no re-sharing. Every route needs a
// credential that is not narrowed to part of the user's sources, since a space
// speaks of all of them, and its writes need the admin scope.

const (
	CodeSpaceNotFound = "space_not_found" // 404 no such space for this caller
	CodeFileNotFound  = "file_not_found"  // 404 no such file for this caller
	CodeNotOwner      = "not_owner"       // 403 a received space is read-only
	CodeInvalidUser   = "invalid_user"    // 422 the invitee is unknown, disabled or the owner
)

func (s *Server) spaceRoutes() []route {
	return []route{
		{pattern: "GET /api/v1/spaces", h: s.listSpaces},
		{pattern: "POST /api/v1/spaces", h: s.createSpace},
		{pattern: "GET /api/v1/spaces/{id}", h: s.getSpace},
		{pattern: "PATCH /api/v1/spaces/{id}", h: s.renameSpace},
		{pattern: "DELETE /api/v1/spaces/{id}", h: s.deleteSpace},
		{pattern: "GET /api/v1/spaces/{id}/files", h: s.browseSpace},
		{pattern: "PUT /api/v1/spaces/{id}/members", h: s.inviteToSpace},
		{pattern: "DELETE /api/v1/spaces/{id}/members/{user_id}", h: s.revokeFromSpace},
		{pattern: "POST /api/v1/spaces/{id}/items", h: s.addSpaceItem},
		{pattern: "DELETE /api/v1/spaces/{id}/items/{item_id}", h: s.removeSpaceItem},
	}
}

type spaceMemberDTO struct {
	UserID   int    `json:"user_id"`
	Username string `json:"username"`
	Access   string `json:"access"`
}

type spaceItemDTO struct {
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	SourceID int    `json:"source_id"`
	Source   string `json:"source"`
	Path     string `json:"path"`
	Active   bool   `json:"active"`
}

type spaceDTO struct {
	ID      string           `json:"id"`
	Name    string           `json:"name"`
	Owner   string           `json:"owner"`
	Access  string           `json:"access"`
	Members []spaceMemberDTO `json:"members,omitempty"`
	Items   []spaceItemDTO   `json:"items,omitempty"`
}

func toSpaceDTO(sp db.Space) spaceDTO {
	out := spaceDTO{ID: sp.ID, Name: sp.Name, Owner: sp.Owner, Access: sp.Access}
	for _, m := range sp.Members {
		out.Members = append(out.Members, spaceMemberDTO{UserID: m.UserID, Username: m.Username, Access: m.Access})
	}
	for _, it := range sp.Items {
		out.Items = append(out.Items, spaceItemDTO{ID: it.ID, Kind: it.Kind, SourceID: it.SourceID, Source: it.Source, Path: it.Path, Active: it.Active})
	}
	if sp.Access == "owner" {
		// The owner's view always carries both lists, even empty.
		if out.Members == nil {
			out.Members = []spaceMemberDTO{}
		}
		if out.Items == nil {
			out.Items = []spaceItemDTO{}
		}
	}
	return out
}

// spaceReader is the gate of every route: a credential narrowed to some sources cannot speak of spaces.
func spaceReader(p *authn.Principal) *apiError {
	if !p.Access.Unrestricted() {
		return errf(http.StatusForbidden, CodeForbidden, "spaces need a credential that is not narrowed to some of your sources")
	}
	return nil
}

func spaceWriter(p *authn.Principal) *apiError {
	if e := spaceReader(p); e != nil {
		return e
	}
	return requireAdmin(p)
}

// spaceFailure maps what the space functions return.
func spaceFailure(err error) *apiError {
	switch {
	case errors.Is(err, db.ErrNotFound):
		return errf(http.StatusNotFound, CodeSpaceNotFound, "no such space")
	case errors.Is(err, db.ErrNotOwner):
		return errf(http.StatusForbidden, CodeNotOwner, "a received space is read-only: only its owner can change it")
	case errors.Is(err, db.ErrSpaceInvite):
		return errf(http.StatusUnprocessableEntity, CodeInvalidUser, "that user cannot receive the space")
	}
	return internalErr(err)
}

type spaceNameBody struct {
	Name string `json:"name"`
}

func (b spaceNameBody) check() *apiError {
	n := len([]rune(strings.TrimSpace(b.Name)))
	if n < 1 || n > 120 {
		return invalid("name must be between 1 and 120 characters", "name")
	}
	return nil
}

// GET /api/v1/spaces
func (s *Server) listSpaces(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	if e := spaceReader(p); e != nil {
		return e
	}
	owned, received, err := s.cfg.DB.ListSpaces(r.Context(), p.UserID)
	if err != nil {
		return internalErr(err)
	}
	out := map[string][]spaceDTO{"owned": {}, "received": {}}
	for _, sp := range owned {
		out["owned"] = append(out["owned"], toSpaceDTO(sp))
	}
	for _, sp := range received {
		out["received"] = append(out["received"], toSpaceDTO(sp))
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

// POST /api/v1/spaces
func (s *Server) createSpace(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := spaceWriter(p); e != nil {
		return e
	}
	var b spaceNameBody
	if e := decodeBody(w, r, &b); e != nil {
		return e
	}
	if e := b.check(); e != nil {
		return e
	}
	sp, err := s.cfg.DB.CreateSpace(r.Context(), p.UserID, b.Name)
	if err != nil {
		return internalErr(err)
	}
	s.audit(r, p, "space_created", 0, "", map[string]any{"space": sp.ID})
	writeJSON(w, http.StatusOK, toSpaceDTO(*sp))
	return nil
}

// GET /api/v1/spaces/{id}
func (s *Server) getSpace(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	if e := spaceReader(p); e != nil {
		return e
	}
	sp, err := s.cfg.DB.GetSpace(r.Context(), p.UserID, r.PathValue("id"))
	if err != nil {
		return spaceFailure(err)
	}
	writeJSON(w, http.StatusOK, toSpaceDTO(*sp))
	return nil
}

// PATCH /api/v1/spaces/{id}
func (s *Server) renameSpace(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := spaceWriter(p); e != nil {
		return e
	}
	var b spaceNameBody
	if e := decodeBody(w, r, &b); e != nil {
		return e
	}
	if e := b.check(); e != nil {
		return e
	}
	sp, err := s.cfg.DB.RenameSpace(r.Context(), p.UserID, r.PathValue("id"), b.Name)
	if err != nil {
		return spaceFailure(err)
	}
	s.audit(r, p, "space_renamed", 0, "", map[string]any{"space": sp.ID})
	writeJSON(w, http.StatusOK, toSpaceDTO(*sp))
	return nil
}

// DELETE /api/v1/spaces/{id}: revokes every member at once.
func (s *Server) deleteSpace(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := spaceWriter(p); e != nil {
		return e
	}
	id := r.PathValue("id")
	if err := s.cfg.DB.DeleteSpace(r.Context(), p.UserID, id); err != nil {
		return spaceFailure(err)
	}
	s.audit(r, p, "space_deleted", 0, "", map[string]any{"space": id})
	w.WriteHeader(http.StatusNoContent)
	return nil
}

type spaceFileDTO struct {
	FileID   string  `json:"file_id"`
	Folder   string  `json:"folder"`
	Filename string  `json:"filename"`
	Size     int64   `json:"size"`
	MimeType *string `json:"mime_type"`
	Mtime    string  `json:"mtime"`
	Owner    string  `json:"owner"`
	SpaceID  string  `json:"space_id"`
	Access   string  `json:"access"`
}

func toSpaceFileDTO(f db.SpaceFile) spaceFileDTO {
	return spaceFileDTO{FileID: f.FileID, Folder: f.Folder, Filename: f.Filename, Size: f.Size, MimeType: f.MimeType,
		Mtime: rfc3339(f.Mtime), Owner: f.Owner, SpaceID: f.SpaceID, Access: f.Access}
}

// GET /api/v1/spaces/{id}/files
//
// One level of a space, for its owner or a member: the names of the folders under
// the selected roots and the files directly in the folder. Paths are those of the
// space, rooted at the name of each selected folder: never the owner's own.
func (s *Server) browseSpace(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "folder", "limit", "offset")
	limit := q.integer("limit", 100, 1, 500)
	offset := q.integer("offset", 0, 0, 1_000_000)
	folder := q.str("folder")
	if q.err != nil {
		return q.err
	}
	if e := spaceReader(p); e != nil {
		return e
	}
	folder, perr := normalizePath(folder)
	if perr != nil {
		return invalid("folder must not contain empty, . or .. segments", "folder")
	}
	res, err := s.cfg.DB.BrowseSpace(r.Context(), p.UserID, r.PathValue("id"), folder, limit, offset)
	if err != nil {
		return spaceFailure(err)
	}
	files := make([]spaceFileDTO, 0, len(res.Files))
	for _, f := range res.Files {
		files = append(files, toSpaceFileDTO(f))
	}
	folders := res.Folders
	if folders == nil {
		folders = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"folder": res.Folder, "folders": folders, "files": files, "total": res.Total})
	return nil
}

type inviteBody struct {
	Username string `json:"username"`
	Access   string `json:"access"`
}

// PUT /api/v1/spaces/{id}/members
func (s *Server) inviteToSpace(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := spaceWriter(p); e != nil {
		return e
	}
	var b inviteBody
	if e := decodeBody(w, r, &b); e != nil {
		return e
	}
	if b.Username == "" {
		return invalid("username is required", "username")
	}
	if b.Access != "metadata" && b.Access != "content" {
		return invalid("access must be metadata or content", "access")
	}
	sp, err := s.cfg.DB.SetSpaceMember(r.Context(), p.UserID, r.PathValue("id"), b.Username, b.Access)
	if err != nil {
		return spaceFailure(err)
	}
	var uid int
	for _, m := range sp.Members {
		if m.Username == b.Username {
			uid = m.UserID
		}
	}
	s.audit(r, p, "space_member_set", 0, "", map[string]any{"space": sp.ID, "user_id": uid, "access": b.Access})
	writeJSON(w, http.StatusOK, toSpaceDTO(*sp))
	return nil
}

// DELETE /api/v1/spaces/{id}/members/{user_id}
func (s *Server) revokeFromSpace(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := spaceWriter(p); e != nil {
		return e
	}
	uid, err := strconv.Atoi(r.PathValue("user_id"))
	if err != nil || uid < 1 {
		return invalid("user_id must be a positive integer", "user_id")
	}
	sp, err := s.cfg.DB.RemoveSpaceMember(r.Context(), p.UserID, r.PathValue("id"), uid)
	if err != nil {
		return spaceFailure(err)
	}
	s.audit(r, p, "space_member_removed", 0, "", map[string]any{"space": sp.ID, "user_id": uid})
	writeJSON(w, http.StatusOK, toSpaceDTO(*sp))
	return nil
}

type selectionBody struct {
	FileID   string `json:"file_id"`
	FolderID *int64 `json:"folder_id"`
}

// POST /api/v1/spaces/{id}/items: one live file version (pinned) or one folder (dynamic).
func (s *Server) addSpaceItem(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := spaceWriter(p); e != nil {
		return e
	}
	var b selectionBody
	if e := decodeBody(w, r, &b); e != nil {
		return e
	}
	if (b.FileID == "") == (b.FolderID == nil) {
		return invalid("give exactly one of file_id and folder_id", "file_id")
	}
	id := r.PathValue("id")
	var t *db.SpaceItemTarget
	var err error
	kind := "file"
	if b.FolderID != nil {
		kind = "folder"
		t, err = s.cfg.DB.AddSpaceFolder(r.Context(), p.Access, id, *b.FolderID)
	} else {
		t, err = s.cfg.DB.AddSpaceFile(r.Context(), p.Access, id, b.FileID)
	}
	switch {
	case err == nil:
	case errors.Is(err, db.ErrNotFound):
		// Either the space or the selection: a selection that is not the caller's own is the same absence.
		if _, e2 := s.cfg.DB.OwnedSpace(r.Context(), p.UserID, id); e2 != nil {
			return spaceFailure(e2)
		}
		return errf(http.StatusNotFound, CodeFileNotFound, "no such "+kind+" among your own")
	default:
		return spaceFailure(err)
	}
	s.audit(r, p, "space_item_added", t.SourceID, t.Path, map[string]any{"space": id, "kind": kind})
	sp, err := s.cfg.DB.OwnedSpace(r.Context(), p.UserID, id)
	if err != nil {
		return spaceFailure(err)
	}
	writeJSON(w, http.StatusOK, toSpaceDTO(*sp))
	return nil
}

// DELETE /api/v1/spaces/{id}/items/{item_id}
func (s *Server) removeSpaceItem(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := spaceWriter(p); e != nil {
		return e
	}
	id := r.PathValue("id")
	t, err := s.cfg.DB.RemoveSpaceItem(r.Context(), p.UserID, id, r.PathValue("item_id"))
	if err != nil {
		return spaceFailure(err)
	}
	s.audit(r, p, "space_item_removed", t.SourceID, t.Path, map[string]any{"space": id})
	sp, err := s.cfg.DB.OwnedSpace(r.Context(), p.UserID, id)
	if err != nil {
		return spaceFailure(err)
	}
	writeJSON(w, http.StatusOK, toSpaceDTO(*sp))
	return nil
}
