package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/previews"
	"github.com/VincentChalnot/cafi/internal/tidy"
)

const excerptChars = 400

func (s *Server) paperlessRoutes() []route {
	return []route{
		{pattern: "GET /api/v1/paperless/candidates", h: s.paperlessCandidates},
		{pattern: "POST /api/v1/paperless/decisions", h: s.paperlessDecisions},
	}
}

type paperlessCardDTO struct {
	Blake3     string  `json:"blake3"`
	Mime       string  `json:"mime"`
	Size       int64   `json:"size"`
	Source     string  `json:"source"`
	Folder     string  `json:"folder"`
	FolderID   int64   `json:"folder_id"`
	Filename   string  `json:"filename"`
	Path       string  `json:"path"`
	Category   string  `json:"category"`
	Theme      string  `json:"theme"`
	Confidence float64 `json:"confidence"`
	// Copies: the live paths of this content; a document is sent once, whichever path represents it.
	Copies   int      `json:"copies"`
	Excerpt  string   `json:"excerpt"`
	Preview  *string  `json:"preview_url"`
	Title    string   `json:"suggested_title"`
	Tags     []string `json:"suggested_tags"`
	Modified string   `json:"modified"`
}

// GET /api/v1/paperless/candidates
//
// The administrative documents to look at (spec 10 §D): files of the folders whose verdict falls in a category flagged `paperless`, one
// per content, ordered by path, that nobody has settled. Outside projects, Photos and Immich's subtrees. Needs the content permission.
func (s *Server) paperlessCandidates(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "source", "path", "limit", "cursor")
	limit := q.integer("limit", 25, 1, 100)
	if q.err != nil {
		return q.err
	}
	if e := requireSomewhere(p, authz.Content); e != nil {
		return e
	}
	var after *db.PaperlessCursor
	if c := q.str("cursor"); c != "" {
		raw, err := base64.RawURLEncoding.DecodeString(c)
		after = &db.PaperlessCursor{}
		if err != nil || json.Unmarshal(raw, after) != nil {
			return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "cursor is not one this server gave").with("parameter", "cursor")
		}
	}
	cands, total, err := s.cfg.Tidy.PaperlessCandidates(r.Context(), p.Access, q.str("source"), strings.Trim(q.str("path"), "/"), after, limit+1)
	if err != nil {
		return internalErr(err)
	}
	next := ""
	if len(cands) > limit {
		cands = cands[:limit]
		last := cands[len(cands)-1]
		raw, _ := json.Marshal(db.PaperlessCursor{Code: last.SourceCode, Folder: last.Folder, Filename: last.Filename, BlobID: last.BlobID})
		next = base64.RawURLEncoding.EncodeToString(raw)
	}
	ids := make([]int, 0, len(cands))
	for _, c := range cands {
		ids = append(ids, c.BlobID)
	}
	excerpts, err := s.cfg.DB.Excerpts(r.Context(), ids, excerptChars)
	if err != nil {
		return internalErr(err)
	}
	items := make([]paperlessCardDTO, 0, len(cands))
	for _, c := range cands {
		title, tags := tidy.Suggest(c.Filename, c.Category)
		card := paperlessCardDTO{Blake3: c.Blake3, Mime: c.Mime, Size: c.Size, Source: c.SourceCode, Folder: c.Folder, FolderID: c.FolderID, Filename: c.Filename,
			Path: joinPath(c.Folder, c.Filename), Category: c.Category, Theme: c.Theme, Confidence: c.Confidence, Copies: c.Copies, Excerpt: excerpts[c.BlobID],
			Title: title, Tags: tags, Modified: rfc3339(c.Mtime)}
		if s.cfg.Previews != nil {
			kind := previews.Thumb
			if c.Mime == "application/pdf" {
				kind = previews.Page
			}
			if strings.HasPrefix(c.Mime, "image/") || c.Mime == "application/pdf" {
				u := s.cfg.Previews.SignedURL(c.Blake3, kind, p.UserID)
				card.Preview = &u
			}
		}
		items = append(items, card)
	}
	sent, notAdmin, err := s.cfg.DB.PaperlessSettled(r.Context(), p.Access)
	if err != nil {
		return internalErr(err)
	}
	share := 0.0
	if all := total + sent + notAdmin; all > 0 {
		share = float64(sent+notAdmin) / float64(all)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": total, "next_cursor": next,
		"settled": map[string]any{"sent": sent, "not_admin": notAdmin, "share": round3(share)}})
	return nil
}

// POST /api/v1/paperless/decisions
//
// {"action": "send" | "not_admin", "blake3s": [...]} or {"action": ..., "folder_id": n, "expected": n}. Sending makes an accepted copy_to_paperless
// operation in the caller's "Paperless" plan (nothing is copied: execution is a later milestone); not_admin is remembered per content and withdraws such an operation.
// A folder is decided as a whole only with the number of candidates the person confirmed. Needs the content and plan permissions.
func (s *Server) paperlessDecisions(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	var body tidy.PaperlessRequest
	if e := decodeBody(w, r, &body); e != nil {
		return e
	}
	res, err := s.cfg.Tidy.PaperlessDecide(r.Context(), p.Access, p.UserID, body)
	if e := tidyError(err); e != nil {
		return e
	}
	s.audit(r, p, "paperless_decisions", 0, "", map[string]any{"action": res.Action, "decided": res.Decided, "operations": res.Created})
	writeJSON(w, http.StatusOK, res)
	return nil
}
