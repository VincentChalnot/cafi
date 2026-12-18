package httpapi

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/triage"
)

// triageRoutes are the triage queue endpoints (spec 10 §A.6, capability "triage").
func (s *Server) triageRoutes() []route {
	return []route{
		{pattern: "GET /api/v1/triage/queue", h: s.triageQueue},
		{pattern: "GET /api/v1/triage/cards/{id}", h: s.triageCard},
		{pattern: "GET /api/v1/triage/cards/{id}/similar", h: s.triageSimilar},
		{pattern: "POST /api/v1/triage/decisions", h: s.triageDecide},
		{pattern: "POST /api/v1/triage/batches/{id}/undo", h: s.triageUndo},
		{pattern: "GET /api/v1/triage/stats", h: s.triageStats},
		{pattern: "POST /api/v1/triage/skips", h: s.triageSkip},
		{pattern: "DELETE /api/v1/triage/skips/{id}", h: s.triageUnskip},
	}
}

func triageError(err error) *apiError {
	switch {
	case err == nil:
		return nil
	case isErr(err, triage.ErrNotFound):
		return errf(http.StatusNotFound, CodeFolderNotFound, "no such folder or batch")
	case isErr(err, triage.ErrForbidden):
		return errf(http.StatusForbidden, CodeForbidden, trimSentinel(err, triage.ErrForbidden)).with("permission", "decide")
	case isErr(err, triage.ErrInvalid):
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, trimSentinel(err, triage.ErrInvalid))
	case isErr(err, triage.ErrStaleCard):
		var st *triage.StaleCardError
		e := errf(http.StatusConflict, CodeStaleCard, err.Error()).with("recorded", 0)
		if errors.As(err, &st) {
			_ = e.with("folder_id", st.FolderID)
		}
		return e
	case isErr(err, triage.ErrNothingToAccept):
		return errf(http.StatusConflict, CodeNothingToValidate, err.Error())
	}
	return internalErr(err)
}

func (s *Server) triageQueue(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "source", "path", "kind", "min_bytes", "recheck", "who", "limit", "cursor")
	who := q.enum("who", "me", "me", "all")
	recheck := q.enum("recheck", "false", "true", "false") == "true"
	minBytes := int64(q.integer("min_bytes", 0, 0, 1<<62))
	limit := q.integer("limit", 50, 1, 200)
	if q.err != nil {
		return q.err
	}
	page, err := s.triage.Queue(r.Context(), triage.QueueFilter{Scope: p.Access, UserID: p.UserID, Source: q.str("source"), Path: q.str("path"), Kind: q.str("kind"),
		MinBytes: minBytes, Recheck: recheck, All: who == "all", Limit: limit, Cursor: q.str("cursor")})
	if e := triageError(err); e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, page)
	return nil
}

func (s *Server) triageCard(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	c, err := s.triage.Card(r.Context(), p.Access, p.UserID, f)
	if e := triageError(err); e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, c)
	return nil
}

func (s *Server) triageSimilar(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	sims, err := s.triage.Similar(r.Context(), p.Access, p.UserID, f)
	if e := triageError(err); e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, map[string]any{"folder_id": f.ID, "similar": sims})
	return nil
}

func (s *Server) triageDecide(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	var body triage.DecideRequest
	if e := decodeBody(w, r, &body); e != nil {
		return e
	}
	res, err := s.triage.Decide(r.Context(), p.Access, p.UserID, body)
	if e := triageError(err); e != nil {
		return e
	}
	s.audit(r, p, "triage_decisions", 0, "", map[string]any{"batch_id": res.BatchID, "count": len(res.Decisions), "covered": res.Covered})
	writeJSON(w, http.StatusOK, res)
	return nil
}

func (s *Server) triageUndo(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	rep, err := s.triage.UndoBatch(r.Context(), p.Access, p.UserID, id)
	if err != nil {
		if isErr(err, triage.ErrNotFound) {
			return errf(http.StatusNotFound, CodeNotFound, "no such batch")
		}
		return undoError(err)
	}
	refused := make([]map[string]any, 0, len(rep.Refused))
	for _, x := range rep.Refused {
		refused = append(refused, map[string]any{"path": x.Path, "reason": x.Reason.Error()})
	}
	s.audit(r, p, "undo", 0, "", map[string]any{"batch_id": id, "undone": rep.Undone, "refused": len(rep.Refused)})
	writeJSON(w, http.StatusOK, map[string]any{"undone": rep.Undone, "refused": refused})
	return nil
}

func (s *Server) triageStats(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "source", "since", "by")
	q.enum("by", "user", "user")
	since := s.now().AddDate(0, 0, -30)
	if v := q.str("since"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "since must be an RFC 3339 date-time").with("parameter", "since")
		}
		since = t
	}
	if q.err != nil {
		return q.err
	}
	st, err := s.triage.Stats(r.Context(), p.Access, p.UserID, q.str("source"), since)
	if e := triageError(err); e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, st)
	return nil
}

func (s *Server) triageSkip(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	var body struct {
		FolderID int64 `json:"folder_id"`
	}
	if e := decodeBody(w, r, &body); e != nil {
		return e
	}
	if err := s.triage.Skip(r.Context(), p.Access, p.UserID, body.FolderID, true); err != nil {
		return triageError(err)
	}
	writeJSON(w, http.StatusOK, map[string]any{"folder_id": body.FolderID, "skipped": true})
	return nil
}

func (s *Server) triageUnskip(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		return errf(http.StatusBadRequest, CodeBadRequest, "folder id must be a positive integer")
	}
	if err := s.triage.Skip(r.Context(), p.Access, p.UserID, id, false); err != nil {
		return triageError(err)
	}
	writeJSON(w, http.StatusOK, map[string]any{"folder_id": id, "skipped": false})
	return nil
}
