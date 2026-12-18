package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/db"
)

// viaOf names the credential of a request for the audit log.
func viaOf(p *authn.Principal) string {
	switch p.Via {
	case "session":
		return "session:" + p.Name
	case "web_token":
		return "web_token:" + p.Name
	}
	return p.Via
}

// audit appends a row for an action of an authenticated caller. A failure to write
// it is logged, never shown: the audit log records what happened, it does not gate it.
func (s *Server) audit(r *http.Request, p *authn.Principal, action string, sourceID int, path string, subject map[string]any) {
	e := db.AuditEntry{Via: "system", Action: action, PathPrefix: path, Subject: subject, IP: clientIP(r), RequestID: requestID(r)}
	if p != nil {
		e.ActorUserID, e.Via = &p.UserID, viaOf(p)
	}
	if sourceID > 0 {
		e.SourceID = &sourceID
	}
	if err := s.cfg.DB.Audit(r.Context(), e); err != nil {
		s.log.Error("writing the audit log", append([]any{"action", action, "request_id", e.RequestID}, s.causeAttrs(err)...)...)
	}
}

func requestID(r *http.Request) string {
	if info, ok := r.Context().Value(infoKey).(*reqInfo); ok {
		return info.id
	}
	return ""
}

// hashOf is a short digest of a value that must not be logged (a search text).
func hashOf(v string) string {
	sum := sha256.Sum256([]byte(v))
	return hex.EncodeToString(sum[:6])
}

type auditDTO struct {
	ID         int64          `json:"id"`
	At         string         `json:"at"`
	Actor      *string        `json:"actor"`
	Via        string         `json:"via"`
	Action     string         `json:"action"`
	Source     *string        `json:"source"`
	PathPrefix *string        `json:"path_prefix"`
	Subject    map[string]any `json:"subject"`
	IP         *string        `json:"ip"`
	RequestID  *string        `json:"request_id"`
	Outcome    string         `json:"outcome"`
}

func toAuditDTO(a db.AuditRow) auditDTO {
	if a.Subject == nil {
		a.Subject = map[string]any{}
	}
	return auditDTO{ID: a.ID, At: a.At.UTC().Format(time.RFC3339), Actor: a.Actor, Via: a.Via, Action: a.Action, Source: a.SourceCode,
		PathPrefix: a.PathPrefix, Subject: a.Subject, IP: a.IP, RequestID: a.RequestID, Outcome: a.Outcome}
}

// GET /api/v1/audit?action=&actor=&since=&until=&limit=&offset=&format=
//
// What an administrator may read; format=jsonl streams it as JSON lines, newest first,
// for the operator's collector.
func (s *Server) audits(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	return s.auditList(w, r, p, false)
}

// GET /api/v1/audit/mine: what the caller did.
func (s *Server) auditMine(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	return s.auditList(w, r, p, true)
}

func (s *Server) auditList(w http.ResponseWriter, r *http.Request, p *authn.Principal, mine bool) *apiError {
	allowed := []string{"action", "since", "until", "limit", "offset", "format"}
	if !mine {
		allowed = append(allowed, "actor")
	}
	q := newQuery(r, allowed...)
	limit := q.integer("limit", 100, 1, 1000)
	offset := q.integer("offset", 0, 0, 1_000_000)
	format := q.enum("format", "json", "json", "jsonl")
	parse := func(name string) time.Time {
		v := q.str(name)
		if v == "" {
			return time.Time{}
		}
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			q.fail(errf(http.StatusUnprocessableEntity, CodeInvalidQuery, name+" must be an RFC 3339 time").with("parameter", name))
		}
		return t
	}
	f := db.AuditFilter{Action: q.str("action"), Mine: mine, Limit: limit, Offset: offset, Since: parse("since"), Until: parse("until")}
	if !mine {
		f.Actor = q.str("actor")
	}
	if q.err != nil {
		return q.err
	}
	if !mine {
		if e := requireSomewhere(p, "admin"); e != nil {
			return e
		}
	}
	rows, total, err := s.cfg.DB.ListAudit(r.Context(), p.Access, f)
	if err != nil {
		return internalErr(err)
	}
	if format == "jsonl" {
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w)
		for _, a := range rows {
			_ = enc.Encode(toAuditDTO(a))
		}
		return nil
	}
	out := make([]auditDTO, 0, len(rows))
	for _, a := range rows {
		out = append(out, toAuditDTO(a))
	}
	writeJSON(w, http.StatusOK, map[string]any{"total": total, "entries": out})
	return nil
}

// POST /api/v1/decisions/{id}/undo
func (s *Server) undoDecision(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		return errf(http.StatusBadRequest, CodeBadRequest, "decision id must be a positive integer")
	}
	x, err := s.cfg.DB.UndoDecision(r.Context(), p.Access, id, p.UserID)
	if e := undoError(err); e != nil {
		return e
	}
	s.audit(r, p, "undo", x.SourceID, x.Path, map[string]any{"decision_id": x.ID})
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// POST /api/v1/decision-batches/{id}/undo
func (s *Server) undoBatch(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		return errf(http.StatusBadRequest, CodeBadRequest, "batch id must be a positive integer")
	}
	rep, err := s.cfg.DB.UndoBatch(r.Context(), p.Access, id, p.UserID)
	if e := undoError(err); e != nil {
		return e
	}
	refused := make([]map[string]any, 0, len(rep.Refused))
	for _, x := range rep.Refused {
		refused = append(refused, map[string]any{"path": x.Path, "reason": x.Reason.Error()})
	}
	s.audit(r, p, "undo", 0, "", map[string]any{"batch_id": id, "undone": rep.Undone, "refused": len(rep.Refused)})
	writeJSON(w, http.StatusOK, map[string]any{"undone": rep.Undone, "refused": refused})
	return nil
}

func undoError(err error) *apiError {
	switch {
	case err == nil:
		return nil
	case isErr(err, db.ErrNotFound):
		return errf(http.StatusNotFound, CodeNotFound, "no such decision")
	case isErr(err, db.ErrNotAuthor):
		return errf(http.StatusForbidden, CodeForbidden, err.Error())
	case isErr(err, db.ErrNotLatest):
		return errf(http.StatusConflict, CodeConflict, err.Error())
	case isErr(err, db.ErrNotUndoable):
		return errf(http.StatusConflict, CodeConflict, err.Error())
	}
	return internalErr(err)
}

type sideDTO struct {
	DecisionID  int64  `json:"decision_id"`
	User        string `json:"user"`
	DisplayName string `json:"display_name"`
	Kind        string `json:"kind"`
	Theme       string `json:"theme"`
	Note        string `json:"note"`
	At          string `json:"at"`
}

type conflictDTO struct {
	Source string    `json:"source"`
	Path   string    `json:"path"`
	Sides  []sideDTO `json:"sides"`
}

func toConflictDTO(c db.Conflict, source string) conflictDTO {
	out := conflictDTO{Source: source, Path: c.Path, Sides: []sideDTO{}}
	for _, sd := range c.Sides {
		out.Sides = append(out.Sides, sideDTO{DecisionID: sd.DecisionID, User: sd.Username, DisplayName: sd.DisplayName, Kind: sd.Kind, Theme: sd.Theme, Note: sd.Note, At: sd.At.UTC().Format(time.RFC3339)})
	}
	return out
}

// GET /api/v1/classification/conflicts?source=&limit=&offset=
//
// Folders two people decided differently: the latest decision of each author.
func (s *Server) conflicts(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "source", "limit", "offset")
	limit := q.integer("limit", 100, 1, 500)
	offset := q.integer("offset", 0, 0, 1_000_000)
	if q.err != nil {
		return q.err
	}
	list, total, err := s.cfg.DB.ListConflicts(r.Context(), p.Access, q.str("source"), limit, offset)
	if err != nil {
		return internalErr(err)
	}
	out := make([]conflictDTO, 0, len(list))
	for _, c := range list {
		out = append(out, toConflictDTO(c, c.SourceCode))
	}
	writeJSON(w, http.StatusOK, map[string]any{"total": total, "conflicts": out})
	return nil
}

var _ = fmt.Sprintf
