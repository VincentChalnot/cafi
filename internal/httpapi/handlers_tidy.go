package httpapi

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/duplicates"
	"github.com/VincentChalnot/cafi/internal/tidy"
)

// tidyRoutes are the tidy plan endpoints (spec 09 §10, capability "tidy") and the duplicate cluster
// decision (spec 10 §B, capability "duplicates.decide").
func (s *Server) tidyRoutes() []route {
	return []route{
		{pattern: "POST /api/v1/plans", h: s.createPlan},
		{pattern: "GET /api/v1/plans", h: s.listPlans},
		{pattern: "GET /api/v1/plans/{id}", h: s.getPlan},
		{pattern: "PATCH /api/v1/plans/{id}", h: s.patchPlan},
		{pattern: "POST /api/v1/plans/{id}/regenerate", h: s.regeneratePlan},
		{pattern: "GET /api/v1/plans/{id}/ops", h: s.listOps},
		{pattern: "GET /api/v1/plans/{id}/tree", h: s.planTree},
		{pattern: "GET /api/v1/plans/{id}/ops/{op}", h: s.getOp},
		{pattern: "PATCH /api/v1/plans/{id}/ops/{op}", h: s.patchOp},
		{pattern: "POST /api/v1/plans/{id}/bulk", h: s.bulkOps},
		{pattern: "POST /api/v1/plans/{id}/bulk/{batch}/undo", h: s.undoBulk},
		{pattern: "POST /api/v1/plans/{id}/refresh", h: s.refreshPlan},
		{pattern: "POST /api/v1/plans/{id}/approve", h: s.approvePlan},
		{pattern: "GET /api/v1/plans/{id}/revisions", h: s.listRevisions},
		{pattern: "GET /api/v1/plans/{id}/revisions/{rev}", h: s.getRevision},
		{pattern: "GET /api/v1/plans/{id}/revisions/{rev}/export", h: s.exportRevision},
		{pattern: "GET /api/v1/plans/{id}/events", h: s.planEvents},
		{pattern: "POST /api/v1/duplicates/clusters/{id}/decision", h: s.decideCluster},
		{pattern: "GET /api/v1/duplicates/reviews", h: s.dedupReviews},
	}
}

func tidyError(err error) *apiError {
	switch {
	case err == nil:
		return nil
	case isErr(err, tidy.ErrNotFound):
		return errf(http.StatusNotFound, CodeNotFound, "no such plan, operation or revision")
	case isErr(err, tidy.ErrForbidden):
		return errf(http.StatusForbidden, CodeForbidden, trimSentinel(err, tidy.ErrForbidden))
	case isErr(err, tidy.ErrInvalid):
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, trimSentinel(err, tidy.ErrInvalid))
	case isErr(err, tidy.ErrConflict), isErr(err, tidy.ErrBlocked), isErr(err, tidy.ErrStale):
		return errf(http.StatusConflict, CodeConflict, err.Error())
	}
	return internalErr(err)
}

// trimSentinel drops the "invalid: " prefix of a wrapped sentinel so messages read as sentences.
func trimSentinel(err, sentinel error) string {
	return strings.TrimPrefix(err.Error(), sentinel.Error()+": ")
}

func pathID(r *http.Request, name string) (int64, *apiError) {
	id, err := strconv.ParseInt(r.PathValue(name), 10, 64)
	if err != nil || id < 1 {
		return 0, errf(http.StatusBadRequest, CodeBadRequest, name+" must be a positive integer")
	}
	return id, nil
}

func isoTime(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// ---- DTOs ----

type planScopeDTO struct {
	Sources    []string `json:"sources"`
	PathPrefix string   `json:"path_prefix"`
	Kinds      []string `json:"kinds"`
	Manual     bool     `json:"manual"`
}

type planSummaryDTO struct {
	Operations      int                       `json:"operations"`
	ByKind          map[string]map[string]int `json:"by_kind"`
	BytesToMove     int64                     `json:"bytes_to_move"`
	BytesQuarantine int64                     `json:"bytes_to_quarantine"`
	Blocked         int                       `json:"blocked"`
	Stale           int                       `json:"stale"`
	Skipped         map[string]int            `json:"skipped,omitempty"`
	Waiting         *int                      `json:"waiting_for_a_validated_theme,omitempty"`
}

type planDTO struct {
	ID         int64          `json:"id"`
	Name       string         `json:"name"`
	Status     string         `json:"status"`
	Scope      planScopeDTO   `json:"scope"`
	Layout     string         `json:"layout"`
	Taxonomy   string         `json:"taxonomy"`
	Generation int            `json:"generation"`
	CreatedBy  string         `json:"created_by"`
	CreatedAt  string         `json:"created_at"`
	UpdatedAt  string         `json:"updated_at"`
	Summary    planSummaryDTO `json:"summary"`
}

func toPlanDTO(o tidy.PlanOverview) planDTO {
	kinds := o.Scope.Kinds
	if kinds == nil {
		kinds = []string{}
	}
	byKind := o.Summary.ByKind
	if byKind == nil {
		byKind = map[string]map[string]int{}
	}
	return planDTO{ID: o.ID, Name: o.Name, Status: o.Status, Scope: planScopeDTO{Sources: o.Scope.Sources, PathPrefix: o.Scope.PathPrefix, Kinds: kinds, Manual: o.Scope.Manual},
		Layout: o.LayoutHash, Taxonomy: o.TaxonomyVer, Generation: o.Generation, CreatedBy: o.Creator, CreatedAt: isoTime(o.CreatedAt), UpdatedAt: isoTime(o.UpdatedAt),
		Summary: planSummaryDTO{Operations: o.Summary.Operations, ByKind: byKind, BytesToMove: o.Summary.BytesToMove, BytesQuarantine: o.Summary.BytesQuarantine,
			Blocked: o.Summary.Blocked, Stale: o.Summary.Stale, Skipped: o.Summary.Skipped, Waiting: o.Summary.Waiting}}
}

type staleDTO struct {
	At     string `json:"at"`
	Reason string `json:"reason"`
}

type opDTO struct {
	ID              int64           `json:"id"`
	Seq             int             `json:"seq"`
	Kind            string          `json:"kind"`
	State           string          `json:"state"`
	NodeType        string          `json:"node_type"`
	Source          string          `json:"source"`
	SrcPath         string          `json:"src_path"`
	DstSource       *string         `json:"dst_source"`
	DstPath         *string         `json:"dst_path"`
	ProposedDstPath *string         `json:"proposed_dst_path"`
	Blake3          *string         `json:"blake3"`
	Confidence      float64         `json:"confidence"`
	ImpactBytes     int64           `json:"impact_bytes"`
	ImpactFiles     int             `json:"impact_files"`
	Basis           tidy.Basis      `json:"basis"`
	Rationale       map[string]any  `json:"rationale"`
	Conflicts       []tidy.Conflict `json:"conflicts"`
	DependsOn       []int64         `json:"depends_on"`
	BatchID         *int64          `json:"batch_id"`
	Stale           *staleDTO       `json:"stale"`
	StateBy         *string         `json:"state_by"`
	StateAt         *string         `json:"state_at"`
	Note            string          `json:"note"`
	Events          []tidyEventDTO  `json:"events,omitempty"`
}

type tidyEventDTO struct {
	ID      int64          `json:"id"`
	OpID    int64          `json:"op_id"`
	At      string         `json:"at"`
	User    *string        `json:"user"`
	Event   string         `json:"event"`
	From    *string        `json:"from_state"`
	To      *string        `json:"to_state"`
	Patch   map[string]any `json:"patch"`
	BatchID *int64         `json:"batch_id"`
}

func toOpDTO(o tidy.OpRow) opDTO {
	d := opDTO{ID: o.ID, Seq: o.Seq, Kind: o.Kind, State: o.State, NodeType: o.NodeType, Source: o.SrcSource, SrcPath: o.SrcPath, DstSource: o.DstSource, DstPath: o.DstPath,
		ProposedDstPath: o.ProposedDstPath, Blake3: o.Blake3, Confidence: 1 - o.Uncertainty, ImpactBytes: o.ImpactBytes, ImpactFiles: o.ImpactFiles, Basis: o.Basis,
		Rationale: o.Rationale, Conflicts: o.Conflicts, DependsOn: o.DependsOn, BatchID: o.BatchID, StateBy: o.StateBy, Note: o.Note}
	if d.Conflicts == nil {
		d.Conflicts = []tidy.Conflict{}
	}
	if d.DependsOn == nil {
		d.DependsOn = []int64{}
	}
	if d.Rationale == nil {
		d.Rationale = map[string]any{}
	}
	if o.StaleAt != nil {
		d.Stale = &staleDTO{At: isoTime(*o.StaleAt), Reason: deref(o.StaleReason)}
	}
	if o.StateAt != nil {
		t := isoTime(*o.StateAt)
		d.StateAt = &t
	}
	return d
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func toEventDTOs(evs []tidy.EventRow) []tidyEventDTO {
	out := make([]tidyEventDTO, 0, len(evs))
	for _, e := range evs {
		if e.Patch == nil {
			e.Patch = map[string]any{}
		}
		out = append(out, tidyEventDTO{ID: e.ID, OpID: e.OpID, At: e.At, User: e.User, Event: e.Event, From: e.From, To: e.To, Patch: e.Patch, BatchID: e.BatchID})
	}
	return out
}

// ---- plans ----

type createPlanBody struct {
	Name  string `json:"name"`
	Scope struct {
		Sources    []string `json:"sources"`
		PathPrefix string   `json:"path_prefix"`
		Kinds      []string `json:"kinds"`
	} `json:"scope"`
}

func (s *Server) createPlan(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	var b createPlanBody
	if e := decodeBody(w, r, &b); e != nil {
		return e
	}
	plan, ch, err := s.cfg.Tidy.CreatePlan(r.Context(), p.Access, p.UserID, tidy.CreateRequest{Name: b.Name, Sources: b.Scope.Sources, PathPrefix: b.Scope.PathPrefix, Kinds: b.Scope.Kinds})
	if e := tidyError(err); e != nil {
		return e
	}
	ov, err := s.cfg.Tidy.Overview(r.Context(), p.Access, plan.ID)
	if e := tidyError(err); e != nil {
		return e
	}
	s.audit(r, p, "plan_create", 0, b.Scope.PathPrefix, map[string]any{"plan_id": plan.ID, "operations": ov.Summary.Operations, "sources": plan.Scope.Sources})
	writeJSON(w, http.StatusCreated, map[string]any{"plan": toPlanDTO(*ov), "changes": ch})
	return nil
}

func (s *Server) listPlans(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	plans, err := s.cfg.Tidy.ListPlans(r.Context(), p.Access)
	if e := tidyError(err); e != nil {
		return e
	}
	out := make([]planDTO, 0, len(plans))
	for _, o := range plans {
		out = append(out, toPlanDTO(o))
	}
	writeJSON(w, http.StatusOK, map[string]any{"plans": out})
	return nil
}

func (s *Server) getPlan(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	ov, err := s.cfg.Tidy.Overview(r.Context(), p.Access, id)
	if e := tidyError(err); e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, toPlanDTO(*ov))
	return nil
}

func (s *Server) patchPlan(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	var b struct {
		Status string `json:"status"`
		Name   string `json:"name"`
	}
	if e := decodeBody(w, r, &b); e != nil {
		return e
	}
	if err := s.cfg.Tidy.UpdatePlan(r.Context(), p.Access, id, b.Name, b.Status); err != nil {
		return tidyError(err)
	}
	ov, err := s.cfg.Tidy.Overview(r.Context(), p.Access, id)
	if e := tidyError(err); e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, toPlanDTO(*ov))
	return nil
}

func (s *Server) regeneratePlan(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	ch, err := s.cfg.Tidy.Regenerate(r.Context(), p.Access, p.UserID, id)
	if e := tidyError(err); e != nil {
		return e
	}
	s.audit(r, p, "plan_regenerate", 0, "", map[string]any{"plan_id": id, "added": ch.Added, "stale": ch.Stale, "retargeted": ch.Retargeted})
	writeJSON(w, http.StatusOK, ch)
	return nil
}

// ---- operations ----

func opFilterFrom(q *query) tidy.OpFilter {
	split := func(name string) []string {
		var out []string
		for _, v := range q.v[name] {
			for _, x := range strings.Split(v, ",") {
				if x = strings.TrimSpace(x); x != "" {
					out = append(out, x)
				}
			}
		}
		return out
	}
	f := tidy.OpFilter{States: split("state"), Kinds: split("kind"), Path: q.str("path"),
		Side: q.enum("side", "source", "source", "target"), Conflict: q.enum("conflict", "", "blocking", "any", "none"),
		Order: q.enum("order", "", "-impact", "path", "confidence"),
		Limit: q.integer("limit", 100, 1, 500), Offset: q.integer("offset", 0, 0, 1<<30)}
	if v := q.str("stale"); v != "" {
		b := v == "true"
		if v != "true" && v != "false" {
			q.fail(errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "stale must be true or false"))
		}
		f.Stale = &b
	}
	if v := q.str("min_confidence"); v != "" {
		c, err := strconv.ParseFloat(v, 64)
		if err != nil || c < 0 || c > 1 {
			q.fail(errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "min_confidence must be a number between 0 and 1"))
		}
		f.MinConfidence = &c
	}
	return f
}

func (s *Server) listOps(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	q := newQuery(r, "state", "kind", "path", "side", "conflict", "stale", "min_confidence", "order", "limit", "offset")
	f := opFilterFrom(q)
	if q.err != nil {
		return q.err
	}
	rows, total, err := s.cfg.Tidy.ListOps(r.Context(), p.Access, id, f)
	if e := tidyError(err); e != nil {
		return e
	}
	ops := make([]opDTO, 0, len(rows))
	for _, o := range rows {
		ops = append(ops, toOpDTO(o))
	}
	writeJSON(w, http.StatusOK, map[string]any{"operations": ops, "total": total, "limit": f.Limit, "offset": f.Offset})
	return nil
}

func (s *Server) getOp(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	opID, e := pathID(r, "op")
	if e != nil {
		return e
	}
	d, err := s.cfg.Tidy.GetOp(r.Context(), p.Access, id, opID)
	if e := tidyError(err); e != nil {
		return e
	}
	dto := toOpDTO(d.OpRow)
	dto.Events = toEventDTOs(d.Events)
	writeJSON(w, http.StatusOK, dto)
	return nil
}

func (s *Server) patchOp(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	opID, e := pathID(r, "op")
	if e != nil {
		return e
	}
	var b struct {
		State     *string `json:"state"`
		DstPath   *string `json:"dst_path"`
		Collision *string `json:"collision"`
		Note      *string `json:"note"`
	}
	if e := decodeBody(w, r, &b); e != nil {
		return e
	}
	res, err := s.cfg.Tidy.PatchOp(r.Context(), p.Access, p.UserID, id, opID, tidy.OpPatch{State: b.State, DstPath: b.DstPath, Collision: b.Collision, Note: b.Note})
	if e := tidyError(err); e != nil {
		return e
	}
	if res.AcceptRefused != "" {
		msg := "the operation is blocked by a conflict: edit its target or resolve the conflict first"
		if res.AcceptRefused == "stale" {
			msg = "the operation is stale: refresh it first"
		}
		return errf(http.StatusConflict, CodeConflict, msg).with("reason", res.AcceptRefused).with("operation", toOpDTO(*res.Op))
	}
	writeJSON(w, http.StatusOK, toOpDTO(*res.Op))
	return nil
}

type bulkBody struct {
	Filter struct {
		State         []string `json:"state"`
		Kind          []string `json:"kind"`
		Path          string   `json:"path"`
		Side          string   `json:"side"`
		Conflict      string   `json:"conflict"`
		Stale         *bool    `json:"stale"`
		MinConfidence *float64 `json:"min_confidence"`
	} `json:"filter"`
	Action string `json:"action"`
}

func (s *Server) bulkOps(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	var b bulkBody
	if e := decodeBody(w, r, &b); e != nil {
		return e
	}
	f := tidy.OpFilter{States: b.Filter.State, Kinds: b.Filter.Kind, Path: b.Filter.Path, Side: b.Filter.Side, Conflict: b.Filter.Conflict, Stale: b.Filter.Stale, MinConfidence: b.Filter.MinConfidence}
	if f.Side != "" && f.Side != "source" && f.Side != "target" {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "side must be source or target")
	}
	res, err := s.cfg.Tidy.Bulk(r.Context(), p.Access, p.UserID, id, tidy.BulkRequest{Filter: f, Action: b.Action})
	if e := tidyError(err); e != nil {
		return e
	}
	s.audit(r, p, "plan_bulk", 0, b.Filter.Path, map[string]any{"plan_id": id, "action": b.Action, "batch_id": res.BatchID, "changed": res.Changed})
	writeJSON(w, http.StatusOK, res)
	return nil
}

func (s *Server) undoBulk(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	batch, e := pathID(r, "batch")
	if e != nil {
		return e
	}
	restored, left, err := s.cfg.Tidy.UndoBatch(r.Context(), p.Access, p.UserID, id, batch)
	if e := tidyError(err); e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, map[string]any{"restored": restored, "left_alone": left})
	return nil
}

func (s *Server) refreshPlan(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	q := newQuery(r, "path", "side")
	f := tidy.OpFilter{Path: q.str("path"), Side: q.enum("side", "source", "source", "target")}
	if q.err != nil {
		return q.err
	}
	res, err := s.cfg.Tidy.Refresh(r.Context(), p.Access, p.UserID, id, f)
	if e := tidyError(err); e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, res)
	return nil
}

func (s *Server) planTree(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	q := newQuery(r, "side", "path")
	side := q.enum("side", "target", "source", "target")
	if q.err != nil {
		return q.err
	}
	nodes, err := s.cfg.Tidy.Tree(r.Context(), p.Access, id, side, q.str("path"))
	if e := tidyError(err); e != nil {
		return e
	}
	if nodes == nil {
		nodes = []tidy.TreeNode{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"side": side, "path": strings.Trim(q.str("path"), "/"), "nodes": nodes})
	return nil
}

func (s *Server) planEvents(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	q := newQuery(r, "limit")
	limit := q.integer("limit", 100, 1, 1000)
	if q.err != nil {
		return q.err
	}
	evs, err := s.cfg.Tidy.Events(r.Context(), p.Access, id, limit)
	if e := tidyError(err); e != nil {
		return e
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": toEventDTOs(evs)})
	return nil
}

// ---- approval ----

func (s *Server) approvePlan(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	var b struct {
		Scope struct {
			Path string `json:"path"`
			Side string `json:"side"`
		} `json:"scope"`
		Note string `json:"note"`
	}
	if e := decodeOptionalBody(w, r, &b); e != nil {
		return e
	}
	res, err := s.cfg.Tidy.Approve(r.Context(), p.Access, p.UserID, id, tidy.ApproveRequest{Path: b.Scope.Path, Side: b.Scope.Side, Note: b.Note})
	if e := tidyError(err); e != nil {
		return e
	}
	s.audit(r, p, "plan_approve", 0, b.Scope.Path, map[string]any{"plan_id": id, "rev": res.Revision.Rev, "sha256": res.Revision.SHA256, "operations": len(res.Revision.Ops)})
	writeJSON(w, http.StatusCreated, map[string]any{"revision": res.Revision, "excluded": res.Excluded})
	return nil
}

func (s *Server) listRevisions(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	revs, err := s.cfg.Tidy.Revisions(r.Context(), p.Access, id)
	if e := tidyError(err); e != nil {
		return e
	}
	type item struct {
		Rev        int    `json:"rev"`
		SHA256     string `json:"sha256"`
		ApprovedBy string `json:"approved_by"`
		ApprovedAt string `json:"approved_at"`
		Note       string `json:"note"`
		Operations int    `json:"operations"`
		Partial    bool   `json:"partial"`
		ReviewOnly bool   `json:"review_only"`
	}
	out := make([]item, 0, len(revs))
	for _, v := range revs {
		out = append(out, item{Rev: v.Rev, SHA256: v.SHA256, ApprovedBy: v.ApprovedBy, ApprovedAt: isoTime(v.ApprovedAt), Note: v.Note, Operations: len(v.Ops), Partial: v.Partial, ReviewOnly: v.ReviewOnly})
	}
	writeJSON(w, http.StatusOK, map[string]any{"revisions": out})
	return nil
}

func (s *Server) revision(r *http.Request, p *authn.Principal) (*tidy.Revision, *apiError) {
	id, e := pathID(r, "id")
	if e != nil {
		return nil, e
	}
	rev, e := pathID(r, "rev")
	if e != nil {
		return nil, e
	}
	v, err := s.cfg.Tidy.GetRevision(r.Context(), p.Access, id, int(rev))
	return v, tidyError(err)
}

func (s *Server) getRevision(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "format")
	format := q.enum("format", "json", "json", "md")
	if q.err != nil {
		return q.err
	}
	v, e := s.revision(r, p)
	if e != nil {
		return e
	}
	if format == "md" {
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		_, _ = w.Write(tidy.RenderMarkdown(v))
		return nil
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(tidy.RenderJSON(v))
	return nil
}

func (s *Server) exportRevision(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	v, e := s.revision(r, p)
	if e != nil {
		return e
	}
	if v.Partial {
		return errf(http.StatusForbidden, CodeForbidden, "exporting a revision needs access to all of its operations")
	}
	if v.ReviewOnly {
		return errf(http.StatusConflict, CodeConflict, "this revision was approved before revisions carried their verification basis: it is review-only; approve the plan again to export it")
	}
	s.audit(r, p, "plan_export", 0, "", map[string]any{"plan_id": v.PlanID, "rev": v.Rev, "sha256": v.SHA256})
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="plan-`+strconv.FormatInt(v.PlanID, 10)+`-rev-`+strconv.Itoa(v.Rev)+`.json"`)
	_, _ = w.Write(tidy.RenderJSON(v))
	return nil
}

// ---- duplicate clusters ----

func (s *Server) decideCluster(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := pathID(r, "id")
	if e != nil {
		return e
	}
	var b struct {
		Action string   `json:"action"`
		Keep   []string `json:"keep"`
		PlanID int64    `json:"plan_id"`
	}
	if e := decodeBody(w, r, &b); e != nil {
		return e
	}
	res, err := s.cfg.Tidy.ResolveCluster(r.Context(), p.Access, p.UserID, &duplicates.Store{Pool: s.cfg.DB.Pool}, id, tidy.ResolveRequest{Action: b.Action, Keep: b.Keep, PlanID: b.PlanID})
	if e := tidyError(err); e != nil {
		return e
	}
	s.audit(r, p, "dedup_decide", 0, "", map[string]any{"cluster_id": id, "action": b.Action, "operations": res.Created, "plan_id": res.PlanID})
	writeJSON(w, http.StatusOK, res)
	return nil
}

func (s *Server) dedupReviews(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "cluster_id", "limit")
	limit := q.integer("limit", 100, 1, 1000)
	cluster := int64(q.integer("cluster_id", 0, 0, 1<<30))
	if q.err != nil {
		return q.err
	}
	rows, err := s.cfg.Tidy.Reviews(r.Context(), p.Access, &duplicates.Store{Pool: s.cfg.DB.Pool}, cluster, limit)
	if e := tidyError(err); e != nil {
		return e
	}
	if rows == nil {
		rows = []tidy.Review{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"reviews": rows})
	return nil
}
