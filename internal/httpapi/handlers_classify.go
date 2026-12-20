package httpapi

import (
	"context"
	"errors"
	"fmt"
	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/authz"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
)

// The review API (specs 02, C8): the decisions the classification took, the
// score computed next to them, the lists a human goes through, the actions that
// settle them, the theme taxonomy, a Markdown export and the dashboard. Reads
// need any scope; every action needs the "admin" scope.

// ScopeAdmin may change things; any valid web token may read.
const (
	ScopeAdmin = "admin"
	ScopeRead  = "read"
)

// requirePerm checks that the caller holds a permission on a folder it can already see.
func requirePerm(p *authn.Principal, perm authz.Perm, f *db.Folder) *apiError {
	if !p.Access.Can(perm, f.SourceID, f.Path) {
		return errf(http.StatusForbidden, CodeForbidden, "you do not have the "+string(perm)+" permission on this folder").with("permission", string(perm))
	}
	return nil
}

// requireSomewhere checks a permission held on at least one source: for the
// caller's own taxonomy, which has no folder to hold it on.
func requireSomewhere(p *authn.Principal, perm authz.Perm) *apiError {
	if !p.Access.CanSomewhere(perm) {
		return errf(http.StatusForbidden, CodeForbidden, "you do not have the "+string(perm)+" permission on any source").with("permission", string(perm))
	}
	return nil
}

func requireAdmin(p *authn.Principal) *apiError {
	if p.Scope != ScopeAdmin {
		return errf(http.StatusForbidden, CodeForbidden, "this token cannot change anything: it needs the admin scope").with("scope", p.Scope)
	}
	return nil
}

// classificationDTO is the compact classification carried by every folder.
type classificationDTO struct {
	Kind        string  `json:"kind"`
	Theme       string  `json:"theme"`
	Confidence  float64 `json:"confidence"`
	Source      string  `json:"source"`
	NeedsReview bool    `json:"needs_review"`
	// ReviewReason is content_changed for a human decision whose folder changed a
	// lot after it was taken; null otherwise.
	ReviewReason *string `json:"review_reason"`
	DecidedAt    string  `json:"decided_at"`
	// Score is the coherence score computed without the model.
	Score *float64 `json:"score"`
	// Candidate: the score says this folder is a thematic block.
	Candidate bool `json:"candidate"`
	// Disagreement: candidate_vs_llm or low_vs_block; null when score and verdict agree.
	Disagreement *string `json:"disagreement"`
	// Reasons are the model's reasons for the verdict, or the note of a human decision; only the review list fills
	// them, and only when there are some.
	Reasons []string `json:"reasons,omitempty"`
}

func toClassificationDTO(c *db.FolderClass) *classificationDTO {
	if c == nil {
		return nil
	}
	return &classificationDTO{Kind: c.Kind, Theme: c.Theme, Confidence: round3(c.Confidence), Source: c.Source, NeedsReview: c.NeedsReview, ReviewReason: c.ReviewReason,
		DecidedAt: c.DecidedAt.UTC().Format(time.RFC3339), Score: round3p(c.Score), Candidate: c.Candidate, Disagreement: c.Disagreement}
}

// round3 drops the noise of single-precision storage (0.9 is stored as 0.89999998).
func round3(f float64) float64 { return math.Round(f*1000) / 1000 }

func round3p(f *float64) *float64 {
	if f == nil {
		return nil
	}
	r := round3(*f)
	return &r
}

type decisionDTO struct {
	ID             int64    `json:"id"`
	NodeType       string   `json:"node_type"`
	Path           string   `json:"path"`
	Kind           string   `json:"kind"`
	Theme          string   `json:"theme"`
	Confidence     float64  `json:"confidence"`
	Reasons        []string `json:"reasons"`
	Source         string   `json:"source"`
	NeedsReview    bool     `json:"needs_review"`
	PromptVersion  string   `json:"prompt_version"`
	Model          string   `json:"model"`
	Note           string   `json:"note"`
	CreatedAt      string   `json:"created_at"`
	SummaryVersion int      `json:"summary_version"`
	// DecidedBy is the author of a human decision; BatchID the bulk action it belongs to.
	DecidedBy *string `json:"decided_by"`
	BatchID   *int64  `json:"batch_id"`
}

// withAuthors fills the author names of decisions.
func (s *Server) withAuthors(ctx context.Context, ds []decisionDTO, src []db.Decision) {
	var ids []int
	for _, d := range src {
		if d.DecidedBy != nil {
			ids = append(ids, *d.DecidedBy)
		}
	}
	names, err := s.cfg.DB.UserNames(ctx, ids)
	if err != nil {
		return
	}
	for i, d := range src {
		if d.DecidedBy != nil {
			if n, ok := names[*d.DecidedBy]; ok {
				ds[i].DecidedBy = &n
			}
		}
	}
}

func toDecisionDTO(d db.Decision) decisionDTO {
	r := d.Reasons
	if r == nil {
		r = []string{}
	}
	return decisionDTO{ID: d.ID, NodeType: d.NodeType, Path: d.Path, Kind: d.Kind, Theme: d.Theme, Confidence: round3(d.Confidence), Reasons: r, Source: d.Source,
		NeedsReview: d.NeedsReview, PromptVersion: d.PromptVersion, Model: d.Model, Note: d.Note, CreatedAt: d.CreatedAt.UTC().Format(time.RFC3339), SummaryVersion: d.SummaryVersion, BatchID: d.BatchID}
}

type coherenceDTO struct {
	Score             float64  `json:"score"`
	ThemeShare        *float64 `json:"theme_share"`
	DateScore         *float64 `json:"date_score"`
	PrefixScore       *float64 `json:"prefix_score"`
	ChildrenDecided   int      `json:"children_decided"`
	Candidate         bool     `json:"candidate"`
	SameThemeChildren bool     `json:"same_theme_children"`
	Disagreement      *string  `json:"disagreement"`
	ComputedAt        string   `json:"computed_at"`
}

type queueDTO struct {
	Status         string  `json:"status"`
	Attempts       int     `json:"attempts"`
	Priority       int     `json:"priority"`
	AvailableAfter string  `json:"available_after"`
	LastError      *string `json:"last_error"`
}

// GET /api/v1/folders/{id}/classification
func (s *Server) folderClassification(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	ctx := r.Context()
	hist, err := s.cfg.DB.Decisions(ctx, p.Access, f.SourceID, db.NodeFolder, f.Path, 50)
	if err != nil {
		return internalErr(err)
	}
	history := make([]decisionDTO, 0, len(hist))
	for _, d := range hist {
		history = append(history, toDecisionDTO(d))
	}
	s.withAuthors(ctx, history, hist)
	var current *decisionDTO
	if cur, err := s.cfg.DB.CurrentDecision(ctx, f.SourceID, db.NodeFolder, f.Path); err != nil {
		return internalErr(err)
	} else if cur != nil {
		d := toDecisionDTO(*cur)
		one := []decisionDTO{d}
		s.withAuthors(ctx, one, []db.Decision{*cur})
		current = &one[0]
	}
	var coh *coherenceDTO
	if c, err := s.cfg.DB.GetCoherence(ctx, f.SourceID, f.Path); err != nil {
		return internalErr(err)
	} else if c != nil {
		coh = &coherenceDTO{Score: round3(c.Score), ThemeShare: round3p(c.ThemeShare), DateScore: round3p(c.DateScore), PrefixScore: round3p(c.PrefixScore), ChildrenDecided: c.ChildrenDecided,
			Candidate: c.Candidate, SameThemeChildren: c.SameThemeChildren, Disagreement: c.Disagreement, ComputedAt: c.ComputedAt.UTC().Format(time.RFC3339)}
	}
	var queue *queueDTO
	if q, err := s.cfg.DB.ClassifyQueueFor(ctx, p.Access, f.SourceID, f.Path); err != nil {
		return internalErr(err)
	} else if q != nil {
		queue = &queueDTO{Status: q.Status, Attempts: q.Attempts, Priority: q.Priority, AvailableAfter: q.AvailableAfter.UTC().Format(time.RFC3339), LastError: q.LastError}
	}
	fds, err := s.cfg.DB.FileDecisions(ctx, p.Access, f.SourceID, f.Path, 200)
	if err != nil {
		return internalErr(err)
	}
	files := make([]decisionDTO, 0, len(fds))
	for _, d := range fds {
		files = append(files, toDecisionDTO(d))
	}
	s.withAuthors(ctx, files, fds)
	var conflict *conflictDTO
	if c, err := s.cfg.DB.ConflictOn(ctx, p.Access, f.SourceID, db.NodeFolder, f.Path); err != nil {
		return internalErr(err)
	} else if c != nil {
		d := toConflictDTO(*c, f.SourceCode)
		conflict = &d
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"folder_id": f.ID, "current": current, "history": history, "coherence": coh, "queue": queue, "files": files, "conflict": conflict,
	})
	return nil
}

type correctionBody struct {
	Kind  string `json:"kind"`
	Theme string `json:"theme"`
	Note  string `json:"note"`
}

// POST /api/v1/folders/{id}/classification: a human decision.
func (s *Server) correctFolder(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	var body correctionBody
	if e := decodeBody(w, r, &body); e != nil {
		return e
	}
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	if e := requirePerm(p, authz.Decide, f); e != nil {
		return e
	}
	body.Kind, body.Theme, body.Note = strings.TrimSpace(body.Kind), strings.TrimSpace(body.Theme), strings.TrimSpace(body.Note)
	if len(body.Theme) > 80 || len(body.Note) > 1000 {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "theme is limited to 80 characters and note to 1000")
	}
	had, _ := s.cfg.DB.HasConflict(r.Context(), f.SourceID, db.NodeFolder, f.Path)
	id, err := s.curator.Correct(r.Context(), p.UserID, f.SourceID, db.NodeFolder, f.Path, body.Kind, body.Theme, body.Note)
	if err != nil {
		return curatorError(err)
	}
	s.auditDecision(r, p, f, id, had)
	return s.decisionCreated(w, r, f, id)
}

// POST /api/v1/folders/{id}/classification/validate: confirm the verdict.
func (s *Server) validateFolder(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	var body struct {
		Note string `json:"note"`
	}
	if e := decodeOptionalBody(w, r, &body); e != nil {
		return e
	}
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	if e := requirePerm(p, authz.Decide, f); e != nil {
		return e
	}
	had, _ := s.cfg.DB.HasConflict(r.Context(), f.SourceID, db.NodeFolder, f.Path)
	id, err := s.curator.Validate(r.Context(), p.UserID, f.SourceID, f.Path, strings.TrimSpace(body.Note))
	if errors.Is(err, classify.ErrNothingToValidate) {
		return errf(http.StatusConflict, CodeNothingToValidate, err.Error())
	}
	if err != nil {
		return curatorError(err)
	}
	s.auditDecision(r, p, f, id, had)
	return s.decisionCreated(w, r, f, id)
}

// auditDecision records a human decision, and the end of a dispute it settled.
func (s *Server) auditDecision(r *http.Request, p *authn.Principal, f *db.Folder, id int64, hadConflict bool) {
	s.audit(r, p, "decision", f.SourceID, f.Path, map[string]any{"decision_id": id, "count": 1})
	if hadConflict {
		if still, err := s.cfg.DB.HasConflict(r.Context(), f.SourceID, db.NodeFolder, f.Path); err == nil && !still {
			s.audit(r, p, "conflict_resolved", f.SourceID, f.Path, map[string]any{"decision_id": id})
		}
	}
}

func (s *Server) decisionCreated(w http.ResponseWriter, r *http.Request, f *db.Folder, id int64) *apiError {
	cur, err := s.cfg.DB.CurrentDecision(r.Context(), f.SourceID, db.NodeFolder, f.Path)
	if err != nil || cur == nil {
		return internalErr(fmt.Errorf("decision %d not found after recording it: %v", id, err))
	}
	writeJSON(w, http.StatusCreated, toDecisionDTO(*cur))
	return nil
}

func curatorError(err error) *apiError {
	switch {
	case errors.Is(err, db.ErrNotFound):
		return errf(http.StatusNotFound, CodeNotFound, "not found")
	case strings.Contains(err.Error(), "is not one of") || strings.Contains(err.Error(), "needs a theme"):
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, err.Error())
	}
	return internalErr(err)
}

// POST /api/v1/folders/{id}/classification/prioritize
func (s *Server) prioritizeFolder(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	body := struct {
		Priority *int `json:"priority"`
		Force    bool `json:"force"`
	}{}
	if e := decodeOptionalBody(w, r, &body); e != nil {
		return e
	}
	prio := 10
	if body.Priority != nil {
		prio = *body.Priority
	}
	if prio < 0 || prio > 99 {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "priority must be between 0 (first) and 99; the default is 100")
	}
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	if e := requirePerm(p, authz.Decide, f); e != nil {
		return e
	}
	queued, prioritized, err := s.curator.Prioritize(r.Context(), p.Access, f.SourceID, f.Path, prio, body.Force)
	if err != nil {
		return internalErr(err)
	}
	if s.cfg.ClassifierWake != nil {
		s.cfg.ClassifierWake()
	}
	writeJSON(w, http.StatusOK, map[string]any{"queued": queued, "prioritized": prioritized, "priority": prio})
	return nil
}

// GET /api/v1/classification/review
func (s *Server) classificationReview(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "source", "path", "filter", "kind", "category_id", "label", "max_confidence", "limit", "offset")
	filter := q.enum("filter", db.ReviewAll, db.ReviewAll, db.ReviewUnclassified, db.ReviewLowConfidence, db.ReviewDisagreement, db.ReviewNeedsReview, db.ReviewCandidates)
	kind := q.enum("kind", "", db.KindProject, db.KindBlock, db.KindMixed, db.KindUnknown)
	limit := q.integer("limit", 100, 1, 500)
	offset := q.integer("offset", 0, 0, 1_000_000)
	categoryID := q.integer("category_id", 0, 1, 1<<30)
	label := strings.TrimSpace(q.str("label"))
	if categoryID != 0 && label != "" {
		q.fail(errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "category_id and label cannot be combined").with("parameter", "label"))
	}
	maxConf := 0.6
	if v := q.str("max_confidence"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f <= 0 || f > 1 {
			q.fail(errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "max_confidence must be a number in ]0, 1]").with("parameter", "max_confidence"))
		}
		maxConf = f
	}
	if q.err != nil {
		return q.err
	}
	path, perr := normalizePath(q.str("path"))
	if perr != nil {
		return perr
	}
	rf := db.ReviewFilter{Source: q.str("source"), Path: path, Filter: filter, Kind: kind, MaxConfidence: maxConf}
	ctx := r.Context()
	if categoryID != 0 || label != "" {
		themes, err := s.curator.ThemesOf(ctx, p.Access, categoryID, label)
		if errors.Is(err, db.ErrNotFound) {
			return taxonomyError(err)
		}
		if err != nil {
			return internalErr(err)
		}
		rf.ByTheme, rf.Themes = true, themes
	}
	folders, total, err := s.cfg.DB.ListReview(ctx, p.Access, rf, limit, offset)
	if err != nil {
		return internalErr(err)
	}
	counts, err := s.cfg.DB.ReviewCounts(ctx, p.Access, rf, maxConf)
	if err != nil {
		return internalErr(err)
	}
	var ids []int64
	for _, f := range folders {
		if f.Class != nil {
			ids = append(ids, f.Class.DecisionID)
		}
	}
	reasons, err := s.cfg.DB.DecisionReasons(ctx, p.Access, ids)
	if err != nil {
		return internalErr(err)
	}
	out := make([]folderDTO, 0, len(folders))
	for _, f := range folders {
		dto := s.toFolderDTO(f)
		if dto.Classification != nil {
			dto.Classification.Reasons = reasons[f.Class.DecisionID]
		}
		out = append(out, dto)
	}
	writeJSON(w, http.StatusOK, map[string]any{"total": total, "filter": filter, "max_confidence": maxConf, "counts": counts, "folders": out})
	return nil
}

// ---- taxonomy ---------------------------------------------------------------

type labelDTO struct {
	Label      string   `json:"label"`
	Display    string   `json:"display"`
	Uses       int64    `json:"uses"`
	Pinned     bool     `json:"pinned"`
	Similarity *float64 `json:"similarity"`
}

type categoryDTO struct {
	ID        int        `json:"id"`
	Canonical string     `json:"canonical"`
	Status    string     `json:"status"`
	Uses      int64      `json:"uses"`
	Labels    []labelDTO `json:"labels"`
	// Similar is set with ?similar=N: the N other categories whose names are the closest, closest first.
	Similar []similarCategoryDTO `json:"similar_categories,omitempty"`
}

type similarCategoryDTO struct {
	ID         int     `json:"id"`
	Canonical  string  `json:"canonical"`
	Similarity float64 `json:"similarity"`
}

// GET /api/v1/taxonomy
func (s *Server) taxonomy(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "similar")
	similar := q.integer("similar", 0, 0, 10)
	if q.err != nil {
		return q.err
	}
	cats, loose, err := s.curator.TaxonomyView(r.Context(), p.Access)
	if err != nil {
		return internalErr(err)
	}
	// Uses per label are those of the folders the caller sees.
	use := map[string]int64{}
	if all, err := s.cfg.DB.VisibleThemeUses(r.Context(), p.Access); err == nil {
		for _, u := range all {
			use[classify.Normalize(u.Display)] += u.Uses
		}
	}
	// Names that mean about the same, to suggest merges; left out when the embedding service does not answer.
	var near map[int][]classify.SimilarCategory
	if similar > 0 {
		if near, err = s.curator.SimilarCategories(r.Context(), p.UserID, cats, similar); err != nil {
			near = nil
		}
	}
	out := make([]categoryDTO, 0, len(cats))
	for _, c := range cats {
		dto := categoryDTO{ID: c.ID, Canonical: c.Canonical, Status: c.Status, Uses: c.Uses, Labels: []labelDTO{}}
		if near != nil {
			dto.Similar = make([]similarCategoryDTO, 0, len(near[c.ID]))
			for _, n := range near[c.ID] {
				dto.Similar = append(dto.Similar, similarCategoryDTO{ID: n.ID, Canonical: n.Canonical, Similarity: n.Similarity})
			}
		}
		for _, l := range c.Labels {
			dto.Labels = append(dto.Labels, labelDTO{Label: l.Label, Display: l.Display, Uses: use[l.Label], Pinned: l.Pinned, Similarity: l.Similarity})
		}
		sort.SliceStable(dto.Labels, func(i, j int) bool { return dto.Labels[i].Uses > dto.Labels[j].Uses })
		out = append(out, dto)
	}
	un := make([]labelDTO, 0, len(loose))
	for _, l := range loose {
		un = append(un, labelDTO{Label: l.Label, Display: l.Display, Uses: l.Uses})
	}
	vocab := []string{}
	for _, c := range cats {
		if c.Status == db.CategoryValidated {
			vocab = append(vocab, c.Canonical)
		}
	}
	sort.Strings(vocab)
	writeJSON(w, http.StatusOK, map[string]any{"categories": out, "unassigned": un, "vocabulary": vocab, "can_consolidate": s.curator.Embed != nil})
	return nil
}

// POST /api/v1/taxonomy/consolidate
func (s *Server) taxonomyConsolidate(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	// Consolidation reads every label of the caller's archive and reports counts
	// over all of them: a credential narrowed to part of it cannot run it.
	if e := requireSomewhere(p, authz.Decide); e != nil {
		return e
	}
	if !p.Access.Unrestricted() {
		return errf(http.StatusForbidden, CodeForbidden, "consolidation covers the whole taxonomy: this credential is restricted to part of the archive")
	}
	dry, e := dryRun(r)
	if e != nil {
		return e
	}
	if s.curator.Embed == nil {
		return errf(http.StatusUnprocessableEntity, CodeModeUnavailable, "theme consolidation needs the embedding service")
	}
	consolidate := s.curator.Consolidate
	if dry {
		consolidate = s.curator.ConsolidatePreview
	}
	rep, err := consolidate(r.Context(), p.UserID)
	if err != nil {
		return errf(http.StatusServiceUnavailable, CodeEmbedderDown, "the embedding service is not reachable")
	}
	var folders int64
	for _, m := range rep.Moves {
		folders += m.Folders
	}
	writeJSON(w, http.StatusOK, map[string]any{"labels": rep.Labels, "attached": rep.Attached, "new_categories": rep.NewCategories, "unchanged": rep.Unchanged,
		"dry_run": dry, "moves": movesDTO(rep.Moves), "folders": folders})
	return nil
}

// taxonomyVisible returns the categories and labels the caller may see, after
// checking the decide permission the taxonomy edits need: an id or a label outside
// this view is "not found", as if it did not exist.
func (s *Server) taxonomyVisible(ctx context.Context, p *authn.Principal) (cats map[int]bool, labels map[string]bool, e *apiError) {
	if e := requireSomewhere(p, authz.Decide); e != nil {
		return nil, nil, e
	}
	cvs, loose, err := s.curator.TaxonomyView(ctx, p.Access)
	if err != nil {
		return nil, nil, internalErr(err)
	}
	cats, labels = map[int]bool{}, map[string]bool{}
	for _, c := range cvs {
		cats[c.ID] = true
		for _, l := range c.Labels {
			labels[l.Label] = true
		}
	}
	for _, l := range loose {
		labels[l.Label] = true
	}
	return cats, labels, nil
}

func categoryID(r *http.Request) (int, *apiError) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		return 0, errf(http.StatusBadRequest, CodeBadRequest, "category id must be a positive integer")
	}
	return id, nil
}

func taxonomyError(err error) *apiError {
	switch {
	case errors.Is(err, db.ErrNotFound):
		return errf(http.StatusNotFound, CodeNotFound, "no such category")
	case strings.Contains(err.Error(), "duplicate key"):
		return errf(http.StatusConflict, CodeConflict, "a category with this name exists already")
	}
	return internalErr(err)
}

// PATCH /api/v1/taxonomy/categories/{id}: rename, validate, reject.
func (s *Server) patchCategory(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := categoryID(r)
	if e != nil {
		return e
	}
	visible, _, e := s.taxonomyVisible(r.Context(), p)
	if e != nil {
		return e
	}
	if !visible[id] {
		return taxonomyError(db.ErrNotFound)
	}
	var body struct {
		Canonical *string `json:"canonical"`
		Status    *string `json:"status"`
	}
	if e := decodeBody(w, r, &body); e != nil {
		return e
	}
	if body.Canonical == nil && body.Status == nil {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "give canonical and/or status")
	}
	if body.Status != nil {
		switch *body.Status {
		case db.CategoryPending, db.CategoryValidated, db.CategoryRejected:
		default:
			return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "status must be pending, validated or rejected")
		}
	}
	if body.Canonical != nil {
		name := strings.TrimSpace(*body.Canonical)
		if name == "" || len(name) > 80 {
			return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "canonical must be 1 to 80 characters")
		}
		if err := s.cfg.DB.RenameCategory(r.Context(), p.UserID, id, name); err != nil {
			return taxonomyError(err)
		}
	}
	if body.Status != nil {
		if err := s.cfg.DB.SetCategoryStatus(r.Context(), p.UserID, id, *body.Status); err != nil {
			return taxonomyError(err)
		}
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// POST /api/v1/taxonomy/categories/{id}/merge
func (s *Server) mergeCategory(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	id, e := categoryID(r)
	if e != nil {
		return e
	}
	dry, e := dryRun(r)
	if e != nil {
		return e
	}
	var body struct {
		Into int `json:"into"`
	}
	if e := decodeBody(w, r, &body); e != nil {
		return e
	}
	if body.Into < 1 || body.Into == id {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "into must be the id of another category")
	}
	visible, _, e := s.taxonomyVisible(r.Context(), p)
	if e != nil {
		return e
	}
	if !visible[id] || !visible[body.Into] {
		return taxonomyError(db.ErrNotFound)
	}
	prev, err := s.curator.PreviewMerge(r.Context(), p.Access, id, body.Into)
	if err != nil {
		return taxonomyError(err)
	}
	out := previewDTO(prev, dry)
	if !dry {
		change, err := s.cfg.DB.MergeCategoriesRecorded(r.Context(), p.UserID, p.UserID, id, body.Into)
		if err != nil {
			return taxonomyError(err)
		}
		out.UndoID = &change
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

// POST /api/v1/taxonomy/labels/move
func (s *Server) moveLabel(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	dry, e := dryRun(r)
	if e != nil {
		return e
	}
	var body struct {
		Label      string `json:"label"`
		CategoryID *int   `json:"category_id"`
	}
	if e := decodeBody(w, r, &body); e != nil {
		return e
	}
	cat := 0
	if body.CategoryID != nil {
		cat = *body.CategoryID
	}
	if strings.TrimSpace(body.Label) == "" || cat < 0 {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "label is required; category_id is a category id or null")
	}
	visibleCats, visibleLabels, e := s.taxonomyVisible(r.Context(), p)
	if e != nil {
		return e
	}
	if !visibleLabels[classify.Normalize(body.Label)] || (cat > 0 && !visibleCats[cat]) {
		return taxonomyError(db.ErrNotFound)
	}
	prev, err := s.curator.PreviewMove(r.Context(), p.Access, body.Label, cat)
	if err != nil {
		return taxonomyError(err)
	}
	out := previewDTO(prev, dry)
	if !dry {
		change, err := s.curator.MoveLabel(r.Context(), p.UserID, body.Label, cat)
		if err != nil {
			return taxonomyError(err)
		}
		out.UndoID = &change
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}
