package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/db"
)

const maxProjectNote = 500

// projectRowDTO is a project of the catalogue: the folder and what is known about its life.
type projectRowDTO struct {
	folderDTO
	Catalogue catalogueDTO `json:"catalogue"`
}

type catalogueDTO struct {
	// State is what a person said: active, archived, abandoned or unsure; null when nobody did.
	State     *string `json:"state"`
	Note      string  `json:"note,omitempty"`
	StateBy   *string `json:"state_by"`
	StateAt   *string `json:"state_at"`
	IdleMonth *int    `json:"idle_months"`
	// SuggestArchive is a badge, never a state: the project has not changed for archive_after and nobody settled it.
	SuggestArchive bool `json:"suggest_archive"`
	// NoManifest: known only by a dependency directory (vendor/…), no manifest of its own.
	NoManifest bool `json:"no_manifest"`
}

// catalogue computes the catalogue fields of listed projects, in order.
func (s *Server) catalogue(ctx context.Context, list []db.Folder) ([]catalogueDTO, error) {
	bySource := map[int][]string{}
	for _, f := range list {
		bySource[f.SourceID] = append(bySource[f.SourceID], f.Path)
	}
	states := map[int]map[string]db.ProjectState{}
	for id, paths := range bySource {
		m, err := s.cfg.DB.ProjectStatesOf(ctx, id, paths)
		if err != nil {
			return nil, err
		}
		states[id] = m
	}
	now := s.now()
	after := s.cfg.Tidy.Layout.ArchiveAfter.Days
	out := make([]catalogueDTO, len(list))
	for i, f := range list {
		c := &out[i]
		if st, ok := states[f.SourceID][f.Path]; ok {
			state, at := st.State, st.DecidedAt.UTC().Format(time.RFC3339)
			c.State, c.Note, c.StateBy, c.StateAt = &state, st.Note, st.DecidedBy, &at
		}
		if f.MaxMtime != nil {
			days := int(now.Sub(time.Unix(*f.MaxMtime, 0)).Hours() / 24)
			months := max(days, 0) / 30
			c.IdleMonth = &months
			c.SuggestArchive = after > 0 && days >= after && (c.State == nil || *c.State == db.ProjectUnsure)
		}
		c.NoManifest = f.Project != nil && f.Project.ReviewReason != nil && strings.HasPrefix(*f.Project.ReviewReason, "dependency dir without manifest")
	}
	return out, nil
}

func (s *Server) catalogueRoutes() []route {
	return []route{{pattern: "PUT /api/v1/projects/{id}/state", h: s.setProjectState}}
}

// PUT /api/v1/projects/{id}/state
//
// Says what a project is: {"state": "active|archived|abandoned|unsure", "note": "…"}. Needs the decide permission.
// Marking it archived proposes an archive_project operation in the caller's plan that covers it (else in their
// "Archive" plan; needs the plan permission, without it the state is recorded and no operation is made); any other
// state withdraws the operation that is still open.
func (s *Server) setProjectState(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	f, e := s.folderFromID(r, p)
	if e != nil {
		return e
	}
	var body struct {
		State string `json:"state"`
		Note  string `json:"note"`
	}
	if e := decodeBody(w, r, &body); e != nil {
		return e
	}
	if len([]rune(body.Note)) > maxProjectNote {
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "note is limited to 500 characters").with("parameter", "note")
	}
	st, err := s.cfg.DB.SetProjectState(r.Context(), p.Access, p.UserID, f, body.State, strings.TrimSpace(body.Note))
	switch {
	case errors.Is(err, db.ErrNotAProject):
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, err.Error())
	case errors.Is(err, db.ErrInvalidState):
		return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, err.Error()).with("parameter", "state")
	case errors.Is(err, db.ErrNoPermission):
		return errf(http.StatusForbidden, CodeForbidden, err.Error()).with("permission", "decide")
	case err != nil:
		return internalErr(err)
	}
	arch, err := s.cfg.Tidy.SyncArchive(r.Context(), p.Access, p.UserID, f, body.State == db.ProjectArchived)
	if e := tidyError(err); e != nil {
		return e
	}
	s.audit(r, p, "project_state", f.SourceID, f.Path, map[string]any{"state": st.State, "archive": arch.Action})
	writeJSON(w, http.StatusOK, map[string]any{"folder_id": f.ID, "state": st.State, "note": st.Note, "state_by": st.DecidedBy,
		"state_at": st.DecidedAt.UTC().Format(time.RFC3339), "archive": arch})
	return nil
}
