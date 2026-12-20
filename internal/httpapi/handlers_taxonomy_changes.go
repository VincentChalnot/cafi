package httpapi

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
)

type categoryRefDTO struct {
	ID        int    `json:"id"`
	Canonical string `json:"canonical"`
}

type taxMoveDTO struct {
	Label      string          `json:"label"`
	Display    string          `json:"display"`
	Folders    int64           `json:"folders"`
	From       *categoryRefDTO `json:"from"`
	To         *categoryRefDTO `json:"to"`
	Similarity *float64        `json:"similarity"`
}

// taxChangeDTO is what a merge or a move changed, or with dry_run what it would change.
type taxChangeDTO struct {
	DryRun          bool            `json:"dry_run"`
	UndoID          *int64          `json:"undo_id"`
	Moves           []taxMoveDTO    `json:"moves"`
	Folders         int64           `json:"folders"`
	RemovedCategory *categoryRefDTO `json:"removed_category"`
}

func refDTO(r *classify.CategoryRef) *categoryRefDTO {
	if r == nil {
		return nil
	}
	return &categoryRefDTO{ID: r.ID, Canonical: r.Canonical}
}

func movesDTO(in []classify.TaxMove) []taxMoveDTO {
	out := make([]taxMoveDTO, 0, len(in))
	for _, m := range in {
		out = append(out, taxMoveDTO{Label: m.Label, Display: m.Display, Folders: m.Folders, From: refDTO(m.From), To: refDTO(m.To), Similarity: m.Similarity})
	}
	return out
}

func previewDTO(p *classify.TaxPreview, dry bool) taxChangeDTO {
	return taxChangeDTO{DryRun: dry, Moves: movesDTO(p.Moves), Folders: p.Folders, RemovedCategory: refDTO(p.Removed)}
}

// dryRun reads the dry_run query parameter of a taxonomy operation.
func dryRun(r *http.Request) (bool, *apiError) {
	q := newQuery(r, "dry_run")
	dry := q.enum("dry_run", "false", "true", "false") == "true"
	return dry, q.err
}

// POST /api/v1/taxonomy/changes/{id}/undo
func (s *Server) undoTaxonomyChange(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if e := requireAdmin(p); e != nil {
		return e
	}
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		return errf(http.StatusBadRequest, CodeBadRequest, "change id must be a positive integer")
	}
	visibleCats, visibleLabels, e := s.taxonomyVisible(r.Context(), p)
	if e != nil {
		return e
	}
	ch, err := s.cfg.DB.GetTaxonomyChange(r.Context(), p.UserID, id)
	if err != nil {
		return taxonomyChangeError(err)
	}
	// What the change touched must be inside the caller's view, as when it was made.
	switch {
	case ch.Merge != nil && !visibleCats[ch.Merge.Into]:
		return taxonomyChangeError(db.ErrNotFound)
	case ch.Move != nil && !visibleLabels[ch.Move.Label]:
		return taxonomyChangeError(db.ErrNotFound)
	}
	rep, err := s.cfg.DB.UndoTaxonomyChange(r.Context(), p.UserID, p.UserID, id)
	if err != nil {
		return taxonomyChangeError(err)
	}
	writeJSON(w, http.StatusOK, map[string]any{"kind": rep.Kind, "restored": rep.Restored, "skipped": rep.Skipped})
	return nil
}

func taxonomyChangeError(err error) *apiError {
	switch {
	case errors.Is(err, db.ErrNotFound):
		return errf(http.StatusNotFound, CodeNotFound, "no such change")
	case errors.Is(err, db.ErrAlreadyUndone):
		return errf(http.StatusConflict, CodeConflict, "this change was undone already")
	case errors.Is(err, db.ErrChangedSince):
		return errf(http.StatusConflict, CodeConflict, "the taxonomy changed since: this change can no longer be put back as it was")
	}
	return internalErr(err)
}
