package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"net/http"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/db"
)

type failureDTO struct {
	Stage         string  `json:"stage"`
	Source        string  `json:"source"`
	Path          string  `json:"path"`
	PathCount     *int    `json:"path_count"`
	Blake3        *string `json:"blake3"`
	Size          *int64  `json:"size"`
	MimeType      *string `json:"mime_type"`
	Attempts      int     `json:"attempts"`
	Error         *string `json:"error"`
	ErrorClass    *string `json:"error_class"`
	LastAttemptAt string  `json:"last_attempt_at"`
}

func (s *Server) toFailureDTO(f db.IndexFailure) failureDTO {
	out := failureDTO{Stage: f.Stage, Source: f.Source, Path: f.Path, Attempts: f.Attempts, ErrorClass: f.ErrorClass, LastAttemptAt: rfc3339(f.LastAttemptAt.Unix())}
	if f.Error != nil {
		out.Error = ptr(truncateRunes(s.scrub(*f.Error), db.MaxFailureError))
	}
	if f.Blake3 != "" {
		out.PathCount, out.Blake3, out.Size, out.MimeType = &f.PathCount, &f.Blake3, &f.Size, f.MimeType
	}
	return out
}

func encodeFailureCursor(c db.FailureCursor) string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeFailureCursor(s string) (*db.FailureCursor, bool) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, false
	}
	var c db.FailureCursor
	if err := json.Unmarshal(b, &c); err != nil || c.Stage == "" {
		return nil, false
	}
	return &c, true
}

// GET /api/v1/index/failures?stage=&source=&limit=&cursor=
//
// What the pipeline gave up on: failed rows of the extraction, embedding and classification queues, as far as the
// caller can browse the file or folder they are about, the latest attempt first.
func (s *Server) indexFailures(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	q := newQuery(r, "stage", "source", "limit", "cursor")
	stage := q.enum("stage", "", db.StageExtraction, db.StageEmbedding, db.StageClassification)
	limit := q.integer("limit", 50, 1, 200)
	if q.err != nil {
		return q.err
	}
	f := db.FailureFilter{Stage: stage, Source: q.str("source"), Limit: limit}
	if c := q.str("cursor"); c != "" {
		var ok bool
		if f.After, ok = decodeFailureCursor(c); !ok {
			return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "cursor is not one this endpoint gave").with("parameter", "cursor")
		}
	}
	items, more, total, err := s.cfg.DB.ListIndexFailures(r.Context(), p.Access, f)
	if err != nil {
		return internalErr(err)
	}
	out := make([]failureDTO, 0, len(items))
	for _, it := range items {
		out = append(out, s.toFailureDTO(it))
	}
	var next *string
	if more {
		c := encodeFailureCursor(items[len(items)-1].Cursor())
		next = &c
	}
	writeJSON(w, http.StatusOK, map[string]any{"total": total, "items": out, "next_cursor": next})
	return nil
}
