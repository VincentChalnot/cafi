package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/webauth"
)

const (
	maxSearchLimit  = 200
	maxSearchOffset = 10_000
)

var searchModes = []string{"auto", "filename", "content", "semantic", "hybrid"}

// advertisedModes are the modes this server can run: the others are refused
// with 422 rather than silently degraded (spec 02 §4.4).
var advertisedModes = []string{"auto", "filename"}

var knownFacets = []string{"mime_type", "source", "mtime_year"}

type searchRequest struct {
	Q       string `json:"q"`
	Mode    string `json:"mode"`
	Filters struct {
		Sources      []string `json:"sources"`
		MimePrefixes []string `json:"mime_prefixes"`
		PathPrefix   string   `json:"path_prefix"`
		Size         struct {
			Min *int64 `json:"min"`
			Max *int64 `json:"max"`
		} `json:"size"`
		Mtime struct {
			From *string `json:"from"`
			To   *string `json:"to"`
		} `json:"mtime"`
		HasContent *bool `json:"has_content"`
	} `json:"filters"`
	Facets    []string `json:"facets"`
	Highlight bool     `json:"highlight"`
	Limit     *int     `json:"limit"`
	Offset    *int     `json:"offset"`
}

func invalid(msg, param string) *apiError {
	return errf(http.StatusUnprocessableEntity, CodeInvalidQuery, msg).with("parameter", param)
}

func parseTime(s *string, field string) (*int64, *apiError) {
	if s == nil || *s == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339, *s)
	if err != nil {
		return nil, invalid(field+" must be an RFC 3339 timestamp", field)
	}
	u := t.Unix()
	return &u, nil
}

// POST /api/v1/search
func (s *Server) search(w http.ResponseWriter, r *http.Request, p *webauth.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	var req searchRequest
	raw, e := readBody(w, r, &req)
	if e != nil {
		return e
	}
	if info, ok := r.Context().Value(infoKey).(*reqInfo); ok {
		info.body = raw
	}

	mode := req.Mode
	if mode == "" {
		mode = "auto"
	}
	if !contains(searchModes, mode) {
		return invalid("mode must be one of "+strings.Join(searchModes, ", "), "mode")
	}
	if !contains(advertisedModes, mode) {
		return errf(http.StatusUnprocessableEntity, CodeModeUnavailable, fmt.Sprintf("search mode %q is not available on this server", mode)).
			with("mode", mode).with("available", advertisedModes)
	}
	limit, offset := 50, 0
	if req.Limit != nil {
		limit = *req.Limit
	}
	if req.Offset != nil {
		offset = *req.Offset
	}
	if limit < 1 || limit > maxSearchLimit {
		return invalid(fmt.Sprintf("limit must be between 1 and %d", maxSearchLimit), "limit")
	}
	if offset < 0 {
		return invalid("offset must not be negative", "offset")
	}
	if offset > maxSearchOffset {
		return errf(http.StatusUnprocessableEntity, CodeWindowExceeded,
			fmt.Sprintf("offset must not exceed %d: narrow the query instead of paging deeper", maxSearchOffset)).with("max_offset", maxSearchOffset)
	}
	for _, f := range req.Facets {
		if !contains(knownFacets, f) {
			return invalid("unknown facet "+f, "facets").with("allowed", knownFacets)
		}
	}
	text := strings.TrimSpace(req.Q)
	if text != "" && len(db.SearchTerms(text)) == 0 {
		return invalid("q contains no searchable word (letters or digits)", "q")
	}
	prefix, perr := normalizePath(req.Filters.PathPrefix)
	if perr != nil {
		return invalid("filters.path_prefix must not contain empty, . or .. segments", "filters.path_prefix")
	}
	for _, m := range req.Filters.MimePrefixes {
		if m == "" {
			return invalid("filters.mime_prefixes must not contain empty strings", "filters.mime_prefixes")
		}
	}
	for _, sz := range []*int64{req.Filters.Size.Min, req.Filters.Size.Max} {
		if sz != nil && *sz < 0 {
			return invalid("filters.size bounds must not be negative", "filters.size")
		}
	}
	from, e1 := parseTime(req.Filters.Mtime.From, "filters.mtime.from")
	if e1 != nil {
		return e1
	}
	to, e2 := parseTime(req.Filters.Mtime.To, "filters.mtime.to")
	if e2 != nil {
		return e2
	}

	start := s.now()
	res, err := s.cfg.DB.Search(r.Context(), p.UserID, db.SearchParams{
		Q: text, Sources: req.Filters.Sources, MimePrefixes: req.Filters.MimePrefixes, PathPrefix: prefix,
		SizeMin: req.Filters.Size.Min, SizeMax: req.Filters.Size.Max, MtimeFrom: from, MtimeTo: to,
		HasContent: req.Filters.HasContent, Facets: req.Facets, MaxPaths: 5,
		Limit: limit, Offset: offset, Timeout: s.cfg.SearchTimeout,
	})
	var unknown *db.UnknownSourcesError
	switch {
	case errors.As(err, &unknown):
		return errf(http.StatusUnprocessableEntity, CodeUnknownSource, "filters.sources names an unknown source").with("sources", unknown.Codes)
	case err != nil:
		return internalErr(err)
	}

	type hitDTO struct {
		Blake3     string        `json:"blake3"`
		Size       int64         `json:"size"`
		MimeType   *string       `json:"mime_type"`
		Score      float64       `json:"score"`
		MatchedOn  []string      `json:"matched_on"`
		Paths      []blobPathDTO `json:"paths"`
		PathCount  int           `json:"path_count"`
		Highlights []string      `json:"highlights"`
		Artifacts  []string      `json:"artifacts"`
		HasContent bool          `json:"has_content"`
	}
	hits := make([]hitDTO, 0, len(res.Hits))
	matched := []string{}
	modeUsed := "browse"
	if text != "" {
		matched, modeUsed = []string{"filename"}, "filename"
	}
	for _, h := range res.Hits {
		paths := make([]blobPathDTO, 0, len(h.Paths))
		for _, bp := range h.Paths {
			paths = append(paths, pathDTO(bp))
		}
		hits = append(hits, hitDTO{
			Blake3: h.Blake3, Size: h.Size, MimeType: h.MimeType, Score: h.Score, MatchedOn: matched,
			Paths: paths, PathCount: h.PathCount, Highlights: []string{}, Artifacts: []string{}, HasContent: h.HasContent,
		})
	}
	facets := map[string][]countDTO{}
	for _, f := range req.Facets {
		facets[f] = []countDTO{}
		for _, v := range res.Facets[f] {
			facets[f] = append(facets[f], countDTO{Value: v.Value, Count: v.Count})
		}
	}
	if info, ok := r.Context().Value(infoKey).(*reqInfo); ok {
		info.results = len(hits)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total":              res.Total,
		"total_is_estimate":  res.TotalIsEstimate,
		"took_ms":            s.now().Sub(start).Milliseconds(),
		"mode_used":          modeUsed,
		"fuzzy":              res.Fuzzy,
		"results":            hits,
		"facets":             facets,
		"facets_approximate": res.FacetsApproximate,
	})
	return nil
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// readBody decodes the JSON body into dst strictly and returns the raw bytes
// (kept for the slow-query log).
func readBody(w http.ResponseWriter, r *http.Request, dst any) ([]byte, *apiError) {
	var raw json.RawMessage
	if e := decodeBody(w, r, &raw); e != nil {
		return nil, e
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return nil, errf(http.StatusBadRequest, CodeBadRequest, "invalid search request: "+err.Error())
	}
	return raw, nil
}
