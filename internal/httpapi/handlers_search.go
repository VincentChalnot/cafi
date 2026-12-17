package httpapi

import (
	"errors"
	"fmt"
	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/authz"
	"net/http"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

const (
	maxSearchLimit  = 200
	maxSearchOffset = 10_000
)

var searchModes = []string{"auto", "filename", "content", "semantic", "hybrid"}

// advertisedModes are the modes this server can run: the others are refused
// with 422 rather than silently degraded (spec 02 §4.4).
func (s *Server) advertisedModes() []string {
	modes := []string{"auto", "filename", "content"}
	if s.cfg.Embedder != nil {
		modes = append(modes, "semantic", "hybrid")
	}
	return modes
}

var knownFacets = []string{"mime_type", "source", "mtime_year"}

type searchRequest struct {
	Q    string `json:"q"`
	Mode string `json:"mode"`
	// Scope is all (default), personal, received or the id of one space. Source, path and has_content
	// filters speak of the caller's own inventory: with one of them, only personal files are searched.
	Scope   string `json:"scope"`
	Filters struct {
		Sources      []string `json:"sources"`
		SourceIDs    []int    `json:"source_ids"`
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
func (s *Server) search(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
	if q := newQuery(r); q.err != nil {
		return q.err
	}
	var req searchRequest
	if e := decodeBody(w, r, &req); e != nil {
		return e
	}

	mode := req.Mode
	if mode == "" {
		mode = "auto"
	}
	if !contains(searchModes, mode) {
		return invalid("mode must be one of "+strings.Join(searchModes, ", "), "mode")
	}
	if !contains(s.advertisedModes(), mode) {
		return errf(http.StatusUnprocessableEntity, CodeModeUnavailable, fmt.Sprintf("search mode %q is not available on this server", mode)).
			with("mode", mode).with("available", s.advertisedModes())
	}
	if (mode == "content" || mode == "semantic") && !p.Access.CanSomewhere(authz.Content) {
		return errf(http.StatusForbidden, CodeForbidden, "the "+mode+" search needs the content permission on at least one source").with("permission", string(authz.Content))
	}
	if mode == "auto" {
		// The best the server can do: hybrid when it has embeddings and the caller may
		// read content, the filename search of before otherwise.
		if s.cfg.Embedder != nil && strings.TrimSpace(req.Q) != "" && p.Access.CanSomewhere(authz.Content) {
			mode = "hybrid"
		} else {
			mode = "filename"
		}
	}
	fused := mode != "filename"
	if fused && strings.TrimSpace(req.Q) == "" {
		return invalid("q is required for the "+mode+" mode", "q")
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
	scope := req.Scope
	if scope == "" {
		scope = "all"
	}
	if scope != "all" && scope != "personal" && scope != "received" && !db.IsUUID(scope) {
		return invalid("scope must be all, personal, received or the id of a space", "scope")
	}
	if len(req.Filters.SourceIDs) > 0 {
		codes, missing, err := s.cfg.DB.SourceCodesByID(r.Context(), p.Access, req.Filters.SourceIDs)
		if err != nil {
			return internalErr(err)
		}
		if len(missing) > 0 {
			return errf(http.StatusUnprocessableEntity, CodeUnknownSource, "filters.source_ids names an unknown source").with("source_ids", missing)
		}
		req.Filters.Sources = append(req.Filters.Sources, codes...)
	}
	ownOnly := len(req.Filters.Sources) > 0 || prefix != "" || req.Filters.HasContent != nil
	wantOwn := scope == "all" || scope == "personal"
	wantShared := (scope == "all" && !ownOnly) || scope == "received" || db.IsUUID(scope)
	if wantShared && !p.Access.Unrestricted() {
		if scope == "all" {
			wantShared = false
		} else {
			return errf(http.StatusForbidden, CodeForbidden, "spaces need a credential that is not narrowed to some of your sources")
		}
	}
	if (scope == "received" || db.IsUUID(scope)) && ownOnly {
		return invalid("source, path and has_content filters apply to your own files only", "scope")
	}

	own := &searchOut{degraded: []string{}, facets: map[string][]countDTO{}}
	if wantOwn {
		var e *apiError
		if fused {
			own, e = s.searchFused(r, p, req, mode, text, prefix, from, to, limit, offset)
		} else {
			own, e = s.searchFilename(r, p, req, text, prefix, from, to, limit, offset)
		}
		if e != nil {
			return e
		}
	}
	var shared []db.SharedHit
	var sharedTotal int64
	var sharedEstimate, sharedFuzzy bool
	if wantShared {
		arms := map[string][]string{"filename": {db.ArmFilename}, "content": {db.ArmContent}, "hybrid": {db.ArmFilename, db.ArmContent}}[mode]
		if len(arms) > 0 {
			sp := db.SharedSearchParams{
				Q: text, Arms: arms, MimePrefixes: req.Filters.MimePrefixes,
				SizeMin: req.Filters.Size.Min, SizeMax: req.Filters.Size.Max, MtimeFrom: from, MtimeTo: to,
				Limit: max(0, limit-len(own.hits)), Offset: max(0, offset-int(own.total)), Timeout: s.cfg.SearchTimeout,
			}
			if db.IsUUID(scope) {
				sp.SpaceID = scope
			}
			f := s.cfg.Fusion.withDefaults()
			sp.K, sp.Weights = f.K, db.Weights{Filename: f.Filename, Content: f.Content, Semantic: f.Semantic, RRFK: f.RRFK}
			if !wantOwn {
				sp.Limit, sp.Offset = limit, offset
			}
			res, err := s.cfg.DB.SearchShared(r.Context(), p.UserID, sp)
			if err != nil {
				return internalErr(err)
			}
			shared, sharedTotal, sharedEstimate, sharedFuzzy = res.Hits, res.Total, res.TotalIsEstimate, res.Fuzzy
		}
	}
	hits := own.hits
	for _, h := range shared {
		hits = append(hits, sharedHitDTO(h))
	}
	if hits == nil {
		hits = []hitDTO{}
	}
	modeUsed := own.modeUsed
	if !wantOwn {
		modeUsed = mode
		if text == "" {
			modeUsed = "browse"
		}
	}
	if info, ok := r.Context().Value(infoKey).(*reqInfo); ok {
		info.results = len(hits)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total":              own.total + sharedTotal,
		"total_is_estimate":  own.estimate || sharedEstimate,
		"took_ms":            s.now().Sub(start).Milliseconds(),
		"mode_used":          modeUsed,
		"fuzzy":              own.fuzzy || sharedFuzzy,
		"degraded":           own.degraded,
		"results":            hits,
		"facets":             own.facets,
		"facets_approximate": own.facetsApprox,
	})
	return nil
}

// searchOut is the answer of one search over the caller's own files, before the files shared with them are added.
type searchOut struct {
	total        int64
	estimate     bool
	fuzzy        bool
	degraded     []string
	hits         []hitDTO
	facets       map[string][]countDTO
	facetsApprox bool
	modeUsed     string
}

// sharedHitDTO is a received file as search shows it: its name, size, type and date, with the
// identifiers of the file and its space. Never a hash, a private path or (without content access) a snippet.
func sharedHitDTO(h db.SharedHit) hitDTO {
	f := h.SpaceFile
	hls := make([]highlightDTO, 0, len(h.Highlights))
	for _, hl := range h.Highlights {
		hls = append(hls, highlightDTO{ProcessorCode: hl.Processor, BlockKind: hl.Kind, BlockIndex: hl.Index, CharStart: hl.Start, CharEnd: hl.End, Snippet: hl.Snippet, Arm: hl.Arm})
	}
	return hitDTO{
		Size: f.Size, MimeType: f.MimeType, Score: h.Score, MatchedOn: h.MatchedOn,
		Paths: []blobPathDTO{{FileID: f.FileID, SpaceID: f.SpaceID, Owner: f.Owner, Access: f.Access,
			Folder: f.Folder, Filename: f.Filename, Path: joinPath(f.Folder, f.Filename), Mtime: rfc3339(f.Mtime)}},
		PathCount: 1, Highlights: hls, Artifacts: []string{}, HasContent: f.Access == "content" || f.Access == "owner",
	}
}

// searchFilename answers the filename and browse mode over the caller's own files.
func (s *Server) searchFilename(r *http.Request, p *authn.Principal, req searchRequest, text, prefix string, from, to *int64, limit, offset int) (*searchOut, *apiError) {
	res, err := s.cfg.DB.Search(r.Context(), p.Access, db.SearchParams{
		Q: text, Sources: req.Filters.Sources, MimePrefixes: req.Filters.MimePrefixes, PathPrefix: prefix,
		SizeMin: req.Filters.Size.Min, SizeMax: req.Filters.Size.Max, MtimeFrom: from, MtimeTo: to,
		HasContent: req.Filters.HasContent, Facets: req.Facets, MaxPaths: 5,
		Limit: limit, Offset: offset, Timeout: s.cfg.SearchTimeout,
	})
	var unknown *db.UnknownSourcesError
	switch {
	case errors.As(err, &unknown):
		return nil, errf(http.StatusUnprocessableEntity, CodeUnknownSource, "filters.sources names an unknown source").with("sources", unknown.Codes)
	case err != nil:
		return nil, internalErr(err)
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
			Paths: paths, PathCount: h.PathCount, Highlights: []highlightDTO{}, Artifacts: []string{}, HasContent: h.HasContent,
		})
	}
	facets := map[string][]countDTO{}
	for _, f := range req.Facets {
		facets[f] = []countDTO{}
		for _, v := range res.Facets[f] {
			facets[f] = append(facets[f], countDTO{Value: v.Value, Count: v.Count})
		}
	}
	return &searchOut{total: res.Total, estimate: res.TotalIsEstimate, fuzzy: res.Fuzzy, degraded: []string{}, hits: hits, facets: facets, facetsApprox: res.FacetsApproximate, modeUsed: modeUsed}, nil
}

type highlightDTO struct {
	ProcessorCode string `json:"processor_code"`
	BlockKind     string `json:"block_kind"`
	BlockIndex    int    `json:"block_index"`
	CharStart     int    `json:"char_start"`
	CharEnd       int    `json:"char_end"`
	Snippet       string `json:"snippet"`
	// Arm is the retrieval path that surfaced the block: content or semantic.
	Arm string `json:"arm"`
}

type hitDTO struct {
	Blake3     string         `json:"blake3,omitempty"`
	Size       int64          `json:"size"`
	MimeType   *string        `json:"mime_type"`
	Score      float64        `json:"score"`
	MatchedOn  []string       `json:"matched_on"`
	Paths      []blobPathDTO  `json:"paths"`
	PathCount  int            `json:"path_count"`
	Highlights []highlightDTO `json:"highlights"`
	Artifacts  []string       `json:"artifacts"`
	HasContent bool           `json:"has_content"`
}

// searchFused answers the content, semantic and hybrid modes (spec 06).
func (s *Server) searchFused(r *http.Request, p *authn.Principal, req searchRequest, mode, text, prefix string, from, to *int64, limit, offset int) (*searchOut, *apiError) {
	fp := db.FusedParams{
		SearchParams: db.SearchParams{
			Q: text, Sources: req.Filters.Sources, MimePrefixes: req.Filters.MimePrefixes, PathPrefix: prefix,
			SizeMin: req.Filters.Size.Min, SizeMax: req.Filters.Size.Max, MtimeFrom: from, MtimeTo: to,
			HasContent: req.Filters.HasContent, Facets: req.Facets, MaxPaths: 5, Limit: limit, Offset: offset, Timeout: s.cfg.SearchTimeout,
		},
	}
	f := s.cfg.Fusion.withDefaults()
	fp.K, fp.Weights = f.K, db.Weights{Filename: f.Filename, Content: f.Content, Semantic: f.Semantic, RRFK: f.RRFK}
	var degraded []string
	switch mode {
	case "content":
		fp.Arms = []string{db.ArmContent}
	case "semantic":
		fp.Arms = []string{db.ArmSemantic}
	default:
		fp.Arms = []string{db.ArmFilename, db.ArmContent, db.ArmSemantic}
	}
	if p.Access.CanSomewhere(authz.Content) {
		s.audit(r, p, "content_read", 0, "", map[string]any{"mode": mode, "query_hash": hashOf(text)})
	}
	// has_content=false contradicts the content and semantic arms: they are skipped, so no query vector is needed.
	if contains(fp.Arms, db.ArmSemantic) && (req.Filters.HasContent == nil || *req.Filters.HasContent) {
		model := s.cfg.Embedder.ActiveModel()
		vec, err := s.cfg.Embedder.QueryVector(r.Context(), text)
		switch {
		case err != nil && mode == "semantic":
			return nil, errf(http.StatusServiceUnavailable, CodeEmbedderDown, "the embedding service is not reachable")
		case err != nil:
			// Hybrid degrades: the other arms still answer, and the response says so.
			s.log.Warn("semantic arm unavailable", "request_id", requestID(r))
			degraded = append(degraded, db.ArmSemantic)
			fp.Arms = []string{db.ArmFilename, db.ArmContent}
		default:
			fp.QueryVec, fp.Model = vec, model
		}
	}
	res, err := s.cfg.DB.SearchFused(r.Context(), p.Access, fp)
	var unknown *db.UnknownSourcesError
	switch {
	case errors.As(err, &unknown):
		return nil, errf(http.StatusUnprocessableEntity, CodeUnknownSource, "filters.sources names an unknown source").with("sources", unknown.Codes)
	case err != nil:
		return nil, internalErr(err)
	}
	hits := make([]hitDTO, 0, len(res.Hits))
	for _, h := range res.Hits {
		paths := make([]blobPathDTO, 0, len(h.Paths))
		for _, bp := range h.Paths {
			paths = append(paths, pathDTO(bp))
		}
		hls := make([]highlightDTO, 0, len(h.Highlights))
		for _, hl := range h.Highlights {
			hls = append(hls, highlightDTO{ProcessorCode: hl.Processor, BlockKind: hl.Kind, BlockIndex: hl.Index, CharStart: hl.Start, CharEnd: hl.End, Snippet: hl.Snippet, Arm: hl.Arm})
		}
		hits = append(hits, hitDTO{Blake3: h.Blake3, Size: h.Size, MimeType: h.MimeType, Score: h.Score, MatchedOn: h.MatchedOn,
			Paths: paths, PathCount: h.PathCount, Highlights: hls, Artifacts: []string{}, HasContent: h.HasContent})
	}
	facets := map[string][]countDTO{}
	for _, name := range req.Facets {
		facets[name] = []countDTO{}
		for _, v := range res.Facets[name] {
			facets[name] = append(facets[name], countDTO{Value: v.Value, Count: v.Count})
		}
	}
	if degraded == nil {
		degraded = []string{}
	}
	// Facets of a fused search are computed over the fused candidates only.
	return &searchOut{total: res.Total, estimate: res.TotalIsEstimate, degraded: degraded, hits: hits, facets: facets, facetsApprox: len(req.Facets) > 0, modeUsed: mode}, nil
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}
