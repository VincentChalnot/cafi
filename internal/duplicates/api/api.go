// Package api serves the read-only HTTP/JSON view of the duplicate clusters
// (docs/specs/08-duplicates.md §6).
//
// It is deliberately independent of the server's authentication and routing:
// the host server (internal/httpapi, milestone C1) authenticates the request,
// then calls the handler through Routes with the id of the user. Until that
// server is on the same branch, Handler runs the routes with a user resolver
// supplied by the caller (tests, tools). The wire conventions are those of
// docs/api.md: JSON, stable error codes, unknown query parameters rejected.
package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/duplicates"
)

// Error codes (a subset of docs/api.md, plus one of this API).
const (
	CodeBadRequest     = "bad_request"       // 400
	CodeUnauthorized   = "invalid_token"     // 401
	CodeClusterMissing = "cluster_not_found" // 404
	CodeBlobMissing    = "blob_not_found"    // 404
	CodeInvalidQuery   = "invalid_query"     // 422
	CodeInternal       = "internal"          // 500
)

// Server is the duplicates API.
type Server struct {
	Store *duplicates.Store
	// Scope returns what the authenticated caller of a request may see.
	Scope func(*http.Request) (authz.Scope, bool)
}

// Route is one endpoint, in the "METHOD /path" form of net/http.ServeMux
// (paths use the OpenAPI {name} syntax).
type Route struct {
	Pattern string
	// Handle serves the request for the caller's scope.
	Handle func(w http.ResponseWriter, r *http.Request, sc authz.Scope)
}

// Routes lists the endpoints.
func (s *Server) Routes() []Route {
	return []Route{
		{"GET /api/v1/duplicates", s.summary},
		{"GET /api/v1/duplicates/clusters", s.clusters},
		{"GET /api/v1/duplicates/clusters/{id}", s.cluster},
		{"GET /api/v1/blobs/{blake3}/duplicates", s.blob},
	}
}

// ServeRoute serves one route (by its pattern) for an already authenticated
// caller. It is how a host server with its own authentication mounts the routes.
func (s *Server) ServeRoute(pattern string, w http.ResponseWriter, r *http.Request, sc authz.Scope) {
	for _, rt := range s.Routes() {
		if rt.Pattern == pattern {
			rt.Handle(w, r, sc)
			return
		}
	}
	writeErr(w, http.StatusNotFound, "not_found", "no such route")
}

// Handler serves the routes with Scope as the authentication.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	for _, rt := range s.Routes() {
		mux.HandleFunc(rt.Pattern, func(w http.ResponseWriter, r *http.Request) {
			sc, ok := s.Scope(r)
			if !ok {
				writeErr(w, http.StatusUnauthorized, CodeUnauthorized, "authentication required")
				return
			}
			rt.Handle(w, r, sc)
		})
	}
	return mux
}

type errorBody struct {
	Error struct {
		RequestID string         `json:"request_id"`
		Code      string         `json:"code"`
		Message   string         `json:"message"`
		Details   map[string]any `json:"details,omitempty"`
	} `json:"error"`
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	var b errorBody
	b.Error.RequestID = w.Header().Get("X-Request-ID")
	b.Error.Code, b.Error.Message = code, msg
	writeJSON(w, status, b)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// params reads query parameters and rejects unknown ones.
type params struct {
	r *http.Request
	// failed is set to the first problem, which the handler returns.
	failed bool
	w      http.ResponseWriter
}

func newParams(w http.ResponseWriter, r *http.Request, allowed ...string) *params {
	p := &params{r: r, w: w}
	ok := map[string]bool{}
	for _, a := range allowed {
		ok[a] = true
	}
	var unknown []string
	for k := range r.URL.Query() {
		if !ok[k] {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		p.fail(http.StatusBadRequest, CodeBadRequest, "unknown query parameter(s): "+strings.Join(unknown, ", "))
	}
	return p
}

func (p *params) fail(status int, code, msg string) {
	if !p.failed {
		p.failed = true
		writeErr(p.w, status, code, msg)
	}
}

func (p *params) str(name string) string { return p.r.URL.Query().Get(name) }

func (p *params) enum(name, def string, allowed ...string) string {
	v := p.str(name)
	if v == "" {
		return def
	}
	for _, a := range allowed {
		if v == a {
			return v
		}
	}
	p.fail(http.StatusUnprocessableEntity, CodeInvalidQuery, name+" must be one of: "+strings.Join(allowed, ", "))
	return def
}

func (p *params) integer(name string, def, lo, hi int) int {
	v := p.str(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < lo || n > hi {
		p.fail(http.StatusUnprocessableEntity, CodeInvalidQuery, name+" must be an integer in ["+strconv.Itoa(lo)+", "+strconv.Itoa(hi)+"]")
		return def
	}
	return n
}

func internal(w http.ResponseWriter, err error) {
	// The error may carry SQL or a path: log nothing here, say nothing of it.
	_ = err
	writeErr(w, http.StatusInternalServerError, CodeInternal, "internal error")
}

// GET /api/v1/duplicates?source=
func (s *Server) summary(w http.ResponseWriter, r *http.Request, sc authz.Scope) {
	p := newParams(w, r, "source")
	if p.failed {
		return
	}
	sum, err := s.Store.Summary(r.Context(), sc, p.str("source"))
	if err != nil {
		internal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sum)
}

// GET /api/v1/duplicates/clusters?kind=&source=&order=&state=&limit=&offset=
func (s *Server) clusters(w http.ResponseWriter, r *http.Request, sc authz.Scope) {
	p := newParams(w, r, "kind", "source", "order", "state", "limit", "offset")
	f := duplicates.ClusterFilter{
		Scope:  sc,
		Source: p.str("source"),
		Kind:   p.enum("kind", "", "exact", "near", "visual"),
		Order:  p.enum("order", "reclaimable", "reclaimable", "members"),
		State:  p.enum("state", "all", "all", "unresolved", "decided"),
		Limit:  p.integer("limit", 50, 1, 200),
		Offset: p.integer("offset", 0, 0, 1_000_000),
	}
	if p.failed {
		return
	}
	rows, total, err := s.Store.Clusters(r.Context(), f)
	if err != nil {
		internal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"total": total, "order": f.Order, "clusters": rows})
}

// GET /api/v1/duplicates/clusters/{id}
func (s *Server) cluster(w http.ResponseWriter, r *http.Request, sc authz.Scope) {
	if p := newParams(w, r); p.failed {
		return
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		writeErr(w, http.StatusBadRequest, CodeBadRequest, "cluster id must be a positive integer")
		return
	}
	d, err := s.Store.Cluster(r.Context(), sc, id)
	switch {
	case errors.Is(err, duplicates.ErrNotFound):
		writeErr(w, http.StatusNotFound, CodeClusterMissing, "no such cluster")
	case err != nil:
		internal(w, err)
	default:
		writeJSON(w, http.StatusOK, d)
	}
}

// GET /api/v1/blobs/{blake3}/duplicates?threshold=&limit=
func (s *Server) blob(w http.ResponseWriter, r *http.Request, sc authz.Scope) {
	p := newParams(w, r, "threshold", "limit")
	threshold := p.integer("threshold", duplicates.DefaultNearThreshold, 0, 15)
	limit := p.integer("limit", 50, 1, 200)
	if p.failed {
		return
	}
	sum := strings.ToLower(r.PathValue("blake3"))
	if len(sum) != 64 || strings.Trim(sum, "0123456789abcdef") != "" {
		writeErr(w, http.StatusBadRequest, CodeBadRequest, "blake3 must be 64 hexadecimal characters")
		return
	}
	d, err := s.Store.ForBlob(r.Context(), sc, sum, threshold, limit)
	switch {
	case errors.Is(err, duplicates.ErrNotFound):
		writeErr(w, http.StatusNotFound, CodeBlobMissing, "no such blob")
	case err != nil:
		internal(w, err)
	default:
		writeJSON(w, http.StatusOK, d)
	}
}
