// Package httpapi is the HTTP/JSON read API of Cafi (specs/02-web-api.md): a
// UI-agnostic view of the index (sources, folders, blobs, search) behind JWT
// authentication.
package httpapi

import (
	"context"
	"errors"
	"github.com/VincentChalnot/cafi/internal/authn"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/duplicates"
	dupapi "github.com/VincentChalnot/cafi/internal/duplicates/api"
	"github.com/VincentChalnot/cafi/internal/markers"
	"github.com/VincentChalnot/cafi/internal/previews"
	"github.com/VincentChalnot/cafi/internal/tidy"
	"github.com/VincentChalnot/cafi/internal/triage"
	"github.com/VincentChalnot/cafi/internal/webauth"
)

// Version is the server version reported by /api/v1/session; set at link time.
var Version = "dev"

// Capabilities advertised by this server. The UI branches on this list, never
// on the version. It grows as phases land (spec 02 §4.1).
var Capabilities = []string{"search.filename", "search.content", "folders", "projects", "classification", "classification.edit", "taxonomy", "dashboard", "export", "duplicates", "duplicates.decide", "tidy", "triage", "paperless"}

// capabilities are those of this server: the semantic ones need an embedding
// service.
func (s *Server) capabilities() []string {
	caps := append([]string(nil), Capabilities...)
	if s.cfg.Embedder != nil {
		caps = append(caps, "search.semantic", "search.hybrid")
	}
	if s.cfg.Previews != nil {
		caps = append(caps, "previews")
	}
	return caps
}

// Config configures a Server.
type Config struct {
	DB       *db.DB
	Verifier *webauth.Verifier
	// Auth is the OIDC service (spec 11); nil or disabled: web tokens only, as before.
	Auth   *authn.Service
	Logger *slog.Logger
	// CORSOrigins is the explicit allowlist of browser origins.
	CORSOrigins []string
	// Markers is the project marker table, to describe a folder's markers; the
	// default table when nil. It must be the one the folders were computed with.
	Markers *markers.Set
	// RateLimit is requests per second per token; RateBurst the bucket size.
	RateLimit float64
	RateBurst int
	// SearchTimeout is the statement timeout of every search.
	SearchTimeout time.Duration
	// SlowQuery is the duration above which a search is logged, with its body.
	SlowQuery time.Duration
	// Embedder turns a query into a vector for semantic search; nil disables the
	// semantic and hybrid modes. Weights and K tune the fusion (spec 06 §5.2).
	Embedder QueryEmbedder
	Fusion   Fusion
	// Curator performs the human actions on classifications (corrections,
	// validation, priorities, the theme taxonomy). A Curator without embedder is
	// built when nil: everything works but theme consolidation and the
	// nearest-by-meaning few-shot examples.
	Curator *classify.Curator
	// Previews serves renditions of files (spec 10 §G); nil: the route answers preview_unavailable and the capability is not advertised.
	Previews *previews.Service
	// Tidy is the tidy plan store (spec 09); the default layout when nil.
	Tidy *tidy.Store
	// LLMConfigured tells the dashboard whether a model endpoint is configured.
	LLMConfigured bool
	// ClassifierWake nudges the classification workers of this process, if any.
	ClassifierWake func()
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// QueryEmbedder is the embedding service as search sees it.
type QueryEmbedder interface {
	QueryVector(ctx context.Context, q string) ([]float32, error)
	ActiveModel() *db.EmbedModel
}

// Fusion are the parameters of fused searches. Zero values take the defaults.
type Fusion struct {
	K                           int
	RRFK                        int
	Filename, Content, Semantic float64
}

func (f Fusion) withDefaults() Fusion {
	if f.K == 0 {
		f.K = 200
	}
	if f.RRFK == 0 {
		f.RRFK = 60
	}
	for _, w := range []*float64{&f.Filename, &f.Content, &f.Semantic} {
		if *w == 0 {
			*w = 1
		}
	}
	return f
}

// Server is the HTTP API.
type Server struct {
	curator *classify.Curator
	triage  *triage.Store
	cfg     Config
	log     *slog.Logger
	limiter *limiter
	// previewLimiter is per user: 120 previews a minute.
	previewLimiter *limiter
	origins        map[string]bool
	now            func() time.Time
}

// New builds a Server, filling defaults.
func New(cfg Config) *Server {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.RateLimit <= 0 {
		cfg.RateLimit = 20
	}
	if cfg.RateBurst <= 0 {
		cfg.RateBurst = 50
	}
	if cfg.SearchTimeout <= 0 {
		cfg.SearchTimeout = 10 * time.Second
	}
	if cfg.SlowQuery <= 0 {
		cfg.SlowQuery = 500 * time.Millisecond
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	s := &Server{cfg: cfg, log: cfg.Logger, now: now, origins: map[string]bool{}, curator: cfg.Curator}
	if s.curator == nil {
		defaults, err := aiconfig.Parse(nil, "defaults")
		if err != nil {
			panic(err) // the built-in defaults are valid
		}
		if s.curator, err = classify.NewCurator(cfg.DB, nil, defaults.Classify, cfg.Logger); err != nil {
			panic(err)
		}
	}
	if cfg.Tidy == nil && cfg.DB != nil {
		s.cfg.Tidy = tidy.NewStore(cfg.DB, nil, nil)
	}
	if cfg.DB != nil {
		s.triage = triage.New(cfg.DB, s.curator, s.cfg.Tidy.Protected)
		if cfg.Previews != nil {
			s.triage.PreviewURL = func(b3, kind string, user int) string { return cfg.Previews.SignedURL(b3, previews.Kind(kind), user) }
		}
	}
	for _, o := range cfg.CORSOrigins {
		if o = strings.TrimSpace(o); o != "" {
			s.origins[o] = true
		}
	}
	s.limiter = newLimiter(cfg.RateLimit, cfg.RateBurst, now)
	s.previewLimiter = newLimiter(2, 120, now)
	return s
}

type ctxKey int

const (
	principalKey ctxKey = iota
	infoKey
)

// reqInfo carries per-request facts from handlers to the access log.
type reqInfo struct {
	jti     string
	results int
	body    []byte // search body, kept for the slow-query log
}

type route struct {
	pattern string
	h       func(http.ResponseWriter, *http.Request, *authn.Principal) *apiError
	plain   http.HandlerFunc
}

func (s *Server) routes() []route {
	routes := []route{
		{pattern: "GET /healthz", plain: func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		}},
		{pattern: "GET /readyz", plain: s.readyz},
		{pattern: "GET /api/v1/session", h: s.session},
		{pattern: "GET /api/v1/sources", h: s.sources},
		{pattern: "GET /api/v1/sources/{code}/folder", h: s.sourceFolder},
		{pattern: "GET /api/v1/stats", h: s.stats},
		{pattern: "POST /api/v1/search", h: s.search},
		{pattern: "GET /api/v1/blobs/{blake3}", h: s.blob},
		{pattern: "GET /api/v1/projects", h: s.projects},
		{pattern: "GET /api/v1/folders", h: s.folderSearch},
		{pattern: "GET /api/v1/folders/{id}", h: s.folderByID},
		{pattern: "GET /api/v1/folders/{id}/children", h: s.folderChildren},
		{pattern: "GET /api/v1/folders/{id}/files", h: s.folderFiles},
		{pattern: "GET /api/v1/folders/{id}/classification", h: s.folderClassification},
		{pattern: "POST /api/v1/folders/{id}/classification", h: s.correctFolder},
		{pattern: "POST /api/v1/folders/{id}/classification/validate", h: s.validateFolder},
		{pattern: "POST /api/v1/folders/{id}/classification/prioritize", h: s.prioritizeFolder},
		{pattern: "GET /api/v1/folders/{id}/export", h: s.exportFolder},
		{pattern: "GET /api/v1/classification/review", h: s.classificationReview},
		{pattern: "GET /api/v1/taxonomy", h: s.taxonomy},
		{pattern: "GET /api/v1/classification/conflicts", h: s.conflicts},
		{pattern: "POST /api/v1/decisions/{id}/undo", h: s.undoDecision},
		{pattern: "POST /api/v1/decision-batches/{id}/undo", h: s.undoBatch},
		{pattern: "GET /api/v1/audit", h: s.audits},
		{pattern: "GET /api/v1/audit/mine", h: s.auditMine},
		{pattern: "POST /api/v1/taxonomy/consolidate", h: s.taxonomyConsolidate},
		{pattern: "PATCH /api/v1/taxonomy/categories/{id}", h: s.patchCategory},
		{pattern: "POST /api/v1/taxonomy/categories/{id}/merge", h: s.mergeCategory},
		{pattern: "POST /api/v1/taxonomy/labels/move", h: s.moveLabel},
		{pattern: "GET /api/v1/dashboard", h: s.dashboard},
	}
	routes = append(routes, s.authRoutes()...)
	routes = append(routes, s.tidyRoutes()...)
	routes = append(routes, s.catalogueRoutes()...)
	routes = append(routes, s.paperlessRoutes()...)
	routes = append(routes, s.triageRoutes()...)
	routes = append(routes, s.previewRoute())
	return append(routes, s.duplicateRoutes()...)
}

// Routes lists the "METHOD /path" patterns the server answers (the paths use
// the OpenAPI {name} syntax). The OpenAPI document must describe each of them.
func (s *Server) Routes() []string {
	var out []string
	for _, r := range s.routes() {
		out = append(out, r.pattern)
	}
	return out
}

// Handler returns the routed, wrapped handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	paths := newPathIndex()
	for _, r := range s.routes() {
		if r.plain != nil {
			mux.HandleFunc(r.pattern, r.plain)
		} else {
			mux.HandleFunc(r.pattern, s.authenticated(r.h))
		}
		paths.add(r.pattern)
	}
	mux.HandleFunc("/", s.notFound(paths))
	return s.recoverer(s.accessLog(s.cors(mux)))
}

// authenticate resolves the principal of a request: an IdP access token or a web
// token in the Authorization header, else the session cookie. On failure it has
// written the response.
func (s *Server) authenticate(w http.ResponseWriter, r *http.Request) *authn.Principal {
	auth := r.Header.Get("Authorization")
	const prefix = "Bearer "
	oidc := s.cfg.Auth.Enabled()
	if strings.HasPrefix(auth, prefix) && strings.TrimSpace(auth[len(prefix):]) != "" {
		raw := strings.TrimSpace(auth[len(prefix):])
		if oidc && authn.PeekIssuer(raw) == s.cfg.Auth.St.OIDC.Issuer {
			p, err := s.cfg.Auth.VerifyBearer(r.Context(), raw)
			if err != nil {
				if errors.Is(err, authn.ErrProviderUnavailable) {
					writeAPIError(w, errf(http.StatusServiceUnavailable, CodeAuthUnavailable, "the identity provider is unavailable"))
					return nil
				}
				if class := authn.ClassOf(err); class != "" {
					s.log.Warn("bearer token rejected", "class", class)
					s.audit(r, nil, "bearer_rejected", 0, "", map[string]any{"class": class})
					w.Header().Set("WWW-Authenticate", `Bearer realm="cafi", error="invalid_token"`)
					writeAPIError(w, errf(http.StatusUnauthorized, CodeInvalidToken, "invalid token"))
					return nil
				}
				s.log.Error("verifying an identity provider token", "err", err)
				writeAPIError(w, errf(http.StatusInternalServerError, CodeInternal, "internal error"))
				return nil
			}
			return p
		}
		wp, err := s.cfg.Verifier.Verify(r.Context(), raw)
		if err != nil {
			if errors.Is(err, webauth.ErrUnauthorized) {
				w.Header().Set("WWW-Authenticate", `Bearer realm="cafi", error="invalid_token"`)
				writeAPIError(w, errf(http.StatusUnauthorized, CodeInvalidToken, err.Error()))
				return nil
			}
			s.log.Error("verifying token", "err", err)
			writeAPIError(w, errf(http.StatusInternalServerError, CodeInternal, "internal error"))
			return nil
		}
		return &authn.Principal{UserID: wp.UserID, OrgID: 1, Username: wp.Username, Scope: wp.Scope, Via: "web_token", Name: wp.Name,
			JTI: wp.JTI, TokenID: wp.TokenID, ExpiresAt: wp.ExpiresAt, Narrow: wp.Narrow}
	}
	if oidc {
		if c, err := r.Cookie(s.cfg.Auth.SessionCookieName()); err == nil && c.Value != "" {
			p, err := s.cfg.Auth.FromSession(r.Context(), c.Value)
			switch {
			case errors.Is(err, authn.ErrUnauthenticated):
				http.SetCookie(w, s.cfg.Auth.SessionCookie("", -1))
				writeAPIError(w, errf(http.StatusUnauthorized, CodeInvalidToken, "the session ended: sign in again"))
				return nil
			case err != nil:
				s.log.Error("resolving a session", "err", err)
				writeAPIError(w, errf(http.StatusInternalServerError, CodeInternal, "internal error"))
				return nil
			}
			if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions {
				if err := s.cfg.Auth.CheckCSRF(c.Value, r); err != nil {
					writeAPIError(w, errf(http.StatusForbidden, CodeForbidden, "request refused: "+err.Error()))
					return nil
				}
			}
			return p
		}
	}
	w.Header().Set("WWW-Authenticate", `Bearer realm="cafi"`)
	writeAPIError(w, errf(http.StatusUnauthorized, CodeMissingToken, "an Authorization: Bearer <token> header or a session is required"))
	return nil
}

// authenticated resolves the caller, applies the rate limit and calls h.
func (s *Server) authenticated(h func(http.ResponseWriter, *http.Request, *authn.Principal) *apiError) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p := s.authenticate(w, r)
		if p == nil {
			return
		}
		access, err := s.cfg.DB.LoadScope(r.Context(), p.UserID, p.Narrow, p.Scope == ScopeRead)
		if err != nil {
			s.log.Error("loading the caller's access", "err", err)
			writeAPIError(w, errf(http.StatusInternalServerError, CodeInternal, "internal error"))
			return
		}
		p.Access = access
		if info, ok := r.Context().Value(infoKey).(*reqInfo); ok {
			info.jti = p.JTI
		}
		if ok, wait := s.limiter.allow(p.JTI); !ok {
			secs := int((wait + time.Second - 1) / time.Second)
			w.Header().Set("Retry-After", strconv.Itoa(max(secs, 1)))
			writeAPIError(w, errf(http.StatusTooManyRequests, CodeRateLimited, "too many requests").with("retry_after_seconds", max(secs, 1)))
			return
		}
		if e := h(w, r.WithContext(context.WithValue(r.Context(), principalKey, p)), p); e != nil {
			if e.Status >= 500 {
				s.log.Error("request failed", "code", e.Code, "msg", e.Message, "path", r.URL.Path)
			}
			writeAPIError(w, e)
		}
	}
}

func internalErr(err error) *apiError {
	return errf(http.StatusInternalServerError, CodeInternal, "internal error: "+err.Error())
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.cfg.DB.Ping(ctx); err != nil {
		writeAPIError(w, errf(http.StatusServiceUnavailable, CodeNotReady, "database not reachable"))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// statusWriter records the status for the access log.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (s *Server) accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := s.now()
		info := &reqInfo{}
		sw := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(sw, r.WithContext(context.WithValue(r.Context(), infoKey, info)))
		if sw.status == 0 {
			sw.status = http.StatusOK
		}
		dur := s.now().Sub(start)
		attrs := []any{"method", r.Method, "path", r.URL.Path, "status", sw.status, "duration_ms", dur.Milliseconds()}
		if info.jti != "" {
			attrs = append(attrs, "jti", info.jti)
		}
		if r.URL.Path == "/api/v1/search" {
			attrs = append(attrs, "results", info.results)
			if dur >= s.cfg.SlowQuery && info.body != nil {
				attrs = append(attrs, "slow", true, "request", string(info.body))
				s.log.Warn("slow search", attrs...)
				return
			}
		}
		if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
			s.log.Debug("http", attrs...)
			return
		}
		s.log.Info("http", attrs...)
	})
}

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				s.log.Error("panic in handler", "panic", v, "stack", string(debug.Stack()))
				writeAPIError(w, errf(http.StatusInternalServerError, CodeInternal, "internal error"))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// cors answers preflights and adds the CORS headers for allowlisted origins.
// There is no wildcard: a token is involved (spec 02 §3).
func (s *Server) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" && s.origins[origin] {
			w.Header().Add("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Expose-Headers", "Retry-After")
			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
				w.Header().Set("Access-Control-Max-Age", "86400")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		} else if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
			w.WriteHeader(http.StatusNoContent) // preflight from an unknown origin: no CORS headers
			return
		}
		next.ServeHTTP(w, r)
	})
}

func asMaxBytes(err error, target **http.MaxBytesError) bool { return errors.As(err, target) }

// pathIndex knows which methods each route path accepts, to tell "no such
// endpoint" (404) from "wrong method" (405) in JSON.
type pathIndex struct {
	mux     *http.ServeMux
	methods map[string][]string // path pattern -> methods
}

func newPathIndex() *pathIndex {
	return &pathIndex{mux: http.NewServeMux(), methods: map[string][]string{}}
}

// add registers a "METHOD /path" pattern.
func (p *pathIndex) add(pattern string) {
	method, path, _ := strings.Cut(pattern, " ")
	if _, ok := p.methods[path]; !ok {
		p.mux.HandleFunc(path, func(http.ResponseWriter, *http.Request) {})
	}
	p.methods[path] = append(p.methods[path], method)
}

// notFound answers requests no method-specific route took.
func (s *Server) notFound(paths *pathIndex) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := paths.mux.Handler(r); pattern != "" {
			allow := strings.Join(paths.methods[pattern], ", ")
			w.Header().Set("Allow", allow)
			writeAPIError(w, errf(http.StatusMethodNotAllowed, CodeMethodNotAllowed, "method not allowed on this endpoint").with("allow", paths.methods[pattern]))
			return
		}
		writeAPIError(w, errf(http.StatusNotFound, CodeNotFound, "no such endpoint"))
	}
}

func (s *Server) markerSet() *markers.Set {
	if s.cfg.Markers != nil {
		return s.cfg.Markers
	}
	return markers.Default()
}

// duplicateRoutes mounts the duplicates API (internal/duplicates/api, spec 08
// §6): authentication, rate limiting and error logging are this server's, the
// handlers are the package's, scoped to the authenticated user.
func (s *Server) duplicateRoutes() []route {
	api := &dupapi.Server{}
	var out []route
	for _, rt := range api.Routes() {
		out = append(out, route{pattern: rt.Pattern, h: func(w http.ResponseWriter, r *http.Request, p *authn.Principal) *apiError {
			// The store is built per request: Routes() is also called with no database (OpenAPI test).
			(&dupapi.Server{Store: &duplicates.Store{Pool: s.cfg.DB.Pool}}).ServeRoute(rt.Pattern, w, r, p.Access)
			return nil
		}})
	}
	return out
}
