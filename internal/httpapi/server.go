// Package httpapi is the HTTP/JSON read API of Cafi (specs/02-web-api.md): a
// UI-agnostic view of the index (sources, folders, blobs, search) behind JWT
// authentication.
package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/download"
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
var Capabilities = []string{"search.filename", "search.content", "folders", "projects", "classification", "classification.edit", "taxonomy", "dashboard", "index.failures", "export", "duplicates", "duplicates.decide", "tidy", "triage", "spaces"}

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
	if s.cfg.Downloads != nil {
		caps = append(caps, "download")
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
	// LogSensitive also logs the full text of internal errors and panics
	// (CAFI_LOG_SENSITIVE=1): it can quote queries, paths, file names and tokens.
	LogSensitive bool
	// SlowQuery is the duration above which search metrics are logged at WARN.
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
	// ServerDirs are the server's own working directories (staging, previews, temporary files): paths under them are
	// replaced by "<server path>" in the error text of `GET /index/failures`.
	ServerDirs []string
	// Previews serves renditions of files (spec 10 §G); nil: the route answers preview_unavailable and the capability is not advertised.
	Previews *previews.Service
	// Downloads relays an original from the one source holding it (internal/download); nil: availability is false and downloads answer source_offline.
	Downloads download.Service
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
	scrub   func(string) string
	curator *classify.Curator
	triage  *triage.Store
	cfg     Config
	log     *slog.Logger
	limiter *limiter
	// previewLimiter is per user: 120 previews a minute; downloadLimiter 30 downloads a minute.
	previewLimiter  *limiter
	downloadLimiter *limiter
	origins         map[string]bool
	now             func() time.Time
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
	s := &Server{cfg: cfg, scrub: newPathScrubber(cfg.ServerDirs), log: cfg.Logger, now: now, origins: map[string]bool{}, curator: cfg.Curator}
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
	s.downloadLimiter = newLimiter(0.5, 30, now)
	return s
}

type ctxKey int

const (
	principalKey ctxKey = iota
	infoKey
)

// reqInfo carries per-request facts from handlers to the access log.
type reqInfo struct {
	id      string
	results int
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
		{pattern: "GET /api/v1/sources/{code}/folder/chain", h: s.sourceFolderChain},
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
		{pattern: "POST /api/v1/taxonomy/changes/{id}/undo", h: s.undoTaxonomyChange},
		{pattern: "GET /api/v1/dashboard", h: s.dashboard},
		{pattern: "GET /api/v1/index/failures", h: s.indexFailures},
	}
	routes = append(routes, s.authRoutes()...)
	routes = append(routes, s.tidyRoutes()...)
	routes = append(routes, s.catalogueRoutes()...)
	routes = append(routes, s.triageRoutes()...)
	routes = append(routes, s.previewRoute())
	routes = append(routes, s.spaceRoutes()...)
	routes = append(routes, s.fileRoutes()...)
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
	return s.accessLog(s.recoverer(s.cors(mux)))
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
					s.log.Warn("bearer token rejected", "request_id", requestID(r), "class", class)
					s.audit(r, nil, "bearer_rejected", 0, "", map[string]any{"class": class})
					w.Header().Set("WWW-Authenticate", `Bearer realm="cafi", error="invalid_token"`)
					writeAPIError(w, errf(http.StatusUnauthorized, CodeInvalidToken, "invalid token"))
					return nil
				}
				writeAPIError(w, internalErr(err))
				return nil
			}
			return p
		}
		wp, err := s.cfg.Verifier.Verify(r.Context(), raw)
		if err != nil {
			if errors.Is(err, webauth.ErrUnauthorized) {
				w.Header().Set("WWW-Authenticate", `Bearer realm="cafi", error="invalid_token"`)
				writeAPIError(w, errf(http.StatusUnauthorized, CodeInvalidToken, "invalid token"))
				return nil
			}
			writeAPIError(w, internalErr(err))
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
				writeAPIError(w, internalErr(err))
				return nil
			}
			if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions {
				if err := s.cfg.Auth.CheckCSRF(c.Value, r); err != nil {
					writeAPIError(w, errf(http.StatusForbidden, CodeForbidden, "request refused: invalid CSRF token or origin"))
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
			writeAPIError(w, internalErr(err))
			return
		}
		p.Access = access
		if ok, wait := s.limiter.allow(p.JTI); !ok {
			secs := int((wait + time.Second - 1) / time.Second)
			w.Header().Set("Retry-After", strconv.Itoa(max(secs, 1)))
			writeAPIError(w, errf(http.StatusTooManyRequests, CodeRateLimited, "too many requests").with("retry_after_seconds", max(secs, 1)))
			return
		}
		if e := h(w, r.WithContext(context.WithValue(r.Context(), principalKey, p)), p); e != nil {
			writeAPIError(w, e)
		}
	}
}

// Errors from providers and the database can include tokens, queries and paths.
// The answer never carries their text; the access log records the cause in a
// redacted form (causeAttrs) under the request ID.
func internalErr(err error) *apiError {
	e := errf(http.StatusInternalServerError, CodeInternal, "internal error")
	e.cause = err
	return e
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
	code   string
	cause  error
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

// newRequestID is 128 random bits in lower-case hexadecimal.
func newRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (s *Server) accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := s.now()
		info := &reqInfo{id: newRequestID()}
		w.Header().Set("X-Request-ID", info.id)
		sw := &statusWriter{ResponseWriter: w}
		r = r.WithContext(context.WithValue(r.Context(), infoKey, info))
		next.ServeHTTP(sw, r)
		if sw.status == 0 {
			sw.status = http.StatusOK
		}
		dur := s.now().Sub(start)
		// ServeMux's registered pattern contains no caller-provided path values.
		attrs := []any{"request_id", info.id, "route", r.Pattern, "status", sw.status, "duration_ms", dur.Milliseconds()}
		if sw.code != "" {
			attrs = append(attrs, "code", sw.code)
		}
		level, msg := slog.LevelInfo, "http"
		switch r.Pattern {
		case "POST /api/v1/search":
			attrs = append(attrs, "results", info.results)
			if dur >= s.cfg.SlowQuery {
				attrs = append(attrs, "slow", true)
				level, msg = slog.LevelWarn, "slow search"
			}
		case "GET /healthz", "GET /readyz":
			level = slog.LevelDebug
		}
		if sw.status >= 500 {
			level = slog.LevelError
			attrs = append(attrs, s.causeAttrs(sw.cause)...)
		}
		s.log.Log(r.Context(), level, msg, attrs...)
	})
}

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				attrs := []any{"request_id", requestID(r), "route", r.Pattern, "panic_type", fmt.Sprintf("%T", v)}
				if s.cfg.LogSensitive {
					attrs = append(attrs, "panic", fmt.Sprint(v), "stack", string(debug.Stack()))
				}
				s.log.Error("panic in handler", attrs...)
				if sw, ok := w.(*statusWriter); !ok || sw.status == 0 {
					writeAPIError(w, errf(http.StatusInternalServerError, CodeInternal, "internal error"))
				}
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
			w.Header().Set("Access-Control-Expose-Headers", "Retry-After, X-Request-ID")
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
