package httpapi

import (
	"errors"
	"net/http"

	"github.com/VincentChalnot/cafi/internal/authn"
)

// authRoutes are the endpoints of the browser login (spec 11 §3): none takes a
// bearer token; the session cookie they set is the credential.
func (s *Server) authRoutes() []route {
	return []route{
		{pattern: "GET /api/v1/auth/config", plain: s.authConfig},
		{pattern: "GET /auth/login", plain: s.authLogin},
		{pattern: "GET /auth/callback", plain: s.authCallback},
		{pattern: "POST /auth/logout", plain: s.authLogout},
		{pattern: "GET /auth/logout/callback", plain: s.authLogoutCallback},
	}
}

func noStore(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "same-origin")
}

// GET /api/v1/auth/config: what the login screen needs, before any credential.
func (s *Server) authConfig(w http.ResponseWriter, r *http.Request) {
	noStore(w)
	out := map[string]any{"methods": s.authMethods(r.Context())}
	if s.cfg.Auth.Enabled() {
		out["oidc"] = map[string]any{"login_url": "/auth/login", "status": s.cfg.Auth.Status(r.Context())}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) requireOIDC(w http.ResponseWriter) bool {
	if !s.cfg.Auth.Enabled() {
		writeAPIError(w, errf(http.StatusNotFound, CodeNotFound, "OIDC login is not configured on this server"))
		return false
	}
	return true
}

// GET /auth/login?return=/path
func (s *Server) authLogin(w http.ResponseWriter, r *http.Request) {
	noStore(w)
	if !s.requireOIDC(w) {
		return
	}
	u, flow, err := s.cfg.Auth.StartLogin(r.Context(), r.URL.Query().Get("return"))
	if err != nil {
		if errors.Is(err, authn.ErrProviderUnavailable) {
			writeAPIError(w, errf(http.StatusServiceUnavailable, CodeAuthUnavailable, "the identity provider is unavailable"))
			return
		}
		s.log.Error("starting a login", "err", err)
		writeAPIError(w, errf(http.StatusInternalServerError, CodeInternal, "internal error"))
		return
	}
	http.SetCookie(w, s.cfg.Auth.FlowCookie(flow, 600))
	http.Redirect(w, r, u, http.StatusFound)
}

// GET /auth/callback
func (s *Server) authCallback(w http.ResponseWriter, r *http.Request) {
	noStore(w)
	if !s.requireOIDC(w) {
		return
	}
	flow := ""
	if c, err := r.Cookie(s.cfg.Auth.FlowCookieName()); err == nil {
		flow = c.Value
	}
	http.SetCookie(w, s.cfg.Auth.FlowCookie("", -1))
	res, err := s.cfg.Auth.CompleteLogin(r.Context(), r.URL.Query(), flow, clientIP(r), r.UserAgent())
	if err != nil {
		var denied *authn.LoginDenied
		switch {
		case errors.As(err, &denied):
			s.log.Warn("login denied", "reason", denied.Reason)
			s.audit(r, nil, "login_denied", 0, "", map[string]any{"reason": denied.Reason})
			writeAPIError(w, errf(http.StatusForbidden, CodeLoginDenied, denied.Reason))
		case errors.Is(err, authn.ErrProviderUnavailable):
			writeAPIError(w, errf(http.StatusServiceUnavailable, CodeAuthUnavailable, "the identity provider is unavailable"))
		default:
			s.log.Error("completing a login", "err", err)
			writeAPIError(w, errf(http.StatusInternalServerError, CodeInternal, "internal error"))
		}
		return
	}
	http.SetCookie(w, s.cfg.Auth.SessionCookie(res.SessionValue, int(s.cfg.Auth.St.AbsoluteTTL.Seconds())))
	s.log.Info("login", "user", res.User.Username)
	s.audit(r, &authn.Principal{UserID: res.User.ID, Via: "session", Name: res.SessionName}, "login", 0, "", nil)
	http.Redirect(w, r, res.ReturnTo, http.StatusFound)
}

// POST /auth/logout: ends the session; the answer carries the provider's
// RP-initiated logout URL for the page to navigate to.
func (s *Server) authLogout(w http.ResponseWriter, r *http.Request) {
	noStore(w)
	if !s.requireOIDC(w) {
		return
	}
	c, err := r.Cookie(s.cfg.Auth.SessionCookieName())
	if err != nil || c.Value == "" {
		writeJSON(w, http.StatusOK, map[string]any{"end_session_url": nil})
		return
	}
	if err := s.cfg.Auth.CheckCSRF(c.Value, r); err != nil {
		writeAPIError(w, errf(http.StatusForbidden, CodeForbidden, "request refused: "+err.Error()))
		return
	}
	if p, err := s.cfg.Auth.FromSession(r.Context(), c.Value); err == nil {
		s.audit(r, p, "logout", 0, "", nil)
	}
	url, err := s.cfg.Auth.Logout(r.Context(), c.Value)
	if err != nil {
		s.log.Error("logging out", "err", err)
		writeAPIError(w, errf(http.StatusInternalServerError, CodeInternal, "internal error"))
		return
	}
	http.SetCookie(w, s.cfg.Auth.SessionCookie("", -1))
	var out any
	if url != "" {
		out = url
	}
	writeJSON(w, http.StatusOK, map[string]any{"end_session_url": out})
}

// GET /auth/logout/callback: where the provider sends the browser back.
func (s *Server) authLogoutCallback(w http.ResponseWriter, r *http.Request) {
	noStore(w)
	http.SetCookie(w, s.cfg.Auth.SessionCookie("", -1))
	http.Redirect(w, r, "/", http.StatusFound)
}

func clientIP(r *http.Request) string {
	host := r.RemoteAddr
	for i := len(host) - 1; i >= 0; i-- {
		if host[i] == ':' {
			return host[:i]
		}
	}
	return host
}
