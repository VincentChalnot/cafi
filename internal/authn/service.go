package authn

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
)

// Principal is the authenticated caller of an API request, whichever door it
// came through (session cookie, IdP bearer token, web token).
type Principal struct {
	UserID      int
	OrgID       int
	Username    string
	DisplayName string
	Email       string
	// Scope is the web-token scope (read|admin); sessions and IdP tokens carry
	// "admin" until grants decide what a user may do (spec 11 §1.1).
	Scope string
	// Via is session, idp_token or web_token; Name is the token name or the
	// short session id, for the audit log.
	Via  string
	Name string
	// JTI identifies the credential for the rate limiter.
	JTI       string
	TokenID   int
	ExpiresAt time.Time
	// Narrow restricts a web token to part of what its user has (nil: not narrowed).
	Narrow []authz.Narrow
	// Access is what the caller may reach, compiled for this request from the
	// owner's implicit rights, the grants of the user and their groups, and Narrow.
	Access authz.Scope
	// CSRF is the token a session must echo on state-changing requests.
	CSRF string
	// Session reports whether the credential is an ambient one (a cookie).
	Session bool
}

// Login failures.
var (
	// ErrDisabled: OIDC is not configured.
	ErrDisabled = errors.New("OIDC is not configured")
	// ErrUnauthenticated: no valid session.
	ErrUnauthenticated = errors.New("not authenticated")
	// ErrProviderUnavailable: the provider cannot be reached (discovery failed).
	ErrProviderUnavailable = errors.New("the identity provider is unavailable")
)

// LoginDenied is a login the provider accepted and Cafi refuses.
type LoginDenied struct{ Reason string }

func (e *LoginDenied) Error() string { return "login denied: " + e.Reason }

type bearerUser struct {
	id    int
	until time.Time
}

// bearerTTL bounds how long a subject keeps its resolved user without the
// claims being checked again.
const bearerTTL = 5 * time.Minute

// Service runs the OIDC login, the sessions and the bearer validation.
type Service struct {
	St     *Settings
	DB     *db.DB
	Log    *slog.Logger
	Client *http.Client
	Now    func() time.Time

	// probeMu serialises the reachability probe: callers that come while one runs wait for its answer.
	probeMu  sync.Mutex
	probedAt time.Time
	probeErr error

	mu           sync.Mutex
	prov         *Provider
	lastDiscover time.Time
	discoverErr  error
	bearerUsers  map[string]bearerUser // sub -> user, re-resolved after bearerTTL (login_groups are re-checked)
	revalFailed  map[string]time.Time
}

// NewService returns the service; with OIDC disabled it is inert.
func NewService(st *Settings, database *db.DB, log *slog.Logger) *Service {
	if log == nil {
		log = slog.Default()
	}
	return &Service{St: st, DB: database, Log: log, bearerUsers: map[string]bearerUser{}, revalFailed: map[string]time.Time{}}
}

// Enabled reports whether OIDC is configured.
func (s *Service) Enabled() bool { return s != nil && s.St != nil && s.St.Enabled }

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// Provider returns the discovered provider, discovering lazily: the server boots
// with the provider down, and tries again at most every 5 seconds.
func (s *Service) Provider(ctx context.Context) (*Provider, error) {
	if !s.Enabled() {
		return nil, ErrDisabled
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prov != nil {
		return s.prov, nil
	}
	if s.discoverErr != nil && s.now().Sub(s.lastDiscover) < 5*time.Second {
		return nil, fmt.Errorf("%w: %v", ErrProviderUnavailable, s.discoverErr)
	}
	s.lastDiscover = s.now()
	p, err := Discover(ctx, s.St, s.Client, s.Now)
	if err != nil {
		s.discoverErr = err
		s.Log.Warn("OIDC discovery failed")
		return nil, fmt.Errorf("%w: %v", ErrProviderUnavailable, err)
	}
	s.prov, s.discoverErr = p, nil
	return p, nil
}

// ProviderProbeEvery is how long the answer of a reachability probe is kept; providerProbeTimeout bounds one probe.
// Both are design parameters (the first matches the retry delay of the discovery), not measured values.
const (
	ProviderProbeEvery   = 5 * time.Second
	providerProbeTimeout = 3 * time.Second
)

// Reachable says whether the provider still answers, for a provider already discovered: the discovery document is
// fetched again (with a timeout), at most once per ProviderProbeEvery, and the answer shared. It returns an
// error wrapping ErrProviderUnavailable when it does not. The discovered endpoints are kept either way: a provider
// that comes back is used again with no restart. Until it is discovered, Provider reports it.
func (s *Service) Reachable(ctx context.Context) error {
	if !s.Enabled() {
		return ErrDisabled
	}
	s.probeMu.Lock()
	defer s.probeMu.Unlock()
	if !s.probedAt.IsZero() && s.now().Sub(s.probedAt) < ProviderProbeEvery {
		return s.probeErr
	}
	err := s.fetchDiscovery(ctx)
	if err != nil {
		err = fmt.Errorf("%w: %v", ErrProviderUnavailable, err)
		s.Log.Warn("OIDC provider does not answer")
	}
	s.probedAt, s.probeErr = s.now(), err
	return err
}

func (s *Service) fetchDiscovery(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, providerProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(s.St.OIDC.Issuer, "/")+"/.well-known/openid-configuration", nil)
	if err != nil {
		return err
	}
	client := s.Client
	if client == nil {
		client = http.DefaultClient
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1<<20))
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("discovery document: HTTP %d", res.StatusCode)
	}
	return nil
}

// Status says whether login is available now: "ok", "unavailable" (not discovered yet, or the provider no longer
// answers), or "disabled".
func (s *Service) Status(ctx context.Context) string {
	if !s.Enabled() {
		return "disabled"
	}
	if _, err := s.Provider(ctx); err != nil {
		return "unavailable"
	}
	if s.Reachable(ctx) != nil {
		return "unavailable"
	}
	return "ok"
}

// ---- cookies ----

// SessionCookieName is the cookie of the session: __Host- (so Secure, Path=/,
// no Domain) when the public URL is https, and ending in _<port> when the public
// URL names one (cookies ignore ports: another instance on the same host must not
// read or replace this one's, D306).
func (s *Service) SessionCookieName() string {
	if s.St.Secure {
		return "__Host-cafi_session" + s.St.CookieSuffix
	}
	return "cafi_session" + s.St.CookieSuffix
}

// FlowCookieName is the cookie binding a login to its browser (named like the session cookie).
func (s *Service) FlowCookieName() string {
	if s.St.Secure {
		return "__Host-cafi_flow" + s.St.CookieSuffix
	}
	return "cafi_flow" + s.St.CookieSuffix
}

func (s *Service) cookie(name, value string, maxAge int) *http.Cookie {
	return &http.Cookie{Name: name, Value: value, Path: "/", HttpOnly: true, Secure: s.St.Secure, SameSite: http.SameSiteLaxMode, MaxAge: maxAge}
}

// SessionCookie builds the session cookie; maxAge < 0 clears it.
func (s *Service) SessionCookie(value string, maxAge int) *http.Cookie {
	return s.cookie(s.SessionCookieName(), value, maxAge)
}

// FlowCookie builds the flow cookie; maxAge < 0 clears it.
func (s *Service) FlowCookie(value string, maxAge int) *http.Cookie {
	return s.cookie(s.FlowCookieName(), value, maxAge)
}

// RedirectURI is the callback of the code flow.
func (s *Service) RedirectURI() string { return s.St.PublicURL + "/auth/callback" }

// LogoutRedirectURI is where the provider returns after RP-initiated logout.
func (s *Service) LogoutRedirectURI() string { return s.St.PublicURL + "/auth/logout/callback" }

// SafeReturn keeps only a same-origin relative path (no open redirect).
func SafeReturn(r string) string {
	if r == "" || !strings.HasPrefix(r, "/") || strings.HasPrefix(r, "//") || strings.ContainsAny(r, "\\\r\n") {
		return "/"
	}
	if u, err := url.Parse(r); err != nil || u.Scheme != "" || u.Host != "" {
		return "/"
	}
	return r
}

// CSRFToken is the token a session must send in X-Cafi-CSRF: a MAC of the
// session cookie, so nothing is stored.
func (s *Service) CSRFToken(sessionValue string) string {
	m := hmac.New(sha256.New, s.St.SessionKey)
	m.Write([]byte("csrf:" + sessionValue))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}

// CheckCSRF validates the header and the origin of a state-changing request.
func (s *Service) CheckCSRF(sessionValue string, r *http.Request) error {
	got := r.Header.Get("X-Cafi-CSRF")
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.CSRFToken(sessionValue))) != 1 {
		return errors.New("missing or wrong X-Cafi-CSRF header")
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		return errors.New("missing Origin header")
	}
	if origin != s.St.PublicURL {
		return fmt.Errorf("origin %q is not the public URL", origin)
	}
	return nil
}

// ---- login ----

// StartLogin prepares a code flow and returns the provider URL to redirect to
// and the value of the flow cookie.
func (s *Service) StartLogin(ctx context.Context, returnTo string) (authURL, flowCookie string, err error) {
	p, err := s.Provider(ctx)
	if err != nil {
		return "", "", err
	}
	// A provider discovered at boot may have died since: do not send the browser to its dead authorization endpoint.
	if err := s.Reachable(ctx); err != nil {
		return "", "", err
	}
	state, err := randomToken(32)
	if err != nil {
		return "", "", err
	}
	nonce, err := randomToken(24)
	if err != nil {
		return "", "", err
	}
	verifier := NewVerifier()
	venc, err := seal(s.St.SessionKey, verifier)
	if err != nil {
		return "", "", err
	}
	if err := s.DB.CreateAuthFlow(ctx, sha(state), nonce, venc, SafeReturn(returnTo), s.now().Add(10*time.Minute)); err != nil {
		return "", "", err
	}
	return p.AuthURL(state, nonce, verifier), state, nil
}

// LoginResult is a completed login.
type LoginResult struct {
	// SessionName is the short id of the session, as the audit log names it.
	SessionName  string
	SessionValue string
	ReturnTo     string
	User         *db.User
}

// CompleteLogin finishes the code flow: state against the flow and the cookie,
// code exchange with PKCE, ID token validation, user mapping, session creation.
func (s *Service) CompleteLogin(ctx context.Context, q url.Values, flowCookie, ip, userAgent string) (*LoginResult, error) {
	p, err := s.Provider(ctx)
	if err != nil {
		return nil, err
	}
	state := q.Get("state")
	if state != "" && flowCookie == "" {
		// The usual cause is a page opened on another address than the public URL (localhost for 127.0.0.1, an
		// internal name behind a proxy): the browser kept the flow cookie for the address it started from and sends
		// nothing to the one the provider sends it back to. Say so, as a person can act on it (D305).
		return nil, &LoginDenied{Reason: "this browser has no sign-in in progress for this address: open Cafi at " + s.St.PublicURL + " (the address registered with the identity provider) and sign in from there; cookies are kept per address, so a sign-in started on another one cannot finish here"}
	}
	if state == "" || subtle.ConstantTimeCompare([]byte(state), []byte(flowCookie)) != 1 {
		return nil, &LoginDenied{Reason: "state does not match this browser"}
	}
	flow, err := s.DB.ConsumeAuthFlow(ctx, sha(state), s.now())
	if errors.Is(err, db.ErrNotFound) {
		return nil, &LoginDenied{Reason: "the login expired or was already used"}
	}
	if err != nil {
		return nil, err
	}
	if q.Get("error") != "" {
		return nil, &LoginDenied{Reason: "the provider refused the login"}
	}
	code := q.Get("code")
	if code == "" {
		return nil, &LoginDenied{Reason: "no authorization code"}
	}
	verifier, err := open(s.St.SessionKey, flow.VerifierEnc)
	if err != nil {
		return nil, err
	}
	tok, err := p.Exchange(ctx, code, verifier)
	if err != nil {
		if errors.Is(err, ErrInvalidGrant) {
			return nil, &LoginDenied{Reason: "the authorization code was refused"}
		}
		return nil, err
	}
	if tok.IDToken == "" {
		return nil, &LoginDenied{Reason: "the provider returned no ID token"}
	}
	idc, err := p.VerifyIDToken(ctx, tok.IDToken, flow.Nonce, tok.AccessToken)
	if err != nil {
		s.Log.Warn("ID token rejected", "class", ClassOf(err))
		return nil, &LoginDenied{Reason: "the ID token was rejected (" + ClassOf(err) + ")"}
	}
	claims, err := s.completeClaims(ctx, p, idc, tok.AccessToken)
	if err != nil {
		return nil, err
	}
	u, err := s.resolveUser(ctx, claims)
	if err != nil {
		return nil, err
	}
	value, err := randomToken(32)
	if err != nil {
		return nil, err
	}
	now := s.now()
	sess := db.Session{IDHash: sha(value), UserID: u.ID, ExpiresAt: now.Add(s.St.AbsoluteTTL), IdleExpiresAt: now.Add(s.St.IdleTTL)}
	if sid := idc.String("sid"); sid != "" {
		sess.IdPSid = &sid
	}
	if tok.RefreshToken != "" {
		if sess.RefreshTokenEnc, err = seal(s.St.SessionKey, tok.RefreshToken); err != nil {
			return nil, err
		}
	}
	if sess.IDTokenEnc, err = seal(s.St.SessionKey, tok.IDToken); err != nil {
		return nil, err
	}
	if err := s.DB.CreateSession(ctx, sess, ip, userAgent); err != nil {
		return nil, err
	}
	return &LoginResult{SessionValue: value, SessionName: shortID(sess.IDHash), ReturnTo: flow.ReturnTo, User: u}, nil
}

// completeClaims adds what the ID token lacks (username, e-mail, groups) from the
// userinfo endpoint, which must speak of the same subject.
func (s *Service) completeClaims(ctx context.Context, p *Provider, c Claims, accessToken string) (Claims, error) {
	o := s.St.OIDC
	need := c.String(o.UsernameClaim) == "" || (len(o.LoginGroups) > 0) && c[o.GroupsClaim] == nil || c.String(o.EmailClaim) == ""
	if !need || accessToken == "" || p.Meta.UserinfoEndpoint == "" {
		return c, nil
	}
	ui, err := p.UserInfo(ctx, accessToken)
	if err != nil {
		s.Log.Warn("userinfo failed; using the ID token claims")
		return c, nil
	}
	if !sameIdentity(ui, o.Issuer, c.String("sub")) {
		return nil, &LoginDenied{Reason: "userinfo speaks of another identity"}
	}
	out := Claims{}
	for k, v := range ui {
		out[k] = v
	}
	for k, v := range c { // the signed ID token wins
		out[k] = v
	}
	return out, nil
}

// resolveUser maps the verified claims to a user: the identity, an adoption link,
// or a new user, under the provisioning policy and the login groups.
func (s *Service) resolveUser(ctx context.Context, c Claims) (*db.User, error) {
	o := s.St.OIDC
	subject := c.String("sub")
	if len(o.LoginGroups) > 0 && !intersects(c.Strings(o.GroupsClaim), o.LoginGroups) {
		return nil, &LoginDenied{Reason: "not in an allowed group"}
	}
	email := c.String(o.EmailClaim)
	verified, hasVerified := c.Bool("email_verified")
	if o.RequireEmailVerified && (!hasVerified || !verified) {
		return nil, &LoginDenied{Reason: "the e-mail is not verified"}
	}
	emailOK := (hasVerified && verified) || o.TrustEmail
	var emailPtr *string
	if email != "" {
		emailPtr = &email
	}
	name := c.String(o.NameClaim)

	u, err := s.DB.UserByIdentity(ctx, o.Issuer, subject)
	switch {
	case err == nil:
		if u.DisabledAt != nil {
			return nil, &LoginDenied{Reason: "the account is disabled"}
		}
		if err := s.DB.TouchIdentity(ctx, u.ID, o.Issuer, subject, name, emailPtr); err != nil {
			return nil, err
		}
		return u, nil
	case !errors.Is(err, db.ErrNotFound):
		return nil, err
	}

	// First login of this identity: an adoption link, or (bootstrap) the e-mail.
	if u, err = s.DB.ConsumeIdentityLink(ctx, subject, email, emailOK && email != ""); err == nil {
		return s.linkAudited(ctx, u, subject, name, emailPtr, "adoption")
	} else if !errors.Is(err, db.ErrNotFound) {
		return nil, err
	}
	if o.LinkByEmail && emailOK && email != "" {
		if byMail, err := s.userByEmail(ctx, email); err == nil {
			s.Log.Warn("identity linked by e-mail (link_by_email is a bootstrap option: turn it off)")
			return s.linkAudited(ctx, byMail, subject, name, emailPtr, "link_by_email")
		} else if !errors.Is(err, db.ErrNotFound) {
			return nil, err
		}
	}
	if o.Provisioning == "pre_provisioned_only" {
		return nil, &LoginDenied{Reason: "this identity is not provisioned"}
	}
	base := c.String(o.UsernameClaim)
	if base == "" {
		base = strings.Split(email, "@")[0]
	}
	if base == "" {
		base = subject
	}
	username, err := s.DB.UniqueUsername(ctx, base)
	if err != nil {
		return nil, err
	}
	nu, err := s.DB.ProvisionUser(ctx, username, name, emailPtr, o.Issuer, subject)
	if err != nil {
		return nil, err
	}
	s.audit(ctx, db.AuditEntry{ActorUserID: &nu.ID, Via: "system", Action: "user_provisioned", Subject: map[string]any{"username": nu.Username}})
	return nu, nil
}

// audit appends to the audit log; a failure is logged, never fatal.
func (s *Service) audit(ctx context.Context, e db.AuditEntry) {
	if err := s.DB.Audit(ctx, e); err != nil {
		s.Log.Error("writing the audit log", "action", e.Action)
	}
}

func (s *Service) linkAudited(ctx context.Context, u *db.User, subject, name string, email *string, how string) (*db.User, error) {
	u, err := s.link(ctx, u, subject, name, email)
	if err == nil {
		s.audit(ctx, db.AuditEntry{ActorUserID: &u.ID, Via: "system", Action: "identity_linked", Subject: map[string]any{"how": how, "username": u.Username}})
	}
	return u, err
}

func (s *Service) link(ctx context.Context, u *db.User, subject, name string, email *string) (*db.User, error) {
	if u.DisabledAt != nil {
		return nil, &LoginDenied{Reason: "the account is disabled"}
	}
	if err := s.DB.LinkIdentity(ctx, u.ID, s.St.OIDC.Issuer, subject, email); err != nil {
		return nil, err
	}
	if err := s.DB.TouchIdentity(ctx, u.ID, s.St.OIDC.Issuer, subject, name, email); err != nil {
		return nil, err
	}
	return u, nil
}

func (s *Service) userByEmail(ctx context.Context, email string) (*db.User, error) {
	var id int
	err := s.DB.Pool.QueryRow(ctx, `SELECT id FROM users WHERE lower(email) = lower($1) ORDER BY id LIMIT 1`, email).Scan(&id)
	if err != nil {
		return nil, db.ErrNotFound
	}
	return s.DB.GetUser(ctx, id)
}

func intersects(a, b []string) bool {
	for _, x := range a {
		for _, y := range b {
			if x == y {
				return true
			}
		}
	}
	return false
}

// ---- sessions ----

func shortID(hash []byte) string { return hex.EncodeToString(hash[:4]) }

// FromSession authenticates a session cookie value: lifetimes, the user, and the
// periodic revalidation against the provider.
func (s *Service) FromSession(ctx context.Context, value string) (*Principal, error) {
	if !s.Enabled() || value == "" {
		return nil, ErrUnauthenticated
	}
	h := sha(value)
	sess, err := s.DB.GetSession(ctx, h)
	if errors.Is(err, db.ErrNotFound) {
		return nil, ErrUnauthenticated
	}
	if err != nil {
		return nil, err
	}
	now := s.now()
	if !now.Before(sess.ExpiresAt) || !now.Before(sess.IdleExpiresAt) {
		_ = s.DB.DeleteSession(ctx, h)
		return nil, ErrUnauthenticated
	}
	u, err := s.DB.GetUser(ctx, sess.UserID)
	if err != nil {
		return nil, ErrUnauthenticated
	}
	if u.DisabledAt != nil {
		_, _ = s.DB.DeleteSessionsOfUser(ctx, u.ID)
		return nil, ErrUnauthenticated
	}
	if now.Sub(sess.RevalidatedAt) >= s.St.RevalidateAfter && len(sess.RefreshTokenEnc) > 0 {
		if err := s.revalidate(ctx, h); err != nil {
			return nil, err
		}
	}
	if now.Sub(sess.LastSeenAt) >= time.Minute {
		idle := now.Add(s.St.IdleTTL)
		if idle.After(sess.ExpiresAt) {
			idle = sess.ExpiresAt
		}
		_ = s.DB.TouchSession(ctx, h, now, idle)
	}
	p := &Principal{
		UserID: u.ID, OrgID: u.OrgID, Username: u.Username, DisplayName: u.DisplayName, Scope: "admin",
		Via: "session", Name: shortID(h), JTI: "session:" + shortID(h), ExpiresAt: sess.ExpiresAt,
		CSRF: s.CSRFToken(value), Session: true,
	}
	if u.Email != nil {
		p.Email = *u.Email
	}
	return p, nil
}

// UserInfo need not contain iss, but if present it must name the login issuer.
func sameIdentity(c Claims, issuer, subject string) bool {
	_, hasIssuer := c["iss"]
	return c.String("sub") == subject && (!hasIssuer || c.String("iss") == issuer)
}

func (s *Service) revalidate(ctx context.Context, hash []byte) error {
	tx, err := s.DB.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	sess, err := db.LockSession(ctx, tx, hash)
	if errors.Is(err, db.ErrNotFound) {
		return ErrUnauthenticated
	}
	if err != nil {
		return err
	}
	now := s.now()
	if !now.Before(sess.ExpiresAt) || !now.Before(sess.IdleExpiresAt) {
		return ErrUnauthenticated
	}
	if now.Sub(sess.RevalidatedAt) < s.St.RevalidateAfter {
		return nil
	}
	key := string(hash)
	s.mu.Lock()
	if t, ok := s.revalFailed[key]; ok && now.Sub(t) < time.Minute {
		s.mu.Unlock()
		return nil
	}
	delete(s.revalFailed, key)
	s.mu.Unlock()

	// A browser disconnect during a one-use refresh must not discard the
	// replacement token. Bound the work independently once we own the row.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 45*time.Second)
	defer cancel()
	end := func(reason string) error {
		if _, err := tx.Exec(ctx, `DELETE FROM sessions WHERE id_hash = $1`, hash); err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		s.audit(ctx, db.AuditEntry{ActorUserID: &sess.UserID, Via: "system", Action: "session_revoked", Subject: map[string]any{"reason": reason, "session": shortID(hash)}})
		return ErrUnauthenticated
	}
	// The login ID token was verified before sealing. It may now be expired:
	// use only its authenticated identity, never its old authorization claims.
	raw, err := open(s.St.SessionKey, sess.IDTokenEnc)
	if err != nil {
		return end("unreadable ID token")
	}
	login, ok := peekClaims(raw)
	issuer, subject := login.String("iss"), login.String("sub")
	if !ok || issuer != s.St.OIDC.Issuer || subject == "" {
		return end("invalid session identity")
	}
	refresh, err := open(s.St.SessionKey, sess.RefreshTokenEnc)
	if err != nil {
		return end("unreadable refresh token")
	}
	p, err := s.Provider(ctx)
	if err != nil {
		s.markRevalFailed(key)
		return nil
	}
	tok, err := p.Refresh(ctx, refresh)
	if errors.Is(err, ErrInvalidGrant) {
		return end("the provider refused the refresh token")
	}
	if err != nil {
		s.Log.Warn("session revalidation failed; keeping the session")
		s.markRevalFailed(key)
		return nil
	}
	if tok.RefreshToken != "" && tok.RefreshToken != refresh {
		sess.RefreshTokenEnc, err = seal(s.St.SessionKey, tok.RefreshToken)
		if err != nil {
			return err
		}
	}
	unavailable := func() error {
		err := db.CommitSessionRefresh(ctx, tx, sess, time.Time{})
		if err == nil {
			s.markRevalFailed(key)
		}
		return err
	}
	var c Claims
	if tok.IDToken != "" {
		c, err = p.VerifyIDToken(ctx, tok.IDToken, "", tok.AccessToken)
		if errors.Is(err, ErrProviderUnavailable) {
			return unavailable()
		}
		if err != nil || c.String("iss") != issuer || c.String("sub") != subject {
			return end("the refreshed ID token was rejected")
		}
		sess.IDTokenEnc, err = seal(s.St.SessionKey, tok.IDToken)
		if err != nil {
			return err
		}
	}
	o := s.St.OIDC
	if len(o.LoginGroups) > 0 && c[o.GroupsClaim] == nil {
		c, err = p.UserInfo(ctx, tok.AccessToken)
		if err != nil {
			return unavailable()
		}
		if !sameIdentity(c, issuer, subject) {
			return end("userinfo identity mismatch")
		}
	}
	if len(o.LoginGroups) > 0 && !intersects(c.Strings(o.GroupsClaim), o.LoginGroups) {
		return end("no longer in an allowed group")
	}
	return db.CommitSessionRefresh(ctx, tx, sess, s.now())
}

func (s *Service) markRevalFailed(key string) {
	s.mu.Lock()
	s.revalFailed[key] = s.now()
	s.mu.Unlock()
}

// Logout ends the session and returns the RP-initiated logout URL ("" when the
// provider has none).
func (s *Service) Logout(ctx context.Context, value string) (string, error) {
	if !s.Enabled() || value == "" {
		return "", nil
	}
	h := sha(value)
	sess, err := s.DB.GetSession(ctx, h)
	if errors.Is(err, db.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if err := s.DB.DeleteSession(ctx, h); err != nil {
		return "", err
	}
	p, err := s.Provider(ctx)
	if err != nil {
		return "", nil
	}
	hint := ""
	if len(sess.IDTokenEnc) > 0 {
		hint, _ = open(s.St.SessionKey, sess.IDTokenEnc)
	}
	state, err := randomToken(16)
	if err != nil {
		return "", err
	}
	return p.EndSessionURL(hint, s.LogoutRedirectURI(), state), nil
}

// ---- bearer tokens from the provider ----

// BearerScopes are the scopes an access token needs to call the API.
func (s *Service) BearerScopes() []string { return []string{"cafi:api"} }

// VerifyBearer validates an access token issued by the provider and maps it to a
// user (spec 11 §4.3). The error carries a class for the audit log.
func (s *Service) VerifyBearer(ctx context.Context, raw string) (*Principal, error) {
	p, err := s.Provider(ctx)
	if err != nil {
		return nil, err
	}
	c, err := p.VerifyAccessToken(ctx, raw, s.St.OIDC.Audiences, s.BearerScopes())
	if err != nil {
		return nil, err
	}
	sub := c.String("sub")
	var u *db.User
	s.mu.Lock()
	cached, known := s.bearerUsers[sub]
	s.mu.Unlock()
	if known && s.now().Before(cached.until) {
		if u, err = s.DB.GetUser(ctx, cached.id); err != nil {
			return nil, tokenErr(ClassBadClaims, "unknown user")
		}
	} else {
		merged, err := s.completeClaims(ctx, p, c, raw)
		if err != nil {
			return nil, err
		}
		if u, err = s.resolveUser(ctx, merged); err != nil {
			var denied *LoginDenied
			if errors.As(err, &denied) {
				return nil, tokenErr(ClassBadClaims, "%s", denied.Reason)
			}
			return nil, err
		}
		s.mu.Lock()
		s.bearerUsers[sub] = bearerUser{id: u.ID, until: s.now().Add(bearerTTL)}
		s.mu.Unlock()
	}
	if u.DisabledAt != nil {
		return nil, tokenErr(ClassBadClaims, "the account is disabled")
	}
	exp, _ := c.Number("exp")
	pr := &Principal{UserID: u.ID, OrgID: u.OrgID, Username: u.Username, DisplayName: u.DisplayName, Scope: "admin",
		Via: "idp_token", Name: "idp", JTI: "idp:" + sub, ExpiresAt: time.Unix(int64(exp), 0)}
	if u.Email != nil {
		pr.Email = *u.Email
	}
	return pr, nil
}
