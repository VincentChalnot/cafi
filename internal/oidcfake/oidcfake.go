// Package oidcfake is a fake OpenID Connect provider for tests and demos: deterministic
// (fixed Ed25519 keys from a seed, an injectable clock, no network), and able to fail on
// demand. It speaks discovery, the JWKS, the authorization-code flow with PKCE, the refresh
// grant, userinfo and end-session, and issues ID tokens and JWT access tokens.
//
// It is NOT a security boundary: it signs in whoever asks, without a password. It is
// imported by internal/oidctest (in-process, for tests) and served by cmd/cafi-oidc-fake
// (demos and manual testing only). Never point a production deployment at it.
//
// The package has no dependency on "testing" or "net/http/httptest", so a binary can link it.
package oidcfake

import (
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"html"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// User is an account of the provider.
type User struct {
	Sub           string
	Username      string
	Email         string
	Name          string
	EmailVerified *bool
	Groups        []string
}

// Key is a signing key.
type Key struct {
	Kid string
	Alg string // EdDSA or RS256
	ed  ed25519.PrivateKey
	rsa *rsa.PrivateKey
}

var (
	rsaOnce sync.Once
	rsaKey  *rsa.PrivateKey
)

func sharedRSA() *rsa.PrivateKey {
	rsaOnce.Do(func() {
		var err error
		if rsaKey, err = rsa.GenerateKey(rand.Reader, 2048); err != nil {
			panic(err)
		}
	})
	return rsaKey
}

// Provider is the fake provider.
type Provider struct {
	// Issuer is the public base URL of the provider, as a client reaches it. The discovery
	// document and the tokens carry it.
	Issuer       string
	ClientID     string
	ClientSecret string

	// Now is the clock of every token; the code under test must share it.
	Now func() time.Time
	// IDTokenGroups puts the groups in the ID token (otherwise only in userinfo).
	IDTokenGroups bool
	// IDTokenTTL and AccessTTL are the lifetimes of issued tokens.
	IDTokenTTL, AccessTTL time.Duration
	// AccessAudience is the aud of access tokens issued by the code flow.
	AccessAudience string
	// AccessScope is the scope of access tokens issued by the code flow.
	AccessScope string
	// NoRefreshToken suppresses refresh tokens.
	NoRefreshToken bool
	// RefreshSubject and UserInfoSubject simulate a provider mixing up identities.
	RefreshSubject, UserInfoSubject string
	// FailUserInfo simulates a provider outage after rotating a refresh token.
	FailUserInfo bool
	// NoEndSession removes end_session_endpoint from discovery.
	NoEndSession bool
	// AllowedRedirects, when not empty, are the only redirect_uri values the authorization
	// endpoint accepts (exact match); empty accepts any.
	AllowedRedirects []string
	// Interactive makes the authorization endpoint list the accounts to choose from, when there
	// are several and the request has no login_hint, instead of signing in the selected one.
	Interactive bool

	randomKeys bool
	mux        *http.ServeMux

	mu          sync.Mutex
	users       map[string]User
	loginAs     string
	denyNext    string
	keys        []*Key
	active      *Key
	codes       map[string]*codeEntry
	refresh     map[string]string // refresh token -> sub
	revokedSub  map[string]bool
	discoveryUp bool
	jwksHits    int
	tokenHits   int
	lastAuth    url.Values
	counter     int
}

type codeEntry struct {
	sub, nonce, challenge, redirect, clientID string
	used                                      bool
}

// Config is what a provider is started with; every field is optional.
type Config struct {
	// Issuer is the public base URL (it can be set later, once the listener's address is known).
	Issuer string
	// ClientID and ClientSecret default to "cafi-web" and "s3cret".
	ClientID, ClientSecret string
	// RandomKeys signs with keys generated at start instead of the fixed, publicly known seeds.
	RandomKeys bool
}

// New creates a provider; serve its Handler. Its ClientID is "cafi-web" and its secret "s3cret" unless the
// Config says otherwise.
func New(c Config) *Provider {
	p := &Provider{
		Issuer: c.Issuer, ClientID: "cafi-web", ClientSecret: "s3cret", Now: time.Now,
		IDTokenTTL: time.Hour, AccessTTL: 10 * time.Minute, AccessAudience: "cafi-web", AccessScope: "openid profile email cafi:api",
		users: map[string]User{}, codes: map[string]*codeEntry{}, refresh: map[string]string{}, revokedSub: map[string]bool{}, discoveryUp: true,
		randomKeys: c.RandomKeys,
	}
	if c.ClientID != "" {
		p.ClientID, p.AccessAudience = c.ClientID, c.ClientID
	}
	if c.ClientSecret != "" {
		p.ClientSecret = c.ClientSecret
	}
	p.AddKey("EdDSA")
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", p.discovery)
	mux.HandleFunc("/authorize", p.authorize)
	mux.HandleFunc("/token", p.token)
	mux.HandleFunc("/userinfo", p.userinfo)
	mux.HandleFunc("/jwks", p.jwks)
	mux.HandleFunc("/logout", p.endSession)
	p.mux = mux
	return p
}

// Handler serves every endpoint of the provider.
func (p *Provider) Handler() http.Handler { return p.mux }

// AddUser registers an account; LoginAs makes it the one the next authorization signs in.
func (p *Provider) AddUser(u User) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if u.Username == "" {
		u.Username = u.Sub
	}
	p.users[u.Sub] = u
	if p.loginAs == "" {
		p.loginAs = u.Sub
	}
}

// LoginAs selects the account that signs in at the next authorization request.
func (p *Provider) LoginAs(sub string) { p.mu.Lock(); p.loginAs = sub; p.mu.Unlock() }

// DenyNext makes the next authorization request return error=<code> to the client.
func (p *Provider) DenyNext(code string) { p.mu.Lock(); p.denyNext = code; p.mu.Unlock() }

// SetUser replaces an account (groups changed, e-mail changed…).
func (p *Provider) SetUser(u User) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if u.Username == "" {
		u.Username = u.Sub
	}
	p.users[u.Sub] = u
}

// RevokeUser makes every refresh token of a subject invalid_grant, as a deleted or
// disabled account would.
func (p *Provider) RevokeUser(sub string) { p.mu.Lock(); p.revokedSub[sub] = true; p.mu.Unlock() }

// SetDiscoveryUp turns the discovery document on and off (503 when off).
func (p *Provider) SetDiscoveryUp(up bool) { p.mu.Lock(); p.discoveryUp = up; p.mu.Unlock() }

// JWKSHits is how many times the key set was fetched; TokenHits the token endpoint calls.
func (p *Provider) JWKSHits() int  { p.mu.Lock(); defer p.mu.Unlock(); return p.jwksHits }
func (p *Provider) TokenHits() int { p.mu.Lock(); defer p.mu.Unlock(); return p.tokenHits }

// LastAuthorize is the query of the latest authorization request.
func (p *Provider) LastAuthorize() url.Values { p.mu.Lock(); defer p.mu.Unlock(); return p.lastAuth }

// AddKey adds a signing key (it becomes the active one) and returns its kid.
// EdDSA keys are derived from a fixed seed and the key's rank, so they are the same on every run.
func (p *Provider) AddKey(alg string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	k := &Key{Alg: alg, Kid: fmt.Sprintf("k%d", len(p.keys)+1)}
	switch alg {
	case "EdDSA":
		if p.randomKeys {
			_, k.ed, _ = ed25519.GenerateKey(rand.Reader)
			break
		}
		seed := sha256.Sum256([]byte("oidctest-ed25519-" + k.Kid))
		k.ed = ed25519.NewKeyFromSeed(seed[:])
	case "RS256", "PS256":
		k.rsa = sharedRSA()
	default:
		panic("oidctest: unsupported alg " + alg)
	}
	p.keys = append(p.keys, k)
	p.active = k
	return k.Kid
}

// RetireKey removes a key from the JWKS (tokens it signed stop verifying).
func (p *Provider) RetireKey(kid string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var keep []*Key
	for _, k := range p.keys {
		if k.Kid != kid {
			keep = append(keep, k)
		}
	}
	p.keys = keep
}

// SetActive chooses which key signs the next tokens.
func (p *Provider) SetActive(kid string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, k := range p.keys {
		if k.Kid == kid {
			p.active = k
		}
	}
}

// ---- signing ----

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

// Sign builds a JWT with the given header overrides and claims, signed by key k
// (the active key when nil). Tests use it to forge expired, wrong-audience or
// wrong-algorithm tokens.
func (p *Provider) Sign(k *Key, header map[string]any, claims map[string]any) string {
	p.mu.Lock()
	if k == nil {
		k = p.active
	}
	p.mu.Unlock()
	h := map[string]any{"alg": k.Alg, "kid": k.Kid, "typ": "JWT"}
	for key, v := range header {
		if v == nil {
			delete(h, key)
		} else {
			h[key] = v
		}
	}
	hb, _ := json.Marshal(h)
	cb, _ := json.Marshal(claims)
	signed := b64(hb) + "." + b64(cb)
	alg, _ := h["alg"].(string)
	var sig []byte
	switch alg {
	case "EdDSA":
		sig = ed25519.Sign(k.ed, []byte(signed))
	case "RS256":
		sum := sha256.Sum256([]byte(signed))
		sig, _ = rsa.SignPKCS1v15(rand.Reader, k.rsa, crypto.SHA256, sum[:])
	case "PS256":
		sum := sha256.Sum256([]byte(signed))
		sig, _ = rsa.SignPSS(rand.Reader, k.rsa, crypto.SHA256, sum[:], &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
	case "none":
		return signed + "."
	default:
		sig = []byte("not a signature")
	}
	return signed + "." + b64(sig)
}

// KeyByKid returns a key of the provider (also retired ones are lost: take it before).
func (p *Provider) KeyByKid(kid string) *Key {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, k := range p.keys {
		if k.Kid == kid {
			return k
		}
	}
	return nil
}

// Active returns the signing key.
func (p *Provider) Active() *Key { p.mu.Lock(); defer p.mu.Unlock(); return p.active }

func (p *Provider) idClaims(u User, aud, nonce, accessToken string, k *Key) map[string]any {
	now := p.Now()
	c := map[string]any{
		"iss": p.Issuer, "sub": u.Sub, "aud": aud, "iat": now.Unix(), "exp": now.Add(p.IDTokenTTL).Unix(),
		"preferred_username": u.Username, "name": u.Name, "email": u.Email, "sid": "sid-" + u.Sub,
	}
	if u.EmailVerified != nil {
		c["email_verified"] = *u.EmailVerified
	}
	if nonce != "" {
		c["nonce"] = nonce
	}
	if p.IDTokenGroups {
		c["groups"] = u.Groups
	}
	if accessToken != "" {
		var sum []byte
		if k.Alg == "EdDSA" {
			h := sha512.Sum512([]byte(accessToken))
			sum = h[:]
		} else {
			h := sha256.Sum256([]byte(accessToken))
			sum = h[:]
		}
		c["at_hash"] = b64(sum[:len(sum)/2])
	}
	return c
}

// AccessToken issues a JWT access token for a subject with the given audience and scope.
func (p *Provider) AccessToken(sub, audience, scope string, ttl time.Duration) string {
	now := p.Now()
	return p.Sign(nil, nil, map[string]any{
		"iss": p.Issuer, "sub": sub, "aud": audience, "scope": scope, "iat": now.Unix(), "exp": now.Add(ttl).Unix(),
		"jti": p.nextID("at"),
	})
}

func (p *Provider) nextID(prefix string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.counter++
	return fmt.Sprintf("%s-%d", prefix, p.counter)
}

// ---- endpoints ----

func (p *Provider) discovery(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	up := p.discoveryUp
	p.mu.Unlock()
	if !up {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	doc := map[string]any{
		"issuer": p.Issuer, "authorization_endpoint": p.Issuer + "/authorize", "token_endpoint": p.Issuer + "/token",
		"userinfo_endpoint": p.Issuer + "/userinfo", "jwks_uri": p.Issuer + "/jwks",
		"token_endpoint_auth_methods_supported": []string{"client_secret_basic", "client_secret_post"},
		"id_token_signing_alg_values_supported": []string{"EdDSA", "RS256"},
		"response_types_supported":              []string{"code"},
		"code_challenge_methods_supported":      []string{"S256"},
	}
	if !p.NoEndSession {
		doc["end_session_endpoint"] = p.Issuer + "/logout"
	}
	writeJSON(w, doc)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (p *Provider) jwks(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	p.jwksHits++
	var keys []map[string]any
	for _, k := range p.keys {
		switch k.Alg {
		case "EdDSA":
			keys = append(keys, map[string]any{"kty": "OKP", "crv": "Ed25519", "kid": k.Kid, "use": "sig", "alg": "EdDSA", "x": b64(k.ed.Public().(ed25519.PublicKey))})
		default:
			pub := k.rsa.PublicKey
			keys = append(keys, map[string]any{"kty": "RSA", "kid": k.Kid, "use": "sig", "alg": k.Alg, "n": b64(pub.N.Bytes()), "e": b64(big.NewInt(int64(pub.E)).Bytes())})
		}
	}
	p.mu.Unlock()
	writeJSON(w, map[string]any{"keys": keys})
}

func (p *Provider) authorize(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	p.mu.Lock()
	p.lastAuth = q
	deny, loginAs := p.denyNext, p.loginAs
	p.denyNext = ""
	p.mu.Unlock()
	redirect := q.Get("redirect_uri")
	if q.Get("client_id") != p.ClientID || q.Get("response_type") != "code" || redirect == "" {
		http.Error(w, "bad authorization request", http.StatusBadRequest)
		return
	}
	if len(p.AllowedRedirects) > 0 && !slices.Contains(p.AllowedRedirects, redirect) {
		http.Error(w, "redirect_uri is not allowed", http.StatusBadRequest)
		return
	}
	if q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") == "" {
		http.Error(w, "PKCE S256 is required", http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	hint := q.Get("login_hint")
	_, hinted := p.users[hint]
	choices := len(p.users)
	p.mu.Unlock()
	if hinted {
		loginAs = hint
	} else if p.Interactive && choices > 1 && deny == "" {
		p.chooser(w, q)
		return
	}
	target, _ := url.Parse(redirect)
	v := target.Query()
	v.Set("state", q.Get("state"))
	if deny != "" {
		v.Set("error", deny)
	} else {
		code := p.nextID("code")
		p.mu.Lock()
		p.codes[code] = &codeEntry{sub: loginAs, nonce: q.Get("nonce"), challenge: q.Get("code_challenge"), redirect: redirect, clientID: q.Get("client_id")}
		p.mu.Unlock()
		v.Set("code", code)
	}
	target.RawQuery = v.Encode()
	http.Redirect(w, r, target.String(), http.StatusFound)
}

// chooser lists the accounts; choosing one repeats the request with login_hint.
func (p *Provider) chooser(w http.ResponseWriter, q url.Values) {
	p.mu.Lock()
	users := make([]User, 0, len(p.users))
	for _, u := range p.users {
		users = append(users, u)
	}
	p.mu.Unlock()
	sort.Slice(users, func(i, j int) bool { return users[i].Sub < users[j].Sub })
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = fmt.Fprint(w, "<!doctype html><meta charset=utf-8><title>Fake sign-in</title><h1>Fake sign-in (demo only)</h1><p>Choose an account:</p><ul>")
	for _, u := range users {
		nq := url.Values{}
		for k, v := range q {
			nq[k] = v
		}
		nq.Set("login_hint", u.Sub)
		_, _ = fmt.Fprintf(w, `<li><a href="/authorize?%s">%s</a> (%s)</li>`, html.EscapeString(nq.Encode()), html.EscapeString(u.Username), html.EscapeString(u.Email))
	}
	_, _ = fmt.Fprint(w, "</ul>")
}

func (p *Provider) clientAuth(r *http.Request) bool {
	if id, secret, ok := r.BasicAuth(); ok {
		i, _ := url.QueryUnescape(id)
		s, _ := url.QueryUnescape(secret)
		return i == p.ClientID && s == p.ClientSecret
	}
	return r.PostForm.Get("client_id") == p.ClientID && r.PostForm.Get("client_secret") == p.ClientSecret
}

func tokenError(w http.ResponseWriter, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	writeJSON(w, map[string]string{"error": code})
}

func (p *Provider) token(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	p.mu.Lock()
	p.tokenHits++
	p.mu.Unlock()
	if !p.clientAuth(r) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		writeJSON(w, map[string]string{"error": "invalid_client"})
		return
	}
	var sub, nonce string
	switch r.PostForm.Get("grant_type") {
	case "authorization_code":
		p.mu.Lock()
		ce := p.codes[r.PostForm.Get("code")]
		if ce == nil || ce.used {
			p.mu.Unlock()
			tokenError(w, "invalid_grant")
			return
		}
		ce.used = true
		p.mu.Unlock()
		sum := sha256.Sum256([]byte(r.PostForm.Get("code_verifier")))
		if b64(sum[:]) != ce.challenge || r.PostForm.Get("redirect_uri") != ce.redirect {
			tokenError(w, "invalid_grant")
			return
		}
		sub, nonce = ce.sub, ce.nonce
	case "refresh_token":
		p.mu.Lock()
		s, ok := p.refresh[r.PostForm.Get("refresh_token")]
		delete(p.refresh, r.PostForm.Get("refresh_token"))
		revoked := p.revokedSub[s]
		p.mu.Unlock()
		if !ok || revoked {
			tokenError(w, "invalid_grant")
			return
		}
		sub = s
		if p.RefreshSubject != "" {
			sub = p.RefreshSubject
		}
	default:
		tokenError(w, "unsupported_grant_type")
		return
	}
	p.mu.Lock()
	u, ok := p.users[sub]
	k := p.active
	p.mu.Unlock()
	if !ok {
		tokenError(w, "invalid_grant")
		return
	}
	access := p.AccessToken(sub, p.AccessAudience, p.AccessScope, p.AccessTTL)
	out := map[string]any{
		"access_token": access, "token_type": "Bearer", "expires_in": int(p.AccessTTL.Seconds()),
		"id_token": p.Sign(nil, nil, p.idClaims(u, p.ClientID, nonce, access, k)),
	}
	if !p.NoRefreshToken {
		rt := p.nextID("refresh")
		p.mu.Lock()
		p.refresh[rt] = sub
		p.mu.Unlock()
		out["refresh_token"] = rt
	}
	writeJSON(w, out)
}

func (p *Provider) userinfo(w http.ResponseWriter, r *http.Request) {
	if p.FailUserInfo {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	raw := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	pb, _ := base64.RawURLEncoding.DecodeString(parts[1])
	var c map[string]any
	_ = json.Unmarshal(pb, &c)
	sub, _ := c["sub"].(string)
	if p.UserInfoSubject != "" {
		sub = p.UserInfoSubject
	}
	p.mu.Lock()
	u, ok := p.users[sub]
	p.mu.Unlock()
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	doc := map[string]any{"sub": u.Sub, "preferred_username": u.Username, "name": u.Name, "email": u.Email, "groups": u.Groups}
	if u.EmailVerified != nil {
		doc["email_verified"] = *u.EmailVerified
	}
	writeJSON(w, doc)
}

func (p *Provider) endSession(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	back := q.Get("post_logout_redirect_uri")
	if back == "" {
		_, _ = fmt.Fprint(w, "logged out")
		return
	}
	u, _ := url.Parse(back)
	v := u.Query()
	v.Set("state", q.Get("state"))
	u.RawQuery = v.Encode()
	http.Redirect(w, r, u.String(), http.StatusFound)
}

// True and False are *bool helpers for User.EmailVerified.
func True() *bool  { b := true; return &b }
func False() *bool { b := false; return &b }
