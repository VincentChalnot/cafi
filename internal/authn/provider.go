package authn

import (
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Metadata is the part of the discovery document Cafi uses. Nothing is hard-coded
// for a vendor: every endpoint comes from here.
type Metadata struct {
	Issuer                      string   `json:"issuer"`
	AuthorizationEndpoint       string   `json:"authorization_endpoint"`
	TokenEndpoint               string   `json:"token_endpoint"`
	UserinfoEndpoint            string   `json:"userinfo_endpoint"`
	JWKSURI                     string   `json:"jwks_uri"`
	EndSessionEndpoint          string   `json:"end_session_endpoint"`
	DeviceAuthorizationEndpoint string   `json:"device_authorization_endpoint"`
	IntrospectionEndpoint       string   `json:"introspection_endpoint"`
	TokenEndpointAuthMethods    []string `json:"token_endpoint_auth_methods_supported"`
	IDTokenSigningAlgs          []string `json:"id_token_signing_alg_values_supported"`
}

// Tokens is a token endpoint response.
type Tokens struct {
	AccessToken  string `json:"access_token"`
	IDToken      string `json:"id_token"`
	RefreshToken string `json:"refresh_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int    `json:"expires_in"`
}

// ErrInvalidGrant is a refresh or code the provider refused for good: the user
// is gone, the grant was revoked, or the code was used.
var ErrInvalidGrant = errors.New("invalid_grant")

// Provider is a discovered OIDC provider.
type Provider struct {
	Meta Metadata

	cfg    OIDC
	secret string
	skew   time.Duration
	client *http.Client
	keys   *KeySet
	now    func() time.Time
}

// Discover fetches <issuer>/.well-known/openid-configuration and checks that the
// document's issuer is the configured one.
func Discover(ctx context.Context, st *Settings, client *http.Client, now func() time.Time) (*Provider, error) {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	if now == nil {
		now = time.Now
	}
	u := strings.TrimRight(st.OIDC.Issuer, "/") + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("discovery: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("discovery: %s answered %d", u, res.StatusCode)
	}
	var m Metadata
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&m); err != nil {
		return nil, fmt.Errorf("discovery: %w", err)
	}
	if m.Issuer != st.OIDC.Issuer {
		return nil, fmt.Errorf("discovery: the document names issuer %q, the configuration %q", m.Issuer, st.OIDC.Issuer)
	}
	if m.AuthorizationEndpoint == "" || m.TokenEndpoint == "" || m.JWKSURI == "" {
		return nil, errors.New("discovery: authorization_endpoint, token_endpoint and jwks_uri are required")
	}
	return &Provider{
		Meta: m, cfg: st.OIDC, secret: st.ClientSecret, skew: st.ClockSkew, client: client, now: now,
		keys: &KeySet{URL: m.JWKSURI, Client: client, TTL: st.JWKSTTL, MinRefetch: time.Minute, Now: now},
	}, nil
}

// KeyIDs fetches the JWKS and returns the key ids it holds (cafi-server auth check).
func (p *Provider) KeyIDs(ctx context.Context) ([]string, error) {
	p.keys.mu.Lock()
	defer p.keys.mu.Unlock()
	if err := p.keys.fetch(ctx); err != nil {
		return nil, err
	}
	return append([]string(nil), p.keys.order...), nil
}

// AuthURL is the authorization endpoint URL of a code flow with PKCE (S256).
func (p *Provider) AuthURL(state, nonce, challenge, redirectURI string) string {
	q := url.Values{
		"response_type":         {"code"},
		"client_id":             {p.cfg.ClientID},
		"redirect_uri":          {redirectURI},
		"scope":                 {strings.Join(p.cfg.Scopes, " ")},
		"state":                 {state},
		"nonce":                 {nonce},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
	}
	sep := "?"
	if strings.Contains(p.Meta.AuthorizationEndpoint, "?") {
		sep = "&"
	}
	return p.Meta.AuthorizationEndpoint + sep + q.Encode()
}

// PKCEChallenge is the S256 challenge of a verifier.
func PKCEChallenge(verifier string) string {
	h := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(h[:])
}

func (p *Provider) tokenRequest(ctx context.Context, form url.Values) (*Tokens, error) {
	form.Set("client_id", p.cfg.ClientID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Meta.TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	if p.secret != "" {
		if p.usePost() {
			form.Set("client_secret", p.secret)
			req, _ = http.NewRequestWithContext(ctx, http.MethodPost, p.Meta.TokenEndpoint, strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("Accept", "application/json")
		} else {
			req.SetBasicAuth(url.QueryEscape(p.cfg.ClientID), url.QueryEscape(p.secret))
		}
	}
	res, err := p.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("token endpoint: %w", err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if res.StatusCode != http.StatusOK {
		var e struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(body, &e)
		if e.Error == "invalid_grant" {
			return nil, ErrInvalidGrant
		}
		return nil, fmt.Errorf("token endpoint answered %d (%s)", res.StatusCode, e.Error)
	}
	var t Tokens
	if err := json.Unmarshal(body, &t); err != nil {
		return nil, fmt.Errorf("token endpoint: %w", err)
	}
	return &t, nil
}

// usePost: client_secret_post is used only when the provider does not list basic.
func (p *Provider) usePost() bool {
	m := p.Meta.TokenEndpointAuthMethods
	if len(m) == 0 {
		return false
	}
	post := false
	for _, x := range m {
		if x == "client_secret_basic" {
			return false
		}
		if x == "client_secret_post" {
			post = true
		}
	}
	return post
}

// Exchange trades an authorization code (and its PKCE verifier) for tokens.
func (p *Provider) Exchange(ctx context.Context, code, verifier, redirectURI string) (*Tokens, error) {
	return p.tokenRequest(ctx, url.Values{
		"grant_type": {"authorization_code"}, "code": {code}, "code_verifier": {verifier}, "redirect_uri": {redirectURI},
	})
}

// Refresh uses a refresh token; ErrInvalidGrant when the provider refuses it.
func (p *Provider) Refresh(ctx context.Context, refreshToken string) (*Tokens, error) {
	return p.tokenRequest(ctx, url.Values{"grant_type": {"refresh_token"}, "refresh_token": {refreshToken}})
}

// UserInfo calls the userinfo endpoint with an access token.
func (p *Provider) UserInfo(ctx context.Context, accessToken string) (Claims, error) {
	if p.Meta.UserinfoEndpoint == "" {
		return nil, errors.New("the provider has no userinfo endpoint")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.Meta.UserinfoEndpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	res, err := p.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("userinfo: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("userinfo answered %d", res.StatusCode)
	}
	var c Claims
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&c); err != nil {
		return nil, fmt.Errorf("userinfo: %w", err)
	}
	return c, nil
}

// EndSessionURL is the RP-initiated logout URL, "" when the provider has none.
func (p *Provider) EndSessionURL(idTokenHint, postLogoutRedirect, state string) string {
	if p.Meta.EndSessionEndpoint == "" {
		return ""
	}
	q := url.Values{"post_logout_redirect_uri": {postLogoutRedirect}, "state": {state}, "client_id": {p.cfg.ClientID}}
	if idTokenHint != "" {
		q.Set("id_token_hint", idTokenHint)
	}
	sep := "?"
	if strings.Contains(p.Meta.EndSessionEndpoint, "?") {
		sep = "&"
	}
	return p.Meta.EndSessionEndpoint + sep + q.Encode()
}

func (p *Provider) checkTimes(c Claims, requireExp bool) error {
	now := p.now()
	exp, ok := c.Number("exp")
	switch {
	case !ok && requireExp:
		return tokenErr(ClassBadClaims, "no exp")
	case ok && !now.Before(time.Unix(int64(exp), 0).Add(p.skew)):
		return tokenErr(ClassExpired, "expired")
	}
	if nbf, ok := c.Number("nbf"); ok && now.Add(p.skew).Before(time.Unix(int64(nbf), 0)) {
		return tokenErr(ClassNotYetValid, "not yet valid")
	}
	if iat, ok := c.Number("iat"); ok && now.Add(p.skew).Before(time.Unix(int64(iat), 0)) {
		return tokenErr(ClassNotYetValid, "issued in the future")
	}
	return nil
}

func (p *Provider) checkIssuer(c Claims) error {
	if c.String("iss") != p.cfg.Issuer {
		return tokenErr(ClassWrongIssuer, "issuer %q", c.String("iss"))
	}
	return nil
}

// VerifyIDToken validates the ID token of a login: signature, issuer, audience
// (this client), authorized party, times, nonce, and at_hash when both are there.
func (p *Provider) VerifyIDToken(ctx context.Context, raw, nonce, accessToken string) (Claims, error) {
	c, err := VerifyJWT(ctx, raw, p.keys)
	if err != nil {
		return nil, err
	}
	if err := p.checkIssuer(c); err != nil {
		return nil, err
	}
	aud := c.Strings("aud")
	found := false
	for _, a := range aud {
		if a == p.cfg.ClientID {
			found = true
		}
	}
	if !found {
		return nil, tokenErr(ClassWrongAudience, "audience %v", aud)
	}
	if azp := c.String("azp"); len(aud) > 1 && azp != p.cfg.ClientID {
		return nil, tokenErr(ClassWrongAudience, "authorized party %q", azp)
	}
	if err := p.checkTimes(c, true); err != nil {
		return nil, err
	}
	if c.String("sub") == "" {
		return nil, tokenErr(ClassBadClaims, "no sub")
	}
	if nonce != "" && c.String("nonce") != nonce {
		return nil, tokenErr(ClassBadNonce, "nonce mismatch")
	}
	if want := c.String("at_hash"); want != "" && accessToken != "" {
		var sum []byte
		if hdr := strings.SplitN(raw, ".", 2)[0]; strings.Contains(headerAlg(hdr), "EdDSA") {
			h := sha512.Sum512([]byte(accessToken))
			sum = h[:]
		} else {
			h := sha256.Sum256([]byte(accessToken))
			sum = h[:]
		}
		if base64.RawURLEncoding.EncodeToString(sum[:len(sum)/2]) != want {
			return nil, tokenErr(ClassBadClaims, "at_hash mismatch")
		}
	}
	return c, nil
}

func headerAlg(h string) string {
	b, err := b64(h)
	if err != nil {
		return ""
	}
	var hh jwtHeader
	_ = json.Unmarshal(b, &hh)
	return hh.Alg
}

// VerifyAccessToken validates a bearer access token as a resource server
// (spec 11 §4.3): signature, exact issuer, an accepted audience, times, and the
// scopes the endpoint needs.
func (p *Provider) VerifyAccessToken(ctx context.Context, raw string, audiences, scopes []string) (Claims, error) {
	c, err := VerifyJWT(ctx, raw, p.keys)
	if err != nil {
		return nil, err
	}
	if err := p.checkIssuer(c); err != nil {
		return nil, err
	}
	if err := p.checkTimes(c, true); err != nil {
		return nil, err
	}
	ok := false
	for _, a := range c.Strings("aud") {
		for _, want := range audiences {
			if a == want {
				ok = true
			}
		}
	}
	if !ok {
		return nil, tokenErr(ClassWrongAudience, "audience %v", c.Strings("aud"))
	}
	have := map[string]bool{}
	for _, s := range c.Scopes() {
		have[s] = true
	}
	for _, s := range scopes {
		if !have[s] {
			return nil, tokenErr(ClassMissingScope, "scope %q is required", s)
		}
	}
	if c.String("sub") == "" {
		return nil, tokenErr(ClassBadClaims, "no sub")
	}
	return c, nil
}
