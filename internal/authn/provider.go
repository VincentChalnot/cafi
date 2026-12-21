package authn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

// Metadata is the part of the discovery document Cafi reads beyond what go-oidc
// exposes. Nothing is hard-coded for a vendor: every endpoint comes from here.
type Metadata struct {
	Issuer                      string   `json:"issuer"`
	AuthorizationEndpoint       string   `json:"authorization_endpoint"`
	TokenEndpoint               string   `json:"token_endpoint"`
	UserinfoEndpoint            string   `json:"userinfo_endpoint"`
	JWKSURI                     string   `json:"jwks_uri"`
	EndSessionEndpoint          string   `json:"end_session_endpoint"`
	DeviceAuthorizationEndpoint string   `json:"device_authorization_endpoint"`
	TokenEndpointAuthMethods    []string `json:"token_endpoint_auth_methods_supported"`
	IDTokenSigningAlgs          []string `json:"id_token_signing_alg_values_supported"`
}

// Tokens is the result of a code exchange or a refresh.
type Tokens struct {
	AccessToken  string
	IDToken      string
	RefreshToken string
}

// ErrInvalidGrant is a refresh or code the provider refused for good: the user
// is gone, the grant was revoked, or the code was used.
var ErrInvalidGrant = errors.New("invalid_grant")

// Provider is a discovered OIDC provider. The protocol work is the libraries':
// github.com/coreos/go-oidc/v3 for discovery, key sets and ID-token verification,
// golang.org/x/oauth2 for the code flow (PKCE), refresh and token requests.
//
// The key set (oidc.RemoteKeySet) fetches the JWKS without holding a lock that
// validation needs, coalesces concurrent fetches, and caches the keys until a
// signature fails to verify with them: a rotation is followed on the first token
// signed by a new key, and a key withdrawn at the provider keeps verifying until
// the next refetch (any token that no cached key verifies triggers one). Each
// token with an unknown key id therefore costs one fetch of the provider's JWKS;
// rate-limit unauthenticated traffic at the reverse proxy (docs/identity.md).
type Provider struct {
	Meta Metadata

	op     *oidc.Provider
	oauth  *oauth2.Config
	idv    *oidc.IDTokenVerifier // ID tokens: audience = our client id
	atv    *oidc.IDTokenVerifier // access tokens: audience and times checked by VerifyAccessToken
	cfg    OIDC
	skew   time.Duration
	client *http.Client
	now    func() time.Time
}

// Discover fetches the discovery document (go-oidc checks that it names the
// configured issuer) and builds the verifiers.
func Discover(ctx context.Context, st *Settings, client *http.Client, now func() time.Time) (*Provider, error) {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	if now == nil {
		now = time.Now
	}
	ctx = oidc.ClientContext(ctx, client)
	op, err := oidc.NewProvider(ctx, st.OIDC.Issuer)
	if err != nil {
		return nil, fmt.Errorf("discovery: %w", err)
	}
	var m Metadata
	if err := op.Claims(&m); err != nil {
		return nil, fmt.Errorf("discovery: %w", err)
	}
	ep := op.Endpoint()
	switch {
	case st.ClientSecret == "":
		ep.AuthStyle = oauth2.AuthStyleInParams
	case len(m.TokenEndpointAuthMethods) > 0 && !slices.Contains(m.TokenEndpointAuthMethods, "client_secret_basic") &&
		slices.Contains(m.TokenEndpointAuthMethods, "client_secret_post"):
		ep.AuthStyle = oauth2.AuthStyleInParams
	default:
		ep.AuthStyle = oauth2.AuthStyleInHeader
	}
	p := &Provider{
		Meta: m, op: op, cfg: st.OIDC, skew: st.ClockSkew, client: client, now: now,
		oauth: &oauth2.Config{
			ClientID: st.OIDC.ClientID, ClientSecret: st.ClientSecret, Endpoint: ep,
			RedirectURL: st.PublicURL + "/auth/callback", Scopes: st.OIDC.Scopes,
		},
	}
	// An ID token is valid up to `skew` after its exp (the clock is moved back).
	shifted := func() time.Time { return now().Add(-st.ClockSkew) }
	p.idv = op.Verifier(&oidc.Config{ClientID: st.OIDC.ClientID, SupportedSigningAlgs: AllowedAlgs, Now: shifted})
	p.atv = op.Verifier(&oidc.Config{SkipClientIDCheck: true, SkipExpiryCheck: true, SupportedSigningAlgs: AllowedAlgs})
	return p, nil
}

// KeyIDs fetches the JWKS and returns the key ids it holds (cafi-server auth check).
func (p *Provider) KeyIDs(ctx context.Context) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.Meta.JWKSURI, nil)
	if err != nil {
		return nil, err
	}
	res, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the JWKS answered %d", res.StatusCode)
	}
	var set struct {
		Keys []struct {
			Kid string `json:"kid"`
			Alg string `json:"alg"`
		} `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&set); err != nil {
		return nil, err
	}
	var out []string
	for _, k := range set.Keys {
		out = append(out, strings.TrimSpace(k.Kid+" "+k.Alg))
	}
	return out, nil
}

// NewVerifier returns a fresh code verifier (PKCE) for a login.
func NewVerifier() string { return oauth2.GenerateVerifier() }

// AuthURL is the authorization endpoint URL of a code flow with PKCE (S256).
func (p *Provider) AuthURL(state, nonce, verifier string) string {
	return p.oauth.AuthCodeURL(state, oauth2.S256ChallengeOption(verifier), oidc.Nonce(nonce))
}

func (p *Provider) tokens(t *oauth2.Token) *Tokens {
	id, _ := t.Extra("id_token").(string)
	return &Tokens{AccessToken: t.AccessToken, RefreshToken: t.RefreshToken, IDToken: id}
}

func mapTokenErr(err error) error {
	var re *oauth2.RetrieveError
	if errors.As(err, &re) && re.ErrorCode == "invalid_grant" {
		return ErrInvalidGrant
	}
	return err
}

// Exchange trades an authorization code (and its PKCE verifier) for tokens.
func (p *Provider) Exchange(ctx context.Context, code, verifier string) (*Tokens, error) {
	t, err := p.oauth.Exchange(oidc.ClientContext(ctx, p.client), code, oauth2.VerifierOption(verifier))
	if err != nil {
		err = mapTokenErr(err)
		var re *oauth2.RetrieveError
		switch {
		case errors.Is(err, ErrInvalidGrant):
		case errors.As(err, &re) && re.Response != nil && re.Response.StatusCode < 500:
			// The provider answered and refused (a wrong client, a malformed request): a configuration fault, not an outage.
		default:
			// No answer (connection refused, timeout) or a 5xx: the provider died between the redirect and the callback.
			err = fmt.Errorf("%w: %v", ErrProviderUnavailable, err)
		}
		return nil, err
	}
	return p.tokens(t), nil
}

// Refresh uses a refresh token; ErrInvalidGrant when the provider refuses it.
func (p *Provider) Refresh(ctx context.Context, refreshToken string) (*Tokens, error) {
	t, err := p.oauth.TokenSource(oidc.ClientContext(ctx, p.client), &oauth2.Token{RefreshToken: refreshToken}).Token()
	if err != nil {
		return nil, mapTokenErr(err)
	}
	return p.tokens(t), nil
}

// UserInfo calls the userinfo endpoint with an access token.
func (p *Provider) UserInfo(ctx context.Context, accessToken string) (Claims, error) {
	ui, err := p.op.UserInfo(oidc.ClientContext(ctx, p.client), oauth2.StaticTokenSource(&oauth2.Token{AccessToken: accessToken, TokenType: "Bearer"}))
	if err != nil {
		return nil, fmt.Errorf("userinfo: %w", err)
	}
	var c Claims
	if err := ui.Claims(&c); err != nil {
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

// classify maps a go-oidc verification error to a failure class. The classes are
// for logs and the audit trail; the caller only ever learns "invalid_token". An
// error that is the provider's unreachability is returned as such.
func classify(err error) error {
	var expired *oidc.TokenExpiredError
	msg := err.Error()
	switch {
	case errors.As(err, &expired):
		if expired.Expiry.IsZero() {
			return tokenErr(ClassBadClaims, "no exp")
		}
		return tokenErr(ClassExpired, "expired")
	case strings.Contains(msg, "get keys failed"), strings.Contains(msg, "fetching keys"):
		return fmt.Errorf("%w: %v", ErrProviderUnavailable, err)
	case strings.Contains(msg, "unexpected signature algorithm"), strings.Contains(msg, "unsupported"):
		return tokenErr(ClassBadAlg, "algorithm not accepted")
	case strings.Contains(msg, "failed to verify"):
		return tokenErr(ClassBadSignature, "signature does not verify")
	case strings.Contains(msg, "different provider"):
		return tokenErr(ClassWrongIssuer, "wrong issuer")
	case strings.Contains(msg, "expected audience"):
		return tokenErr(ClassWrongAudience, "wrong audience")
	case strings.Contains(msg, "nbf"):
		return tokenErr(ClassNotYetValid, "not yet valid")
	}
	return tokenErr(ClassMalformed, "%v", err)
}

// checkTimes enforces exp, nbf and iat with the configured skew.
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

// VerifyIDToken validates the ID token of a login or a refresh: signature,
// issuer, audience (this client), authorized party, times, nonce, and at_hash
// when both are there. go-oidc does the signature, issuer, audience and expiry;
// the rest is ours.
func (p *Provider) VerifyIDToken(ctx context.Context, raw, nonce, accessToken string) (Claims, error) {
	tok, err := p.idv.Verify(oidc.ClientContext(ctx, p.client), raw)
	if err != nil {
		return nil, classify(err)
	}
	var c Claims
	if err := tok.Claims(&c); err != nil {
		return nil, tokenErr(ClassMalformed, "bad payload")
	}
	if azp := c.String("azp"); len(tok.Audience) > 1 && azp != p.cfg.ClientID {
		return nil, tokenErr(ClassWrongAudience, "authorized party %q", azp)
	}
	if err := p.checkTimes(c, true); err != nil {
		return nil, err
	}
	if tok.Subject == "" {
		return nil, tokenErr(ClassBadClaims, "no sub")
	}
	if nonce != "" && tok.Nonce != nonce {
		return nil, tokenErr(ClassBadNonce, "nonce mismatch")
	}
	if tok.AccessTokenHash != "" && accessToken != "" {
		if err := tok.VerifyAccessToken(accessToken); err != nil {
			return nil, tokenErr(ClassBadClaims, "at_hash mismatch")
		}
	}
	return c, nil
}

// VerifyAccessToken validates a bearer access token as a resource server
// (spec 11 §4.3): go-oidc checks the signature (algorithms restricted) and the
// exact issuer; the audience, the times (with skew) and the scopes are ours.
func (p *Provider) VerifyAccessToken(ctx context.Context, raw string, audiences, scopes []string) (Claims, error) {
	tok, err := p.atv.Verify(oidc.ClientContext(ctx, p.client), raw)
	if err != nil {
		return nil, classify(err)
	}
	var c Claims
	if err := tok.Claims(&c); err != nil {
		return nil, tokenErr(ClassMalformed, "bad payload")
	}
	if err := p.checkTimes(c, true); err != nil {
		return nil, err
	}
	ok := false
	for _, a := range tok.Audience {
		if slices.Contains(audiences, a) {
			ok = true
		}
	}
	if !ok {
		return nil, tokenErr(ClassWrongAudience, "audience %v", tok.Audience)
	}
	have := c.Scopes()
	for _, s := range scopes {
		if !slices.Contains(have, s) {
			return nil, tokenErr(ClassMissingScope, "scope %q is required", s)
		}
	}
	if tok.Subject == "" {
		return nil, tokenErr(ClassBadClaims, "no sub")
	}
	return c, nil
}
