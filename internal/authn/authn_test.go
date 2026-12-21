package authn_test

import (
	"context"
	"net/http"
	"net/http/cookiejar"
	neturl "net/url"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/oidctest"
)

const key32 = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestParseConfig(t *testing.T) {
	ok := `
[auth]
public_url = "https://cafi.example.net"
[auth.oidc]
issuer = "https://auth.example.net/application/o/cafi/"
client_id = "cafi"
client_secret_env = "S"
login_groups = ["cafi-users"]
[auth.session]
idle_ttl = "12h"
`
	st, err := authn.ParseConfig([]byte(ok), "t", env(map[string]string{"S": "sec", "CAFI_SESSION_KEY": key32}))
	if err != nil {
		t.Fatal(err)
	}
	if !st.Enabled || !st.Secure || st.IdleTTL != 12*time.Hour || st.AbsoluteTTL != 168*time.Hour || st.RevalidateAfter != 15*time.Minute ||
		st.OIDC.Audiences[0] != "cafi" || st.OIDC.GroupsClaim != "groups" || st.ClientSecret != "sec" {
		t.Errorf("settings: %+v", st)
	}

	// No [auth.oidc]: web tokens only.
	st, err = authn.ParseConfig([]byte("[auth]\npublic_url = \"https://x.example\"\n"), "t", env(nil))
	if err != nil || st.Enabled {
		t.Errorf("no oidc: %v %+v", err, st)
	}

	bad := map[string]struct{ text, want string }{
		"unknown key":      {strings.Replace(ok, `client_id = "cafi"`, "client_id = \"cafi\"\nclient_idd = \"x\"", 1), "client_idd"},
		"no public url":    {strings.Replace(ok, `public_url = "https://cafi.example.net"`, "", 1), "public_url"},
		"public url path":  {strings.Replace(ok, "https://cafi.example.net", "https://cafi.example.net/app", 1), "origin"},
		"no issuer":        {strings.Replace(ok, `issuer = "https://auth.example.net/application/o/cafi/"`, "", 1), "issuer"},
		"bad duration":     {strings.Replace(ok, "12h", "tomorrow", 1), "idle_ttl"},
		"bad provisioning": {strings.Replace(ok, `login_groups`, "provisioning = \"always\"\nlogin_groups", 1), "provisioning"},
		"no openid":        {strings.Replace(ok, `login_groups`, "scopes = [\"profile\"]\nlogin_groups", 1), "openid"},
	}
	for name, c := range bad {
		if _, err := authn.ParseConfig([]byte(c.text), "t", env(map[string]string{"S": "sec", "CAFI_SESSION_KEY": key32})); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want an error mentioning %q", name, err, c.want)
		}
	}
	// The secrets come from the environment: a missing one is an error, and its value is never in the message.
	if _, err := authn.ParseConfig([]byte(ok), "t", env(map[string]string{"CAFI_SESSION_KEY": key32})); err == nil || !strings.Contains(err.Error(), "client_secret_env") {
		t.Errorf("missing client secret: %v", err)
	}
	for name, key := range map[string]string{"empty": "", "short": "c2hvcnQ=", "not base64": "!!!"} {
		_, err := authn.ParseConfig([]byte(ok), "t", env(map[string]string{"S": "sec", "CAFI_SESSION_KEY": key}))
		if err == nil || strings.Contains(err.Error(), key+"\"") && key != "" {
			t.Errorf("session key %s: %v", name, err)
		}
	}
}

func TestCookiesAreHostPrefixedOnHTTPS(t *testing.T) {
	text := func(url string) *authn.Settings {
		st, err := authn.ParseConfig([]byte("[auth]\npublic_url = \""+url+"\"\n[auth.oidc]\nissuer = \"https://i.example\"\nclient_id = \"c\"\n"), "t",
			env(map[string]string{"CAFI_SESSION_KEY": key32}))
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	s := authn.NewService(text("https://cafi.example.net"), nil, nil)
	c := s.SessionCookie("v", 3600)
	if c.Name != "__Host-cafi_session" || !c.Secure || !c.HttpOnly || c.Path != "/" || c.Domain != "" || c.SameSite != http.SameSiteLaxMode || c.MaxAge != 3600 {
		t.Errorf("session cookie: %+v", c)
	}
	if f := s.FlowCookie("v", 600); f.Name != "__Host-cafi_flow" || !f.Secure || !f.HttpOnly {
		t.Errorf("flow cookie: %+v", f)
	}
	dev := authn.NewService(text("http://localhost"), nil, nil)
	if c := dev.SessionCookie("v", 1); c.Name != "cafi_session" || c.Secure || !c.HttpOnly {
		t.Errorf("dev cookie: %+v", c)
	}
}

// Cookies are kept per host name and ignore the port: two instances on 127.0.0.1 (the two demos) share a cookie jar.
// Each must read only what it set, so that signing in to one does not sign the other out, and a login started on one
// is not finished with the flow cookie of the other.
func TestTwoInstancesOnOneHostKeepTheirOwnCookies(t *testing.T) {
	svc := func(url string) *authn.Service {
		st, err := authn.ParseConfig([]byte("[auth]\npublic_url = \""+url+"\"\n[auth.oidc]\nissuer = \"https://i.example\"\nclient_id = \"c\"\n"), "t",
			env(map[string]string{"CAFI_SESSION_KEY": key32}))
		if err != nil {
			t.Fatal(err)
		}
		return authn.NewService(st, nil, nil)
	}
	a, b := svc("http://127.0.0.1:18080"), svc("http://127.0.0.1:18082")
	jar, _ := cookiejar.New(nil)
	ua, _ := neturl.Parse("http://127.0.0.1:18080/")
	ub, _ := neturl.Parse("http://127.0.0.1:18082/")
	jar.SetCookies(ua, []*http.Cookie{a.SessionCookie("session-of-a", 3600), a.FlowCookie("flow-of-a", 600)})
	jar.SetCookies(ub, []*http.Cookie{b.SessionCookie("session-of-b", 3600), b.FlowCookie("flow-of-b", 600)})

	// What the browser sends to either port is the same jar: each instance reads its own cookies out of it.
	read := func(name string) string {
		req, _ := http.NewRequest("GET", ua.String(), nil)
		for _, c := range jar.Cookies(ua) {
			req.AddCookie(c)
		}
		c, err := req.Cookie(name)
		if err != nil {
			return ""
		}
		return c.Value
	}
	if got := read(a.SessionCookieName()); got != "session-of-a" {
		t.Errorf("instance A reads session %q after instance B signed in", got)
	}
	if got := read(a.FlowCookieName()); got != "flow-of-a" {
		t.Errorf("instance A reads flow %q after instance B started a login", got)
	}
	if got := read(b.SessionCookieName()); got != "session-of-b" {
		t.Errorf("instance B reads session %q", got)
	}
	if a.SessionCookieName() == b.SessionCookieName() || a.FlowCookieName() == b.FlowCookieName() {
		t.Errorf("the instances share cookie names: %s %s", a.SessionCookieName(), b.SessionCookieName())
	}
}

func TestIDTokenValidation(t *testing.T) {
	idp := oidctest.New(t)
	st, err := authn.ParseConfig([]byte("[auth]\npublic_url = \"http://localhost\"\n[auth.oidc]\nissuer = \""+idp.Issuer+"\"\nclient_id = \""+idp.ClientID+"\"\nclient_secret_env = \"S\"\n"), "t",
		env(map[string]string{"S": idp.ClientSecret, "CAFI_SESSION_KEY": key32}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	p, err := authn.Discover(ctx, st, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	claims := func(mod func(map[string]any)) map[string]any {
		c := map[string]any{"iss": idp.Issuer, "sub": "s", "aud": idp.ClientID, "nonce": "n1", "iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix()}
		if mod != nil {
			mod(c)
		}
		return c
	}
	if _, err := p.VerifyIDToken(ctx, idp.Sign(nil, nil, claims(nil)), "n1", ""); err != nil {
		t.Fatalf("a valid token: %v", err)
	}
	// Every signing algorithm Cafi accepts.
	for _, alg := range []string{"RS256", "PS256"} {
		kid := idp.AddKey(alg)
		idp.SetActive(kid)
		p2, _ := authn.Discover(ctx, st, nil, nil)
		if _, err := p2.VerifyIDToken(ctx, idp.Sign(nil, nil, claims(nil)), "n1", ""); err != nil {
			t.Errorf("%s: %v", alg, err)
		}
	}
	idp.SetActive("k1")
	p, _ = authn.Discover(ctx, st, nil, nil)
	cases := map[string]struct {
		tok   string
		nonce string
		class string
	}{
		"wrong nonce":      {idp.Sign(nil, nil, claims(nil)), "other", authn.ClassBadNonce},
		"wrong audience":   {idp.Sign(nil, nil, claims(func(c map[string]any) { c["aud"] = "someone-else" })), "n1", authn.ClassWrongAudience},
		"wrong azp":        {idp.Sign(nil, nil, claims(func(c map[string]any) { c["aud"] = []string{idp.ClientID, "x"}; c["azp"] = "x" })), "n1", authn.ClassWrongAudience},
		"wrong issuer":     {idp.Sign(nil, nil, claims(func(c map[string]any) { c["iss"] = "https://evil.example" })), "n1", authn.ClassWrongIssuer},
		"expired":          {idp.Sign(nil, nil, claims(func(c map[string]any) { c["exp"] = now.Add(-time.Hour).Unix() })), "n1", authn.ClassExpired},
		"no exp":           {idp.Sign(nil, nil, claims(func(c map[string]any) { delete(c, "exp") })), "n1", authn.ClassBadClaims},
		"issued in future": {idp.Sign(nil, nil, claims(func(c map[string]any) { c["iat"] = now.Add(time.Hour).Unix() })), "n1", authn.ClassNotYetValid},
		"alg none":         {idp.Sign(nil, map[string]any{"alg": "none"}, claims(nil)), "n1", authn.ClassBadAlg},
		"alg HS256":        {idp.Sign(nil, map[string]any{"alg": "HS256"}, claims(nil)), "n1", authn.ClassBadAlg},
		"alg confusion":    {idp.Sign(idp.KeyByKid("k1"), map[string]any{"alg": "ES256"}, claims(nil)), "n1", ""},
		"no kid, no key":   {idp.Sign(nil, map[string]any{"kid": "nope"}, claims(nil)), "n1", authn.ClassBadSignature},
	}
	for name, c := range cases {
		_, err := p.VerifyIDToken(ctx, c.tok, c.nonce, "")
		if err == nil {
			t.Errorf("%s: accepted", name)
			continue
		}
		if got := authn.ClassOf(err); c.class != "" && got != c.class {
			t.Errorf("%s: class %q, want %q (%v)", name, got, c.class, err)
		}
	}
	// at_hash is checked against the access token that came with it.
	tok := idp.Sign(nil, nil, claims(func(c map[string]any) { c["at_hash"] = "AAAAAAAAAAAAAAAAAAAAAA" }))
	if _, err := p.VerifyIDToken(ctx, tok, "n1", "an-access-token"); err == nil {
		t.Error("at_hash mismatch accepted")
	}
	// An issuer that is not the configured one is not discovered.
	st2 := *st
	st2.OIDC.Issuer = idp.Issuer + "/other"
	if _, err := authn.Discover(ctx, &st2, nil, nil); err == nil {
		t.Error("discovery accepted a document of another issuer")
	}
}

func TestConfigExpandsEnvironmentReferences(t *testing.T) {
	text := `
[auth]
public_url = "${CAFI_PUBLIC_URL}"
[auth.oidc]
issuer = "${IDP}/application/o/cafi/"
client_id = "${CLIENT}"
client_secret_env = "S"
audiences = ["${CLIENT}", "literal-$NAME", "costs $5"]
login_groups = ["${GROUP}", "x-${GROUP}-y"]
`
	e := map[string]string{
		"CAFI_PUBLIC_URL": "https://cafi.example.net", "IDP": "https://auth.example.net", "CLIENT": "cafi-prod",
		"GROUP": "cafi-users", "S": "s3cret-value", "CAFI_SESSION_KEY": key32,
	}
	st, err := authn.ParseConfig([]byte(text), "t", env(e))
	if err != nil {
		t.Fatal(err)
	}
	o := st.OIDC
	if st.PublicURL != "https://cafi.example.net" || o.Issuer != "https://auth.example.net/application/o/cafi/" || o.ClientID != "cafi-prod" {
		t.Errorf("expanded: %q %q %q", st.PublicURL, o.Issuer, o.ClientID)
	}
	if got := strings.Join(o.Audiences, "|"); got != "cafi-prod|literal-$NAME|costs $5" {
		t.Errorf("audiences: %s", got)
	}
	if got := strings.Join(o.LoginGroups, "|"); got != "cafi-users|x-cafi-users-y" {
		t.Errorf("login_groups: %s", got)
	}
	// A *_env setting names a variable: it is not expanded, so a variable's value never becomes a variable name.
	e["ENVNAME"] = "OTHER"
	t2 := strings.Replace(text, `client_secret_env = "S"`, `client_secret_env = "${ENVNAME}"`, 1)
	if _, err := authn.ParseConfig([]byte(t2), "t", env(e)); err == nil || !strings.Contains(err.Error(), "${ENVNAME}") {
		t.Errorf("client_secret_env must stay literal: %v", err)
	}
}

func TestConfigRefusesUnsetEmptyOrMalformedReferences(t *testing.T) {
	base := func(issuer string) string {
		return "[auth]\npublic_url = \"https://cafi.example.net\"\n[auth.oidc]\nissuer = \"" + issuer + "\"\nclient_id = \"c\"\nclient_secret_env = \"S\"\n"
	}
	e := map[string]string{"S": "s3cret-value", "CAFI_SESSION_KEY": key32, "EMPTY": ""}
	for name, c := range map[string]struct{ text, want string }{
		"unset":      {base("https://${NOPE}/"), "NOPE"},
		"empty":      {base("https://${EMPTY}/"), "EMPTY"},
		"unclosed":   {base("https://${NOPE/"), "unterminated"},
		"not a name": {base("https://${s3cret-value}/"), "environment variable name"},
	} {
		_, err := authn.ParseConfig([]byte(c.text), "t", env(e))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want an error mentioning %q", name, err, c.want)
			continue
		}
		if strings.Contains(err.Error(), "s3cret-value") {
			t.Errorf("%s: the error leaks a value: %v", name, err)
		}
	}
}
