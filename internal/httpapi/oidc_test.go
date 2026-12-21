package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/oidctest"
	"github.com/VincentChalnot/cafi/internal/testdb"
	"github.com/VincentChalnot/cafi/internal/webauth"
)

// clock is a settable clock shared by the provider, the auth service and the API.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) Advance(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

const testSessionKey = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=" // 32 bytes, base64

type oidcEnv struct {
	t     *testing.T
	d     *db.DB
	srv   *httptest.Server
	idp   *oidctest.Provider
	auth  *authn.Service
	clock *clock
	url   string
	token string // a web token of vincent
	uid   int
}

type oidcOpts struct {
	extra         string // lines added under [auth.oidc]
	tail          string // TOML appended at the end (array tables)
	session       string // lines under [auth.session]
	discoveryDown bool
	noOIDC        bool
	idpConfig     func(*oidctest.Provider)
}

func newOIDCEnv(t *testing.T, o oidcOpts) *oidcEnv {
	t.Helper()
	ctx := context.Background()
	d := db.New(testdb.Pool(t))
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	uid, err := d.CreateUser(ctx, "vincent")
	if err != nil {
		t.Fatal(err)
	}
	home, _ := d.CreateSource(ctx, uid, "home", 0, nil)
	addFiles(t, d, home, homeFiles)
	if _, err := d.RebuildFolders(ctx, home); err != nil {
		t.Fatal(err)
	}
	clk := &clock{t: time.Now().Truncate(time.Second)}

	idp := oidctest.New(t)
	idp.Now = clk.Now
	if o.idpConfig != nil {
		o.idpConfig(idp)
	}
	idp.AddUser(oidctest.User{Sub: "sub-alice", Username: "alice", Email: "alice@example.net", Name: "Alice", Groups: []string{"cafi-users"}})
	if o.discoveryDown {
		idp.SetDiscoveryUp(false)
	}

	// The public URL is the test server's own address: take its port before starting.
	srv := httptest.NewUnstartedServer(nil)
	publicURL := "http://" + srv.Listener.Addr().String()
	var auth *authn.Service
	if !o.noOIDC {
		cfgText := `
[auth]
public_url = "` + publicURL + `"
[auth.oidc]
issuer = "` + idp.Issuer + `"
client_id = "` + idp.ClientID + `"
client_secret_env = "TEST_OIDC_SECRET"
audiences = ["cafi-web"]
login_groups = ["cafi-users"]
` + o.extra + `
[auth.session]
` + o.session + "\n" + o.tail
		env := map[string]string{"TEST_OIDC_SECRET": idp.ClientSecret, "CAFI_SESSION_KEY": testSessionKey}
		st, err := authn.ParseConfig([]byte(cfgText), "test", func(k string) string { return env[k] })
		if err != nil {
			t.Fatal(err)
		}
		auth = authn.NewService(st, d, slog.New(slog.NewTextHandler(io.Discard, nil)))
		auth.Now = clk.Now
	}
	v, err := webauth.NewVerifier(d, jwtSecret)
	if err != nil {
		t.Fatal(err)
	}
	v.Now = clk.Now
	api := New(Config{DB: d, Verifier: v, Auth: auth, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: clk.Now, RateLimit: 1000, RateBurst: 1000})
	srv.Config.Handler = api.Handler()
	srv.Start()
	t.Cleanup(srv.Close)
	tok, _, err := webauth.Issue(ctx, d, jwtSecret, uid, "test", "admin", 24*time.Hour, clk.Now())
	if err != nil {
		t.Fatal(err)
	}
	return &oidcEnv{t: t, d: d, srv: srv, idp: idp, auth: auth, clock: clk, url: publicURL, token: tok, uid: uid}
}

// browser is a client that keeps cookies by hand (the cookies are Secure only on https)
// and follows no redirect on its own.
type browser struct {
	t       *testing.T
	e       *oidcEnv
	cookies map[string]string
	hc      *http.Client
}

func (e *oidcEnv) browser() *browser {
	return &browser{t: e.t, e: e, cookies: map[string]string{}, hc: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (b *browser) do(req *http.Request) (*http.Response, []byte) {
	b.t.Helper()
	if req.URL.Host == strings.TrimPrefix(b.e.url, "http://") {
		var parts []string
		for k, v := range b.cookies {
			parts = append(parts, k+"="+v)
		}
		if len(parts) > 0 {
			req.Header.Set("Cookie", strings.Join(parts, "; "))
		}
	}
	res, err := b.hc.Do(req)
	if err != nil {
		b.t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if req.URL.Host == strings.TrimPrefix(b.e.url, "http://") {
		for _, c := range res.Cookies() {
			if c.MaxAge < 0 || c.Value == "" {
				delete(b.cookies, c.Name)
			} else {
				b.cookies[c.Name] = c.Value
			}
		}
	}
	return res, body
}

func (b *browser) get(path string) (*http.Response, []byte) {
	b.t.Helper()
	req, _ := http.NewRequest("GET", b.e.url+path, nil)
	return b.do(req)
}

// login runs the whole flow, following the redirects by hand, and returns the final response.
func (b *browser) login(returnTo string) *http.Response {
	b.t.Helper()
	path := "/auth/login"
	if returnTo != "" {
		path += "?return=" + url.QueryEscape(returnTo)
	}
	res, _ := b.get(path)
	if res.StatusCode != http.StatusFound {
		b.t.Fatalf("login start: %d", res.StatusCode)
	}
	return b.followFromProvider(res.Header.Get("Location"))
}

// followFromProvider visits the provider's authorization URL and then the callback.
func (b *browser) followFromProvider(authURL string) *http.Response {
	b.t.Helper()
	req, _ := http.NewRequest("GET", authURL, nil)
	res, _ := b.do(req)
	if res.StatusCode != http.StatusFound {
		b.t.Fatalf("authorize: %d", res.StatusCode)
	}
	return b.callback(res.Header.Get("Location"))
}

// getURL is a GET of an absolute URL (the callback address the provider gave).
func (b *browser) getURL(u string) (*http.Response, []byte) {
	b.t.Helper()
	req, _ := http.NewRequest("GET", u, nil)
	return b.do(req)
}

func (b *browser) callback(loc string) *http.Response {
	b.t.Helper()
	req, _ := http.NewRequest("GET", loc, nil)
	res, _ := b.do(req)
	return res
}

func (b *browser) session() (int, map[string]any) {
	b.t.Helper()
	res, body := b.get("/api/v1/session")
	var m map[string]any
	_ = json.Unmarshal(body, &m)
	return res.StatusCode, m
}

func (b *browser) csrf() string {
	b.t.Helper()
	code, m := b.session()
	if code != 200 {
		b.t.Fatalf("session: %d", code)
	}
	return m["auth"].(map[string]any)["csrf_token"].(string)
}

func (b *browser) sessionCookie() string {
	for k, v := range b.cookies {
		if strings.HasSuffix(k, "cafi_session") {
			return v
		}
	}
	return ""
}

func (b *browser) post(path, body, csrf, origin string) (*http.Response, []byte) {
	b.t.Helper()
	req, _ := http.NewRequest("POST", b.e.url+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if csrf != "" {
		req.Header.Set("X-Cafi-CSRF", csrf)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	return b.do(req)
}

func TestBrowserLoginFlow(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	b := e.browser()

	res := b.login("/tree?source=home")
	if res.StatusCode != http.StatusFound || res.Header.Get("Location") != "/tree?source=home" {
		t.Fatalf("callback: %d -> %q", res.StatusCode, res.Header.Get("Location"))
	}
	// The provider saw a code flow with PKCE S256, a state and a nonce.
	q := e.idp.LastAuthorize()
	if q.Get("response_type") != "code" || q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") == "" ||
		q.Get("state") == "" || q.Get("nonce") == "" || q.Get("redirect_uri") != e.url+"/auth/callback" {
		t.Errorf("authorization request: %v", q)
	}
	// The session cookie: HttpOnly, opaque, and not what the database stores.
	var sc *http.Cookie
	for _, c := range res.Cookies() {
		if strings.HasSuffix(c.Name, "cafi_session") {
			sc = c
		}
	}
	if sc == nil || !sc.HttpOnly || sc.SameSite != http.SameSiteLaxMode || sc.Path != "/" || sc.Domain != "" || len(sc.Value) < 40 {
		t.Fatalf("session cookie: %+v", sc)
	}
	var n int
	if err := e.d.Pool.QueryRow(context.Background(), `SELECT count(*) FROM sessions WHERE id_hash = $1`, []byte(sc.Value)).Scan(&n); err != nil || n != 0 {
		t.Errorf("the session id is stored in the clear (%d)", n)
	}

	code, m := b.session()
	if code != 200 {
		t.Fatalf("session with the cookie: %d %v", code, m)
	}
	u := m["user"].(map[string]any)
	a := m["auth"].(map[string]any)
	if u["username"] != "alice" || u["display_name"] != "Alice" || a["via"] != "session" || a["csrf_token"] == "" {
		t.Errorf("session: %v", m)
	}
	if methods := a["methods"].([]any); len(methods) != 2 {
		t.Errorf("methods: %v", methods)
	}
	// JIT: a user without any right yet sees no source.
	res2, body := b.get("/api/v1/sources")
	var srcs map[string]any
	_ = json.Unmarshal(body, &srcs)
	if res2.StatusCode != 200 || len(list(srcs["sources"])) != 0 {
		t.Errorf("a new user sees sources: %d %s", res2.StatusCode, body)
	}
	// Signing in again maps to the same user.
	b2 := e.browser()
	b2.login("")
	if _, m2 := b2.session(); m2["user"].(map[string]any)["id"] != u["id"] {
		t.Errorf("a second login made another user")
	}
}

func TestLoginProtections(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})

	// An open redirect in `return` is ignored.
	b := e.browser()
	if res := b.login("https://evil.example/"); res.Header.Get("Location") != "/" {
		t.Errorf("open redirect: %q", res.Header.Get("Location"))
	}
	for _, bad := range []string{"//evil.example", "/\\evil", "javascript:alert(1)"} {
		if got := authn.SafeReturn(bad); got != "/" {
			t.Errorf("SafeReturn(%q) = %q", bad, got)
		}
	}

	// The callback is single use.
	b = e.browser()
	res, _ := b.get("/auth/login")
	prov := b.followFromProviderNoCallback(res.Header.Get("Location"))
	if first := b.callback(prov); first.StatusCode != http.StatusFound {
		t.Fatalf("first callback: %d", first.StatusCode)
	}
	flow := res.Cookies()[0]
	b.cookies[flow.Name] = flow.Value // the browser still has the flow cookie
	if replay := b.callback(prov); replay.StatusCode != http.StatusForbidden {
		t.Errorf("a replayed callback was accepted: %d", replay.StatusCode)
	}

	// A callback from another browser (no flow cookie), or with another state.
	other := e.browser()
	res, _ = b.get("/auth/login")
	loc := b.followFromProviderNoCallback(res.Header.Get("Location"))
	if r := other.callback(loc); r.StatusCode != http.StatusForbidden {
		t.Errorf("a callback without the flow cookie: %d", r.StatusCode)
	}
	u, _ := url.Parse(loc)
	v := u.Query()
	v.Set("state", "forged")
	u.RawQuery = v.Encode()
	if r := b.callback(u.String()); r.StatusCode != http.StatusForbidden {
		t.Errorf("a forged state: %d", r.StatusCode)
	}

	// The provider refusing, and an unknown code.
	b = e.browser()
	e.idp.DenyNext("access_denied")
	if r := b.login(""); r.StatusCode != http.StatusForbidden {
		t.Errorf("provider error: %d", r.StatusCode)
	}
}

// followFromProviderNoCallback returns the callback URL without visiting it.
func (b *browser) followFromProviderNoCallback(authURL string) string {
	b.t.Helper()
	req, _ := http.NewRequest("GET", authURL, nil)
	res, _ := b.do(req)
	if res.StatusCode != http.StatusFound {
		b.t.Fatalf("authorize: %d", res.StatusCode)
	}
	return res.Header.Get("Location")
}

func TestCSRFAndOrigin(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	b := e.browser()
	b.login("")
	csrf := b.csrf()
	for name, c := range map[string]struct{ csrf, origin string }{
		"no header":    {"", e.url},
		"wrong header": {"nope", e.url},
		"no origin":    {csrf, ""},
		"other origin": {csrf, "https://evil.example"},
	} {
		if res, body := b.post("/api/v1/taxonomy/consolidate", "{}", c.csrf, c.origin); res.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "request refused") {
			t.Errorf("%s: %d %s, want the request refused by the CSRF check", name, res.StatusCode, body)
		}
	}
	// The token of another session is no use either.
	b2 := e.browser()
	b2.login("")
	if res, body := b.post("/api/v1/taxonomy/consolidate", "{}", b2.csrf(), e.url); res.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "request refused") {
		t.Errorf("another session's token: %d %s", res.StatusCode, body)
	}
	// With both, the request goes through the check (whatever the endpoint then says).
	if res, body := b.post("/api/v1/taxonomy/consolidate", "{}", csrf, e.url); res.StatusCode == http.StatusUnauthorized || strings.Contains(string(body), "request refused") {
		t.Errorf("a valid CSRF token was refused: %d %s", res.StatusCode, body)
	}
	// A bearer credential has no ambient authority: no CSRF header needed.
	req, _ := http.NewRequest("POST", e.url+"/api/v1/taxonomy/consolidate", strings.NewReader("{}"))
	req.Header.Set("Authorization", "Bearer "+e.token)
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode == http.StatusForbidden || res.StatusCode == http.StatusUnauthorized {
		t.Errorf("a web token was refused: %d", res.StatusCode)
	}
	// GET needs neither.
	if code, _ := b.session(); code != 200 {
		t.Errorf("GET with the cookie: %d", code)
	}
}

func TestLogoutIsRPInitiated(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	b := e.browser()
	b.login("")
	csrf := b.csrf()
	// Without the header the logout is refused (a logout CSRF is a nuisance, still refused).
	if res, _ := b.post("/auth/logout", "", "", e.url); res.StatusCode != http.StatusForbidden {
		t.Errorf("logout without CSRF: %d", res.StatusCode)
	}
	res, body := b.post("/auth/logout", "", csrf, e.url)
	if res.StatusCode != 200 {
		t.Fatalf("logout: %d %s", res.StatusCode, body)
	}
	var out map[string]any
	_ = json.Unmarshal(body, &out)
	end, _ := out["end_session_url"].(string)
	u, err := url.Parse(end)
	if err != nil || !strings.HasPrefix(end, e.idp.Issuer+"/logout") || u.Query().Get("id_token_hint") == "" ||
		u.Query().Get("post_logout_redirect_uri") != e.url+"/auth/logout/callback" || u.Query().Get("state") == "" {
		t.Errorf("end_session_url = %q", end)
	}
	if code, _ := b.session(); code != http.StatusUnauthorized {
		t.Errorf("the session survived the logout: %d", code)
	}
	// The provider sends the browser back; the callback lands on the app.
	r2, _ := b.hc.Get(end)
	if r2.StatusCode != http.StatusFound || !strings.HasPrefix(r2.Header.Get("Location"), e.url+"/auth/logout/callback") {
		t.Errorf("provider logout: %d %q", r2.StatusCode, r2.Header.Get("Location"))
	}
	if r3, _ := b.get("/auth/logout/callback"); r3.StatusCode != http.StatusFound || r3.Header.Get("Location") != "/" {
		t.Errorf("logout callback: %d %q", r3.StatusCode, r3.Header.Get("Location"))
	}
}

func TestSessionLifetimes(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{session: "absolute_ttl = \"48h\"\nidle_ttl = \"2h\"\nrevalidate_after = \"1000h\"\n"})
	// Idle: activity pushes the idle expiry, silence ends the session.
	b := e.browser()
	b.login("")
	for i := 0; i < 3; i++ {
		e.clock.Advance(90 * time.Minute)
		if code, _ := b.session(); code != 200 {
			t.Fatalf("active session ended after %d steps: %d", i, code)
		}
	}
	e.clock.Advance(3 * time.Hour)
	if code, _ := b.session(); code != http.StatusUnauthorized {
		t.Errorf("idle session: %d", code)
	}
	// Absolute: constant activity still ends at the absolute lifetime.
	b = e.browser()
	b.login("")
	for i := 0; i < 36; i++ {
		e.clock.Advance(100 * time.Minute)
		if code, _ := b.session(); code == http.StatusUnauthorized {
			if i < 28 {
				t.Errorf("ended early at step %d", i)
			}
			return
		}
	}
	t.Error("the session outlived its absolute lifetime")
}

func TestRevalidationBitesWithinTheDelay(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{session: "revalidate_after = \"15m\"\n"})
	alice := oidctest.User{Sub: "sub-alice", Username: "alice", Email: "alice@example.net", Name: "Alice", Groups: []string{"cafi-users"}}

	// Removed from the allowed group at the provider: the next revalidation ends the session.
	b := e.browser()
	b.login("")
	alice.Groups = []string{"other"}
	e.idp.SetUser(alice)
	if code, _ := b.session(); code != 200 {
		t.Fatalf("before the delay the session still stands: %d", code)
	}
	e.clock.Advance(16 * time.Minute)
	if code, _ := b.session(); code != http.StatusUnauthorized {
		t.Errorf("a user removed from login_groups kept the session: %d", code)
	}

	// A deleted or disabled account at the provider: invalid_grant.
	alice.Groups = []string{"cafi-users"}
	e.idp.SetUser(alice)
	b = e.browser()
	b.login("")
	e.idp.RevokeUser("sub-alice")
	e.clock.Advance(16 * time.Minute)
	if code, _ := b.session(); code != http.StatusUnauthorized {
		t.Errorf("a revoked account kept the session: %d", code)
	}

	// A provider that cannot be reached does not end sessions.
	e2 := newOIDCEnv(t, oidcOpts{session: "revalidate_after = \"15m\"\n"})
	b = e2.browser()
	b.login("")
	e2.idp.Server.Close()
	e2.clock.Advance(16 * time.Minute)
	if code, _ := b.session(); code != 200 {
		t.Errorf("an unreachable provider ended the session: %d", code)
	}
}

func TestRefreshRejectsAnotherIdentity(t *testing.T) {
	for _, via := range []string{"id_token", "userinfo", "changed issuer"} {
		t.Run(via, func(t *testing.T) {
			e := newOIDCEnv(t, oidcOpts{})
			e.idp.AddUser(oidctest.User{Sub: "other", Groups: []string{"cafi-users"}})
			b := e.browser()
			b.login("")
			before := e.idp.TokenHits()
			switch via {
			case "id_token":
				e.idp.IDTokenGroups = true
				e.idp.RefreshSubject = "other"
			case "userinfo":
				e.idp.UserInfoSubject = "other"
			case "changed issuer":
				e.auth.St.OIDC.Issuer = "https://different.example.org"
			}
			e.clock.Advance(16 * time.Minute)
			if code, _ := b.session(); code != http.StatusUnauthorized {
				t.Fatalf("mismatched identity accepted: %d", code)
			}
			if via == "changed issuer" && e.idp.TokenHits() != before {
				t.Error("sent a refresh token after the issuer changed")
			}
			var n int
			if err := e.d.Pool.QueryRow(t.Context(), `SELECT count(*) FROM sessions`).Scan(&n); err != nil || n != 0 {
				t.Fatalf("live session: count=%d, err=%v", n, err)
			}
		})
	}
}

func sessionFreshness(t *testing.T, e *oidcEnv) time.Time {
	t.Helper()
	var at time.Time
	if err := e.d.Pool.QueryRow(t.Context(), `SELECT revalidated_at FROM sessions`).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

func TestRefreshRotationSurvivesUserInfoOutage(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	b := e.browser()
	b.login("")
	before := sessionFreshness(t, e)
	e.clock.Advance(16 * time.Minute)
	e.idp.FailUserInfo = true
	if code, _ := b.session(); code != http.StatusOK || !sessionFreshness(t, e).Equal(before) {
		t.Fatalf("userinfo outage: status=%d, want live session with unchanged freshness", code)
	}
	e.idp.FailUserInfo = false
	e.clock.Advance(time.Minute)
	if code, _ := b.session(); code != http.StatusOK || !sessionFreshness(t, e).After(before) {
		t.Fatalf("retry with rotated credential failed: %d", code)
	}
}

func TestConcurrentRefreshUsesOneRotatingToken(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	b := e.browser()
	b.login("")
	value := b.sessionCookie()
	before := e.idp.TokenHits()
	e.clock.Advance(16 * time.Minute)
	// FromSession reads the clock immediately after loading the row. Stop
	// each server there so both observe the same overdue one-use credential.
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	done := make(chan error, 2)
	for range 2 {
		s := authn.NewService(e.auth.St, e.d, e.auth.Log)
		var once sync.Once
		s.Now = func() time.Time {
			once.Do(func() { ready <- struct{}{}; <-release })
			return e.clock.Now()
		}
		go func() {
			_, err := s.FromSession(t.Context(), value)
			done <- err
		}()
	}
	<-ready
	<-ready
	close(release)
	for range 2 {
		if err := <-done; err != nil {
			t.Errorf("concurrent authentication: %v", err)
		}
	}
	if code, _ := b.session(); code != http.StatusOK || e.idp.TokenHits() != before+1 {
		t.Fatalf("status=%d, refreshes=%d", code, e.idp.TokenHits()-before)
	}
}

func TestRefreshTokensAreEncryptedAtRest(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	b := e.browser()
	b.login("")
	var enc, idt []byte
	if err := e.d.Pool.QueryRow(context.Background(), `SELECT refresh_token_enc, id_token_enc FROM sessions LIMIT 1`).Scan(&enc, &idt); err != nil {
		t.Fatal(err)
	}
	if len(enc) == 0 || strings.Contains(string(enc), "refresh-") || strings.Contains(string(idt), "eyJ") {
		t.Errorf("tokens are stored readable: %q %q", enc, idt[:min(len(idt), 20)])
	}
}

func TestProvisioningAndAdoption(t *testing.T) {
	ctx := context.Background()
	t.Run("not in an allowed group", func(t *testing.T) {
		e := newOIDCEnv(t, oidcOpts{})
		e.idp.AddUser(oidctest.User{Sub: "sub-eve", Username: "eve", Email: "eve@example.net", Groups: []string{"strangers"}})
		e.idp.LoginAs("sub-eve")
		if res := e.browser().login(""); res.StatusCode != http.StatusForbidden {
			t.Errorf("login_groups not enforced: %d", res.StatusCode)
		}
		if _, err := e.d.GetUserByName(ctx, "eve"); err == nil {
			t.Error("a refused user was created")
		}
	})
	t.Run("pre-provisioned only", func(t *testing.T) {
		e := newOIDCEnv(t, oidcOpts{extra: "provisioning = \"pre_provisioned_only\"\n"})
		if res := e.browser().login(""); res.StatusCode != http.StatusForbidden {
			t.Errorf("an unknown identity got in: %d", res.StatusCode)
		}
	})
	t.Run("adoption by subject", func(t *testing.T) {
		e := newOIDCEnv(t, oidcOpts{})
		sub := "sub-alice"
		if err := e.d.AddIdentityLink(ctx, e.uid, &sub, nil); err != nil {
			t.Fatal(err)
		}
		b := e.browser()
		b.login("")
		_, m := b.session()
		if u := m["user"].(map[string]any); u["username"] != "vincent" || int(u["id"].(float64)) != e.uid {
			t.Errorf("not adopted: %v", u)
		}
		// Vincent's sources are his again: through the session.
		_, body := b.get("/api/v1/sources")
		var srcs map[string]any
		_ = json.Unmarshal(body, &srcs)
		if len(list(srcs["sources"])) != 1 {
			t.Errorf("the adopted user does not see the sources: %s", body)
		}
		// The link is consumed: it adopts once.
		var n int
		_ = e.d.Pool.QueryRow(ctx, `SELECT count(*) FROM identity_links`).Scan(&n)
		if n != 0 {
			t.Errorf("%d links left", n)
		}
	})
	t.Run("adoption by e-mail needs a verified e-mail", func(t *testing.T) {
		e := newOIDCEnv(t, oidcOpts{})
		mail := "alice@example.net"
		if err := e.d.AddIdentityLink(ctx, e.uid, nil, &mail); err != nil {
			t.Fatal(err)
		}
		// Unverified (no claim): a new user, the link stays.
		b := e.browser()
		b.login("")
		if _, m := b.session(); m["user"].(map[string]any)["username"] != "alice" {
			t.Errorf("an unverified e-mail adopted a user: %v", m["user"])
		}
		// Verified: adopted.
		e2 := newOIDCEnv(t, oidcOpts{})
		e2.idp.SetUser(oidctest.User{Sub: "sub-alice", Username: "alice", Email: "alice@example.net", EmailVerified: oidctest.True(), Groups: []string{"cafi-users"}})
		if err := e2.d.AddIdentityLink(ctx, e2.uid, nil, &mail); err != nil {
			t.Fatal(err)
		}
		b = e2.browser()
		b.login("")
		if _, m := b.session(); m["user"].(map[string]any)["username"] != "vincent" {
			t.Errorf("a verified e-mail did not adopt: %v", m["user"])
		}
		// Or the provider is declared to be trusted for e-mails.
		e3 := newOIDCEnv(t, oidcOpts{extra: "trust_email = true\n"})
		if err := e3.d.AddIdentityLink(ctx, e3.uid, nil, &mail); err != nil {
			t.Fatal(err)
		}
		b = e3.browser()
		b.login("")
		if _, m := b.session(); m["user"].(map[string]any)["username"] != "vincent" {
			t.Errorf("trust_email did not adopt: %v", m["user"])
		}
	})
	t.Run("link_by_email never links an unverified e-mail", func(t *testing.T) {
		e := newOIDCEnv(t, oidcOpts{extra: "link_by_email = true\n"})
		if _, err := e.d.Pool.Exec(ctx, `UPDATE users SET email = 'alice@example.net' WHERE id = $1`, e.uid); err != nil {
			t.Fatal(err)
		}
		b := e.browser()
		b.login("")
		if _, m := b.session(); m["user"].(map[string]any)["username"] != "alice" {
			t.Errorf("linked on an unverified e-mail: %v", m["user"])
		}
	})
	t.Run("a username is made unique and then frozen", func(t *testing.T) {
		e := newOIDCEnv(t, oidcOpts{})
		e.idp.SetUser(oidctest.User{Sub: "sub-alice", Username: "vincent", Email: "alice@example.net", Name: "Alice", Groups: []string{"cafi-users"}})
		b := e.browser()
		b.login("")
		_, m := b.session()
		if m["user"].(map[string]any)["username"] != "vincent-2" {
			t.Errorf("username: %v", m["user"])
		}
		e.idp.SetUser(oidctest.User{Sub: "sub-alice", Username: "renamed", Email: "new@example.net", Name: "Alice B.", Groups: []string{"cafi-users"}})
		b = e.browser()
		b.login("")
		_, m = b.session()
		u := m["user"].(map[string]any)
		if u["username"] != "vincent-2" || u["display_name"] != "Alice B." || u["email"] != "new@example.net" {
			t.Errorf("profile after a change at the provider: %v", u)
		}
	})
	t.Run("a disabled user cannot log in and loses sessions", func(t *testing.T) {
		e := newOIDCEnv(t, oidcOpts{})
		b := e.browser()
		b.login("")
		_, m := b.session()
		id := int(m["user"].(map[string]any)["id"].(float64))
		if _, err := e.d.Pool.Exec(ctx, `UPDATE users SET disabled_at = now() WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
		if code, _ := b.session(); code != http.StatusUnauthorized {
			t.Errorf("a disabled user kept the session: %d", code)
		}
		if res := e.browser().login(""); res.StatusCode != http.StatusForbidden {
			t.Errorf("a disabled user logged in: %d", res.StatusCode)
		}
	})
}

func TestWithoutOIDCNothingChanges(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{noOIDC: true})
	for _, p := range []string{"/auth/login", "/auth/callback"} {
		req, _ := http.NewRequest("GET", e.url+p, nil)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusNotFound {
			t.Errorf("%s without OIDC: %d", p, res.StatusCode)
		}
	}
	// A cookie means nothing; the web token works as before and the session says so.
	req, _ := http.NewRequest("GET", e.url+"/api/v1/session", nil)
	req.AddCookie(&http.Cookie{Name: "cafi_session", Value: strings.Repeat("a", 43)})
	res, _ := http.DefaultClient.Do(req)
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Errorf("a cookie was accepted without OIDC: %d", res.StatusCode)
	}
	req, _ = http.NewRequest("GET", e.url+"/api/v1/session", nil)
	req.Header.Set("Authorization", "Bearer "+e.token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	_ = json.NewDecoder(res.Body).Decode(&m)
	res.Body.Close()
	a := m["auth"].(map[string]any)
	if res.StatusCode != 200 || a["via"] != "web_token" || len(a["methods"].([]any)) != 1 || a["csrf_token"] != nil {
		t.Errorf("web token session: %d %v", res.StatusCode, m)
	}
	req, _ = http.NewRequest("GET", e.url+"/api/v1/auth/config", nil)
	res, _ = http.DefaultClient.Do(req)
	var cfg map[string]any
	_ = json.NewDecoder(res.Body).Decode(&cfg)
	res.Body.Close()
	if res.StatusCode != 200 || cfg["oidc"] != nil {
		t.Errorf("auth config: %v", cfg)
	}
}

func TestTheServerBootsWithTheProviderDown(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{discoveryDown: true})
	cfgGet := func() map[string]any {
		res, err := http.Get(e.url + "/api/v1/auth/config")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var m map[string]any
		_ = json.NewDecoder(res.Body).Decode(&m)
		return m
	}
	if st := cfgGet()["oidc"].(map[string]any)["status"]; st != "unavailable" {
		t.Errorf("status = %v", st)
	}
	if res, _ := e.browser().get("/auth/login"); res.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("login with the provider down: %d", res.StatusCode)
	}
	// Break-glass: web tokens work.
	req, _ := http.NewRequest("GET", e.url+"/api/v1/sources", nil)
	req.Header.Set("Authorization", "Bearer "+e.token)
	if res, err := http.DefaultClient.Do(req); err != nil || res.StatusCode != 200 {
		t.Errorf("web token with the provider down: %v %v", err, res)
	}
	// It comes back: login works after the retry delay, with no restart.
	e.idp.SetDiscoveryUp(true)
	e.clock.Advance(10 * time.Second)
	if st := cfgGet()["oidc"].(map[string]any)["status"]; st != "ok" {
		t.Errorf("status after recovery = %v", st)
	}
	if res := e.browser().login(""); res.StatusCode != http.StatusFound {
		t.Errorf("login after recovery: %d", res.StatusCode)
	}
}

// The provider was up at boot and dies later: the login screen is told (`status`), the login endpoint answers a
// clear 503 instead of redirecting to an authorization endpoint that does not answer, a live session and a web token
// keep working, and login works again when the provider is back, with no restart.
func TestTheProviderDiesAfterTheServerStarted(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	status := func() any {
		res, err := http.Get(e.url + "/api/v1/auth/config")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var m map[string]any
		_ = json.NewDecoder(res.Body).Decode(&m)
		return m["oidc"].(map[string]any)["status"]
	}
	alice := e.browser()
	if res := alice.login(""); res.StatusCode != http.StatusFound {
		t.Fatalf("login while the provider is up: %d", res.StatusCode)
	}
	if st := status(); st != "ok" {
		t.Fatalf("status while up = %v", st)
	}

	e.idp.SetDiscoveryUp(false)
	// The answer of a probe is kept for a few seconds: the screen may be that long behind.
	if st := status(); st != "ok" {
		t.Errorf("status inside the probe window = %v (the last probe is kept)", st)
	}
	e.clock.Advance(authn.ProviderProbeEvery + time.Second)
	if st := status(); st != "unavailable" {
		t.Errorf("status after the provider died = %v", st)
	}
	res, body := e.browser().get("/auth/login")
	var m struct {
		Error struct{ Code, Message string }
	}
	_ = json.Unmarshal(body, &m)
	if res.StatusCode != http.StatusServiceUnavailable || m.Error.Code != CodeAuthUnavailable || res.Header.Get("Location") != "" || res.Header.Get("Retry-After") == "" {
		t.Errorf("login with the provider dead: %d %s location=%q retry-after=%q", res.StatusCode, body, res.Header.Get("Location"), res.Header.Get("Retry-After"))
	}
	if res.Header.Get("Set-Cookie") != "" {
		t.Errorf("a failed login start left a flow cookie: %q", res.Header.Get("Set-Cookie"))
	}
	// The live session and the web token do not depend on the provider.
	if code, _ := alice.session(); code != http.StatusOK {
		t.Errorf("live session with the provider dead: %d", code)
	}
	if code := bearer(e, e.token, "GET", "/api/v1/sources"); code != http.StatusOK {
		t.Errorf("web token with the provider dead: %d", code)
	}

	// It comes back: the endpoints discovered at boot are used again, with no restart.
	e.idp.SetDiscoveryUp(true)
	e.clock.Advance(authn.ProviderProbeEvery + time.Second)
	if st := status(); st != "ok" {
		t.Errorf("status after recovery = %v", st)
	}
	if res := e.browser().login(""); res.StatusCode != http.StatusFound {
		t.Errorf("login after recovery: %d", res.StatusCode)
	}
	// Gone altogether (connection refused, not an error page): the same answers.
	e.idp.Server.Close()
	e.clock.Advance(authn.ProviderProbeEvery + time.Second)
	if st := status(); st != "unavailable" {
		t.Errorf("status with the provider gone = %v", st)
	}
	if res, _ := e.browser().get("/auth/login"); res.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("login with the provider gone: %d", res.StatusCode)
	}
}

// The provider dies between the redirect and the callback: the token exchange has nobody to talk to. That is the
// same 503 as the other outages, not an internal error, and no session is created.
func TestTheProviderDiesBetweenTheRedirectAndTheCallback(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	b := e.browser()
	res, _ := b.get("/auth/login")
	if res.StatusCode != http.StatusFound {
		t.Fatalf("login start: %d", res.StatusCode)
	}
	callback := b.followFromProviderNoCallback(res.Header.Get("Location"))
	e.idp.Server.Close()
	cb, body := b.getURL(callback)
	var m struct{ Error struct{ Code string } }
	_ = json.Unmarshal(body, &m)
	if cb.StatusCode != http.StatusServiceUnavailable || m.Error.Code != CodeAuthUnavailable {
		t.Errorf("callback with the provider gone: %d %s", cb.StatusCode, body)
	}
	if code, _ := b.session(); code == http.StatusOK {
		t.Error("a session was created")
	}
}

func bearer(e *oidcEnv, raw, method, path string) int {
	req, _ := http.NewRequest(method, e.url+path, nil)
	req.Header.Set("Authorization", "Bearer "+raw)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	res.Body.Close()
	return res.StatusCode
}

func TestBearerAccessTokensFromTheProvider(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	idp := e.idp
	good := func() string { return idp.AccessToken("sub-alice", "cafi-web", "openid cafi:api", 5*time.Minute) }

	if code := bearer(e, good(), "GET", "/api/v1/session"); code != 200 {
		t.Fatalf("a valid token: %d", code)
	}
	now := e.clock.Now()
	claims := func(mod func(map[string]any)) map[string]any {
		c := map[string]any{"iss": idp.Issuer, "sub": "sub-alice", "aud": "cafi-web", "scope": "openid cafi:api",
			"iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix()}
		if mod != nil {
			mod(c)
		}
		return c
	}
	active := idp.Active()
	bad := map[string]string{
		"expired":        idp.Sign(nil, nil, claims(func(c map[string]any) { c["exp"] = now.Add(-time.Hour).Unix() })),
		"not yet valid":  idp.Sign(nil, nil, claims(func(c map[string]any) { c["nbf"] = now.Add(time.Hour).Unix() })),
		"wrong audience": idp.Sign(nil, nil, claims(func(c map[string]any) { c["aud"] = "another-api" })),
		"wrong issuer":   idp.Sign(nil, nil, claims(func(c map[string]any) { c["iss"] = "https://other.example" })),
		"no scope":       idp.Sign(nil, nil, claims(func(c map[string]any) { c["scope"] = "openid" })),
		"no subject":     idp.Sign(nil, nil, claims(func(c map[string]any) { delete(c, "sub") })),
		"alg none":       idp.Sign(active, map[string]any{"alg": "none"}, claims(nil)),
		"alg HS256":      idp.Sign(active, map[string]any{"alg": "HS256"}, claims(nil)),
		"unknown key":    idp.Sign(active, map[string]any{"kid": "ghost"}, claims(nil)),
		"garbage":        "eyJhbGciOiJFZERTQSJ9.e30.AAAA",
	}
	tampered := good()
	parts := strings.Split(tampered, ".")
	bad["tampered signature"] = parts[0] + "." + parts[1] + "." + strings.Repeat("A", len(parts[2]))
	for name, tok := range bad {
		if code := bearer(e, tok, "GET", "/api/v1/session"); code != http.StatusUnauthorized {
			t.Errorf("%s: %d, want 401", name, code)
		}
	}
	// The web token is untouched.
	if code := bearer(e, e.token, "GET", "/api/v1/session"); code != 200 {
		t.Errorf("web token: %d", code)
	}
	// A token whose user is not allowed (login_groups) is refused, not provisioned.
	idp.AddUser(oidctest.User{Sub: "sub-eve", Username: "eve", Groups: []string{"strangers"}})
	if code := bearer(e, idp.AccessToken("sub-eve", "cafi-web", "cafi:api", time.Minute), "GET", "/api/v1/session"); code != http.StatusUnauthorized {
		t.Errorf("a user outside login_groups: %d", code)
	}
}

func TestKeyRotationAndUnknownKeys(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	idp := e.idp
	tok := func() string { return idp.AccessToken("sub-alice", "cafi-web", "cafi:api", time.Minute) }
	if bearer(e, tok(), "GET", "/api/v1/session") != 200 {
		t.Fatal("first token")
	}
	hits := idp.JWKSHits()
	// The provider rotates: a token signed by a new key verifies without a restart (go-oidc's
	// key set refetches when no cached key verifies a token).
	old := idp.Active().Kid
	idp.AddKey("RS256")
	if code := bearer(e, tok(), "GET", "/api/v1/session"); code != 200 {
		t.Errorf("token signed by a rotated key: %d", code)
	}
	if idp.JWKSHits() != hits+1 {
		t.Errorf("JWKS fetches: %d, want %d (one refetch for the new key)", idp.JWKSHits(), hits+1)
	}
	// The old key is withdrawn at the provider. A token it signed stops verifying as soon as
	// the key set has been refetched (the library keeps keys until a verification fails).
	oldKey := idp.KeyByKid(old)
	forged := idp.Sign(oldKey, nil, map[string]any{"iss": idp.Issuer, "sub": "sub-alice", "aud": "cafi-web", "scope": "cafi:api",
		"iat": e.clock.Now().Unix(), "exp": e.clock.Now().Add(time.Minute).Unix()})
	idp.RetireKey(old)
	ghost := idp.Sign(idp.Active(), map[string]any{"kid": "ghost"}, map[string]any{"iss": idp.Issuer, "sub": "x", "aud": "cafi-web", "scope": "cafi:api", "exp": e.clock.Now().Add(time.Minute).Unix()})
	if code := bearer(e, ghost, "GET", "/api/v1/session"); code != http.StatusUnauthorized {
		t.Errorf("a token with an invented key id: %d", code)
	}
	if code := bearer(e, forged, "GET", "/api/v1/session"); code != http.StatusUnauthorized {
		t.Errorf("a token of a retired key after a refetch: %d", code)
	}
	// Tokens with invented key ids are all refused, and each costs at most one fetch (documented in
	// docs/identity.md: rate-limit unauthenticated traffic at the proxy).
	before := idp.JWKSHits()
	for i := 0; i < 10; i++ {
		if code := bearer(e, ghost, "GET", "/api/v1/session"); code != http.StatusUnauthorized {
			t.Fatalf("ghost key: %d", code)
		}
	}
	if got := idp.JWKSHits() - before; got > 10 {
		t.Errorf("%d JWKS fetches for 10 tokens", got)
	}
	// A provider whose JWKS cannot be fetched is not a reason to accept anything, and is a 503, not a 401.
	idp.Server.Close()
	unknown := idp.Sign(idp.Active(), map[string]any{"kid": "another"}, map[string]any{"iss": idp.Issuer, "sub": "x", "aud": "cafi-web", "scope": "cafi:api", "exp": e.clock.Now().Add(time.Minute).Unix()})
	if code := bearer(e, unknown, "GET", "/api/v1/session"); code != http.StatusServiceUnavailable {
		t.Errorf("JWKS unreachable: %d", code)
	}
}

func auditCount(t *testing.T, e *oidcEnv, action string) int {
	t.Helper()
	var n int
	if err := e.d.Pool.QueryRow(context.Background(), `SELECT count(*) FROM audit_log WHERE action = $1`, action).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Sign-ins, refusals, provisioning, linking and the end of sessions leave one row each, and no secret.
func TestAuthEventsAreAudited(t *testing.T) {
	ctx := context.Background()
	e := newOIDCEnv(t, oidcOpts{})
	alice := oidctest.User{Sub: "sub-alice", Username: "alice", Email: "alice@example.net", Name: "Alice", Groups: []string{"cafi-users", "cafi-family"}}
	e.idp.SetUser(alice)

	b := e.browser()
	b.login("")
	if auditCount(t, e, "login") != 1 || auditCount(t, e, "user_provisioned") != 1 {
		t.Fatalf("after a first login: login %d, provisioned %d", auditCount(t, e, "login"), auditCount(t, e, "user_provisioned"))
	}
	// A second login of the same person: a login, nothing else.
	b2 := e.browser()
	b2.login("")
	if auditCount(t, e, "login") != 2 || auditCount(t, e, "user_provisioned") != 1 {
		t.Errorf("after a second login: login %d, provisioned %d", auditCount(t, e, "login"), auditCount(t, e, "user_provisioned"))
	}
	// Refusals.
	e.idp.AddUser(oidctest.User{Sub: "sub-eve", Username: "eve", Groups: []string{"strangers"}})
	e.idp.LoginAs("sub-eve")
	e.browser().login("")
	if auditCount(t, e, "login_denied") != 1 {
		t.Errorf("login_denied: %d", auditCount(t, e, "login_denied"))
	}
	e.idp.LoginAs("sub-alice")
	bad := e.idp.Sign(nil, nil, map[string]any{"iss": e.idp.Issuer, "sub": "sub-alice", "aud": "cafi-web", "scope": "cafi:api", "exp": e.clock.Now().Add(-time.Hour).Unix()})
	bearer(e, bad, "GET", "/api/v1/session")
	if auditCount(t, e, "bearer_rejected") != 1 {
		t.Errorf("bearer_rejected: %d", auditCount(t, e, "bearer_rejected"))
	}
	// Adoption.
	sub := "sub-bob"
	bobID, _ := e.d.CreateUser(ctx, "bob")
	if err := e.d.AddIdentityLink(ctx, bobID, &sub, nil); err != nil {
		t.Fatal(err)
	}
	e.idp.AddUser(oidctest.User{Sub: "sub-bob", Username: "bob-idp", Groups: []string{"cafi-users"}})
	e.idp.LoginAs("sub-bob")
	e.browser().login("")
	if auditCount(t, e, "identity_linked") != 1 {
		t.Errorf("identity_linked: %d", auditCount(t, e, "identity_linked"))
	}
	e.idp.LoginAs("sub-alice")
	// A session ended by the provider's side, then a logout.
	alice.Groups = []string{"other"}
	e.idp.SetUser(alice)
	e.clock.Advance(16 * time.Minute)
	if code, _ := b.session(); code != 401 {
		t.Fatalf("session: %d", code)
	}
	if auditCount(t, e, "session_revoked") != 1 {
		t.Errorf("session_revoked: %d", auditCount(t, e, "session_revoked"))
	}
	alice.Groups = []string{"cafi-users", "cafi-family"}
	e.idp.SetUser(alice)
	b3 := e.browser()
	b3.login("")
	csrf := b3.csrf()
	if res, _ := b3.post("/auth/logout", "", csrf, e.url); res.StatusCode != 200 {
		t.Fatalf("logout: %d", res.StatusCode)
	}
	if auditCount(t, e, "logout") != 1 {
		t.Errorf("logout: %d", auditCount(t, e, "logout"))
	}
	// Nothing secret: no cookie, no token, no code.
	var all string
	if err := e.d.Pool.QueryRow(ctx, `SELECT coalesce(string_agg(row_to_json(a)::text, ' '), '') FROM audit_log a`).Scan(&all); err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{b3.sessionCookie(), csrf, bad, e.token, "eyJ"} {
		if secret != "" && strings.Contains(all, secret) {
			t.Errorf("the audit log contains a secret: %.12s", secret)
		}
	}
	// The rows say who, how and from where.
	var via, ip string
	if err := e.d.Pool.QueryRow(ctx, `SELECT via, coalesce(host(ip), '') FROM audit_log WHERE action = 'login' ORDER BY id LIMIT 1`).Scan(&via, &ip); err != nil || !strings.HasPrefix(via, "session:") || ip == "" {
		t.Errorf("login row: via %q ip %q (%v)", via, ip, err)
	}
}

// TestSignInStartedOnAnotherAddressSaysSo is what a person gets who opens Cafi at localhost when its public URL (the
// redirect URI registered with the provider) is 127.0.0.1: the flow cookie is kept for localhost, the provider sends the
// browser back to 127.0.0.1, and the callback sees no cookie. It must say what to do, not "state does not match".
// The client is a real cookie jar that follows redirects on its own, so cookies are kept per host name, as a browser does.
func TestSignInStartedOnAnotherAddressSaysSo(t *testing.T) {
	e := newOIDCEnv(t, oidcOpts{})
	pu, _ := url.Parse(e.url)
	dial := &net.Dialer{}
	client := func() *http.Client {
		jar, _ := cookiejar.New(nil)
		return &http.Client{Jar: jar, Transport: &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, _ := net.SplitHostPort(addr)
			if host == "localhost" {
				host = "127.0.0.1" // the same listener, under another name
			}
			return dial.DialContext(ctx, network, net.JoinHostPort(host, port))
		}}}
	}
	signIn := func(c *http.Client, start string) (*http.Response, string) {
		t.Helper()
		res, err := c.Get(start + "/auth/login")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		return res, string(body)
	}

	// The same address as the public URL: signed in.
	good := client()
	signIn(good, e.url)
	if res, err := good.Get(e.url + "/api/v1/session"); err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("sign-in on the public address: %v %v", res, err)
	}

	// Started on localhost: the callback is refused, with the address to use.
	other := client()
	res, body := signIn(other, "http://localhost:"+pu.Port())
	if res.StatusCode != http.StatusForbidden || res.Request.URL.Host != pu.Host {
		t.Fatalf("the callback should land on the public address and be refused: %d %s", res.StatusCode, res.Request.URL)
	}
	var out struct {
		Error struct{ Code, Message string }
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil || out.Error.Code != "login_denied" {
		t.Fatalf("answer: %s", body)
	}
	if !strings.Contains(out.Error.Message, e.url) || strings.Contains(out.Error.Message, "state does not match") {
		t.Errorf("the message must name the public URL to use: %q", out.Error.Message)
	}
	if res, err := other.Get(e.url + "/api/v1/session"); err != nil || res.StatusCode != http.StatusUnauthorized {
		t.Errorf("nothing is signed in after a refused callback: %v %v", res, err)
	}
}
