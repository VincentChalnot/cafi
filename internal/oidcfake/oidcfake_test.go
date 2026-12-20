package oidcfake

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func authorize(t *testing.T, srv *httptest.Server, extra url.Values) (*http.Response, string) {
	t.Helper()
	q := url.Values{"client_id": {"cafi-web"}, "response_type": {"code"}, "redirect_uri": {"http://app.test/cb"}, "state": {"st"},
		"code_challenge": {"c"}, "code_challenge_method": {"S256"}}
	for k, v := range extra {
		q[k] = v
	}
	c := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := c.Get(srv.URL + "/authorize?" + q.Encode())
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res, string(b)
}

// The standalone provider only redirects to the addresses it was given, lets a request pick its account, and
// asks when several accounts exist and none was picked.
func TestAuthorizeEndpointOfADemoProvider(t *testing.T) {
	p := New(Config{})
	p.AllowedRedirects = []string{"http://app.test/cb"}
	p.Interactive = true
	srv := httptest.NewServer(p.Handler())
	defer srv.Close()
	p.Issuer = srv.URL
	p.AddUser(User{Sub: "alice", Email: "alice@example.org"})

	// One account: signed in at once.
	if res, _ := authorize(t, srv, nil); res.StatusCode != http.StatusFound || !strings.HasPrefix(res.Header.Get("Location"), "http://app.test/cb?") {
		t.Fatalf("one account: %d %s", res.StatusCode, res.Header.Get("Location"))
	}
	// Not an allowed redirect.
	if res, _ := authorize(t, srv, url.Values{"redirect_uri": {"http://evil.test/cb"}}); res.StatusCode != http.StatusBadRequest {
		t.Errorf("a foreign redirect_uri: %d", res.StatusCode)
	}
	// Two accounts: a page of choices, escaped, each link keeping the request and adding login_hint.
	p.AddUser(User{Sub: "bob", Username: "<b>bob</b>", Email: "bob@example.org"})
	res, page := authorize(t, srv, nil)
	if res.StatusCode != http.StatusOK || strings.Contains(page, "<b>bob") || !strings.Contains(page, "login_hint=bob") || !strings.Contains(page, "login_hint=alice") ||
		!strings.Contains(page, "code_challenge=c") {
		t.Fatalf("chooser: %d %s", res.StatusCode, page)
	}
	if res, _ := authorize(t, srv, url.Values{"login_hint": {"bob"}}); res.StatusCode != http.StatusFound {
		t.Errorf("with a login_hint: %d", res.StatusCode)
	}
	// An unknown hint is not a way to sign in as somebody else.
	if res, _ := authorize(t, srv, url.Values{"login_hint": {"mallory"}}); res.StatusCode != http.StatusOK {
		t.Errorf("an unknown login_hint: %d", res.StatusCode)
	}
}

// Keys: the test provider's are the same on every run, the demo provider's are drawn at start (a seed in the
// source would let anybody forge tokens for a deployment that trusts it).
func TestRandomKeysDifferFromTheSeededOnes(t *testing.T) {
	fixed1, fixed2 := New(Config{}), New(Config{})
	r1, r2 := New(Config{RandomKeys: true}), New(Config{RandomKeys: true})
	claims := map[string]any{"sub": "x"}
	if fixed1.Sign(nil, nil, claims) != fixed2.Sign(nil, nil, claims) {
		t.Error("seeded keys must be reproducible")
	}
	if r1.Sign(nil, nil, claims) == r2.Sign(nil, nil, claims) || r1.Sign(nil, nil, claims) == fixed1.Sign(nil, nil, claims) {
		t.Error("random keys must differ between providers and from the seeded ones")
	}
}
