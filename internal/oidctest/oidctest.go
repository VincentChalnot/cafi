// Package oidctest is a fake OpenID Connect provider for tests: internal/oidcfake served in-process
// (httptest), deterministic (fixed Ed25519 keys from a seed, an injectable clock, no network), and
// able to fail on demand. It is not a security boundary.
package oidctest

import (
	"net/http/httptest"
	"testing"

	"github.com/VincentChalnot/cafi/internal/oidcfake"
)

// User is an account of the provider; Key is a signing key.
type (
	User = oidcfake.User
	Key  = oidcfake.Key
)

// Provider is the fake provider with the httptest server that serves it.
type Provider struct {
	*oidcfake.Provider
	Server *httptest.Server
}

// New starts a provider. Its ClientID is "cafi-web", its secret "s3cret".
func New(t testing.TB) *Provider {
	t.Helper()
	fp := oidcfake.New(oidcfake.Config{})
	srv := httptest.NewServer(fp.Handler())
	t.Cleanup(srv.Close)
	fp.Issuer = srv.URL
	return &Provider{Provider: fp, Server: srv}
}

// True and False are *bool helpers for User.EmailVerified.
func True() *bool  { return oidcfake.True() }
func False() *bool { return oidcfake.False() }
