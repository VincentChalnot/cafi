package main

import (
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/config"
)

// The HTTP listener refuses to start without a usable signing key (spec 02 §1).
func TestHTTPServerNeedsAJWTSecret(t *testing.T) {
	for _, secret := range []string{"", "too-short"} {
		_, err := newHTTPServer(&config.Config{HTTPAddr: ":0", JWTSecret: secret}, nil)
		if err == nil || !strings.Contains(err.Error(), "CAFI_JWT_SECRET") || !strings.Contains(err.Error(), "secret generate") {
			t.Errorf("secret %q: err = %v", secret, err)
		}
	}
	srv, err := newHTTPServer(&config.Config{HTTPAddr: ":0", JWTSecret: strings.Repeat("x", 32)}, nil)
	if err != nil || srv.Handler == nil {
		t.Errorf("valid secret: %v", err)
	}
}

func TestParseTTL(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"90d": 90 * 24 * time.Hour, "1d": 24 * time.Hour, "12h": 12 * time.Hour, "30m": 30 * time.Minute,
	} {
		if got, err := parseTTL(in); err != nil || got != want {
			t.Errorf("parseTTL(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "0d", "-1d", "d", "abc", "0s", "-5h"} {
		if _, err := parseTTL(in); err == nil {
			t.Errorf("parseTTL(%q) accepted", in)
		}
	}
}
