package auth

import (
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

func TestTokenFormatParseRoundTrip(t *testing.T) {
	secret, hash, err := GenerateSecret()
	if err != nil {
		t.Fatalf("GenerateSecret: %v", err)
	}
	if len(secret) != 43 {
		t.Errorf("secret length = %d, want 43", len(secret))
	}
	// Hash is of the secret alone, so it can be verified without the id.
	if err := bcrypt.CompareHashAndPassword([]byte(hash), []byte(secret)); err != nil {
		t.Errorf("hash does not verify against secret: %v", err)
	}

	const id = 42
	token := FormatToken(id, secret)
	if !strings.HasPrefix(token, "cafi_") {
		t.Errorf("token %q missing cafi_ prefix", token)
	}
	gotID, gotSecret, ok := ParseToken(token)
	if !ok {
		t.Fatalf("ParseToken(%q) = not ok", token)
	}
	if gotID != id {
		t.Errorf("id = %d, want %d", gotID, id)
	}
	if gotSecret != secret {
		t.Errorf("secret = %q, want %q", gotSecret, secret)
	}
}

func TestParseTokenRejectsNonMachineTokens(t *testing.T) {
	// A web JWT (header.payload.sig) and an arbitrary opaque string must not
	// parse as machine tokens, so they are rejected before any DB lookup.
	cases := []string{
		"",
		"eyJhbGciOiJIUzI1NiJ9.payload.signature",
		"tok_test_1234567890",
		"cafi_noseparator",
		"cafi__emptyid",
		"cafi_0_secret", // id must be positive
	}
	for _, c := range cases {
		if _, _, ok := ParseToken(c); ok {
			t.Errorf("ParseToken(%q) unexpectedly succeeded", c)
		}
	}
}

// TestParseTokenSecretWithUnderscore ensures a base64url secret that happens to
// contain '_' is recovered intact: only the first separator splits id/secret.
func TestParseTokenSecretWithUnderscore(t *testing.T) {
	const id = 7
	secret := "abc-_def_GHI" // contains underscores and a dash
	token := FormatToken(id, secret)
	gotID, gotSecret, ok := ParseToken(token)
	if !ok {
		t.Fatalf("ParseToken failed for %q", token)
	}
	if gotID != id || gotSecret != secret {
		t.Errorf("got (%d, %q); want (%d, %q)", gotID, gotSecret, id, secret)
	}
}
