package webauth

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"
)

var testSecret = []byte(strings.Repeat("s3cret-", 8))

func claims(now time.Time) Claims {
	return Claims{Iss: Issuer, Sub: "1", Jti: "0f9a2c6e-0000-4000-8000-000000000000", Scope: "admin", Iat: now.Unix(), Exp: now.Add(time.Hour).Unix()}
}

func TestSignParseRoundTrip(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	tok, err := Sign(testSecret, claims(now))
	if err != nil {
		t.Fatal(err)
	}
	got, err := Parse(testSecret, tok, now)
	if err != nil {
		t.Fatal(err)
	}
	if got.Sub != "1" || got.Scope != "admin" || got.Jti != claims(now).Jti {
		t.Errorf("claims %+v", got)
	}
}

func TestParseRejects(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	good, _ := Sign(testSecret, claims(now))
	parts := strings.Split(good, ".")
	enc := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

	expired := claims(now)
	expired.Iat, expired.Exp = now.Add(-2*time.Hour).Unix(), now.Add(-time.Hour).Unix()
	expiredTok, _ := Sign(testSecret, expired)
	future := claims(now)
	future.Iat = now.Add(time.Hour).Unix()
	futureTok, _ := Sign(testSecret, future)
	otherIss := claims(now)
	otherIss.Iss = "someone-else"
	otherIssTok, _ := Sign(testSecret, otherIss)
	otherKey, _ := Sign([]byte(strings.Repeat("another-secret-", 4)), claims(now))

	// Algorithm confusion: a token whose header says "none" with an empty
	// signature, and one claiming HS512 signed with the same key.
	noneTok := enc(`{"alg":"none","typ":"JWT"}`) + "." + parts[1] + "."
	hs512Tok := enc(`{"alg":"HS512","typ":"JWT"}`) + "." + parts[1] + "." + parts[2]
	// Payload swapped under a valid signature of another payload.
	other := claims(now)
	other.Sub = "2"
	otherPayload, _ := Sign(testSecret, other)
	swapped := parts[0] + "." + strings.Split(otherPayload, ".")[1] + "." + parts[2]

	for name, tc := range map[string]struct {
		tok  string
		want error
	}{
		"empty":            {"", ErrMalformed},
		"not a jwt":        {"cafi_12_abcdef", ErrMalformed},
		"two parts":        {parts[0] + "." + parts[1], ErrMalformed},
		"bad base64":       {"!!." + parts[1] + "." + parts[2], ErrMalformed},
		"alg none":         {noneTok, ErrMalformed},
		"alg HS512":        {hs512Tok, ErrMalformed},
		"wrong key":        {otherKey, ErrSignature},
		"tampered payload": {swapped, ErrSignature},
		"expired":          {expiredTok, ErrExpired},
		"issued in future": {futureTok, ErrNotYet},
		"foreign issuer":   {otherIssTok, ErrMalformed},
	} {
		if _, err := Parse(testSecret, tc.tok, now); err != tc.want {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
}

func TestSecretAndJTI(t *testing.T) {
	if err := ValidateSecret("short"); err == nil {
		t.Error("short secret accepted")
	}
	s, err := GenerateSecret()
	if err != nil || ValidateSecret(s) != nil {
		t.Errorf("generated secret %q: %v", s, err)
	}
	if _, err := Sign([]byte("short"), Claims{}); err == nil {
		t.Error("signing with a short key accepted")
	}
	a, _ := NewJTI()
	b, _ := NewJTI()
	if a == b || len(a) != 36 || a[14] != '4' {
		t.Errorf("jti %s / %s", a, b)
	}
}
