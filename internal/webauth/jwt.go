// Package webauth issues and verifies the JWTs of the HTTP API (spec 02 §2).
//
// Web tokens are HS256 JWTs signed with CAFI_JWT_SECRET. The signature only
// proves who issued a token; whether it is still welcome is decided by the
// web_tokens table (revocation), consulted through a 60 s cache.
package webauth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Issuer is the "iss" claim of every web token.
const Issuer = "cafi"

// MinSecretBytes is the minimum length of the signing key.
const MinSecretBytes = 32

// Claims are the registered and private claims of a web token.
type Claims struct {
	Iss   string `json:"iss"`
	Sub   string `json:"sub"` // users.id
	Jti   string `json:"jti"` // web_tokens.jti
	Scope string `json:"scope"`
	Iat   int64  `json:"iat"`
	Exp   int64  `json:"exp"`
}

// Verification failures. They are deliberately coarse: callers answer 401.
var (
	ErrMalformed = errors.New("malformed token")
	ErrSignature = errors.New("invalid token signature")
	ErrExpired   = errors.New("token expired")
	ErrNotYet    = errors.New("token not valid yet")
)

var b64 = base64.RawURLEncoding

const headerJSON = `{"alg":"HS256","typ":"JWT"}`

func mac(secret []byte, signingInput string) []byte {
	h := hmac.New(sha256.New, secret)
	h.Write([]byte(signingInput))
	return h.Sum(nil)
}

// Sign returns the compact serialisation of the claims, signed with HS256.
func Sign(secret []byte, c Claims) (string, error) {
	if err := ValidateSecret(string(secret)); err != nil {
		return "", err
	}
	payload, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	input := b64.EncodeToString([]byte(headerJSON)) + "." + b64.EncodeToString(payload)
	return input + "." + b64.EncodeToString(mac(secret, input)), nil
}

// Parse checks the structure, the algorithm, the signature and the validity
// window of a token, and returns its claims. now is the reference time.
func Parse(secret []byte, token string, now time.Time) (*Claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, ErrMalformed
	}
	rawHeader, err := b64.DecodeString(parts[0])
	if err != nil {
		return nil, ErrMalformed
	}
	var header struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}
	if json.Unmarshal(rawHeader, &header) != nil {
		return nil, ErrMalformed
	}
	// Only HS256: never trust the header to pick the algorithm ("none", RS256
	// confusion…).
	if header.Alg != "HS256" {
		return nil, ErrMalformed
	}
	sig, err := b64.DecodeString(parts[2])
	if err != nil {
		return nil, ErrMalformed
	}
	if !hmac.Equal(sig, mac(secret, parts[0]+"."+parts[1])) {
		return nil, ErrSignature
	}
	rawPayload, err := b64.DecodeString(parts[1])
	if err != nil {
		return nil, ErrMalformed
	}
	var c Claims
	if json.Unmarshal(rawPayload, &c) != nil {
		return nil, ErrMalformed
	}
	if c.Iss != Issuer || c.Sub == "" || c.Jti == "" || c.Exp == 0 {
		return nil, ErrMalformed
	}
	// A small leeway on iat tolerates clock drift between issuer and verifier
	// (they are the same host, but the CLI may run elsewhere).
	if time.Unix(c.Iat, 0).After(now.Add(time.Minute)) {
		return nil, ErrNotYet
	}
	if !now.Before(time.Unix(c.Exp, 0)) {
		return nil, ErrExpired
	}
	return &c, nil
}

// ValidateSecret checks the signing key length.
func ValidateSecret(secret string) error {
	if len(secret) < MinSecretBytes {
		return fmt.Errorf("CAFI_JWT_SECRET must be at least %d bytes (generate one with `cafi-server secret generate`)", MinSecretBytes)
	}
	return nil
}

// GenerateSecret returns a random signing key suitable for CAFI_JWT_SECRET
// (48 random bytes, base64url: 64 characters).
func GenerateSecret() (string, error) {
	var b [48]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return b64.EncodeToString(b[:]), nil
}

// NewJTI returns a random (version 4) UUID.
func NewJTI() (string, error) {
	var u [16]byte
	if _, err := rand.Read(u[:]); err != nil {
		return "", err
	}
	u[6] = u[6]&0x0f | 0x40
	u[8] = u[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:]), nil
}
