package authn

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Failure classes of a token. They go to the audit log and the server log, never
// to the client (a caller learns only "invalid_token").
const (
	ClassMalformed     = "malformed"
	ClassBadAlg        = "bad_alg"
	ClassBadSignature  = "bad_signature"
	ClassExpired       = "expired"
	ClassNotYetValid   = "not_yet_valid"
	ClassWrongIssuer   = "wrong_issuer"
	ClassWrongAudience = "wrong_audience"
	ClassBadNonce      = "bad_nonce"
	ClassBadClaims     = "bad_claims"
	ClassMissingScope  = "missing_scope"
)

// TokenError is a rejected token with the class of the rejection.
type TokenError struct {
	Class string
	Err   error
}

func (e *TokenError) Error() string { return fmt.Sprintf("%s: %v", e.Class, e.Err) }
func (e *TokenError) Unwrap() error { return e.Err }

func tokenErr(class, format string, a ...any) error {
	return &TokenError{Class: class, Err: fmt.Errorf(format, a...)}
}

// ClassOf returns the failure class of an error from the validators, or "".
func ClassOf(err error) string {
	var te *TokenError
	if errors.As(err, &te) {
		return te.Class
	}
	return ""
}

// AllowedAlgs are the signature algorithms accepted for provider-issued JWTs.
// Never "none", never HS*: a confidential client's secret must not be a key that
// can forge tokens.
var AllowedAlgs = []string{"RS256", "PS256", "ES256", "EdDSA"}

// Claims are the claims of a JWT.
type Claims map[string]any

// String returns a string claim ("" when absent or of another type).
func (c Claims) String(k string) string { s, _ := c[k].(string); return s }

// Strings returns a claim that is a string or a list of strings.
func (c Claims) Strings(k string) []string {
	switch v := c[k].(type) {
	case string:
		if v == "" {
			return nil
		}
		return []string{v}
	case []any:
		var out []string
		for _, x := range v {
			if s, ok := x.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

// Number returns a numeric claim.
func (c Claims) Number(k string) (float64, bool) {
	switch v := c[k].(type) {
	case float64:
		return v, true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	}
	return 0, false
}

// Bool returns a boolean claim.
func (c Claims) Bool(k string) (bool, bool) { b, ok := c[k].(bool); return b, ok }

// Scopes returns the scopes of an access token: the space-separated "scope"
// claim, or the "scp" list.
func (c Claims) Scopes() []string {
	if s, ok := c["scope"].(string); ok {
		return strings.Fields(s)
	}
	return c.Strings("scp")
}

func b64(s string) ([]byte, error) {
	return base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
}

// peekClaims decodes the payload of a JWT without verifying anything. It only
// serves to choose which validator to run (the issuer), never to trust a value.
func peekClaims(raw string) (Claims, bool) {
	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		return nil, false
	}
	b, err := b64(parts[1])
	if err != nil {
		return nil, false
	}
	var c Claims
	if json.Unmarshal(b, &c) != nil {
		return nil, false
	}
	return c, true
}

// PeekIssuer returns the unverified `iss` of a JWT ("" when it is not one).
func PeekIssuer(raw string) string {
	c, ok := peekClaims(raw)
	if !ok {
		return ""
	}
	return c.String("iss")
}
