package authn

import (
	"context"
	"crypto"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Failure classes of a token. They go to the audit log and the server log, never
// to the client (a caller learns only "invalid_token").
const (
	ClassMalformed     = "malformed"
	ClassBadAlg        = "bad_alg"
	ClassUnknownKey    = "unknown_key"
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

type jwtHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	Typ string `json:"typ"`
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

// ---- JWKS ----

type jwk struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

type pubKey struct {
	pub crypto.PublicKey
	alg string // the JWK's own alg when given
}

func (k jwk) public() (crypto.PublicKey, error) {
	switch k.Kty {
	case "RSA":
		n, err1 := b64(k.N)
		e, err2 := b64(k.E)
		if err1 != nil || err2 != nil || len(n) == 0 || len(e) == 0 {
			return nil, errors.New("bad RSA key")
		}
		return &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: int(new(big.Int).SetBytes(e).Int64())}, nil
	case "EC":
		var curve elliptic.Curve
		switch k.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		default:
			return nil, fmt.Errorf("unsupported curve %q", k.Crv)
		}
		x, err1 := b64(k.X)
		y, err2 := b64(k.Y)
		if err1 != nil || err2 != nil {
			return nil, errors.New("bad EC key")
		}
		pub := &ecdsa.PublicKey{Curve: curve, X: new(big.Int).SetBytes(x), Y: new(big.Int).SetBytes(y)}
		// ecdh validates that the point is on the curve (uncompressed encoding).
		ec := ecdh.P256()
		if k.Crv == "P-384" {
			ec = ecdh.P384()
		}
		size := (curve.Params().BitSize + 7) / 8
		if len(x) > size || len(y) > size {
			return nil, errors.New("bad EC key")
		}
		point := make([]byte, 1+2*size)
		point[0] = 4
		copy(point[1+size-len(x):], x)
		copy(point[1+2*size-len(y):], y)
		if _, err := ec.NewPublicKey(point); err != nil {
			return nil, errors.New("EC point not on the curve")
		}
		return pub, nil
	case "OKP":
		if k.Crv != "Ed25519" {
			return nil, fmt.Errorf("unsupported curve %q", k.Crv)
		}
		x, err := b64(k.X)
		if err != nil || len(x) != ed25519.PublicKeySize {
			return nil, errors.New("bad Ed25519 key")
		}
		return ed25519.PublicKey(x), nil
	}
	return nil, fmt.Errorf("unsupported key type %q", k.Kty)
}

// KeySet is a cached JWKS. An unknown key id forces one refetch, at most once per
// MinRefetch, so a rotation works without a restart and a flood of tokens with
// invented key ids cannot hammer the provider.
type KeySet struct {
	URL        string
	Client     *http.Client
	TTL        time.Duration
	MinRefetch time.Duration
	Now        func() time.Time

	mu          sync.Mutex
	keys        map[string]pubKey
	order       []string
	loaded      time.Time
	lastRefetch time.Time
}

func (ks *KeySet) now() time.Time {
	if ks.Now != nil {
		return ks.Now()
	}
	return time.Now()
}

func (ks *KeySet) fetch(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ks.URL, nil)
	if err != nil {
		return err
	}
	res, err := ks.Client.Do(req)
	if err != nil {
		return fmt.Errorf("fetching the JWKS: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("fetching the JWKS: status %d", res.StatusCode)
	}
	var doc struct {
		Keys []jwk `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&doc); err != nil {
		return fmt.Errorf("decoding the JWKS: %w", err)
	}
	keys := map[string]pubKey{}
	var order []string
	for i, k := range doc.Keys {
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		pub, err := k.public()
		if err != nil {
			continue // a key we cannot use is not a reason to refuse the others
		}
		id := k.Kid
		if id == "" {
			id = fmt.Sprintf("#%d", i)
		}
		keys[id] = pubKey{pub: pub, alg: k.Alg}
		order = append(order, id)
	}
	ks.keys, ks.order, ks.loaded = keys, order, ks.now()
	return nil
}

// Key returns the public key for a token's kid and alg.
func (ks *KeySet) Key(ctx context.Context, kid, alg string) (crypto.PublicKey, error) {
	ks.mu.Lock()
	defer ks.mu.Unlock()
	now := ks.now()
	if ks.keys == nil || now.Sub(ks.loaded) > ks.TTL {
		if err := ks.fetch(ctx); err != nil && ks.keys == nil {
			return nil, err
		}
	}
	if k, ok := ks.lookup(kid, alg); ok {
		return k, nil
	}
	if now.Sub(ks.lastRefetch) >= ks.MinRefetch {
		ks.lastRefetch = now
		if err := ks.fetch(ctx); err == nil {
			if k, ok := ks.lookup(kid, alg); ok {
				return k, nil
			}
		}
	}
	return nil, tokenErr(ClassUnknownKey, "no key %q for %s", kid, alg)
}

func (ks *KeySet) lookup(kid, alg string) (crypto.PublicKey, bool) {
	if kid != "" {
		k, ok := ks.keys[kid]
		if ok && (k.alg == "" || k.alg == alg) {
			return k.pub, true
		}
		return nil, false
	}
	// No kid in the token: acceptable only if exactly one key fits the algorithm.
	var found crypto.PublicKey
	n := 0
	for _, id := range ks.order {
		k := ks.keys[id]
		if keyFitsAlg(k.pub, alg) && (k.alg == "" || k.alg == alg) {
			found = k.pub
			n++
		}
	}
	return found, n == 1
}

func keyFitsAlg(pub crypto.PublicKey, alg string) bool {
	switch pub.(type) {
	case *rsa.PublicKey:
		return alg == "RS256" || alg == "PS256"
	case *ecdsa.PublicKey:
		return alg == "ES256"
	case ed25519.PublicKey:
		return alg == "EdDSA"
	}
	return false
}

// VerifyJWT checks the structure, the algorithm and the signature of a JWT and
// returns its claims. It checks no claim: issuer, audience and times are the
// caller's, because they differ between an ID token and an access token.
func VerifyJWT(ctx context.Context, raw string, ks *KeySet) (Claims, error) {
	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		return nil, tokenErr(ClassMalformed, "not a compact JWS")
	}
	hb, err1 := b64(parts[0])
	pb, err2 := b64(parts[1])
	sig, err3 := b64(parts[2])
	if err1 != nil || err2 != nil || err3 != nil {
		return nil, tokenErr(ClassMalformed, "bad base64")
	}
	var h jwtHeader
	if err := json.Unmarshal(hb, &h); err != nil {
		return nil, tokenErr(ClassMalformed, "bad header")
	}
	allowed := false
	for _, a := range AllowedAlgs {
		if h.Alg == a {
			allowed = true
		}
	}
	if !allowed {
		return nil, tokenErr(ClassBadAlg, "algorithm %q is not accepted", h.Alg)
	}
	pub, err := ks.Key(ctx, h.Kid, h.Alg)
	if err != nil {
		return nil, err
	}
	signed := []byte(parts[0] + "." + parts[1])
	if !verifySig(pub, h.Alg, signed, sig) {
		return nil, tokenErr(ClassBadSignature, "signature does not verify")
	}
	var c Claims
	dec := json.NewDecoder(strings.NewReader(string(pb)))
	if err := dec.Decode(&c); err != nil {
		return nil, tokenErr(ClassMalformed, "bad payload")
	}
	return c, nil
}

func verifySig(pub crypto.PublicKey, alg string, signed, sig []byte) bool {
	switch alg {
	case "RS256", "PS256":
		k, ok := pub.(*rsa.PublicKey)
		if !ok {
			return false
		}
		sum := sha256.Sum256(signed)
		if alg == "RS256" {
			return rsa.VerifyPKCS1v15(k, crypto.SHA256, sum[:], sig) == nil
		}
		return rsa.VerifyPSS(k, crypto.SHA256, sum[:], sig, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash}) == nil
	case "ES256":
		k, ok := pub.(*ecdsa.PublicKey)
		if !ok || k.Curve != elliptic.P256() || len(sig) != 64 {
			return false
		}
		sum := sha256.Sum256(signed)
		return ecdsa.Verify(k, sum[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:]))
	case "EdDSA":
		k, ok := pub.(ed25519.PublicKey)
		return ok && ed25519.Verify(k, signed, sig)
	}
	return false
}
