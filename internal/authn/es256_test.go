package authn_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authn"
)

func TestES256KeysAreValidatedAndUsed(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	b := base64.RawURLEncoding.EncodeToString
	jwk := map[string]string{"kty": "EC", "crv": "P-256", "kid": "ec1", "alg": "ES256", "use": "sig",
		"x": b(key.X.FillBytes(make([]byte, 32))), "y": b(key.Y.FillBytes(make([]byte, 32)))}
	bad := map[string]string{"kty": "EC", "crv": "P-256", "kid": "bad", "alg": "ES256", "use": "sig",
		"x": b(key.X.FillBytes(make([]byte, 32))), "y": b(make([]byte, 32))} // not on the curve
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{jwk, bad}})
	}))
	defer srv.Close()
	ks := &authn.KeySet{URL: srv.URL, Client: srv.Client()}

	sign := func(kid string) string {
		h, _ := json.Marshal(map[string]string{"alg": "ES256", "kid": kid})
		c, _ := json.Marshal(map[string]string{"sub": "x"})
		signed := b(h) + "." + b(c)
		sum := sha256.Sum256([]byte(signed))
		r, s, err := ecdsa.Sign(rand.Reader, key, sum[:])
		if err != nil {
			t.Fatal(err)
		}
		sig := append(r.FillBytes(make([]byte, 32)), s.FillBytes(make([]byte, 32))...)
		return signed + "." + b(sig)
	}
	if _, err := authn.VerifyJWT(context.Background(), sign("ec1"), ks); err != nil {
		t.Errorf("a valid ES256 token: %v", err)
	}
	if _, err := authn.VerifyJWT(context.Background(), sign("bad"), ks); err == nil {
		t.Error("a key that is not on the curve was used")
	}
}
