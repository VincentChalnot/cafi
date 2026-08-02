package auth

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

// Machine-token wire format (foundations §2):
//
//	cafi_<token_id_base36>_<43-char base64url secret>
//
// The id is the existing tokens.id, base36-encoded. The secret is 32 random
// bytes, base64url-encoded without padding (43 chars). The prefix makes tokens
// greppable in logs and recognisable in secret scanners.
//
// The bcrypt hash is of the secret alone, so it can be computed before the
// token id is assigned by the database.
const (
	tokenPrefix = "cafi_"
	secretBytes = 32
)

// GenerateSecret produces a fresh base64url secret and its bcrypt hash.
func GenerateSecret() (secret, hash string, err error) {
	b := make([]byte, secretBytes)
	if _, err := rand.Read(b); err != nil {
		return "", "", fmt.Errorf("generating token secret: %w", err)
	}
	secret = base64.RawURLEncoding.EncodeToString(b) // 43 chars, no padding
	h, err := bcrypt.GenerateFromPassword([]byte(secret), bcrypt.DefaultCost)
	if err != nil {
		return "", "", fmt.Errorf("hashing token secret: %w", err)
	}
	return secret, string(h), nil
}

// FormatToken assembles the wire-format token from a token id and secret.
func FormatToken(id int, secret string) string {
	return tokenPrefix + strconv.FormatInt(int64(id), 36) + "_" + secret
}

// ParseToken splits a wire-format token into its id and secret. It returns
// ok=false if the token lacks the prefix or shape, without touching the
// database, so non-machine tokens (e.g. web JWTs) are rejected cheaply.
func ParseToken(token string) (id int, secret string, ok bool) {
	if !strings.HasPrefix(token, tokenPrefix) {
		return 0, "", false
	}
	rest := token[len(tokenPrefix):]
	// Split on the first '_': the id is base36 (0-9a-z, no underscore), so the
	// first separator bounds it. The secret that follows is base64url and may
	// itself contain '_', so only the first separator splits the two fields.
	idx := strings.IndexByte(rest, '_')
	if idx <= 0 {
		return 0, "", false
	}
	parsed, err := strconv.ParseInt(rest[:idx], 36, 64)
	if err != nil || parsed <= 0 {
		return 0, "", false
	}
	secret = rest[idx+1:]
	if secret == "" {
		return 0, "", false
	}
	return int(parsed), secret, true
}
