package authn

import (
	"bytes"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
)

// Config is the authentication configuration (CAFI_AUTH_FILE, spec 11 §2.1).
// Secrets are read from the environment variables the file names, never from
// the file itself. Any other string may reference an environment variable as
// ${NAME}, expanded when the file is loaded (see expandConfig).
type Config struct {
	Auth struct {
		// PublicURL is the origin users see: redirect URIs and cookies derive from it.
		PublicURL string `toml:"public_url"`
		// SessionKeyEnv names the variable holding the 32-byte base64 key that
		// encrypts refresh tokens at rest (default CAFI_SESSION_KEY).
		SessionKeyEnv string `toml:"session_key_env"`

		OIDC    *OIDC       `toml:"oidc"`
		Session SessionConf `toml:"session"`
		// GroupMap maps provider groups to Cafi groups (applied by I2).
		GroupMap []GroupMapping `toml:"group_map"`
	} `toml:"auth"`
}

// OIDC configures the provider.
type OIDC struct {
	Issuer          string   `toml:"issuer"`
	ClientID        string   `toml:"client_id"`
	ClientSecretEnv string   `toml:"client_secret_env"`
	Scopes          []string `toml:"scopes"`
	Audiences       []string `toml:"audiences"`
	UsernameClaim   string   `toml:"username_claim"`
	EmailClaim      string   `toml:"email_claim"`
	NameClaim       string   `toml:"name_claim"`
	GroupsClaim     string   `toml:"groups_claim"`
	// RequireEmailVerified refuses a login whose e-mail is not verified.
	RequireEmailVerified bool `toml:"require_email_verified"`
	// TrustEmail declares the provider's e-mails verified although it does not
	// say so (Authentik often omits email_verified): needed by adoption by e-mail.
	TrustEmail bool `toml:"trust_email"`
	// LoginGroups are the provider groups allowed in at all (empty: any user the
	// provider authenticates).
	LoginGroups []string `toml:"login_groups"`
	// Provisioning is "jit" or "pre_provisioned_only".
	Provisioning string `toml:"provisioning"`
	// LinkByEmail adopts an existing user without a pending link when the
	// verified e-mail matches (bootstrap only).
	LinkByEmail bool   `toml:"link_by_email"`
	ClockSkew   string `toml:"clock_skew"`
}

// SessionConf is the lifetime of browser sessions.
type SessionConf struct {
	AbsoluteTTL     string `toml:"absolute_ttl"`
	IdleTTL         string `toml:"idle_ttl"`
	RevalidateAfter string `toml:"revalidate_after"`
}

// GroupMapping maps a provider group to a Cafi group and the role it carries.
type GroupMapping struct {
	ClaimGroup string `toml:"claim_group"`
	Group      string `toml:"group"`
	Role       string `toml:"role"`
}

// Settings are the validated, defaulted settings the service runs with.
type Settings struct {
	PublicURL string
	Secure    bool // the public URL is https: cookies are __Host- and Secure
	OIDC      OIDC
	Enabled   bool

	ClockSkew                             time.Duration
	AbsoluteTTL, IdleTTL, RevalidateAfter time.Duration
	ClientSecret                          string
	SessionKey                            []byte
	GroupMap                              []GroupMapping
}

// LoadConfig reads and validates a configuration file. An empty path yields
// settings with OIDC disabled (web tokens only: the deployments of before).
func LoadConfig(path string, getenv func(string) string) (*Settings, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	if path == "" {
		return &Settings{}, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading the auth file: %w", err)
	}
	return ParseConfig(data, path, getenv)
}

// ParseConfig validates configuration text. getenv resolves the secrets and
// the ${NAME} references.
func ParseConfig(data []byte, name string, getenv func(string) string) (*Settings, error) {
	var c Config
	dec := toml.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		var strict *toml.StrictMissingError
		if errors.As(err, &strict) {
			return nil, fmt.Errorf("auth file %s: unknown settings:\n%s", name, strict.String())
		}
		return nil, fmt.Errorf("auth file %s: %w", name, err)
	}
	if err := expandConfig(&c, getenv); err != nil {
		return nil, fmt.Errorf("auth file %s: %w", name, err)
	}
	a := c.Auth
	s := &Settings{GroupMap: a.GroupMap}
	if a.OIDC == nil {
		return s, nil
	}
	o := *a.OIDC
	if o.Issuer == "" || o.ClientID == "" {
		return nil, fmt.Errorf("auth file %s: [auth.oidc] needs issuer and client_id", name)
	}
	iu, err := url.Parse(o.Issuer)
	if err != nil || iu.Host == "" || (iu.Scheme != "https" && iu.Scheme != "http") {
		return nil, fmt.Errorf("auth file %s: issuer %q is not a URL", name, o.Issuer)
	}
	if a.PublicURL == "" {
		return nil, fmt.Errorf("auth file %s: [auth] public_url is required with OIDC", name)
	}
	pu, err := url.Parse(a.PublicURL)
	if err != nil || pu.Host == "" || (pu.Scheme != "https" && pu.Scheme != "http") || (pu.Path != "" && pu.Path != "/") {
		return nil, fmt.Errorf("auth file %s: public_url %q must be an origin such as https://cafi.example.net", name, a.PublicURL)
	}
	s.PublicURL = strings.TrimRight(a.PublicURL, "/")
	s.Secure = pu.Scheme == "https"
	if o.ClientSecretEnv != "" {
		s.ClientSecret = getenv(o.ClientSecretEnv)
		if s.ClientSecret == "" {
			return nil, fmt.Errorf("auth file %s: $%s (client_secret_env) is empty", name, o.ClientSecretEnv)
		}
	}
	keyEnv := a.SessionKeyEnv
	if keyEnv == "" {
		keyEnv = "CAFI_SESSION_KEY"
	}
	if s.SessionKey, err = ParseKey(getenv(keyEnv)); err != nil {
		return nil, fmt.Errorf("auth file %s: $%s: %w", name, keyEnv, err)
	}
	if len(o.Scopes) == 0 {
		o.Scopes = []string{"openid", "profile", "email", "offline_access"}
	}
	hasOpenID := false
	for _, sc := range o.Scopes {
		if sc == "openid" {
			hasOpenID = true
		}
	}
	if !hasOpenID {
		return nil, fmt.Errorf("auth file %s: scopes must include openid", name)
	}
	if len(o.Audiences) == 0 {
		o.Audiences = []string{o.ClientID}
	}
	def := func(p *string, v string) {
		if *p == "" {
			*p = v
		}
	}
	def(&o.UsernameClaim, "preferred_username")
	def(&o.EmailClaim, "email")
	def(&o.NameClaim, "name")
	def(&o.GroupsClaim, "groups")
	def(&o.Provisioning, "jit")
	if o.Provisioning != "jit" && o.Provisioning != "pre_provisioned_only" {
		return nil, fmt.Errorf("auth file %s: provisioning must be jit or pre_provisioned_only", name)
	}
	dur := func(field, v, def string) (time.Duration, error) {
		if v == "" {
			v = def
		}
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return 0, fmt.Errorf("auth file %s: %s %q is not a positive duration (such as 168h)", name, field, v)
		}
		return d, nil
	}
	if s.ClockSkew, err = dur("clock_skew", o.ClockSkew, "60s"); err != nil {
		return nil, err
	}
	if s.AbsoluteTTL, err = dur("absolute_ttl", a.Session.AbsoluteTTL, "168h"); err != nil {
		return nil, err
	}
	if s.IdleTTL, err = dur("idle_ttl", a.Session.IdleTTL, "24h"); err != nil {
		return nil, err
	}
	if s.RevalidateAfter, err = dur("revalidate_after", a.Session.RevalidateAfter, "15m"); err != nil {
		return nil, err
	}
	for _, m := range a.GroupMap {
		if m.ClaimGroup == "" || m.Group == "" {
			return nil, fmt.Errorf("auth file %s: a group_map entry needs claim_group and group", name)
		}
	}
	s.OIDC, s.Enabled = o, true
	return s, nil
}
