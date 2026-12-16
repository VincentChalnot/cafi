# Sign-in and users

Cafi has two kinds of caller. **Machines** (the scan client) use per-source machine tokens
over gRPC and are not users. **People** sign in through an OIDC identity provider
(Authentik is the reference; Keycloak, Zitadel, Google and others speak the same protocol), or,
for automation and as a break-glass, use web tokens. The design is
[spec 11](specs/11-identity-and-multi-user.md); this page is the operator's view of what is
implemented.

Nothing changes for a single-user deployment that sets no `CAFI_AUTH_FILE`.

## Set it up

1. At the provider create an OIDC application (confidential client, authorization code with
   PKCE) with the redirect URIs `https://<public_url>/auth/callback` and
   `https://<public_url>/auth/logout/callback`, scopes `openid profile email offline_access`
   and a `groups` claim. Give the signing key an RS256, PS256, ES256 or EdDSA algorithm:
   Cafi refuses HS256 (a confidential client's secret must not be able to forge tokens).
2. Copy `config/auth.toml`, set `public_url`, `issuer`, `client_id` and `login_groups`, and point
   `CAFI_AUTH_FILE` at it. The secrets come from the environment: `CAFI_OIDC_CLIENT_SECRET`
   and `CAFI_SESSION_KEY` (`openssl rand -base64 32`).
3. `cafi-server auth check` discovers the provider and prints what it will use (endpoints, key ids,
   algorithms, the redirect URIs to allow). No secret is printed.
4. Start the server. It starts even if the provider is down: login answers `503
   auth_unavailable` until it is back (retried every 5 s), live sessions and web tokens keep
   working.

## Your existing user

Sources created before OIDC belong to a user with no identity at the provider. Tell Cafi who
that is, then sign in once:

```
cafi-server auth adopt --user vincent --email vincent@example.net
# or, exact:  --sub <subject claim at the provider>
```

The next login with that subject, or that e-mail **if the provider says it is verified** (or if
`trust_email = true`), *is* that user, once: the link is consumed. Other first logins create
a user (`provisioning = "jit"`) or are refused (`pre_provisioned_only`); `login_groups` decides
who may sign in at all. Rights over the sources are the next milestone: until then a signed-in user
has the same access a web token of that user has, and a new user owns nothing.

## What the server guarantees

- The browser holds one `HttpOnly` cookie, never a token. Sessions live server-side with an
  absolute lifetime (168 h), an idle lifetime (24 h) and a revalidation every 15 minutes: the
  refresh token is exchanged and `login_groups` re-checked, so removing someone at the provider
  ends their session within that delay. A provider that cannot be reached does not end sessions.
- Login is the authorization-code flow with PKCE (S256), `state` and `nonce`, bound to the
  browser by a short-lived cookie, single use. `return` accepts only paths of this site.
- State-changing requests of a session need the CSRF token and a same-origin `Origin`.
- Signing out ends the session here and at the provider (RP-initiated logout).
- Access tokens presented as `Authorization: Bearer` are validated as a resource server:
  signature against the published keys, `iss`, `aud`, expiry, `nbf` (with `clock_skew`), and scope
  `cafi:api`. Discovery, the key set and the signature checks are
  [go-oidc](https://github.com/coreos/go-oidc)'s, the code flow and refresh are
  [x/oauth2](https://pkg.go.dev/golang.org/x/oauth2)'s. go-oidc follows key rotation by refetching the
  JWKS when no cached key verifies a token (concurrent fetches are shared, no lock is held during
  the fetch) and keeps keys until then: a key withdrawn at the provider keeps verifying until the
  next refetch, and **every token with an unknown key id costs one JWKS request to the provider**.
  Rate-limit unauthenticated traffic to `/api/` at the reverse proxy.
- Refresh tokens are stored encrypted (AES-GCM, `CAFI_SESSION_KEY`); session ids are stored hashed.

`cafi-server auth purge-sessions` deletes what has expired (the server also does it hourly).
