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
   Any string of the file may instead be `${NAME}`, replaced by that environment variable when the
   file is loaded (`public_url = "${CAFI_PUBLIC_URL}"`, `issuer = "${CAFI_OIDC_ISSUER}"`,
   `login_groups = ["${CAFI_LOGIN_GROUP}"]`): one file then serves every deployment. An unset or empty
   variable is an error naming it, at startup and in `auth check`; it is never read as an empty
   value. Secrets keep to the `*_env` settings, which are not expanded and never printed.
3. `cafi-server auth check` discovers the provider and prints what it will use (endpoints, key ids,
   algorithms, the redirect URIs to allow). No secret is printed.
4. Start the server. It starts even if the provider is down: login answers `503
   auth_unavailable` until it is back (retried every 5 s), live sessions and web tokens keep
   working. The same holds when the provider dies **after** the server started: the discovery
   document is fetched again at most every 5 s, and while it does not answer
   `GET /api/v1/auth/config` reports `oidc.status: "unavailable"` and `GET /auth/login` answers
   `503 auth_unavailable` with `Retry-After`, instead of redirecting the browser to an
   authorization endpoint that does not answer. When the provider is back, login works again
   with no restart (the endpoints discovered at boot are kept). A screen that offers the sign-in
   button should read `status` first (D304).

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
who may sign in at all. A new user owns nothing and sees nothing until they add a source or receive a space (below).

## What the server guarantees

- The browser holds one `HttpOnly` cookie, never a token. Sessions live server-side with an
  absolute lifetime (168 h), an idle lifetime (24 h) and a revalidation every 15 minutes: the
  refresh token is exchanged and `login_groups` re-checked, so removing someone at the provider
  ends their session within that delay. A provider that cannot be reached does not end sessions.
- Login is the authorization-code flow with PKCE (S256), `state` and `nonce`, bound to the
  browser by a short-lived cookie, single use. `return` accepts only paths of this site.
  Open Cafi at its `public_url` and sign in from there: the provider sends the browser back to that
  address (the registered redirect URI) and cookies are kept per host name, so a sign-in started
  on `localhost` cannot finish on `127.0.0.1`. The callback then answers `403 login_denied` naming the address to use.
- The cookies are named `cafi_session` and `cafi_flow` (`__Host-` in front on https), followed by
  `_<port>` when `public_url` names a port: a browser keeps cookies per host name, whatever the
  port, so two instances on one host (`127.0.0.1:18080` and `127.0.0.1:18082`) must not share names.
  Changing the port of `public_url` signs everyone out once.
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

## Who may see what

**Each source has exactly one owner, and each person's sources are their own private organization.** The taxonomy,
vocabulary and corrections, projects, duplicate clusters and reviews, tidy plans, rules, decisions, triage figures, audit
trail, derived data (extracted text, embeddings, previews) and jobs of a person concern their sources only. Nobody
administers, reads, decides on or undoes anything on another person's sources: there are no grants, no groups and no
delegation (migration 00080 deletes the old access list and the group synchronisation is gone; `[[auth.group_map]]`
is no longer read). A new user owns nothing and sees nothing. Anything outside what a credential reaches is
**not found**, never "forbidden": folders, blobs, clusters, categories, decisions.

What a person gives others is a **space** ([docs/spaces.md](spaces.md)): a named selection of their own files, shared
read-only to individual members as *metadata* (names, sizes, types, dates) or *content* (also search inside the files,
previews and the original). Only the owner writes; members cannot re-share. Received spaces are kept apart from the
member's own organization and are never merged into it.

| permission | allows (on the owner's own sources) |
|---|---|
| `browse` | folder tree, file names and paths, statistics, verdicts, projects, duplicate clusters, search over names |
| `content` | extracted text and metadata, search inside content, previews and the original (implies `browse`) |
| `decide` | human decisions on folders, validations, priorities, taxonomy edits |
| `plan`, `approve` | tidy plans and their approval (spec 09) |
| `admin` | sources, machine tokens, theme consolidation, spaces |

The owner holds all of them on their sources. They only matter for a **narrowed credential**:

- A web token can be narrowed, and can only reduce what its user has:
  `cafi-server webtoken create partner --narrow home:Documents:browse,content`. A narrowing that names a source the user does
  not own, or an empty one, gives nothing: it never adds and never widens. A `read` token never exceeds browse and content
  and cannot change anything. Disabling a user stops their tokens within a minute.
- A narrowed credential reaches **no space** (neither the ones it owns nor the ones it received) and cannot create
  one: spaces speak of all of a person's sources. `can_manage_spaces` in `GET /api/v1/session` says whether the
  credential may manage them.
- A machine token (the client's) reaches the sources it is bound to, which must be its user's; no binding means no source.
- A hidden subtree of a narrowed credential is not shown at all: "not found", missing from every list, search and facet,
  and the figures of the folders above it leave it out.

Known limits: a subtree's visibility is decided by its folder path, so a file is hidden with its folder;
search scores (BM25) are computed over the whole index; the classification pipeline works on every source as the
system but writes only to its source's owner.

### Upgrading a shared installation (migration 00080)

An installation made with the shared-inventory release (00060–00067) upgrades in place. The owner keeps everything:
the inventory, what was derived from it (extracted text, embeddings, verdicts), the OIDC identity and session, the
machine token and its binding. Nothing is re-hashed. If two users held the same digest, each gets their own blob row
and the old derivatives of that digest stay on a pathless row nobody reads, rather than going to whichever user came
first. A machine token bound to somebody else's source loses that binding, and the old grants are deleted for good
(downgrading does not bring them back).

## Who decided, disagreements, undo and the audit log

- Every **human** decision records its author (`decided_by`, shown as `decided_by` in the API; markers and
  models have none) and, for a bulk action, its `batch_id`. Decisions made before there were several users
  are the source owner's.
- **One person decides a source's folders**: its owner. Every decision is attributed to them (the authority is the
  credential's own user and cannot be exercised in another user's name), the latest is effective and the earlier ones
  stay in the history. `GET /api/v1/classification/conflicts` is kept for decisions made before the ownership change
  by several people on one source (it is empty afterwards).
- **Undo** never rewrites history: `POST /api/v1/decisions/{id}/undo` appends an undo, the decision stops being the
  effective one and the previous verdict, human or not, is effective again. Only its author, the owner,
  can undo it, only while it is still the folder's effective decision (`409` otherwise), and a model's decision
  cannot be undone. `POST /api/v1/decision-batches/{id}/undo` undoes a bulk action node by node and reports the
  ones it left alone because someone decided them since.
- **Audit log.** The server records, in an append-only table (`UPDATE` and `DELETE` are refused by a trigger), the
  security-relevant actions: `login`, `login_denied`, `logout`, `session_revoked`, `bearer_rejected` (a failure class),
  `user_provisioned`, `identity_linked`, `user_disabled`,
  `user_enabled`, `source_added`, `policy_changed`, `token_created`, `token_revoked`, `decision`, `undo`,
  `conflict_resolved`, `space_created`, `space_renamed`, `space_deleted`, `space_member_set`, `space_member_removed`, `space_item_added`, `space_item_removed`, `file_downloaded` (on the owner's source, with who), `download_denied`, `preview_denied`, `content_read` (a search that reads content: its mode and a digest of the query).
  Each row says when, who, how (`session:<id prefix>`, `idp_token`, `web_token:<name>`, `cli`, `system`), the source and
  the path prefix concerned, the address of the connection, and a small subject of identifiers and counts. **Never file
  content, an excerpt, a query text, a theme or a token.** Read it with `GET /api/v1/audit` (rows about the sources you own, whoever acted
  on them, and your own rows that concern no source) or `?format=jsonl` for a collector;
  everyone reads their own with `GET /api/v1/audit/mine`. Rows leave only through `cafi-server audit purge --older-than
  400d`, which refuses a shorter retention unless told (`--allow-short`) and records itself. The address is the
  connection's; a proxy header is not trusted yet. A flood of invalid tokens writes one `bearer_rejected` row each:
  rate-limit unauthenticated traffic at the proxy.
- `cafi-server user disable|enable <name>` ends a user's sessions and stops their tokens.
