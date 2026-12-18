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
who may sign in at all. A new user owns nothing and sees nothing until they are granted something (below).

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

## Who may see what

The owner of a source is its administrator, with no grant. Everyone else gets **grants**
on a source or on a subtree of it, for themselves or for a group.

```
cafi-server group add household
cafi-server group join household partner
cafi-server grant add  --group household --source home --role curator
cafi-server grant add  --user partner --source home --path Perso --deny --all      # a hidden subtree
cafi-server grant list --source home
cafi-server grant list --effective --user partner      # what she can do, per source, and why
cafi-server grant rm 7
```

| permission | allows |
|---|---|
| `browse` | folder tree, file names and paths, statistics, verdicts, projects, duplicate clusters, search over names |
| `content` | extracted text and metadata, search inside content (implies `browse` on the same subtree) |
| `decide` | human decisions on folders, validations, priorities, taxonomy edits |
| `plan`, `approve` | tidy plans and their approval (spec 09; nothing implies `approve`) |
| `admin` | sources, grants, groups, tokens; the server-side path of a source; theme consolidation |

Roles are presets: `viewer` = browse; `reader` = browse+content; `curator` = reader+decide+plan;
`approver` = curator+approve; `admin` = all.

- **Deny always wins.** A deny on `Perso` hides `Perso/**` from that user whatever they are granted,
  directly or through a group (so deny the *user*, not the group both people belong to). A deny of
  `content` alone hides what is inside files and keeps their names; a deny of `browse` hides both.
- **A hidden subtree is not shown at all**: it is "not found" like a folder that does not exist, it is
  missing from every list, search and facet, and the figures of the folders above it (file and folder
  counts, sizes, file types, modification dates, project counts), the dashboard, the review counts
  and the duplicate figures leave it out. Nothing tells the viewer that something is hidden.
  (Provisional: D150.)
- **A grant on a subtree shows that subtree as the whole tree** (`roots` in `GET /api/v1/sources`),
  with no parent above it and totals of its own.
- A web token can be narrowed, and can only reduce what its user has:
  `cafi-server webtoken create partner --narrow home:Documents:browse,content`. A `read` token never
  exceeds browse and content. Disabling a user stops their tokens within a minute.
- **Groups** come from the provider: `[[auth.group_map]]` maps provider groups to Cafi groups, kept
  exactly in step at every login and revalidation; groups and members an administrator made by hand are
  never touched.

Known limits: a subtree's visibility is decided by its folder path, so a file is hidden with its folder;
search scores (BM25) are computed over the whole index, so two copies of the same corpus with and without
the hidden files can rank differently; the classification pipeline works on every source as the system, and
the model's few-shot examples may come from decisions on other sources (D152).

## Who decided, disagreements, undo and the audit log

- Every **human** decision records its author (`decided_by`, shown as `decided_by` in the API; markers and
  models have none) and, for a bulk action, its `batch_id`. Decisions made before there were several users
  are the source owner's.
- **Two people deciding the same folder.** The latest human decision is the effective one (`last_writer`, the
  default) and the disagreement is shown: `GET /api/v1/classification/conflicts` lists the folders where the
  latest decision of each author differs in kind or theme (case, accents and a plural *s* do not count), and the
  folder's classification detail carries the same under `conflict`. A new decision by either side closes it;
  both stay in the history. `cafi-server policy owner_priority --source home` makes a decision of the owner (or of
  an administrator of the source) outrank the others until they change it; theirs are then shown as the other
  side of a conflict. (`quorum` is v2.) Tidy operations built on a disputed decision will be blocked (spec 09).
- **Undo** never rewrites history: `POST /api/v1/decisions/{id}/undo` appends an undo, the decision stops being the
  effective one and the previous verdict, human or not, is effective again. Only its author or an administrator of
  the source can undo it, only while it is still the folder's effective decision (`409` otherwise), and a model's decision
  cannot be undone. `POST /api/v1/decision-batches/{id}/undo` undoes a bulk action node by node and reports the
  ones it left alone because someone decided them since.
- **Audit log.** The server records, in an append-only table (`UPDATE` and `DELETE` are refused by a trigger), the
  security-relevant actions: `login`, `login_denied`, `logout`, `session_revoked`, `bearer_rejected` (a failure class),
  `user_provisioned`, `identity_linked`, `group_synced`, `grant_added`, `grant_removed`, `user_disabled`,
  `user_enabled`, `source_added`, `policy_changed`, `token_created`, `token_revoked`, `decision`, `undo`,
  `conflict_resolved`, `content_read` (a search that reads content: its mode and a digest of the query).
  Each row says when, who, how (`session:<id prefix>`, `idp_token`, `web_token:<name>`, `cli`, `system`), the source and
  the path prefix concerned, the address of the connection, and a small subject of identifiers and counts. **Never file
  content, an excerpt, a query text, a theme or a token.** Read it with `GET /api/v1/audit` (as an administrator: rows
  about the sources one administers entirely, and the rows that concern no source) or `?format=jsonl` for a collector;
  everyone reads their own with `GET /api/v1/audit/mine`. Rows leave only through `cafi-server audit purge --older-than
  400d`, which refuses a shorter retention unless told (`--allow-short`) and records itself. The address is the
  connection's; a proxy header is not trusted yet. A flood of invalid tokens writes one `bearer_rejected` row each:
  rate-limit unauthenticated traffic at the proxy.
- `cafi-server user disable|enable <name>` ends a user's sessions and stops their tokens.
