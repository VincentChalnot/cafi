# Identity and multi-user — OIDC first

> **Superseded in part (D240–D245).** Grants, groups, group synchronisation (`[[auth.group_map]]`), the decision policy
> and administrator undo of §§1.2–1.4, 2.4 and 3 are **not implemented and no longer planned**: a source has one owner,
> each person's sources are a private organization, and people share through read-only spaces
> ([docs/spaces.md](../spaces.md)). Identity (§2), sessions, web-token narrowing, token ceilings and the audit log stand.

Status: specification, nothing here is implemented. Milestones `I1`…`I6`; `I1`–`I5` are **v1**
(household), `I6` and the items marked **v2** come later (company). Decisions D139–D144 in
`docs/decisions.md`. Spec 09 (tidy plan) and spec 10 (triage) use the permissions defined here.

Today Cafi has one kind of person: a **user** row owning sources, with web tokens (HS256 JWT with a
revocation list, scope `read`/`admin`) minted by the admin CLI, and machine tokens for the scan
clients. That is enough for one person. The next phase is **a household** (Vincent and his partner)
and later a **company**: several people on the same sources, each with their own decisions, some
folders private, and agents (MCP) reading the archive on their behalf.

The product decision is that **identity comes from a standard OIDC provider**, whoever it is
(Authentik at home — the reference and the tested one —, any other later). Cafi does not store
passwords and does not invent a second login mechanism.

## 0. Who authenticates how

| actor | mechanism | notes |
|---|---|---|
| **A person in a browser** | OIDC authorization code + PKCE, run **by the Cafi server (BFF)**; the browser only holds an `HttpOnly` session cookie | §3; no token in `localStorage`, ever |
| **A person on a command line** (`cafi-client login`, tidy executor, v2) | OIDC **device authorization grant** (RFC 8628), then the IdP access token as a bearer | §4.1 |
| **Automation** (scripts, CI, a cron job) | Cafi **web tokens** (existing), bound to a user, narrowed, revocable | §4.2, kept as is |
| **An MCP client** (an agent) | **OAuth 2.1** as in the MCP authorization spec: the IdP is the authorization server, Cafi a **resource server** validating JWT access tokens | §4.3, §8 |
| **A scan client** (`cafi-client scan`, gRPC) | the existing **per-source client token** | §4.4: *machines, not users*; unchanged |
| **The break-glass admin** | `cafi-server webtoken create` on the host (needs the database/secret) | works with the IdP down |

One validator (`auth.Principal` resolution, §1) serves the cookie, the IdP bearer token and the web token;
everything after it (grants, audit) is identical whichever door the request came through.

**Dropped: Tailscale identity headers** (`Tailscale-User-Login`…). A header trusted from a proxy is a
second, weaker mechanism (anything that can reach the port without the proxy is anyone), it does not
exist for the company case, and it would have to be maintained and tested beside OIDC. A deployment
can still *reach* Cafi through Tailscale (a network layer, orthogonal) and sign in through its IdP.
There is no "no-IdP" mode in v1 beyond the break-glass web token; if one is ever wanted for tiny
deployments, the simplest answer is a local single-user mode, to be decided then (D139).

## 1. Model

```
org ──< user ──< identity (issuer, subject)
 │        └──< group_members >── group
 │
 ├──< source ──< grant (principal: user|group, subtree, effect, permissions)
 └──< audit_log

user ──< session (cookie)        user ──< web_token (automation)
source ──< client token (machine) — unrelated to users
```

- **org**: the tenant. v1 has exactly one (`default`); the column exists on everything it will need to
  scope (§7).
- **user**: a person. Created at first login (JIT) or by an admin; `username` unique per org,
  `display_name`, `email`, `disabled_at`.
- **identity**: `(issuer, subject)` → user. **The link is the issuer and the `sub`**, never the e-mail
  (an IdP-side e-mail change must not hand an account over). An admin can adopt an existing user
  (Vincent's current `vincent` row, which owns the sources) by linking his first login to it (§2.3).
- **group**: a named set of users in the org (`household`, `partners`, `accounting`). Members come from
  the IdP groups claim (§2.4) and/or are set by an admin.
- **permissions** (the whole vocabulary):

| permission | allows |
|---|---|
| `browse` | folder tree, folder and file **names and paths**, statistics, classification verdicts, projects, duplicate clusters, search over names — everything except content |
| `content` | extracted text, excerpts, search inside content, **previews** (spec 10 §G); implies `browse` on the same subtree |
| `decide` | human decisions, validations, project states, taxonomy edits, dedup reviews (spec 10) |
| `plan` | create and edit tidy plans, accept/reject operations (spec 09) |
| `approve` | approve a plan revision for execution (spec 09 §6.3) — **never implied by anything else** |
| `admin` | manage sources, grants, groups, users, tokens, the audit log |

Roles are presets, stored as grants of these permissions: `viewer` = `browse`; `reader` = `browse`+`content`;
`curator` = `reader`+`decide`+`plan`; `approver` = `curator`+`approve`; `admin` = all.

- **grant**: `(principal, source, path_prefix, effect, permissions)`. `path_prefix = ''` is the whole
  source. Prefixes are whole path elements, as in the scoped scan (D127).
- **principal** (the resolved caller): `{org, user, groups, via: session|idp_token|web_token, token_narrow, session_id, ip}`.

### 1.1 Evaluation

For a request, the **scope** is compiled once from the principal into
`authz.Scope{ allow: map[source]→[]{prefix, perms}, deny: map[source]→[]prefix }`:

1. collect the grants of the user and of all their groups, allow and deny;
2. intersect with the token's narrowing when the credential is a web token or an MCP token (a token can only
   **reduce** what its user has);
3. a path is **visible** for permission *P* iff some allow grant with *P* covers it (longest prefix is not needed:
   allows are a union) and **no deny grant covers it** (deny always wins; a deny on `Perso` hides `Perso/**`).

Every query that returns user-visible rows takes the `Scope` and expresses it **in SQL** (one fragment,
`authz.SQL(scope, perm, alias)`), not in Go loops: lists, trees, search, duplicates, projects, review and
triage queues, plans, previews, exports, dashboard counts. Putting it in the data layer is the invariant (I-A1):
*there is no endpoint that fetches rows first and filters afterwards*, so pagination and counts are right and a
forgotten check is a compile error (functions take a `Scope`, there is no overload without).

**Aggregates and holes.** Folder rows hold *recursive* statistics. Under an allow-only grant rooted at `Documents`,
the user's tree starts at that folder and its numbers are its own: nothing leaks. A **deny hole** inside a visible
folder would leak its volume through the ancestors' totals, so ancestors are adjusted at query time:
`total − Σ totals of the hole roots directly below` (the hole roots are folder rows, so their statistics exist),
the MIME distribution and file counts likewise; the hole itself does not appear in `folders` listings (the child
count is adjusted). A hole root with a deny inside an allow inside a deny is evaluated by the same two rules
(nested holes are subtracted once, at their outermost). Search and cluster results exclude hidden paths; a
duplicate cluster is visible when at least one member path is visible and only visible paths are shown
(spec 08's rule, with the scope). **v1 ships allow grants and deny holes together** because "the partner cannot
see `Perso/`" is the first household requirement.

### 1.2 What exists today, mapped

| today | becomes |
|---|---|
| `users(username)` | `users` + `display_name`, `email`, `disabled_at`, `org_id` |
| `sources.user_id` (owner) | stays as `owner_user_id` and gives the owner an implicit `admin` grant on the source; `org_id` added; further access is by `grants` |
| every query joins `sources.user_id = $user` | the same queries take a `Scope` (sources the caller has any grant on, minus holes); a single-user deployment behaves exactly as before |
| `web_tokens(scope read/admin)` | kept; `read` = `browse`+`content`, `admin` = every permission the user has; plus optional `narrow` grants |
| `tokens` + `token_sources` (machine) | unchanged (§4.4) |

## 2. The OIDC provider

### 2.1 Configuration

`CAFI_AUTH_FILE` (TOML, secrets by environment variable only, never in the file):

```toml
[auth]
public_url      = "https://cafi.example.net"      # the origin users see; redirect URIs and cookies derive from it
session_secret_env = "CAFI_SESSION_KEY"            # 32 bytes, AEAD key for refresh tokens and flow cookies at rest

[auth.oidc]
issuer          = "https://auth.example.net/application/o/cafi/"   # discovery: <issuer>/.well-known/openid-configuration
client_id       = "cafi-web"
client_secret_env = "CAFI_OIDC_CLIENT_SECRET"       # confidential client
scopes          = ["openid", "profile", "email", "offline_access"]
audiences       = ["cafi-web", "cafi-api"]          # accepted `aud` of bearer access tokens (§4)
# claims mapping
username_claim  = "preferred_username"
email_claim     = "email"
name_claim      = "name"
groups_claim    = "groups"
require_email_verified = false                      # Authentik: usually no email_verified claim
login_groups    = ["cafi-users"]                    # IdP groups allowed in at all (empty: any authenticated user)
provisioning    = "jit"                             # jit | pre_provisioned_only
link_by_email   = false                             # adopt an existing local user on the first login (§2.3)
# how long the discovery document and the JWKS are cached; unknown `kid` triggers a refetch (rate-limited)
jwks_ttl        = "1h"
clock_skew      = "60s"

[auth.session]
absolute_ttl    = "168h"        # household default; a company sets 12h
idle_ttl        = "24h"
revalidate_after = "15m"        # how often the IdP is asked again (refresh token) so a disabled user/group change bites

[[auth.group_map]]               # §2.4
claim_group = "cafi-household"
group       = "household"
role        = "curator"          # a grant on the sources the group is attached to is made by an admin (§1)
```

Everything uses the **discovery document** (`authorization_endpoint`, `token_endpoint`, `jwks_uri`, `userinfo_endpoint`,
`end_session_endpoint`, `device_authorization_endpoint`, `introspection_endpoint`, `id_token_signing_alg_values_supported`)
and nothing is hard-coded for a vendor; Authentik is the *tested reference*, not a special case. If discovery fails
at start, the server **boots anyway** (web tokens and break-glass work), reports `auth.oidc: unavailable` in
`/healthz` details and `GET /api/v1/session` capabilities, and retries with backoff.

Algorithms accepted for JWTs: `RS256`, `ES256`, `EdDSA` (and `PS256`); **never** `none`, never `HS*` for
IdP-issued tokens (a confidential client secret must not become a signing key an attacker can use to forge).
(Authentik signs with HS256 *unless a signing key is selected on the provider* — §9 says to select one.)

### 2.2 Claims to user

At each login (and at each revalidation) the ID token and, when a claim is missing, the **userinfo** response give:
`sub` (required), username (`username_claim`, falling back to the local part of the email, then `sub`), email,
name, groups. The username is **unique-ified** (`vincent`, `vincent-2`) and then frozen: later changes at the IdP
change `display_name` and `email`, not the Cafi `username` that appears in logs and URLs. `email_verified=false`
is refused only when `require_email_verified`.

### 2.3 Provisioning and adopting existing users

- `jit`: the first successful login of an allowed user creates the user (role `none`: they can authenticate and see
  nothing until a grant exists; the group map and the admin decide). `pre_provisioned_only`: only identities an admin
  created (`cafi-server user add alice --identity issuer|sub` or `--email`) can log in.
- **The first login of Vincent**: his row `vincent` owns every source. Adoption: `cafi-server auth adopt --user vincent
  --email vincent@example.net` (or `--sub …`) links the next login with that e-mail (or `sub`) to the existing user;
  or `link_by_email = true` for a one-time bootstrap. `link_by_email` links **only** when the claim is
  `email_verified` or the IdP is declared `trust_email = true`, the link is logged in the audit log, and the option is
  meant to be turned off afterwards.
- An existing `users` row with no identity keeps working through web tokens.

### 2.4 Groups, roles, deprovisioning

- The `groups_claim` (a list of strings) is mapped by `[[auth.group_map]]` to **Cafi groups**, synchronised at every
  login and revalidation: membership in **mapped** groups is exactly what the IdP says (added and removed);
  groups an admin created locally and members an admin added by hand are left alone.
- A group map entry may name a `role` the group gets on **all sources the org's default policy attaches it to**
  (`auth.default_group_role`), so that "everybody in `cafi-household` is a `curator` of the household sources"
  needs no per-user step; finer grants are explicit rows (§1, `grants`), editable by an admin.
- **Leaving**: a user no longer in `login_groups`, or with `disabled_at`, is refused at the next login and at the next
  revalidation (`revalidate_after`), their sessions are deleted, their web tokens stop working immediately (the
  principal resolver checks `disabled_at`, with ≤ 30 s of cache), their decisions stay (attribution is history).
  Back-channel logout (v2, §3.5) makes it immediate.

## 3. Browser sessions: the BFF

### 3.1 Why server-side

A SPA that does the code flow itself ends with an access token in JavaScript reach (`localStorage` or memory) —
exactly what the current web-token design has and what this phase removes. The Cafi **server** is the OAuth client
(confidential), keeps the IdP tokens, and gives the browser an opaque **session cookie**. XSS can then act inside
the session while the page lives, but cannot **exfiltrate** a credential that works elsewhere.

### 3.2 Endpoints and flow

| endpoint | role |
|---|---|
| `GET /auth/login?return=/path` | start: creates `state`, `nonce`, PKCE `code_verifier`; stores them in `auth_flows` (10 min, single use) bound to a short-lived signed flow cookie `__Host-cafi_flow`; redirects to `authorization_endpoint` with `response_type=code`, `code_challenge_method=S256`, `scope`, `redirect_uri=<public_url>/auth/callback`; `return` is validated (same-origin relative path only: no open redirect) |
| `GET /auth/callback` | checks `state` (against the flow row and cookie), exchanges the code at `token_endpoint` with client auth (`client_secret_basic`/`post`) and `code_verifier`; **validates the ID token**: signature (JWKS), `iss`, `aud` ∋ client id, `azp`, `exp`, `iat`, `nonce`, `at_hash` when present; maps the user (§2); checks `login_groups`; creates the **session**; sets the cookie; redirects to `return` |
| `POST /auth/logout` | deletes the session and the cookie; returns `{ "end_session_url": "…" }` when the IdP has an `end_session_endpoint` (**RP-initiated logout**: `id_token_hint`, `post_logout_redirect_uri=<public_url>/auth/logout/callback`, `state`); the SPA navigates to it |
| `GET /auth/logout/callback` | landing after the IdP's logout; checks `state`, redirects to the login page |
| `POST /auth/backchannel-logout` | **v2**: OIDC back-channel logout: verifies the `logout_token`, deletes sessions by `sid`/`sub` |
| `GET /api/v1/session` | extended: `identity {provider, username, display_name, email}`, `groups`, `effective permissions per source`, `csrf_token`, `session {expires_at, idle_expires_at}`, `capabilities` (and still `auth.methods`) |

### 3.3 The cookie and CSRF

- Cookie `__Host-cafi_session`: opaque random 256-bit id (the server stores a **hash** of it), `HttpOnly`, `Secure`,
  `SameSite=Lax` (Strict would drop the cookie on a link from a mail or the IdP's own redirect), `Path=/`, no `Domain`
  (the `__Host-` prefix forces it). The id is **rotated at login**; there is no session fixation path.
- Sessions are only valid **same-origin**: the SPA bundle is served from the `public_url` origin (by the Cafi server or
  by the reverse proxy in front of both). Cross-origin SPA + API (the existing `api_base_url` + `CORS` mode) stays
  possible for **bearer** credentials, and is **not** offered for cookie sessions (no `Access-Control-Allow-Credentials`).
- **CSRF**: state-changing methods (`POST`, `PUT`, `PATCH`, `DELETE`) on a session require the header
  `X-Cafi-CSRF: <csrf_token>` (returned by `GET /api/v1/session`, bound to the session, rotated at login) **and** an
  `Origin` equal to `public_url`. Credentials sent as `Authorization: Bearer` (IdP token, web token) are exempt (no
  ambient credential). `GET` never changes state, so `SameSite=Lax` plus the above is complete.
- Responses carry `Cache-Control: no-store` on `/auth/*` and `/api/v1/session`; `Referrer-Policy: same-origin`;
  a CSP for the SPA is the deployer's job (documented).

### 3.4 Lifetime, refresh and revalidation

- **Absolute** lifetime (`absolute_ttl`, default 7 days household, 12 h company) and **idle** lifetime (24 h): either ends
  the session; a request refreshes `last_seen` (at most once a minute).
- **Revalidation**: every `revalidate_after` (15 min) the server uses the stored **refresh token** (encrypted at rest,
  AES-GCM with `CAFI_SESSION_KEY`) at the `token_endpoint` — `offline_access` scope — which proves the user still exists and
  is allowed, then re-reads `groups` (userinfo or the new ID token) and re-syncs groups (§2.4). `invalid_grant` or a
  disabled user ends the session at once. An IdP that issues no refresh token falls back to `absolute_ttl` plus a
  userinfo call with the access token while it is valid (documented as weaker).
- The browser never sees the IdP tokens; the IdP's `id_token` is kept (encrypted) only for `id_token_hint` at logout.

### 3.5 What is v2

Back-channel logout; several IdPs at once; step-up (`acr`/`max_age` for `approve`: re-authenticate before approving a
plan — a clean fit to spec 09 §6.3, marked as an upgrade of the approval, **v2**); introspection of opaque tokens.

## 4. Everything that is not a browser

### 4.1 CLI: device authorization grant

`cafi-client login` (and the tidy executor, v2): requests a device code at `device_authorization_endpoint` as a **public
client** (`client_id = cafi-cli`, no secret, `scope = openid profile email offline_access cafi:api`), prints
`Open https://… and enter ABCD-EFGH`, polls the `token_endpoint` (interval, `slow_down` handled), stores access +
refresh tokens in `$XDG_DATA_HOME/cafi/credentials.json` (mode 0600, or the OS keyring when available), refreshes
on 401. Calls to the API use `Authorization: Bearer <IdP access token>`: Cafi validates it as a **resource server**
(§4.3 rules). The CLI never sees the client secret of the web client.

### 4.2 Automation: web tokens (kept)

`cafi-server webtoken create <user> --scope read|admin [--narrow source:prefix:perm,…] [--ttl]` and, for a signed-in
user with `admin`, `POST /api/v1/tokens` (the token is shown once). Properties (unchanged where not listed): HS256
with the server secret, a row per token with `jti`, revocation takes effect within the existing cache window,
**bound to a user** (every request is attributed to *user + token name*), and now **narrowing**: effective
permissions = the user's ∩ the token's, so a CI token cannot exceed its owner or be widened by a grant edit.
Web tokens are **not** an identity provider and are not accepted at `/auth/*`.

### 4.3 Bearer access tokens from the IdP (CLI, MCP, other apps)

The API and the MCP endpoint accept `Authorization: Bearer <JWT>` and decide by `iss`: tokens issued by the configured
IdP go through the **resource-server validator**, Cafi's own web tokens through the existing one. The IdP validator:

1. parse; `alg` ∈ allow-list; `kid` looked up in the cached JWKS (an unknown `kid` forces **one** refetch, rate-limited
   to once per minute per issuer: key **rotation** works without restart, and a flood of garbage `kid`s cannot hammer
   the IdP);
2. verify the signature; `iss` equals the configured issuer **exactly**; `exp`, `nbf`, `iat` with `clock_skew`;
3. **audience**: `aud` must contain one of `audiences` (for the MCP endpoint: the MCP resource URI, §8.1); a token for
   another audience is refused, and Cafi **never forwards** a received token to another service (no token
   passthrough);
4. scope: the scopes the endpoint needs (`cafi:api`, and `cafi:mcp:*` for MCP) must be in `scope`/`scp`;
5. `sub` → `identity` → user (JIT per the provisioning policy), `disabled_at` checked, groups taken from the stored
   memberships (refreshed from the IdP at most every `revalidate_after` through userinfo with this token, or the
   groups claim when the token carries it);
6. a **revoked or deprovisioned** user: JWT access tokens cannot be revoked, so their lifetime is the exposure window
   (the IdP's, minutes for Authentik by default; Cafi warns at startup if an accepted token's `exp - iat` is over 1 h)
   — except that Cafi's `disabled_at` takes effect at once. Opaque tokens and RFC 7662 introspection are **v2**.

Failures answer `401` with `WWW-Authenticate: Bearer error="invalid_token", resource_metadata="…"`; the reason
(`expired`, `bad_signature`, `wrong_audience`…) goes to the **audit log**, not to the client.

### 4.4 The scan clients (gRPC): unchanged, and say so

`cafi-client scan` talks to the server over gRPC with the **per-source client token** (`tokens`/`token_sources`:
bcrypt hash, expiry, the sources it may sync). These are **machines, not users**:

- they do not go through OIDC and have no user permissions beyond "sync file events for these sources" and, v2,
  "serve pull requests";
- the events they send are attributed to the **source**, not to a person;
- the token's creator is recorded (`created_by`) for audit; ownership of the source is a grant question, not a token
  question;
- a compromised machine token cannot read the archive back (it has no web identity); revoking it is `cafi-server
  token …` as today.

### 4.5 The tidy executor (v2) is a person's tool

`cafi-client tidy …` (spec 09 §8) is run by a person. It authenticates with `cafi-client login` (device grant) to fetch a
revision and post results; it does **not** use the machine token (that one only syncs). The results are attributed to the
logged-in user; the approval it checks before touching anything is the **server's signature** on the revision, not the user's
bearer.

## 5. Per-source and per-subtree access

Grants are rows (`grants`, §10) managed by an admin through `cafi-server grant …` and, in the UI, an admin screen:

```
cafi-server grant add   --group household --source home --role curator
cafi-server grant add   --group household --source home --path Perso --deny --all   # hole
cafi-server grant add   --user partner    --source partner-laptop --role admin
cafi-server grant list  [--user …|--source …|--effective --user alice]
```

`--effective` prints what a user can do per source with the origin of each right (the first thing an admin needs when
someone says "I can't see my folder").

**Household example.** `home` is Vincent's NAS home (owner Vincent, implicit `admin`). The `household` group (both
people, from the IdP group `cafi-household`) is `curator` on `home`. Vincent's private folder is hidden **from the
partner as a user**, not from the group (a deny always wins, so denying the group would hide it from Vincent too):
`grant add --user partner --source home --path Perso --deny --all`. If each has a private folder, that is one deny
row each. Her laptop is her own source: `admin` for her, `viewer` for Vincent or no grant at all.

## 6. Attribution, conflicts, audit

### 6.1 Attribution

Every **human** action records who: `decisions.decided_by` (nullable: markers and models have none), plus
`decisions.batch_id`; `project_states.decided_by`; `dedup_reviews.decided_by`; `tidy_op_events.user_id`;
`tidy_revisions.approved_by`; theme taxonomy edits (`theme_events.user_id`). The `via` (session / IdP token / web token
name) is in the **audit log**, not repeated on each row. Existing human decisions (made through the one web token of
Vincent) are backfilled with the source owner.

### 6.2 Two people correct the same node

`current_decisions` already picks a human decision before any other and the latest among humans. That stays the
**effective** decision (policy `last_writer`), and the disagreement is made **visible** instead of silent:

- A **conflict** exists on a node when the two latest human decisions are by *different users* and differ in `kind` or
  `theme` (case/accent/plural-insensitively, like the theme resolver), and the older author has not since confirmed it.
  A view `decision_conflicts` lists them; they are triage cards of their own (spec 10) badged "Alice said Vacances,
  Bob said Voyages", with both users' notes, for either to resolve (a new decision by either closes it; both
  stay in the history).
- **Policy per source** (`sources.decision_policy`, set by an admin):
  - `last_writer` (default): the latest wins, conflicts are shown;
  - `owner_priority`: a decision by the source's owner (or an `admin` of it) outranks others until the owner changes
    it; others' conflicting decisions are recorded and shown as proposals;
  - `quorum` (company, **v2**): a node needs a second user's confirmation before its decision is *effective*.
- **Operations built on a disputed decision are blocked**: the tidy plan marks `decision_conflict` (spec 09 §5) until
  resolved. A disagreement never moves a folder by accident.
- Bulk and undo respect it: undoing a batch refuses nodes someone else has decided since.

### 6.3 Undo without rewriting history

`decisions` is append-only with a trigger. Undoing is a separate append-only table
`decision_undos(decision_id, undone_by, undone_at, batch_id)`; the view `current_decisions` **ignores undone
decisions** when choosing the effective one, so the previous verdict (human or not) becomes effective again with no
row copied and no history lost. Only the author, or an `admin`, can undo; an undo of a decision that is not the
node's latest effective one is refused.

### 6.4 Audit log

`audit_log` is append-only (trigger as for decisions), written by the **server** for security-relevant actions:

| area | actions |
|---|---|
| auth | `login`, `login_denied` (reason), `logout`, `session_revoked`, `token_created/revoked`, `bearer_rejected` (reason class), `user_provisioned`, `identity_linked`, `group_synced` |
| administration | `grant_added/removed`, `user_disabled`, `source_added`, `policy_changed` |
| decisions | `decision` (batch id, count, source path prefix; not each row: the rows are attributed already), `undo`, `conflict_resolved` |
| plans | `plan_created`, `op_state_batch`, **`plan_approved`** (revision hash), `plan_exported`, v2 `plan_results` |
| reads of sensitive things | `preview` (blob hash prefix), `content_read` and every **MCP tool call** (§8): who, tool, argument hash, result count |

Fields: `at`, `org_id`, `actor_user_id`, `via` (`session:<id prefix>`, `idp_token`, `web_token:<name>`, `mcp:<client>`,
`system`), `action`, `source_id`, `path_prefix`, `subject` (JSONB, small), `ip` (from the connection; from a proxy
header only for a configured trusted proxy), `request_id`, `outcome`. **No file content, no excerpts, no tokens.**
Paths appear only as the prefix the action concerned. Read by `admin` (`GET /api/v1/audit?…`, export as JSONL), each
person sees their own (`GET /api/v1/audit/mine`). Retention `audit.retention` (default 400 days, never silently
shorter). It is a log, not a SIEM: forwarding is a JSONL file/stdout for the operator's collector.

## 7. Org model: household now, company later

- **v1 (household)**: one org per deployment, `orgs` has one row, every table that needs it has `org_id NOT NULL
  DEFAULT 1` and **every query goes through `Scope`**, which already carries `org_id`. Users, groups, sources,
  grants, plans, audit rows belong to the org.
- **The company case, first**: **a separate deployment** (own database, secrets, IdP client, hardware): the strongest
  isolation for the cost of one more `compose` stack, and Cafi's heavy per-source work (extraction, embeddings,
  duplicates) is per deployment anyway. Differences to configure are only `absolute_ttl`, `login_groups`, `provisioning`,
  `decision_policy`, roles, and the audit retention.
- **Multi-org in one deployment (v2)**: `org_id` is real (several rows); users may belong to several orgs; the OIDC
  `iss`/`sub` identity is global and *memberships* per org; Postgres **row-level security** on the org-scoped tables as
  a second line behind `Scope` (the application role sets `app.org_id`); one IdP client per org optional.
  Deliberately not v1: nothing in v1's schema or API prevents it, and nothing needs it.
- **Groups for a company** are IdP-driven (`accounting`, `partners`) and map to roles per source; a user with no
  mapped group has no grants (default deny), and "who can approve plans" is a group.

## 8. MCP access model

An MCP server exposes the archive to **agents** (a desktop assistant, KRunner's runner, a coding agent). It is the
sharpest consumer: the caller is a model, the output goes into its context, and the content it can read may contain
instructions. So it gets its own, narrower model on top of the same identity layer.

### 8.1 Transport and identity

- **Remote (HTTP, streamable)** at `/mcp` of the Cafi server: an **OAuth 2.1 resource server** as in the MCP
  authorization specification. It publishes **protected resource metadata** (`/.well-known/oauth-protected-resource`,
  RFC 9728) naming the IdP as authorization server; an unauthenticated call gets `401` + `WWW-Authenticate: Bearer
  resource_metadata="…"`; the MCP client runs the code flow with **PKCE** against the IdP, with the **resource indicator**
  (RFC 8707) `resource=<public_url>/mcp`, and presents the access token. Validation is §4.3 with `aud = <public_url>/mcp`
  (and scopes below). Client registration at the IdP: pre-registered public client (Authentik) — dynamic client
  registration/client-ID metadata documents are used where the IdP supports them.
- **Local (stdio)**: `cafi-mcp` run by the person, configured with a **web token** (§4.2) or logged in by device grant,
  talking to the same API. Everything below applies identically (the server enforces it, not the wrapper).

### 8.2 Scopes (what an agent may be given)

Three nested, **separately requested** scopes (OAuth scope strings `cafi:mcp:metadata`, `cafi:mcp:paths`,
`cafi:mcp:content`), always **intersected with the user's grants** (the agent is never more than its user, and a user
with only `browse` cannot lend `content`):

| scope | the tools return | needs the user to hold |
|---|---|---|
| `metadata` | **aggregates only**: counts, sizes, theme and project-type distributions, dates, per folder *id* or *kind of place* — **no file or folder names** | `browse` |
| `paths` | + folder and file **names and paths**, verdicts, duplicate clusters, project lists | `browse` |
| `content` | + text **excerpts** and search snippets (bounded), never whole files | `content` |

File names are sensitive (a name can say "divorce.pdf"), which is why `paths` is its own step above `metadata`.
**No scope returns original file bytes**, and v1 has **no write tool**: no decisions, no plan edits, no approval. A v2
`propose` scope may create `proposed` tidy operations only (never `accepted`), still attributed and audited.

### 8.3 Subtree allow-lists and bounds

- An MCP credential carries **subtree allow-lists** (`allow: [{source, prefix}]`, intersected with the grants), set when the
  token is created (web token `--narrow`) or by the admin per MCP client at the IdP-to-Cafi level (`mcp.clients[client_id].allow`).
  Default for a new MCP client: **no subtree** until set (default deny).
- Output bounds per call: `max_results` (default 25, hard 100), `max_excerpt_chars` (default 400 per hit, 4 000 per call),
  `max_depth`; and per credential a **rate limit** and a daily **content-character budget**. Over budget is an error the
  agent sees, not silent truncation.
- **Redaction** rules (configurable patterns: IBAN, card numbers, national ids) applied to excerpts before they leave
  (`mcp.redact`); applied *after* the ACL, never instead of it.
- **Untrusted content**: every excerpt is returned in a structured field marked `untrusted: true`, wrapped so a client can
  fence it; tool *descriptions* are static and never contain archive content; no tool takes instructions from content
  (there is no "run what the document says"); results never include URLs the server fetched. Documented for client authors
  as: treat excerpts as data (prompt injection is a property of the content, not something the server can fully filter).

### 8.4 Tools (v1, read-only)

`search(query, scope?, filters?)` (BM25 filename/content, vector, hybrid — spec 06 and the P2 search work),
`get_folder(path | id)`, `list_folders(path, order)`, `list_projects(filters)`, `find_duplicates(path | blake3)`,
`describe_blob(blake3)`, `get_stats(path)`, `get_theme_tree()`. Tool results always carry `source`, `path` (when the scope
is `paths`+), `blake3`, and a `cafi_url` for the human to open. There is **no** `read_file`.

### 8.5 Audit

Every MCP call is an audit row: client id, user, tool, **hash of the arguments** (and the query text when `content` was
involved, because a search string is itself sensitive and the owner may want to read it back; configurable to hash-only),
number of results, characters returned, outcome. A user sees their own MCP activity; an admin sees all. An agent that
suddenly reads far more than usual is visible, and a per-credential kill switch is the web token revocation (or disabling
the client at the IdP).

## 9. Operator guide: Authentik as the reference provider

Tested with Authentik 2025.x (check the discovery document of your version: paths below are the defaults).
Replace `auth.example.net` and `cafi.example.net`.

**1. Groups.** Directory → Groups: `cafi-users` (may log in), `cafi-household` (or `cafi-admins`, `cafi-approvers`…).
Add people.

**2. Provider.** Applications → Providers → *OAuth2/OpenID Provider*:
- Name `cafi-web`; Authorization flow: *default-provider-authorization-explicit-consent* (or implicit for a household);
- **Client type: Confidential** → Client ID `cafi-web`, Client Secret (copy it into `CAFI_OIDC_CLIENT_SECRET`);
- **Redirect URIs/Origins (regex, but give it strictly)**: `https://cafi.example.net/auth/callback` and, for logout,
  `https://cafi.example.net/auth/logout/callback` (Authentik treats both as allowed redirect URIs);
- **Signing Key: select a certificate** (e.g. the generated *authentik Self-signed Certificate*). **Without a signing key
  Authentik signs ID tokens with HS256 using the client secret, which Cafi refuses** (§2.1);
- Scopes: `openid`, `email`, `profile`, **`offline_access`** (refresh tokens; also tick "Include claims in id_token" only
  if you want the groups in the ID token — otherwise Cafi reads them from userinfo);
- The default `profile` scope mapping already carries `groups` (the group *names*) and `preferred_username`; if your
  instance has changed it, add a *Scope mapping* returning `{"groups": [g.name for g in user.ak_groups.all()]}`;
- **Subject mode**: *Based on the User's hashed ID* (the default; stable, not an e-mail);
- **Issuer mode**: *Each provider has a different issuer* (default) → issuer `https://auth.example.net/application/o/cafi/`
  (the application slug), which is the `issuer` of Cafi's config; check it against `…/.well-known/openid-configuration`;
- Token validity: access tokens 5–15 min (shorter limits the exposure window of §4.3), refresh tokens as long as the
  session `absolute_ttl`.

**3. Application.** Applications → *Create*: name `Cafi`, slug `cafi`, provider `cafi-web`, launch URL
`https://cafi.example.net/`. **Policy bindings**: bind the group `cafi-users` (only members can log in at all; Cafi's
`login_groups` repeats it as a second lock).

**4. CLI (device flow).** A second provider `cafi-cli`: *OAuth2/OpenID Provider*, **Client type: Public**, client id
`cafi-cli`, same signing key and scopes plus `cafi:api` (a scope mapping that adds the audience if needed). Authentik
exposes `…/application/o/device/`; the brand's *device code flow* must be set (a default `default-device-code-flow` exists
in current versions). Add `cafi-cli`'s client id to `audiences` (or add a mapping that sets `aud=cafi-api`).

**5. MCP clients.** A **public** client per agent type (redirect URIs of the client, PKCE required) and a scope mapping
giving `cafi:mcp:metadata|paths|content`; the resource indicator requires a mapping/`aud` that equals
`https://cafi.example.net/mcp`. (Authentik's handling of `resource` indicators and audience claims has changed between
versions: the on-demand integration test of §11 is what tells you whether yours returns the expected `aud`.)

**6. Cafi.** `CAFI_AUTH_FILE` as §2.1, `CAFI_OIDC_CLIENT_SECRET`, `CAFI_SESSION_KEY` (`openssl rand -base64 32`); put the
Cafi server (or the reverse proxy serving the bundle *and* the API) behind HTTPS on `cafi.example.net`. First login:
the user is created without rights; `cafi-server auth adopt` / `cafi-server grant add …` (§2.3, §5).

**7. Verify.** `cafi-server auth check` prints discovery results, the key ids of the JWKS, the algorithms, the endpoints
found (including `device_authorization_endpoint` and `end_session_endpoint`), the signing-algorithm verdict, the clock
skew against the IdP's `Date` header, and runs a dry login through a loopback if a test user is given. It prints no secret.

Other IdPs (Keycloak, Zitadel, Entra ID, Google Workspace, Dex): the same config. Differences land in `groups_claim`
(Keycloak `groups` through a mapper; Entra uses group ids, so a mapping table; Google has no groups claim, which makes it
unsuited to group-driven roles) and `audiences`; none needs code.

## 10. Data model (proposed migration `00060_identity.sql`)

```sql
CREATE TABLE orgs (id INT PRIMARY KEY, name TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
INSERT INTO orgs VALUES (1, 'default');

ALTER TABLE users
    ADD COLUMN org_id       INT  NOT NULL DEFAULT 1 REFERENCES orgs(id),
    ADD COLUMN display_name TEXT NOT NULL DEFAULT '',
    ADD COLUMN email        TEXT,
    ADD COLUMN disabled_at  TIMESTAMPTZ;
ALTER TABLE sources
    ADD COLUMN org_id INT NOT NULL DEFAULT 1 REFERENCES orgs(id),
    ADD COLUMN decision_policy TEXT NOT NULL DEFAULT 'last_writer' CHECK (decision_policy IN ('last_writer','owner_priority','quorum'));

CREATE TABLE identities (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id     INT  NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    issuer      TEXT NOT NULL,
    subject     TEXT NOT NULL,
    email       TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_login  TIMESTAMPTZ,
    UNIQUE (issuer, subject)
);

CREATE TABLE groups (
    id      INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id  INT NOT NULL DEFAULT 1 REFERENCES orgs(id),
    name    TEXT NOT NULL,
    origin  TEXT NOT NULL DEFAULT 'local' CHECK (origin IN ('local','idp')),   -- idp: membership synced from the claim
    UNIQUE (org_id, name)
);
CREATE TABLE group_members (
    group_id INT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    user_id  INT NOT NULL REFERENCES users(id)  ON DELETE CASCADE,
    origin   TEXT NOT NULL DEFAULT 'local',
    PRIMARY KEY (group_id, user_id)
);

CREATE TABLE grants (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id         INT  NOT NULL DEFAULT 1 REFERENCES orgs(id),
    user_id        INT  REFERENCES users(id)  ON DELETE CASCADE,
    group_id       INT  REFERENCES groups(id) ON DELETE CASCADE,
    source_id      INT  NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    path_prefix    TEXT NOT NULL DEFAULT '',                  -- whole path elements
    effect         TEXT NOT NULL DEFAULT 'allow' CHECK (effect IN ('allow','deny')),
    permissions    TEXT[] NOT NULL,                           -- browse content decide plan approve admin
    created_by     INT REFERENCES users(id),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    note           TEXT NOT NULL DEFAULT '',
    CHECK ((user_id IS NULL) <> (group_id IS NULL))
);
CREATE INDEX grants_source_idx ON grants (source_id, path_prefix);

CREATE TABLE sessions (
    id_hash        BYTEA PRIMARY KEY,                          -- sha256 of the cookie value
    user_id        INT  NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at     TIMESTAMPTZ NOT NULL,
    idle_expires_at TIMESTAMPTZ NOT NULL,
    revalidated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    idp_sid        TEXT,                                       -- for back-channel logout (v2)
    csrf_hash      BYTEA NOT NULL,
    refresh_token_enc BYTEA,                                   -- AES-GCM
    id_token_enc   BYTEA,
    ip             INET,
    user_agent     TEXT
);
CREATE TABLE auth_flows (        -- state + nonce + PKCE verifier, single use, 10 minutes
    state_hash BYTEA PRIMARY KEY, nonce TEXT NOT NULL, verifier_enc BYTEA NOT NULL,
    return_to TEXT NOT NULL, expires_at TIMESTAMPTZ NOT NULL
);

ALTER TABLE web_tokens ADD COLUMN narrow JSONB;                -- [{source, prefix, permissions}] or NULL

ALTER TABLE decisions ADD COLUMN decided_by INT REFERENCES users(id), ADD COLUMN batch_id BIGINT;
CREATE TABLE decision_undos (decision_id BIGINT PRIMARY KEY REFERENCES decisions(id), undone_by INT NOT NULL REFERENCES users(id),
                             undone_at TIMESTAMPTZ NOT NULL DEFAULT now(), batch_id BIGINT);
-- current_decisions is redefined to ignore undone decisions; decision_conflicts is a new view.

CREATE TABLE audit_log (         -- append-only (trigger), partitionable by month
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, at TIMESTAMPTZ NOT NULL DEFAULT now(),
    org_id INT NOT NULL DEFAULT 1, actor_user_id INT, via TEXT NOT NULL, action TEXT NOT NULL,
    source_id INT, path_prefix TEXT, subject JSONB NOT NULL DEFAULT '{}', ip INET, request_id TEXT, outcome TEXT NOT NULL DEFAULT 'ok'
);
```

## 11. Tests

### 11.1 A fake OIDC provider in CI (always on)

`internal/oidctest`: an in-process provider (`httptest`), **deterministic** (fixed keys from a seed, injectable clock,
no network, no Docker):

- discovery document and JWKS; authorization endpoint that records `state`, `nonce`, `code_challenge` and returns a
  code; token endpoint (code + PKCE verification, refresh grant, **device grant** with `authorization_pending`/`slow_down`),
  userinfo, end-session; configurable claims per test user;
- **JWKS rotation**: add a key, serve tokens with the new `kid` while the cache has the old set; retire a key;
- **failures on demand**: expired token, not-yet-valid, wrong issuer, wrong audience, wrong `alg` (`none`, `HS256` signed
  with the client secret), wrong `nonce`, tampered signature, unknown `kid` flood (refetch is rate-limited), discovery
  down at boot (server boots; login unavailable; recovery), refresh `invalid_grant`, user removed from `login_groups`.

Cases the suite must cover (each a named test): the whole BFF flow including PKCE and `state` replay refusal; open
redirect refused in `return`; session cookie attributes; CSRF header and `Origin` enforced on a session and not required
on a bearer; session absolute/idle expiry; revalidation ends a session when the user is disabled or the group removed;
RP-initiated logout URL; JIT provisioning, `pre_provisioned_only`, adoption (and `link_by_email` refused when the e-mail is
unverified); group sync adds and removes only mapped groups; the validator rules of §4.3; MCP `401` + resource metadata and
audience mismatch; web token narrowing never exceeds its user; **grants**: allow/deny/hole matrices over every query
family (tree, search, duplicates, projects, review/triage, plans, previews) with the invariant that no endpoint returns a
hidden path, count or size; aggregates adjusted for a hole; attribution, conflict, undo and audit rows; **the scan
gRPC path still works with a machine token and no OIDC configured**.

### 11.2 A real Authentik, on demand

`go test -tags authentik ./internal/auth/...` (skipped unless `CAFI_TEST_AUTHENTIK_URL` and credentials are set) against a
throw-away stack started by `scripts/authentik-test-stack.sh` (official images; creates the provider, application,
groups and users through the API with the blueprint of the operator guide): the code flow with a headless browser,
the device flow, the `groups` claim, the `aud` of tokens requested with `resource=`, RS256 signing with the selected key,
key rotation at the provider, logout. **It is the test that proves §9 is true**, and it is not in the required CI
checks (a heavy stack, network); it runs before a release and when the operator guide changes.

## 12. Milestones and acceptance criteria

| id | v | content | accept |
|---|---|---|---|
| **I1 identity layer** | v1 | `internal/auth` principal resolution (session/IdP bearer/web token), OIDC client (discovery, JWKS cache, validators), BFF endpoints, sessions, CSRF, logout, `cafi-server auth check`, `internal/oidctest` | §11.1 cases for login/session/validator/failures pass; web tokens and gRPC machine tokens unchanged (existing suites green); no token reachable by JavaScript (a test reads `document.cookie` equivalents: the session cookie is `HttpOnly`); server boots with the IdP down |
| **I2 users, groups, grants** | v1 | migration 00060 (users/identities/groups/grants), JIT, adoption, group sync, `authz.Scope` threaded through **every** data-layer function, hole adjustment, `cafi-server grant`, effective-rights report | the matrices of §11.1 on all query families; a single-user deployment's behaviour and API output unchanged (golden responses of the existing acceptance tests); a lint/test fails the build if a data function that returns user-visible rows has no `Scope` parameter |
| **I3 attribution, conflicts, audit** | v1 | `decided_by`, batches, `decision_undos`, `decision_conflicts`, `decision_policy`, `audit_log` and its API | undo restores the previous effective decision with no history rewritten; two users' conflicting corrections show as a conflict and block the dependent tidy operation; every action of §6.4 leaves one audit row and none contains content or tokens |
| **I4 CLI and bearer** | v1 | device flow in `cafi-client login`, credentials store, resource-server validation for the API | device flow against the fake provider (pending, slow_down, expiry, denial); API accepts a valid IdP token, refuses the §4.3 failure classes |
| **I5 MCP** | v1 | `/mcp`, protected resource metadata, scopes, allow-lists, bounds, redaction, audit, `cafi-mcp` stdio | a token without `content` never gets an excerpt; allow-list and bounds enforced; every call audited; no tool returns original bytes; audience mismatch refused |
| **I6** | **v2** | multi-org + RLS, back-channel logout, introspection, step-up for `approve`, several IdPs, `quorum` policy, `propose` MCP scope | per item |

I1 comes first and unblocks the rest; spec 09/10 milestones that need attribution (V2, V6, T2 onward) assume I2/I3.

## 13. Open questions

1. `grants` for **tidy plans**: is a plan owned by its creator (visible only to the creator and `approve`rs) or by the
   org? Proposed: by the org, editable by any `plan` holder, with attribution per operation.
2. Should the partner see *that* `Perso/` exists (hole with a "hidden" placeholder) or not at all? Proposed: not at all
   (§1.1), with adjusted ancestors' totals.
3. **Authentik specifics to verify** in the real-provider test before this spec is considered closed: the `resource`
   indicator → `aud` behaviour, the device-flow brand configuration, and whether refresh tokens are issued to the
   confidential client with `offline_access` by default.
4. Do we need an e-mail/notification channel (a plan awaiting approval, a conflict to resolve)? Proposed: no in v1; the
   triage queue is the inbox.
