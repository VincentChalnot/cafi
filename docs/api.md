# HTTP API reference

The design is in [specs/02-web-api.md](specs/02-web-api.md); the machine-readable
contract is [api/openapi.yaml](../api/openapi.yaml) (a test checks that it
describes exactly the routes the server serves and that live responses satisfy
its schemas). This page is what you need to use the API with `curl`.

```bash
export TOKEN=$(cafi-server webtoken create vincent --name laptop --ttl 90d)
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v1/sources
```

## Running it

| Variable | Default | Meaning |
|---|---|---|
| `HTTP_PORT` | `8080` | HTTP listener port (gRPC stays on `PORT`, 50051) |
| `HTTP_CORS_ORIGINS` | *(empty)* | Comma-separated allowlist of browser origins; no wildcard |
| `CAFI_JWT_SECRET` | *(required by `serve` and `webtoken create`)* | HMAC key, at least 32 bytes. `cafi-server secret generate` prints one |
| `CAFI_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` (HTTP access log, structured, on stderr) |
| `CAFI_LOG_SENSITIVE` | *(unset)* | `1`: **dangerous**, also logs the full text of internal errors and panics (queries, paths, file names, tokens). Off, each 500 is logged at `error` level with `request_id`, `route`, `error_chain` (Go types), `sqlstate`/`constraint` for PostgreSQL errors and `canceled`/`deadline_exceeded` |

`cafi-server serve` refuses to start without a valid `CAFI_JWT_SECRET`. TLS is
terminated by a reverse proxy, as for gRPC.

PostgreSQL must be ParadeDB (the filename index uses `pg_search`).

## Authentication

Web tokens are JWTs (HS256), distinct from the machine tokens of the gRPC API:
a machine token (`cafi_<id>_<secret>`) is rejected on every HTTP endpoint.

```
cafi-server webtoken create <username> [--name browser] [--ttl 90d] [--scope admin|read]   # printed once
cafi-server webtoken list
cafi-server webtoken revoke <username> <name>
```

Scopes: `admin` (the default) reads and acts; `read` only reads: every action
below answers `403 forbidden` to it. Put a `read` token in a shared browser.

Revocation takes effect within 60 s, without a restart (the verdict on a token
is cached for 60 s). The server stores only the token's `jti`.

With `CAFI_AUTH_FILE` configured (an OIDC provider, [docs/identity.md](identity.md)) two more
credentials are accepted, resolved in this order: an access token issued by the provider
(`Authorization: Bearer`, validated against its published keys: signature, issuer, audience,
expiry, scope `cafi:api`), then the browser session cookie. The cookie is `HttpOnly`,
`SameSite=Lax` and, over https, `__Host-` prefixed and `Secure`; **a request that relies on it
and is not a GET must carry the `X-Cafi-CSRF` header** (the token `GET /api/v1/session`
returns in `auth.csrf_token`) and an `Origin` equal to the public URL, otherwise `403 forbidden`.
Bearer credentials need neither. Without `[auth.oidc]` a cookie is ignored and everything works
as described above.

**What a caller may see** is decided by ownership ([docs/identity.md](identity.md), [docs/spaces.md](spaces.md)): the sources the
user owns, intersected with the narrowing of a web token, plus, for an unrestricted credential, the files of the spaces
shared with them. Everything outside is **not found**, never "forbidden": folders, blobs, clusters, categories. Lists, counts,
totals, facets and the dashboard are computed over what is visible. Acting needs the permission on the folder (`decide` for
decisions, priorities and taxonomy edits; `admin` for theme consolidation; `content` for the content and semantic search
modes): otherwise `403 forbidden` with `details.permission`.

**Spaces and files.** `GET|POST /spaces`, `GET|PATCH|DELETE /spaces/{id}`, `GET /spaces/{id}/files`, `PUT /spaces/{id}/members`,
`DELETE /spaces/{id}/members/{user_id}`, `POST /spaces/{id}/items`, `DELETE /spaces/{id}/items/{item_id}`; a file is addressed by the
opaque `file_id` of its live version (`GET /files/{file_id}/availability|download|previews/{variant}`), re-authorized on every
request. `POST /search` takes `scope` (`all`, `personal`, `received` or a space id) and `filters.source_ids`. A received hit has
no `blake3`, its path is the space's (`folder` rooted at the selected folder, `source` empty) and it carries `file_id`, `space_id`,
`owner` and `access`. Codes: `space_not_found` 404, `file_not_found` 404, `not_owner` 403 (a received space is read-only),
`invalid_user` 422, `content_forbidden` 403 (shared as metadata only), `source_offline` 503, `download_disabled` 503,
`original_changed` 409, `download_busy` 429, `download_timeout` 504. Capabilities `spaces` and `download` (originals can be relayed).

**Attribution and audit.** Human decisions carry their author (`decided_by`); folders two people decided differently are
listed by `GET /api/v1/classification/conflicts` (and in the folder's classification detail, `conflict`); a decision is undone with
`POST /api/v1/decisions/{id}/undo` (history is kept); the audit log is `GET /api/v1/audit` (administrators) and
`GET /api/v1/audit/mine` ([docs/identity.md](identity.md)).

Browser login (all outside the bearer scheme, never cached): `GET /auth/login[?return=/path]`
starts the authorization-code flow with PKCE, `GET /auth/callback` finishes it and sets the
session, `POST /auth/logout` ends it and returns the provider's logout URL,
`GET /auth/logout/callback` is where the provider sends the browser back, and the public
`GET /api/v1/auth/config` tells a client which methods the server offers and, for OIDC, whether
the provider answers now (`status`: `ok` or `unavailable`, at most five seconds behind: D304).

Requests are rate limited per token (20 requests/s, burst 50): `429` with
`Retry-After`.

## Conventions

- Base path `/api/v1`. JSON in and out, UTF-8. Timestamps are RFC 3339 UTC; sizes
  are bytes.
- **Unknown query parameters and unknown JSON fields are rejected** (`400`).
- Every list documents its order. There is no incidental ordering.
- Errors: `{"error": {"code": "...", "message": "...", "request_id": "...", "details": {...}}}`.
  `code` is stable, `message` is for humans. Clients must tolerate codes they do
  not know. Report the `request_id` when asking for help: the server generates
  it for every request and returns it in `X-Request-ID`, ignoring any supplied
  value. Access logs record the route template, status, duration and ID, not
  the URL, credentials, query or request body, even for slow searches.

### Error codes

| Status | Code | Meaning |
|---|---|---|
| 400 | `bad_request` | Malformed request: unknown parameter or field, invalid JSON, non-numeric id |
| 401 | `missing_token` | No `Authorization: Bearer` header |
| 401 | `invalid_token` | Bad signature, expired, unknown, revoked, or a machine token; for a browser session: the session ended (expired, or the user is no longer allowed) |
| 403 | `forbidden` | Valid token without the scope (actions need `admin`), or the user lacks the permission on the folder (`details.permission`); or a session request without a valid CSRF token / `Origin` |
| 403 | `login_denied` | The provider authenticated the user and Cafi refuses the login (not in `login_groups`, disabled, not pre-provisioned); `message` says which |
| 404 | `not_found` | No such endpoint |
| 404 | `source_not_found`, `folder_not_found`, `blob_not_found` | The resource does not exist (or belongs to another user) |
| 405 | `method_not_allowed` | `Allow` header lists the methods |
| 409 | `folders_not_built` | The folder statistics of this source are not computed yet; retry shortly |
| 409 | `nothing_to_validate` | The folder has no model or marker verdict to confirm (none, unusable, or already yours) |
| 409 | `conflict` | A category of that name exists already |
| 413 | `request_too_large` | Body over 1 MiB |
| 422 | `invalid_query` | Semantically invalid value (`details.parameter` names it) |
| 422 | `unknown_source` | A filter names a source that does not exist |
| 422 | `mode_unavailable` | Search mode not advertised in `capabilities` |
| 422 | `result_window_exceeded` | `offset` above 10 000: narrow the query |
| 403 | `preview_forbidden` | A preview needs `content` on a live path of the blob |
| 404 | `preview_unavailable` | No readable bytes or an unsupported format (`details.reason`) |
| 413 | `preview_too_large` | The file is over the preview limits |
| 422 | `preview_failed` | The tool refused or timed out (`Retry-After`) |
| 429 | `rate_limited` | `Retry-After` in seconds |
| 500 | `internal` | Unexpected server failure; the answer carries only `request_id`: the cause is in the server log (redacted) |
| 503 | `not_ready` | `/readyz`: the database does not answer |
| 503 | `auth_unavailable` | The identity provider cannot be reached, at boot or since (login only: web tokens and live sessions keep working); `GET /auth/login` answers it with `Retry-After`, never a redirect (D304) |
| 503 | `embedder_unavailable` | `mode: semantic` and the embedding service does not answer (`hybrid` degrades instead) |

## Endpoints

| Method and path | What |
|---|---|
| `GET /healthz`, `GET /readyz` | Liveness; readiness (database). No authentication |
| `GET /api/v1/session` | Validates the token; user, scope, expiry, server version and `capabilities` (`search.filename`, `folders`) |
| `GET /api/v1/sources` | The user's sources, by code, with `file_count`, `total_size`, `last_seen_at`, `online` (a client is attached for the source right now, serving downloads or only present: `cafi-client daemon --presence`; says nothing about originals, whose availability is per file), `folders_built_at`, `folders_stale`, `sync` (the scans of the source: `state` `idle`\|`syncing`, `started_at`, `finished_at`, `files_received` (null when the caller sees only part of the source), `error`: the class of a failure, never a path). Carries an `ETag` and `Cache-Control: private, no-cache`; `If-None-Match` with it answers `304` until the answer changes (poll with it) |
| `GET /api/v1/stats` | Index-wide counters: paths, blobs, bytes, deduplicated bytes, queue by status, extraction coverage |
| `GET /api/v1/sources/{code}/folder?path=` | The folder at `path` (the source root when empty) |
| `GET /api/v1/sources/{code}/folder/chain?path=&order=&limit=` | The folders from the top of what the caller sees (the source root, or the first folder of their grant) down to `path`, each with its first `limit` sub-folders (≤ 500, 100) in `order` (as for `children`) and their `total`: a tree opened on a deep path in one request |
| `GET /api/v1/folders/{id}` | One folder |
| `GET /api/v1/folders/{id}/children?order=&limit=&offset=` | Direct sub-folders with their statistics. `order`: `name` (default, byte order), `-size`, `-file_count`, `-mtime`. `limit` ≤ 500 (100) |
| `GET /api/v1/folders/{id}/files?order=&mime_prefix=&q=&limit=&offset=` | Files directly inside. `order`: `name` (default, byte order of the filename), `-size`, `-mtime`; ties end by filename. `mime_prefix`: the MIME type starts with it (`image/`); `q`: the name contains it (case-insensitive). `total` counts the files that match. `limit` ≤ 500 (100) |
| `GET /api/v1/folders?q=&source=&limit=&offset=` | Folders whose name contains `q` (case-insensitive), most files first |
| `POST /api/v1/search` | Filename search and browse (below) |
| `GET /api/v1/blobs/{blake3}` | One blob: all paths, metadata, content blocks, availability |
| `GET /api/v1/blobs/{blake3}/preview?kind=thumb\|page\|poster\|preview` | A rendition of the file, never the original (capability `previews`, [docs/previews.md](previews.md)); errors `preview_forbidden`, `preview_unavailable`, `preview_too_large`, `preview_failed` |

### Classification, review and themes (C8)

Every folder carries `classification` (null when not classified): `kind`
(`project`, `thematic_block`, `mixed`, `unknown`), `theme`, `confidence`, `source`
(`marker`, `llm`, `human`: a human decision always wins), `needs_review`,
`decided_at`, `review_reason` (`content_changed`: a human decision whose folder changed a lot
after a rescan; it stands, but is to confirm again) and the coherence `score`, `candidate` and
`disagreement` (`candidate_vs_llm`, `low_vs_block`) computed without the model.

| Method and path | What |
|---|---|
| `GET /api/v1/folders/{id}/classification` | The decision, its history (append-only, newest first), the coherence components, the place in the queue, and the decisions on the files of a mixed folder |
| `POST /api/v1/folders/{id}/classification` | **Correct**: record a human decision `{kind, theme, note}`. Never sent to the model again; becomes a few-shot example |
| `POST /api/v1/folders/{id}/classification/validate` | Confirm the current verdict as a human decision, or confirm a flagged human decision again (`409 nothing_to_validate` if there is none to confirm) |
| `POST /api/v1/folders/{id}/classification/prioritize` | Queue the subtree and put it ahead `{priority 0–99 (default 10), force}` |
| `GET /api/v1/classification/review` | Folders to review: `filter` = `unclassified`, `low_confidence` (`max_confidence`, default 0.6), `disagreement`, `needs_review`, `candidates`, `all`; `source`, `path` (and below), `kind`, `limit`, `offset`; and `category_id` (a category of your taxonomy: the folders whose theme is one of its labels; `404` if it is not yours) or `label` (the folders whose theme folds to this label, as in the taxonomy; not with `category_id`, `422`). `counts` gives every filter's size in the same scope. Each folder's `classification.reasons` holds the decision's reasons (the note of a human decision when it has no reasons), so a list reads without opening each folder |
| `GET /api/v1/folders/{id}/export?depth=&reasons=` | Markdown of the structure under a folder: statistics, decisions, reasons. No file names, no content. At most 3 000 folders |
| `GET /api/v1/taxonomy` | The caller's own theme categories with their synonyms and use counts, labels in no category, the vocabulary offered to the model (another user's categories are never listed; their ids are `404`). `?similar=N` (0-10) adds to each category `similar_categories`, the N others whose names are the closest (`{id, canonical, similarity}`, the cosine of the embeddings), left out when the embedding service does not answer |
| `POST /api/v1/taxonomy/consolidate` | Group the caller's labels in use into pending categories by meaning (needs the embedder: `422 mode_unavailable`, `503 embedder_unavailable`; `403` for a credential narrowed to part of the archive). `?dry_run=true` attaches and creates nothing and lists in `moves` what a run would do, label by label, with the folders each covers |
| `PATCH /api/v1/taxonomy/categories/{id}` | `{canonical?, status?}`: rename; `validated` offers it to the model, `rejected` hides it |
| `POST /api/v1/taxonomy/categories/{id}/merge` | `{into}`: move its labels to another category (pinned). Answers `{dry_run, undo_id, moves, folders, removed_category}`; `?dry_run=true` previews it and records nothing |
| `POST /api/v1/taxonomy/labels/move` | `{label, category_id \| null}`: put a label in a category (pinned) or in none. Answers like a merge; `?dry_run=true` previews it |
| `POST /api/v1/taxonomy/changes/{id}/undo` | Put back the merge or move `undo_id` named: the category returns with its id, name, status and the labels that are still where the merge put them; a label returns to its category, pin and spelling. `409` if already undone or the taxonomy changed since (name taken, target gone, label moved again) |
| `GET /api/v1/dashboard?source=` | Pipeline progress: inventoried, extracted, embedded, classified, the queues, and the state of the model endpoint as the last worker saw it for the caller's folders, and the latest rescan (what changed, what was queued, which human decisions were flagged). Each queue (`extraction`, `embedding`, `classification`) carries `last_progress_at` (when a row last reached `done`) and `oldest_pending_at` (when the oldest `pending` row was queued), so a stage that moves can be told from one that does not; `extraction.awaiting_sources` names the sources the `awaiting_source` blobs wait for, with their count, since when, and whether a client is attached (`online`); `extraction.waiting_for_client` names, the same way, the sources of the `pending` blobs that only a client can supply (no local copy): they are fetched during a session of that client, so they do not move until one opens, for example after a server restart interrupted their transfer (`pending` is also the state of a row that waits for a retry delay or for a worker); `embedding.service` says whether the embedding service answers (`state` `up`/`down`/`unknown`, `since`, `seen_at`, `last_ok_at`, a fixed `last_error`, the `endpoint` without credentials), as the embedding workers saw it in their own batches (nothing polls it; `unknown` until one ran). Carries an `ETag` and `Cache-Control: private, no-cache`; `If-None-Match` with it answers `304` until the answer changes (poll with it) |
| `GET /api/v1/index/failures?stage=&source=&limit=&cursor=` | What the pipeline gave up on: the failed rows of the extraction, embedding and classification queues, newest attempt first, for the files and folders the caller can browse. Each has `stage`, `source`, `path` (the file's first visible path, or the folder), `path_count`, `blake3`/`size`/`mime_type` (null for a folder), `attempts`, `error` (what the stage recorded, with the paths under the server's own directories replaced by `<server path>`, cut to 500 characters), `error_class` (a coarse class set where the failure is recorded, see the vocabulary in `api/openapi.yaml`; null for classification and for rows that failed before classes existed) and `last_attempt_at`. `attempts` counts the retries a row used: a failure that is final at the first try (a processor failed on the bytes, a path was refused) is `failed` with `attempts` 0. Paged by `cursor`; `total` counts every match. Capability `index.failures` |

**Breaking for API clients (taxonomy):** `POST /api/v1/taxonomy/categories/{id}/merge` and `POST /api/v1/taxonomy/labels/move` answer `200` with a JSON body (`{dry_run, undo_id, moves, folders, removed_category}`) where they used to answer `204 No Content`. A client that treats only `204` as success must accept any `2xx`.

All the `POST`/`PATCH` need the `admin` scope. Capabilities: `classification`,
`classification.edit`, `taxonomy`, `dashboard`, `index.failures`, `export`.

### Duplicates (C5)

`GET /api/v1/duplicates` (summary), `GET /api/v1/duplicates/clusters` (`kind`
`exact`/`near`/`visual`, `state` `all`/`unresolved`/`decided`, paging; each cluster carries the caller's latest
`decision`, or null), `GET /api/v1/duplicates/clusters/{id}` (members,
likely original and why), `GET /api/v1/blobs/{blake3}/duplicates`. Every cluster row (list,
detail, clusters of a blob) names its likely original twice: `original` (the blob: hash, size,
type) and `original_path` (`{source, folder, filename}` of the first live path of that member the
caller's scope shows, oldest first; null when `original` is), so a list needs no request per row
(D303). Read-only,
scoped to the user's sources, capability `duplicates`; clusters are built by
`cafi-server duplicates build` (`docs/specs/08-duplicates.md`).

### Tidy plans (T1–T4)

Capability `tidy`; the concepts and rules are in [docs/tidy.md](tidy.md). Reading needs `browse`, editing
`plan`, approving `approve`; everything the caller may not browse is absent, never forbidden. The
`POST`/`PATCH` need the `admin` scope.

| Method and path | What |
|---|---|
| `POST /api/v1/plans` | `{name, scope: {sources?, path_prefix?, kinds?}}`: creates a plan and runs the proposer; returns the plan and what the run did |
| `GET /api/v1/plans`, `GET /api/v1/plans/{id}` | Summary: operations per kind and state, `bytes_to_move`, `bytes_to_quarantine`, `blocked`, `stale`, and (to a caller who sees the whole scope) the folders left alone by reason and `waiting_for_a_validated_theme` |
| `PATCH /api/v1/plans/{id}` | `{name?, status?}` (`draft`, `reviewing`, `archived`) |
| `POST /api/v1/plans/{id}/regenerate` | Reruns the proposer and a staleness sweep; says what changed |
| `GET /api/v1/plans/{id}/ops?state=&kind=&path=&side=&conflict=&stale=&min_confidence=&order=&limit=&offset=` | Operations, ordered by execution `seq` unless `order` is `-impact`, `path` or `confidence`; `path` is a prefix on the source or target `side`; `conflict` is `blocking`, `any` or `none` |
| `GET /api/v1/plans/{id}/tree?side=target\|source&path=` | One level of the tree of targets or sources with the operations, states and bytes below each node |
| `GET /api/v1/plans/{id}/ops/{op}` | One operation with basis, rationale, conflicts and events |
| `PATCH /api/v1/plans/{id}/ops/{op}` | `{state?: accepted\|rejected\|proposed, dst_path?, collision?: suffix\|merge\|ask\|skip, note?}`; an edit re-runs the conflict check; accepting a blocked or stale operation is `409 conflict` (`details.reason`, `details.operation`) |
| `POST /api/v1/plans/{id}/bulk` | `{action: accept\|reject\|reopen\|suffix, filter: {state, kind, path, side, conflict, stale, min_confidence}}`: returns `batch_id`, `changed` and `skipped` by reason |
| `POST /api/v1/plans/{id}/bulk/{batch}/undo` | Restores what the batch changed, except the operations touched since |
| `POST /api/v1/plans/{id}/refresh?path=&side=` | Re-bases the stale operations of a subtree |
| `POST /api/v1/plans/{id}/approve` | `{scope: {path, side}, note}`: a new immutable revision of the accepted, current, unblocked operations; `excluded` counts what was left out and why. `422` when nothing can be approved |
| `GET /api/v1/plans/{id}/revisions`, `…/revisions/{rev}?format=json\|md`, `…/revisions/{rev}/export` | The revisions; one as JSON or as the Markdown dry-run (byte-identical on every request); the whole revision as a file (unsigned; 409 for a `review_only` revision, approved before revisions carried their basis) |
| `GET /api/v1/plans/{id}/events` | The audit trail of the plan, newest first |
| `POST /api/v1/duplicates/clusters/{id}/decision` | `{action: keep\|keep_all\|not_duplicates\|retract, keep?: [...], plan_id?}` (capability `duplicates.decide`; needs `decide`, and `plan` for the operations). Answers `{review_id, cluster_key, kind, action, plan_id?, operations_created, operations_withdrawn, operations_approved, skipped, kept}`; see below |
| `GET /api/v1/duplicates/reviews?cluster_id=&limit=` | The latest decision of each cluster |

A decision on a cluster **replaces** the caller's earlier one: the `delete_copy` operations the earlier decision created and the new
one does not repeat are withdrawn (state `rejected`; the plan's events say `decision_superseded`), the repeated ones are left as
they are, so deciding the same thing twice changes nothing. `retract` takes the decision back: its operations are withdrawn and
the cluster reads as unresolved again (`state=unresolved` lists it, `GET /duplicates/reviews` no longer does); `409` when there
is nothing to retract. The history keeps every step. An operation that an approved revision carries is never withdrawn (a revision
is immutable, spec 09 §6.3): it is counted in `operations_approved` and a `keep` that would keep a path it quarantines is `409`.
`operations_withdrawn` counts what was withdrawn. `skipped` counts, for a `keep`, the paths that got no new operation, by reason:
`protected` (the location is under a protected path, for example Immich's) and `already_planned` (an active operation already
exists for the path in the plan). Those are the only two reasons.

### Triage (V2)

Capability `triage`; [docs/triage.md](triage.md). Reads need `browse`, decisions `decide` on each folder; the
`POST`/`DELETE` need the `admin` scope.

| Method and path | What |
|---|---|
| `GET /api/v1/triage/queue?source=&path=&kind=&min_bytes=&recheck=&who=&limit=&cursor=` | Cards, most valuable first (`impact`), with `total` and `next_cursor` |
| `GET /api/v1/triage/cards/{folder_id}` | The card: verdict, evidence, context, alternatives, previous decision |
| `GET /api/v1/triage/cards/{folder_id}/similar` | Siblings that could take the verdict (at most 50) |
| `POST /api/v1/triage/decisions` | `{actions: [{folder_id, expected_decision_id, action: accept\|correct, kind?, theme?, note?}], apply_to_similar_of?, apply_to?}`: one atomic batch; `{batch_id, decisions, covered}`. `expected_decision_id` is the card's `verdict.decision_id` (required by `accept` and by a `correct` that omits the kind or the theme). `409 stale_card` when it is no longer the decision in force (nothing recorded); `409 nothing_to_validate` when there is nothing to accept |
| `POST /api/v1/triage/batches/{id}/undo` | Undoes what is still effective, reports the rest |
| `GET /api/v1/triage/stats?source=&since=` | Decisions per minute, coverage, correction and undo rates (your own counts) |
| `POST /api/v1/triage/skips` `{folder_id}`, `DELETE /api/v1/triage/skips/{folder_id}` | Your own skip list |

`GET /api/v1/triage/stats` computes everything from the caller's own records, on what their credential shows (no name, path
or content is in any figure). `since` (RFC 3339) defaults to 30 days ago; `source` limits it to one source; `by` accepts `user`
only (the default). The answer has these members:

| Member | Meaning |
|---|---|
| `since` | The start of the period, RFC 3339 |
| `users[]` | The caller's own triage figures over the period: `decisions` (every decision recorded, bulk ones counted per folder), `accepts`, `corrections`, `bulk`, `batches`, `active_minutes` (minutes in which they did something), `decisions_per_minute`, `cards_per_minute` (cards looked at: accepts and corrections), `correction_rate` (corrections ÷ (corrections + accepts)) and `undo_rate` (decisions undone ÷ decisions). Empty when they made no decision in the period; the rates are 0 when their denominator is 0 |
| `coverage` | `{bytes, decided_bytes, share}`: how much of the bytes the caller can see is settled, **now** (not over the period). `bytes` is the sum of the bytes directly in each folder of the sources shown, leaving out dependency directories, folders under a `skip_paths` entry of the processors configuration (subtrees another tool manages), and folders that an Immich import covers (the folder, what is below it, and its ancestors). `decided_bytes` is the part of those bytes in folders whose effective decision is human, or is a model or marker verdict with a confidence of at least 0.9, no coherence disagreement and no `needs_review`, or that sit at or below a folder a person decided as `thematic_block` or `project`. `share` is `decided_bytes` ÷ `bytes`, rounded to three decimals; 0 when `bytes` is 0 |
| `dedup` | `clusters_resolved` (distinct duplicate clusters the caller decided in the period) and `planned_bytes` (the bytes their accepted or edited `delete_copy` operations put in quarantine, in the period) |
| `plan_review` | `operations_decided` (operations they accepted, rejected or edited in the period) and `approvals` |
| `projects` | The catalogue now: `total` project roots, `settled` (those with a state other than `unsure`) and `archived_bytes` |

### Folders and their statistics

A **folder** exists for every directory that has at least one non-deleted file
somewhere below it, the source root (`path: ""`) included. Ids are stable: they
survive recomputation as long as the folder exists.

```json
{
  "id": 12, "source": "home", "path": "Documents/Factures EDF", "name": "Factures EDF",
  "parent_id": 5, "depth": 2, "folder_count": 2,
  "direct_file_count": 0, "file_count": 8, "direct_size": 0, "total_size": 412800,
  "mime_types": [{"value": "application/pdf", "count": 8}],
  "min_mtime": "2020-02-03T09:12:44Z", "max_mtime": "2021-11-20T16:01:09Z",
  "markers": [{"name": "go.mod", "type": "go", "category": "code", "weak": false}],
  "project": {"role": "root", "type": "go", "category": "code", "confidence": "high",
              "markers": ["go.mod"], "root_id": null, "subproject_count": 0, "needs_review": false},
  "stale": false, "computed_at": "2026-12-15T14:42:29Z"
}
```

- `file_count`, `total_size`, `mime_types`, `min_mtime`, `max_mtime` are
  **recursive**; `direct_*` count the folder's own files; `folder_count` counts
  direct sub-folders (that contain files).
- `mime_types` is the recursive distribution, most frequent first. The MIME type
  is what the client sniffed from the first 512 bytes.
- `markers` lists the project markers *directly inside* the folder: files such as
  `go.mod`, `Cargo.toml`, `*.prproj`, `*.lrcat`, or directories such as `.git/`,
  `.obsidian/` (the name carries a trailing slash), from the default table in
  `internal/markers`. A marker is a hint; `weak` markers (a lone `Makefile`) are
  poor hints.
- `project` is the detection verdict ([projects.md](projects.md)), `null` when
  the folder is not in a project. `role` is `root` (topmost project), `subproject`
  (a strong project nested in a root: noted, not classified) or `inside` (a folder
  below a root; `type`, `category` and `confidence` are then null and `root_id`
  names the root). `confidence` is `low` when only weak markers were found, with
  `needs_review: true`; `review_reason` says why when it is not that
  (`dependency dir without manifest`: a folder known only by its `vendor/`).
- `dependency_dir` is the name of the dependency directory (`vendor`,
  `node_modules`…) the folder is or is below, `null` elsewhere. Such folders are
  not classified, their files are not indexed and their markers make no project
  ([projects.md](projects.md#dependency-directories)).
- Paths are relative to the source root, with no leading or trailing slash.
  `?path=/docs/` and `?path=docs` are the same folder; `.` and `..` segments are
  refused (422).

**Freshness.** Folders are derived from the indexed paths. After a sync session
that changed a source, the server recomputes that source's folders in the
background (within a few seconds; during a long first scan, every two minutes); until then `stale` is `true` on its folders
and `folders_stale` on the source. A source whose folders were never computed
answers `409 folders_not_built`.

**Backfilling an existing database.** A database populated before folders existed
has paths and no folders. Starting the server (`serve`) detects such sources and
rebuilds them in the background; meanwhile the folder endpoints answer
`409 folders_not_built`. To do it explicitly, or to force a rebuild (after a
change of the marker table, say), run, with the server up or down:

```bash
cafi-server folders rebuild            # every source
cafi-server folders rebuild --source home
```

It is idempotent, takes a few seconds per million files, and never changes
folder ids.

### Projects

`GET /api/v1/projects` lists the detected projects (topmost ones by default).

| Parameter | Meaning |
|---|---|
| `source` | One source code (default: all of the user's). |
| `q` | Case-insensitive substring of the path. |
| `type`, `category`, `confidence` | Exact filters (`category`: `code`, `creative`, `other`; `confidence`: `high`, `low`). |
| `role` | `root` (default), `subproject`, `any`. |
| `root_id` | Only the projects nested in this root (use with `role=subproject`). |
| `review=true` | Only the projects flagged for review. |
| `state` | `active`, `archived`, `abandoned`, `unsure`, or `none` (nobody said anything). |
| `idle_for` | Only projects with no change for that long: `90d`, `18m`, `2y`. |
| `order` | `path` (default), `-size`, `-file_count`, `-mtime`, `type`, `-subprojects`, `review` (flagged first, then the idlest), `idle`. |
| `limit`, `offset` | Paging (`limit` 1–500, default 100). |

The answer has `total`, `projects` (folders, as above, each with a `catalogue` entry: [projects.md](projects.md#the-catalogue))  and `facets`: the counts of
the source's projects by `type`, `category` and `confidence`, and `needs_review`
— whatever the other filters, so a filter UI can list what exists. The server
advertises the endpoint in `capabilities` (`projects`).

### Search

`POST /api/v1/search`; every field is optional.

```json
{
  "q": "facture edf 2021",
  "mode": "auto",
  "filters": {
    "sources": ["home"], "mime_prefixes": ["application/pdf", "image/"],
    "path_prefix": "Documents", "size": {"min": null, "max": 10485760},
    "mtime": {"from": "2020-01-01T00:00:00Z", "to": null}, "has_content": null
  },
  "facets": ["mime_type", "source", "mtime_year"],
  "limit": 50, "offset": 0
}
```

- **Terms** are the letters and digits of `q`, ANDed; each term may match the
  filename or the folder path. Words are split on punctuation, underscores and
  camelCase (`myApp` matches `app`), case and accents are ignored.
- If nothing matches, the query is retried allowing one typo in words of four
  letters or more (never in numbers): the response says `"fuzzy": true`. The
  retry depends on the exact search alone, so every page of one query (even one
  past the end) comes from the same search, with the same `total`.
- An empty `q` **browses**: all blobs matching the filters, newest first
  (`mode_used: "browse"`).
- Results are **blob-centric**: a file that exists at five paths comes back once,
  with up to 5 `paths` and the true `path_count`. `score` is comparable within a
  response only.
- `path_prefix` matches that folder and everything below it, by whole segments
  (`doc` does not match `docs`). Use it to search inside a folder of the tree.
- `total` is exact up to 10 000; beyond, `total_is_estimate` is `true` and `total`
  is a lower bound. `offset` > 10 000 is refused (`result_window_exceeded`).
- `facets` are computed over the 1 000 best blobs; `facets_approximate` says when
  the result set is larger. Requested facets always appear, possibly empty.
- **Modes** (`mode`): `filename` (the above), `content` (BM25 over the extracted
  text, terms ORed and ranked), `semantic` (nearest chunks to the query's
  vector), `hybrid` (filename + content + semantic, fused with reciprocal rank
  fusion). The three need `q`. `auto` is `hybrid` when the server has an
  embedding service, otherwise `filename`. `semantic` and `hybrid` answer
  `422 mode_unavailable` unless `capabilities` has `search.semantic` /
  `search.hybrid`; `content` is `search.content`. See
  [semantic-search.md](semantic-search.md).
- In the fused modes each result has `matched_on` (the arms that found it) and up
  to three `highlights`: `{processor_code, block_kind, block_index, char_start,
  char_end, snippet, arm}` (`arm`: `content` or `semantic`; a content snippet marks
  the terms with `<mark>`). A fused search has at most 600 results
  (`total_is_estimate` when an arm was full, or when one very long document filled
  the window an arm reads before it found 200 distinct files), facets are
  approximate, and
  `degraded: ["semantic"]` says the embedding service did not answer and the
  other arms did. Every search has a statement timeout.
- `filters.has_content` applies to every arm: `true` keeps files with extracted
  text, `false` files without. The content and semantic arms only rank extracted
  text, so with `false` they find nothing (`content` and `semantic` answer an
  empty list, `hybrid` answers from the filename arm alone).
- In `hybrid`, a file whose name is exactly the query (whole name, ignoring case)
  comes first, then the fused order; it has no need of extracted content.

#### Operator note: rebuilding the filename search index

The filename search reads the BM25 index `file_paths_search_idx` (migration 00003). On a corpus of about a million
paths that was filled by a long scan, **rebuilding that index made filename searches 2 to 3 times faster** in one
measurement, and the index went from 62 MB to 40 MB (huge fixture profile, 995,822 paths; 50 requests after 5
warm-ups, p50 / p95 in ms, the same server build before and after):

| query | before | after |
|---|---|---|
| `IMG_1234` | 356 / 506 | 107 / 118 |
| `rapport` | 184 / 209 | 108 / 129 |
| `Договор` | 164 / 192 | 92 / 102 |
| `facture` (111,295 matching paths) | 490 / 538 | 412 / 456 |
| `facture` with facets | 970 / 1073 | 778 / 847 |

The queries that scan the most paths (`path_prefix`, a deep `offset`) did not move. The rebuild took 2.8 s on that
corpus (two parallel workers). The command that was run, as the database owner:

```sql
DROP INDEX file_paths_search_idx;
CREATE INDEX file_paths_search_idx ON file_paths
USING bm25 (id, (filename::pdb.source_code('ascii_folding=true')), (folder::pdb.source_code('ascii_folding=true')))
WITH (key_field = 'id');
```

Run it when nobody searches: `[INFERENCE]` filename search is unavailable between the two statements, and inserts into
`file_paths` during the build are blocked (not measured). The measurement was made once, on one machine, and the cause
of the difference (an index grown by inserts against one built in a single pass) is `[INFERENCE]`: it was not checked,
nor how fast a rebuilt index degrades under later scans, nor whether `REINDEX INDEX` gives the same result. Nothing
rebuilds the index by itself and no `cafi-server` command does it: the statement repeats the index definition of the
migration, and a second copy of it in the code could drift from the schema (D302). The content index
(`blob_content`, migration 00005) was not measured.

### Blob detail

`GET /api/v1/blobs/{blake3}`: `paths` (all of them, no cap), `metadata`,
`content_blocks` (processor `code`, block `index`, `kind`, `label`, `length`; no text), `artifacts` (empty until phase 4),
`availability` (`holding_sources`: they hold it; `local_sources`: the server can
read it itself; `online_sources`: can serve it now, always empty before daemon
mode) and `index_status`.
