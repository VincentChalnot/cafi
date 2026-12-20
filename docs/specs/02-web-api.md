# Phase 1 — HTTP/JSON API and JWT authentication

Delivers the first read path into the index. Ships before content indexation so
that the auth model, API shape and UI stack are validated against real data
(~1M filenames) while the expensive machinery is still being built.

## 1. Transport

A second listener in the same process:

| Listener | Port (default) | Protocol | Audience |
|---|---|---|---|
| gRPC | 50051 | gRPC over HTTP/2 | `cafi-client`, machine agents |
| HTTP | 8080 | HTTP/1.1 + JSON | Web UI, scripts, `curl` |

Two listeners rather than `cmux` on one port: the auth models differ (opaque
bearer token vs. JWT), the failure modes differ, and multiplexing buys nothing
when both are behind the same reverse proxy anyway.

No gRPC-Web, no grpc-gateway. The HTTP API is designed for its consumer rather
than generated from the sync protocol, which is shaped for streaming ingestion
and would make a poor query API.

Standard library `net/http` with `http.ServeMux` (Go 1.22+ pattern routing) is
sufficient; no router dependency is needed for ~12 endpoints.

Configuration:

| Variable | Default | Meaning |
|---|---|---|
| `HTTP_PORT` | `8080` | HTTP listener port |
| `HTTP_CORS_ORIGINS` | *(empty)* | Comma-separated allowed origins |
| `CAFI_JWT_SECRET` | *(required)* | HMAC signing key, ≥32 bytes |

If `CAFI_JWT_SECRET` is unset the HTTP listener refuses to start. Provide
`cafi-server secret generate` to print a suitable value.

## 2. Authentication

### 2.1 Model

Two distinct credential types, deliberately not interchangeable:

| | Machine tokens | Web tokens |
|---|---|---|
| Format | `cafi_<id>_<secret>` opaque | JWT (HS256) |
| Issued by | `cafi-server token add` | `cafi-server webtoken create` |
| Used on | gRPC | HTTP |
| Scoping | set of sources (`token_sources`) | user + scope claim |
| Storage | client SQLite config | browser `localStorage` |

A machine token must be rejected on the HTTP API and vice versa. They answer
different questions: a machine token says "this agent may sync these sources",
a web token says "this human may read the index".

### 2.2 JWT

Signed with HS256 using `CAFI_JWT_SECRET`. Asymmetric signing buys nothing when
the same process issues and verifies.

Claims:

```json
{
  "iss": "cafi",
  "sub": "1",                                     // users.id
  "jti": "0f9a2c6e-...",                          // web_tokens.jti
  "scope": "admin",
  "iat": 1767225600,
  "exp": 1774915200
}
```

Verification, in order:

1. Signature.
2. `exp` / `iat`.
3. `jti` exists in `web_tokens` and `revoked_at IS NULL`.

Step 3 is what makes revocation possible; without it a leaked token is valid
until expiry with no recourse. It is one indexed lookup, cached for 60 s.

New table:

```sql
CREATE TABLE web_tokens (
    id          INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id     INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    jti         UUID NOT NULL UNIQUE,
    name        TEXT NOT NULL,
    scope       TEXT NOT NULL DEFAULT 'admin',
    issued_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at  TIMESTAMPTZ NOT NULL,
    revoked_at  TIMESTAMPTZ,
    last_used_at TIMESTAMPTZ
);
```

`last_used_at` is written at most once per minute per token to avoid a write
per request.

### 2.3 CLI

```
cafi-server webtoken create <username> [--name laptop-browser] [--ttl 90d]
cafi-server webtoken list
cafi-server webtoken revoke <username> <name>
```

`create` prints the JWT once. It is not recoverable afterwards (only the `jti`
is stored), which is the point.

### 2.4 Browser flow

1. Admin runs `webtoken create`, copies the JWT.
2. Pastes it into the UI's setup screen.
3. UI calls `GET /api/v1/session` with the token.
4. On 200, UI persists the token in `localStorage` and renders the app. On 401
   it shows the paste screen again with the failure reason.
5. On any subsequent 401, the UI clears storage and returns to the paste screen.

This is the "initial negotiation" — one round trip that both validates the token
and tells the UI what the server supports (§4.1), so the UI can hide features
the server does not have (vector search before Phase 5, thumbnails before
Phase 4) without version sniffing.

**Accepted risk:** a JWT in `localStorage` is readable by any XSS on the origin.
For a single-user, admin-only, self-hosted tool with a static frontend and no
user-generated HTML, this is the right trade for the complexity it avoids
(cookies would need same-site hosting or a CORS credential dance). It should be
a conscious decision recorded here rather than a default. Mitigations: a strict
CSP on the static bundle, and a default TTL measured in weeks rather than years.

## 3. Conventions

- Base path `/api/v1`. Breaking changes bump to `/api/v2`; additive changes do
  not bump.
- `Content-Type: application/json; charset=utf-8`.
- Timestamps are RFC 3339 UTC strings. Note this differs from the wire and DB
  representation of `mtime`, which is a Unix integer — the API converts.
- Sizes are integers in bytes. Durations are integers in milliseconds.
- Unknown query parameters and unknown JSON body fields are **rejected** with
  400 rather than ignored, so UI typos surface immediately.
- Errors:

```json
{
  "error": {
    "code": "source_offline",
    "message": "No online client currently holds this blob.",
    "details": { "sources": ["laptop"] }
  }
}
```

  `code` is a stable machine-readable enum, documented exhaustively. `message`
  is for humans and may change. Status codes: 400 malformed, 401 missing or
  invalid token, 403 valid token without the required scope, 404 unknown
  resource, 409 resource exists but the operation cannot be satisfied right now,
  422 semantically invalid query, 429 rate-limited, 500 internal.

- CORS: `HTTP_CORS_ORIGINS` is an explicit allowlist; no wildcard when a token
  is involved. Preflight cached 24 h. Only `Authorization` and `Content-Type`
  request headers permitted.

## 4. Endpoints (Phase 1)

Unauthenticated:

```
GET  /healthz          liveness, no dependencies checked
GET  /readyz           readiness, checks the database
```

Authenticated (`Authorization: Bearer <jwt>`):

```
GET  /api/v1/session
GET  /api/v1/sources
GET  /api/v1/stats
POST /api/v1/search
GET  /api/v1/blobs/{blake3}
```

### 4.1 `GET /api/v1/session`

```json
{
  "user": { "id": 1, "username": "vincent" },
  "scope": "admin",
  "expires_at": "2026-11-01T00:00:00Z",
  "server": {
    "version": "1.2.0",
    "capabilities": ["search.fulltext", "search.filename"]
  }
}
```

`capabilities` grows as phases land: `search.vector`, `search.hybrid`,
`artifacts.thumbnail`, `artifacts.preview`, `download.live`. The UI branches on
this list, never on the version string.

### 4.2 `GET /api/v1/sources`

```json
{
  "sources": [
    {
      "code": "laptop",
      "strategy": "remote",
      "path": null,
      "file_count": 412903,
      "total_size": 918273645,
      "last_seen_at": "2026-08-01T09:12:00Z",
      "online": false
    }
  ]
}
```

`online` is `true` while a client holds an attachment (`Indexer.Attach`) for the
source: either one serving downloads (`download` capability) or one only
showing it is alive (`presence` capability, `cafi-client daemon --presence`).
It is about the **client**, and nothing else: it does not mean that an original
can be downloaded (that is `GET /files/{id}/availability`, per file, and only a
client serving downloads makes it `true`), `availability.online_sources` of a
blob keeps its own meaning, and a source the server reads itself
(`strategy=local`) has no client and is `false`. The server derives it from live
attachments by source id, restricted by the token to the sources it may use
(decisions D272). `last_seen_at` requires a new `sources.last_seen_at`
column, updated on handshake — worth adding in Phase 1 since the UI needs to
show staleness.

Counts on a 1M-row table are too slow for a per-request `COUNT(*)`. Maintain
them in a small `source_stats` table updated by the sync handler, or accept
`pg_class.reltuples` estimates and mark them as such. Recommendation:
maintained counters, since they are also wanted in `/stats`.

### 4.3 `GET /api/v1/stats`

Index-wide counters for the UI dashboard: total paths, distinct blobs, total
bytes, deduplicated bytes, counts by index-queue status (all zero until
Phase 3), extraction coverage.

### 4.4 `POST /api/v1/search`

`POST` rather than `GET` because the filter object is structured and nests more
than a query string should carry. Searches are not cacheable by intermediaries
anyway, and the body avoids URL length limits on long queries.

Request:

```json
{
  "q": "invoice 2024",
  "mode": "auto",
  "filters": {
    "sources": ["laptop", "nas"],
    "mime_prefixes": ["application/pdf", "image/"],
    "path_prefix": "documents/",
    "size": { "min": null, "max": 10485760 },
    "mtime": { "from": "2024-01-01T00:00:00Z", "to": null },
    "has_content": null
  },
  "facets": ["mime_type", "source", "mtime_year"],
  "highlight": true,
  "limit": 50,
  "offset": 0
}
```

All fields optional. An empty `q` with filters is a valid browse query, ordered
by `mtime` descending.

`mode`:

| Value | Behaviour |
|---|---|
| `auto` | Server picks the best available strategy given its capabilities. Default. |
| `filename` | BM25 over filename and folder only. |
| `content` | BM25 over extracted content only (Phase 3+). |
| `semantic` | Vector similarity only (Phase 5+). |
| `hybrid` | RRF fusion of all enabled arms (Phase 5+). |

Requesting a mode the server does not advertise in `capabilities` returns 422
rather than silently degrading — silent degradation makes "why are my results
bad" unanswerable.

`mime_prefixes` matches by prefix so `"image/"` selects all images. This is
deliberately not a glob; prefix matching is index-friendly and covers the real
cases.

Response:

```json
{
  "total": 1247,
  "total_is_estimate": false,
  "took_ms": 43,
  "mode_used": "filename",
  "results": [
    {
      "blake3": "af09...",
      "size": 284719,
      "mime_type": "application/pdf",
      "score": 8.42,
      "matched_on": ["filename"],
      "paths": [
        {
          "source": "laptop",
          "folder": "documents/2024",
          "filename": "invoice-acme.pdf",
          "path": "documents/2024/invoice-acme.pdf",
          "mtime": "2024-03-11T14:22:31Z"
        }
      ],
      "path_count": 3,
      "highlights": [],
      "artifacts": [],
      "has_content": false
    }
  ],
  "facets": {
    "mime_type": [ { "value": "application/pdf", "count": 812 } ],
    "source":    [ { "value": "laptop", "count": 1100 } ],
    "mtime_year":[ { "value": "2024", "count": 640 } ]
  }
}
```

Results are blob-centric, not path-centric — this is a content-addressable
index, and returning the same file five times because it exists at five paths
would be wrong. `paths` is capped (default 5) with `path_count` giving the true
total; the full list comes from the blob detail endpoint.

`score` is comparable **within one response only**. Never across responses, and
never persisted. Document this loudly; it is the classic BM25 misuse.

### 4.5 Pagination

`limit` ≤ 200 (default 50). `offset` ≤ 10,000; beyond that the API returns 422
`result_window_exceeded` and tells the caller to narrow the query.

Deep offset pagination over a 1M-row BM25 result set degrades badly, and
relevance-ordered results past a few hundred items have no practical meaning.
Keyset pagination on `(score, blob_id)` is possible but the tie-breaking is
fragile with fused scores. A hard window is the honest answer. Browse queries
(empty `q`, ordered by `mtime`) can be given a proper keyset cursor later if
the UI needs infinite scroll over the whole corpus.

`total` becomes an estimate above a threshold (`total_is_estimate: true`) rather
than paying for an exact count on every query.

### 4.6 `GET /api/v1/blobs/{blake3}`

Full detail for one blob: all paths across all sources, all extracted metadata,
content block summaries, available artifacts, availability. This is what the UI
opens when a result is clicked.

```json
{
  "blake3": "af09...",
  "size": 284719,
  "mime_type": "application/pdf",
  "first_seen_at": "2025-06-02T08:41:00Z",
  "paths": [ /* all of them, no cap */ ],
  "metadata": [],
  "content_blocks": [],
  "artifacts": [],
  "availability": {
    "local_sources": [],
    "online_sources": [],
    "holding_sources": ["laptop", "nas"]
  },
  "index_status": null
}
```

Empty collections until Phase 3+. `availability` distinguishes sources that
*hold* the blob (from `file_paths`) from those that could *serve* it right now
(online session, or `strategy=local` so the server can read it directly). The UI
uses this to decide whether to offer a download.

## 5. Search implementation

### 5.1 BM25 on filenames

```sql
CREATE INDEX file_paths_search_idx ON file_paths
USING bm25 (id, filename, folder)
WITH (key_field = 'id');
```

Verify the exact `WITH` options against the pinned ParadeDB version — `pg_search`
index syntax and the available tokenizer configuration have changed across
releases, which is another reason to pin the image (foundations §7).

Filenames need a tokenizer that splits on `.`, `_`, `-` and camel case, so
`invoice-acme-2024.pdf` matches `acme`. The default text tokenizer will not do
this. Expect to configure a custom tokenizer, and to want an ngram or fuzzy
fallback for partial-word matching, which is what users actually expect from a
file search box.

### 5.2 Filters

Filters are applied inside the BM25 query where `pg_search` supports it, and as
SQL predicates otherwise. Supporting indexes:

```sql
CREATE INDEX ON file_paths (source_id, mtime DESC);
CREATE INDEX ON blobs (mime_type);
CREATE INDEX ON blobs (size);
```

`path_prefix` uses `folder = $1 OR folder LIKE $1 || '/%'` — index-usable with
the default operator class on a `text` column only for the `LIKE` prefix form,
so add `varchar_pattern_ops` if the database is not in the `C` collation.

### 5.3 Blob aggregation

The natural query is path-centric (BM25 index is on `file_paths`), but results
are blob-centric. Aggregate with `DISTINCT ON (blob_id)` ordered by score, or a
window function taking the best-scoring path per blob, then join `blobs` for the
returned page only. Do not join and aggregate over the full result set.

### 5.4 Facets

Facet counts over a filtered 1M-row set are the most expensive part of the
query. Options, in order of preference:

1. `pg_search` aggregate support, if the pinned version provides it.
2. Compute facets over the top-N matching rows only, and label them as
   approximate in the response.
3. Skip facets in Phase 1 and add them once real query latency is measurable.

Recommendation: ship Phase 1 with `facets` accepted but only `source` and
`mime_type` implemented, both computed over a capped window. Measure before
building anything cleverer.

## 6. Rate limiting and safety

Single admin user, so this is about protecting against a runaway UI rather than
abuse. A simple per-token token-bucket (e.g. 20 req/s burst 50) returning 429
with `Retry-After` is enough. Every search carries a statement timeout
(`SET LOCAL statement_timeout`) so a pathological query cannot pin a connection.

## 7. Observability

Structured request logs: method, path, status, duration, token `jti`, result
count for searches. The current code uses `log.Printf` throughout; Phase 1 is a
good moment to move to `log/slog` with a level configurable by environment. Slow
queries above a threshold logged with the full search request body — this is the
single most useful diagnostic for a search system.

## 8. Keeping the API UI-agnostic

Concrete rules, since "UI-agnostic" is otherwise unfalsifiable:

1. **No presentational fields.** No `display_name`, no `icon`, no `color`, no
   `label`, no pre-formatted sizes or dates. The API returns `size: 284719`,
   never `"278 KB"`.
2. **No screen-shaped endpoints.** No `/api/v1/dashboard` returning whatever the
   dashboard happens to need. Endpoints map to resources; a screen composes
   several calls.
3. **No UI state.** No favourites, no recent searches, no column preferences, no
   sort defaults persisted server-side. If the UI wants those, they live in the
   browser.
4. **Ordering is explicit.** Any endpoint returning a list documents its order.
   The client never relies on incidental ordering.
5. **Additive evolution.** New fields may be added at any time; clients ignore
   unknown fields. Removing or retyping a field requires `/v2`.
6. **Enums are closed and documented.** Every `code`, `mode`, `strategy`,
   `block_kind` and `status` value is listed in this document. Clients may
   encounter unknown values from a newer server and must degrade gracefully.
7. **The test of record:** `curl` must be a first-class client. If an endpoint is
   awkward to use from a shell script, it has probably absorbed UI logic.

## 9. Acceptance criteria

- 1M `file_paths` rows loaded; a single-term filename search returns in under
  200 ms at p95, filtered by source and MIME.
- A revoked web token is rejected within 60 s without a restart.
- A machine token is rejected on every HTTP endpoint.
- `curl` can execute every endpoint with no client library.
- Requesting `mode: "semantic"` before Phase 5 returns 422 with a documented
  code, not an empty result set.

## 10. Implementation notes (milestone C1)

Phase 1 is implemented. The reference for using it is [../api.md](../api.md),
the contract is [../../api/openapi.yaml](../../api/openapi.yaml). Where the
implementation made a choice the spec left open (full rationale in
[../decisions.md](../decisions.md)):

- **Folders.** The tree is a first-class resource, beyond the endpoints listed in §4:
  a `folders` table with recursive statistics (file counts and sizes, direct and
  recursive, MIME distribution, mtime range, project markers) served by
  `GET /sources/{code}/folder`, `/folders/{id}`, `/folders/{id}/children`,
  `/folders/{id}/files` and `/folders?q=`. Statistics are derived data, recomputed
  per source after each sync session and by `cafi-server folders rebuild`.
  `/folders/{id}/files` takes `order` (`name`, `-size`, `-mtime`), `mime_prefix` and `q`; `total` counts the files that match (D278).
  `/sources/{code}/folder/chain` returns the folders down to a path with the sub-folders of each level, for a tree opened on a deep path in one request (D279).
- **No `source_stats` table.** The per-source counters of §4.2 are read from the
  source's root folder, which already holds them; `folders_built_at` and
  `folders_stale` tell how fresh they are. `sources.last_seen_at` is updated on
  handshake. `sources.sync_*` record the
  sync sessions: `sync` on `GET /sources` (D282).
- **Capabilities** advertised: `search.filename`, `folders`.
- **Search** implements the `filename` mode (and `auto`, which resolves to it)
  with `pg_search`, the filters of §4.4, the three facets over a capped window of
  the 1 000 best blobs (`facets_approximate`), a typo-tolerant retry, and browsing
  on an empty `q` (`mode_used: "browse"`). `total` is exact up to 10 000 and a
  lower bound beyond (`total_is_estimate`). `content`, `semantic` and `hybrid`
  answer `422 mode_unavailable`.
- **Rate limit** 20 req/s, burst 50, per token; **logging** with `log/slog` for the
  HTTP side (level `CAFI_LOG_LEVEL`). Slow searches (≥ 500 ms) log the result
  count and timing, never the request body. Use the server-generated
  `X-Request-ID` (also `error.request_id` on errors) to correlate a failure
  with its registered route and status; never log raw URLs or credentials.
- **JWT** is implemented with the standard library (HS256 only; the header never
  chooses the algorithm).
