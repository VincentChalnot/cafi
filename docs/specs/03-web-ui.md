# Phase 2 — Static Web UI

A fully static bundle — HTML, CSS, JS, no server-side rendering, no build-time
coupling to the backend. Deployable to any static host, an object store, or a
directory behind the same reverse proxy as the API.

> **Implementation status (C2).** `web/` is in this repository: TypeScript,
> Svelte 5, Vite, client types generated from `api/openapi.yaml`
> (`openapi-typescript` + `openapi-fetch`). Built so far: runtime `config.json`,
> the token setup screen (validated against `GET /api/v1/session`, server
> message shown verbatim, 401 anywhere returns to it), the navigable folder tree
> with project badges, and the project list (filters and sort on the server,
> state in the URL). Search, sources and blob-detail screens come with later
> milestones. `config.json`'s `api_base_url` may be given with or without the
> `/api/v1` suffix. See `docs/decisions.md` D33 and `web/README.md`.

## 1. Repository and framework

**Open question.** Two options:

- **`web/` in this repository.** API and UI evolve together, one PR per feature,
  one CI pipeline. The risk is discipline: it becomes tempting to add an
  endpoint "for the UI".
- **Separate repository.** Enforces the UI-agnostic boundary structurally — you
  cannot casually reach into the server. Costs a coordinated release dance.

Recommendation: `web/` in this repo, with the boundary enforced by review and
by the rules in `02-web-api.md` §8 rather than by repository topology. A
one-person project does not need the coordination overhead, and the phase map
already keeps API and UI work in separate phases.

Framework: whatever you are fastest in. The requirements are modest — one search
box, a result list, a detail panel, a filter sidebar. Any of Svelte, Vue, React
or plain TypeScript with a small router works. Two constraints that matter more
than the framework choice:

- **No SSR, no server runtime.** The output must be static files.
- **The API client is generated or hand-written from this spec, not shared code
  with the Go server.** Sharing types across the boundary would defeat the
  purpose.

If you want types without coupling, publish an OpenAPI document from the server
(hand-written or generated) and generate the TypeScript client from that. The
OpenAPI document is a contract artifact, not shared code.

## 2. Hosting and configuration

The bundle must not have the API URL baked in at build time, or you cannot move
the deployment without rebuilding. Load it at runtime from a `config.json`
fetched relative to the bundle:

```json
{ "api_base_url": "https://cafi.example.com/api/v1" }
```

Falls back to same-origin `/api/v1` when the file is absent, which covers the
common case of the reverse proxy serving both.

CORS is only involved when the UI and API are on different origins. Same-origin
deployment behind one proxy avoids it entirely and is the recommended setup.

Serve the bundle with a strict CSP — `default-src 'self'`, no `unsafe-inline`.
This is the main mitigation for holding a JWT in `localStorage`
(`02-web-api.md` §2.4).

## 3. Screens

### 3.1 Token setup

Shown when `localStorage` has no token, or the last request returned 401.
Single input, paste the JWT from `cafi-server webtoken create`, validate against
`GET /api/v1/session`. On failure show the server's error `message` verbatim —
distinguishing "expired" from "revoked" from "malformed" matters when
debugging.

### 3.2 Search

The primary screen.

- Query input, debounced (~250 ms), issuing `POST /api/v1/search`.
- Mode selector, populated from `session.server.capabilities`. Before Phase 5,
  only filename search exists and the selector is hidden entirely rather than
  shown with disabled options.
- Filter sidebar: sources (multi-select from `GET /api/v1/sources`), MIME
  prefix, size range, date range. Reflected in the URL query string so searches
  are linkable and the back button works.
- Result list showing filename, folder, source, size, MIME, mtime, and a
  duplicate-count badge when `path_count > 1`. Highlights rendered when present.
- Result count, elapsed time, and an explicit indicator when `total_is_estimate`
  is true.
- Pagination respecting the 10,000-offset window, with a clear message when the
  window is exceeded rather than an error toast.

### 3.3 Blob detail

Opened from a result, ideally as a side panel so the result list stays visible.

- All paths across all sources, grouped by source — this is where the
  content-addressable model becomes visible and useful, showing where duplicates
  live.
- Extracted metadata table (empty until Phase 3).
- Content block preview with per-block match highlighting (Phase 3).
- Thumbnail or preview (Phase 4).
- Download button, enabled only when `availability.online_sources` is non-empty
  or the blob lives on a `local` source (Phase 6). When unavailable, state *why*
  — "laptop is offline" is actionable, a greyed-out button is not.

### 3.4 Sources

Read-only list: code, strategy, file count, total size, last seen, online state.
No mutation from the UI; source and token management stays in the server CLI.
Admin mutations through the browser would need a much more careful authorisation
story than a single pasted token, for no benefit at this scale.

### 3.5 Index status

Meaningful from Phase 3: queue depth by status, recent extraction errors from
the `errors` table, coverage (what fraction of blobs have extracted content),
and which blobs are stuck waiting for an offline source. This is the screen that
makes the pull architecture debuggable, and it is worth building properly.

## 4. Behaviour

- **Every request carries the JWT.** A 401 anywhere clears storage and returns
  to setup.
- **Search state lives in the URL.** Query, filters, mode, offset. Deep links and
  browser history come free.
- **In-flight requests are cancelled** when superseded (`AbortController`), so a
  fast typist does not queue eight searches.
- **No client-side result caching** beyond the current view in Phase 2. Scores
  are only comparable within one response and cached pages would mislead.
- **Degrade on capability.** Every feature gated on `server.capabilities` so one
  bundle works against servers at different phases.

## 5. Non-goals for Phase 2

Explicitly out of scope, to keep the phase shippable:

- Multi-user, roles, or per-source permissions. Single admin.
- Any write operation against the index.
- Offline support or service workers.
- Infinite scroll (the offset window makes it misleading).
- Bulk selection and bulk actions.

## 6. Acceptance criteria

- The bundle is a directory of static files, deployable with `rsync` and no
  runtime.
- Moving the API to a different host requires editing `config.json` only.
- A search is linkable: pasting the URL into a new browser reproduces the exact
  result set (given the same token).
- The bundle built for Phase 5 still works, with reduced features, against a
  Phase 1 server.
