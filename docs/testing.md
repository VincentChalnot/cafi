# Testing

| Suite | Command | Needs |
|---|---|---|
| Unit + fixtures + fake LLM + client migration lock | `mise run test` (`go test -short ./...`) | Go only, no Docker, no database |
| Everything, including integration tests | `mise run test-integration` (`go test ./...`) | a PostgreSQL: `DATABASE_URL`, or Docker |
| Migrations up / down / up | part of the integration suite (`internal/db` `TestMigrationsUpDownUp`) | idem |
| Client migration with real containers | `mise run verify-client-migration` | Docker |
| HTTP API with real images and `curl` | `mise run smoke-api` | Docker |

CI (`.github/workflows/ci.yml`) runs the short suite, then the full suite
against a ParadeDB service container (`DATABASE_URL`), and builds both Docker
images.

Nothing here touches real data: tests work on generated fixtures only.

## Integration tests and `DATABASE_URL`

Tests that need PostgreSQL call `testdb.Pool(t)` (`internal/testdb`):

- **`DATABASE_URL` set**: that server is used and **no container is started**.
  This is how the tests run where there is no Docker socket (the `dev`
  container of the instance, CI service containers). Point it at a dedicated
  test database on **ParadeDB** (the schema needs `pg_search`); the tests need
  the right to `CREATE SCHEMA` and to `CREATE EXTENSION IF NOT EXISTS pg_search`.
- **`DATABASE_URL` unset**: a throwaway ParadeDB container (the tag pinned in `compose.yaml`) is
  started (testcontainers). Without a Docker daemon the test is skipped.
- **Short mode** always skips.

Either way each test gets its own fresh schema (`cafi_test_<random>`, selected
through `search_path`) and drops it afterwards: tests are isolated from each
other and never touch the tables of the database they point at. Note that
`mise.toml` exports `DATABASE_URL` for the dev database; export a dedicated test
database before `mise run test-integration` if you do not want to share the
server with development data.

Against a local ParadeDB:

```bash
docker compose up -d paradedb
DATABASE_URL="postgres://cafi:cafi@localhost:5434/cafi?sslmode=disable" mise run test-integration
```

## Fixtures

See [fixtures.md](fixtures.md).

## Fake OpenAI-compatible server

`internal/fakellm` fakes the subset of the OpenAI API that llama.cpp and OpenAI
share. In Go tests:

```go
s := fakellm.New()
ts := httptest.NewServer(s.Handler())
defer ts.Close()

s.Script(fakellm.Reply{JSON: map[string]any{"kind": "project", "theme": "Code", "confidence": 0.9}}) // first request
s.When(fakellm.Contains("Factures"), fakellm.Reply{JSON: ...})                                  // then rules
// anything else: a deterministic value generated from the request's JSON schema
```

Standalone (compose, manual runs): `mise run fakellm -- --listen :8089 --script script.json`.

| Endpoint | Behaviour |
|---|---|
| `POST /v1/chat/completions` | Reads `response_format: {type: json_schema}`. Answer order: scripted queue, then rules (`When`), then the default, which generates an instance of the schema, varying enum choices with the prompt but always giving the same answer to the same prompt. A scripted answer that contradicts the request's schema is a test mistake and is answered with HTTP 500 `fakellm_script_error`, unless the reply is marked `Raw` (see `fakellm.Invalid()`). `stream: true` is rejected (400). |
| `GET /v1/models` | The configured model ids. |
| `POST /v1/embeddings` | Deterministic hashed bag-of-words vectors, L2-normalised: texts sharing words are closer. Dimension is configurable (default 64) or taken from `dimensions`. |
| `GET /health` | `{"status":"ok"}` (llama.cpp style). |
| `POST /_fake/available`, `GET /_fake/requests` | Control and inspection for standalone runs. |

Failure modes, per reply (`Reply.Fault`, `Reply.Delay`) or globally
(`SetFault`, `SetAvailable`, `SetLatency`):

| Mode | What the client sees |
|---|---|
| `unavailable` | HTTP 503 on every route (a model that is loading, or an endpoint that is down). |
| `http_error` | The given status (default 500). |
| `drop_connection` | The connection is closed without any response. |
| `cut_mid_response` | Status line, headers and half of the body, then the connection is closed: `unexpected EOF` while reading the body. |
| `Delay` / `SetLatency` | The answer is late; a client timeout cancels the request. A delay longer than the client's timeout simulates a hang. |
| `Invalid()` | HTTP 200 whose content is truncated, invalid JSON. |

The JSON-schema subset understood (validation and generation): `type`, `enum`,
`const`, `properties`, `required`, `additionalProperties`, `items`,
`minItems`, `maxItems`, `minLength`, `maxLength`, `pattern`, `minimum`,
`maximum`, `anyOf`, `oneOf`, local `$ref`.

A script file (`ScriptFile` in `internal/fakellm/script.go`) is JSON:

```json
{
  "models": ["qwen-fake"], "embedding_dim": 64, "latency": "50ms",
  "queue": [ {"json": {"kind": "mixed", "theme": "x", "confidence": 1}}, {"fault": "unavailable"} ],
  "rules": [ {"contains": "Factures", "reply": {"json": {"kind": "thematic_block"}}} ]
}
```

## The client migration lock

Contract: the client's state (the SQLite file) is keyed by *source code* and
*relative path*; it contains no absolute path and no machine identity. Copy it
to another machine or container that sees the same files at the registered
path, and the next scan hashes nothing and sends nothing. If the path ever
changes, `cafi-client source update-path <code> <new path>` is enough.

- `cmd/cafi-client/migration_test.go` (short suite): scans the fixtures, copies the
  state, rebuilds the tree at the same path (new inodes, same content and
  mtimes) with a *tripwire* file whose bytes changed but not its size nor
  mtime, then checks that a scan on the "new machine" sends 0 events and leaves
  the state byte-identical (a client that rehashed would notice the tripwire);
  repeats after `source update-path`; checks a real modification is still sent
  alone.
- The same test pins the guards that protect a migration: a source path that is
  missing or empty (volume not mounted) must not be read as "every file was
  deleted": the scan fails and sends nothing (`--allow-empty` overrides the
  empty case).
- `scripts/verify-client-migration.sh`: the same with real `cafi-client` and
  `cafi-server` containers, a PostgreSQL and docker volumes.

An unreadable *sub*-directory (permissions, I/O error) is reported by the walk
with its error code; what is indexed below it is left exactly as it is (never
reported deleted), and so is the state of a file that cannot be hashed.
`cmd/cafi-client/unreadable_test.go` pins it (it needs a non-root user, and is
skipped as root). The scan logs aggregates only (counts per error code); `-v`
names the paths.

A **scoped scan** (`scan --source CODE --only PREFIX,...`) is pinned by
`cmd/cafi-client/scoped_scan_test.go` (short suite, a recording fake server):
a narrower re-scan sends no deletion and moves no state outside its scope, also
with the "staged scan" ignore file (`/*` + `!/Dir`) that caused the incident
behind it; inside the scope changes and deletions are sent and a newly ignored
path counts as removed; prefixes are whole path elements; the empty-source guard
holds per prefix (an emptied or missing sub-tree with indexed files is refused,
`--allow-empty` overrides), as do the missing-root guard (D9) and the unreadable
directory shield (D11); `--reset-state` is limited to the scope. The same file
checks that a scan stopped by a signal (the server stops reading, the client is
cancelled halfway through 3000 files) returns the interruption, sends no
deletion it did not get to, keeps the state of what it did send marked as sent,
and that the next scan sends the rest and the deletions.
`internal/scanner/scope_test.go` covers the walk, the prefix rules and
cancellation.

## Folders, the HTTP API and the oracle

- `internal/db/folders_test.go`: statistics of a hand-made tree (recursive and
  direct counts and sizes, MIME distribution, mtime range, markers, parents),
  stable ids across rebuilds, additions and deletions, per-source independence,
  and the **backfill** of a database migrated to version 2, populated, then
  upgraded.
- `internal/httpapi`: authentication (every endpoint rejects machine tokens;
  revocation within the 60 s cache), strictness (unknown parameters and fields),
  search (filters, facets, blob-centric results, typos, windows), folders, rate
  limit, CORS, other users' data being invisible; `openapi_test.go` checks the
  OpenAPI document against the routes and against live responses.
- `cmd/cafi-client/api_acceptance_test.go` (`TestFolderTreeMatchesManifest`): the
  milestone's acceptance test. Real client → real gRPC server → background
  folder rebuild → HTTP API, walked from the root and compared, folder by folder,
  with the fixture manifest (see `docs/decisions.md` D26).
- `scripts/smoke-api.sh`: the same API with the real images, driven by `curl`.

## Project detection and the web UI

- `internal/markers`: the table (breadth, requirements such as `.tex` + `.bib`,
  priorities, weak markers), extension by a configuration file and its
  rejection of mistakes, `DetectProjects` on hand-made trees (topmost wins,
  sub-projects, weak above strong, skipped directories, the source root).
- `internal/db/projects_test.go`: the verdicts persisted by a rebuild, the
  project list and its filters, and a changed marker table making the source
  stale.
- `internal/httpapi` `TestProjectsEndpoint`: filters, orders, facets, errors.
- `TestFolderTreeMatchesManifest` also checks, for every folder, the `project`
  object against the manifest (100 % of the marker-detectable projects, nested
  ones as sub-projects, nothing on thematic blocks, the marker-less project not
  detected) and the project list (`compareProjectList`).
- `web/`: `npm test` (vitest, pure functions), `npm run check` (svelte-check, TypeScript
  against the generated client), `npm run build`. CI also fails when
  `web/src/api/schema.d.ts` is stale (regenerated from `api/openapi.yaml`).

## Content indexation (C4)

- `internal/processors`: configuration (defaults, rejection of every kind of
  mistake, sizes), matching, blocks (page indices kept), metadata typing, the
  builtins (docx, odt, text, head, fake docx, zip bomb bounds) and the runner:
  placeholders, `text_file`, JSON, a timeout that kills the process group and
  its children, stdout and output-directory floods, cancellation, `{input}`
  extensions, and the resource limits through the sandbox helper (the test binary
  re-executes itself: `TestMain` calls `RunSandboxChild`).
- `internal/staging`: upload/commit/discard accounting, bytes never staged under
  the wrong hash, startup purge, the cap and blocking; local snapshots
  (`local_test.go`: a same-size, same-mtime replacement is refused, a later swap
  of the path does not change what is read, links and the quota).
- `internal/db/claims_test.go` (PostgreSQL): a stale worker cannot write or settle
  a newer claim; a forbidden local copy does not strand the remote one; a preview
  request keeps the extraction failure of a failed row. `internal/embed/claims_test.go`:
  a stale embedding worker (success, failure, release) cannot overwrite the newer
  claim's vectors; `--dry-run` and `--limit` share one bounded candidate set and
  change nothing. Rationale: `docs/processing-integrity.md`.
- `internal/indexer` (PostgreSQL): the local pipeline end to end; priorities;
  a changed file never indexed under the wrong hash; symlinks out of the source;
  an unmounted source; contained failing processors; the content policy and its
  sweep; OCR conditions; metadata skip; leases, restarts and poisoned blobs;
  stale configurations and explicit reindex; backfill. `pull_test.go` drives the
  session puller with a scripted fake client (verification, per-code errors, a
  vanishing client, size/time budgets, stalls, staging full, restart after a
  crash).
- `cmd/cafi-client`: `pull_test.go` (the client's side: path guards, errors,
  BUSY, cancel) and `content_acceptance_test.go`: the real client, the real gRPC
  server, the fixtures, both strategies. It checks the expected words of text
  layers, OCR of scans, that OCR ran exactly once per scan and was skipped for
  every text layer, that projects and `Photos/` were left alone, that nothing is
  left in the queue or in staging. The PDF parts need the tools and skip without
  them; `mise run test-toolchain` runs everything in the reference image.

## Embeddings and semantic search (C6)

- `internal/fakellm` serves the three embedding shapes (`/v1/embeddings`, TEI's
  `/embed`, Ollama's `/api/embed`), deterministic hashed bag-of-words vectors,
  `WithEmbeddingConcepts` (groups of words that mean the same: "car" and
  "vehicle" share a vector component, so a conceptual query finds a document
  with no word in common), the e5 prefixes ignored, and
  `RejectEmbeddingInputsContaining` for an input the model refuses. The standard
  faults apply (unavailable, dropped connection, cut mid-response, latency).
- `internal/embed`: the client (shapes, prefixes, auth, normalisation, error
  classification: transient vs rejected vs dimension), the chunker (coverage,
  overlap, no cut inside a word, multi-byte text), the service on PostgreSQL
  (queued as content is stored, chunk ranges inside their block, supersession,
  an absent endpoint polled and never a failure, a cut response, one bad chunk
  isolated by bisection, a model change re-embedding from `blob_content` alone,
  backfill and restart of in-flight rows, label cache).
- `internal/httpapi/search_fused_test.go`: the acceptance criteria of spec 06 §9
  against the fake service: a conceptual query finds the document through the
  semantic arm only, an exact filename match stays first in `hybrid`, a
  selective filter still returns a full page (exact scan *and* the HNSW index
  path, forced), `hybrid` degrades and `semantic` answers 503 when the embedder is
  down, capabilities follow the embedder, paging, facets, highlights.
- `internal/db/perf_embeddings_test.go` is a measurement, not a test (skipped
  without `CAFI_PERF_DB`): synthetic vectors, index build time, p50/p95 of the
  arms (`decisions.md` D77).

## Classification (C7)

`internal/llm` and `internal/classify`, on PostgreSQL, against `internal/fakellm`:

- `internal/llm`: the request shape (JSON schema, model, seed), absent / cut /
  dropped / slow / 5xx endpoints all `Unavailable`, a caller's cancellation is not,
  401 is a rejection, a truncated answer is returned for the caller to judge,
  concurrency 1 serialises.
- `internal/classify/classify_test.go` loads the **fixtures tree** (manifest
  files as blobs and paths, then folders and project detection) and runs the real
  queue with an **oracle** standing for a competent model:
  bottom-up (no folder decided before a folder below it), the evaluation report
  at 100 % kind and theme, project roots with a marker decision, nothing inside
  projects, files of mixed folders classified, a coherence row per folder,
  **idempotence** (a second run asks the model nothing and adds no row),
  **a cut request** puts the folder back with no attempt counted, **an absent
  endpoint at start** then available (polled, nothing failed), **invalid JSON**
  (one retry with the reason, then *to review*, tried again later), rejected
  requests failing after the attempts, a human decision winning and appearing as a
  few-shot example (by embeddings, and by tree proximity without), reclassifying
  with an override prompt keeping both versions and `compare` finding the one
  folder that differs, append-only decisions, and the harness reporting a model
  that is wrong on purpose.
- `unit_test.go`: sampling, the bounded summary, answer validation, prompt
  versions (the text of each version is pinned: **edit a prompt, bump its
  version and the pin**) and overrides, coherence components, parent promotion
  and disagreement flags on a real tree, generic path segments, taxonomy
  consolidation by meaning (pending until validated, merge, rename).
- `eval_real_test.go` runs the harness with a real endpoint, on demand:
  `CAFI_EVAL_LLM_URL=http://desktop:8080 go test -v -run RealEndpoint ./internal/classify`
  (skipped otherwise); the `[llm]` TOML lines default to "thinking off" for llama.cpp
  (`CAFI_EVAL_LLM_TOML` replaces them; `LLM_API_KEY` for a bearer token). It prints the
  confusion matrix, theme agreement, throughput and the unusable-answer rate.

## Review API and screens (C8)

- `internal/httpapi/review_test.go`, on PostgreSQL: the classification on every
  folder and in the children listing (a human decision wins whatever comes later);
  each review filter, `max_confidence`, kind and path scopes, counts and the
  human-decided folders leaving the lists; the detail endpoint (history,
  coherence, queue); validate (409 when nothing to validate, history stays
  append-only), correct (invalid kinds/themes, unknown fields, unknown folder);
  **a `read` token gets 403 on every action and records nothing, and 200 on every
  read**; prioritise (subtree at the priority, the rest untouched, the next claim
  inside the subtree, queueing what was not queued); taxonomy with the embedder
  (consolidate, validate offers the vocabulary, rename/409/422/404, reject, move
  a label and pin it, merge) and without it (422); the Markdown export (content
  type, no file names, escaping, depth and reasons options); the dashboard
  (numbers, per source, the endpoint state down then up).
- The OpenAPI conformance test keeps the routes and `api/openapi.yaml` in step;
  CI regenerates `web/src/api/schema.d.ts` and fails on a diff.
- `web/`: vitest on the marker (colour by kind, shade by confidence, human is
  certain, flags), the filters, the routes and the export file name;
  `svelte-check` and the build.
- The duplicates view (C12): vitest on its pure helpers (`duplicates.test.ts`: the score
  weights of spec 08 §5, the breakdown, EXIF count, resolution and path labels, the
  documented kinds and orders). It was also driven in a headless Chromium against the real
  images with the fixtures: `scan`, `duplicates phash --root`, `duplicates build`, then the
  list (9 exact, 4 near, 0 visual), the kind tabs, the sort, a near cluster of 4 images, an
  exact cluster, back to the same page, an unknown cluster (the server's 404 message) and
  the empty states. Not part of CI: the component has no browser test.

## Dependency directories (C13)

- `internal/markers`: the default table (the names of the plan, the ambiguous ones
  conditional, `packages` scoped to .NET), the extension file (`dependency_dirs`,
  `disable_dependency_dirs`, mistakes refused, the hash follows), and the detection: a
  vendor tree under a manifest (no subproject), the same with nothing above (parent
  candidate, type of the packages, marker `vendor/`), two directories under one parent, a
  strong project beside the vendor tree (no candidate), a `vendor/` at the source root, a weak
  marker above (left as it was), and folders that merely carry a name.
- `internal/fixtures/dependency_test.go`: the detection on the fixtures against the
  manifest, with the table as it was and as it is. The numbers are logged
  (`go test -run TestDependencyDirsOnTheFixtures -v ./internal/fixtures`): before, 29 project
  roots and 11 subprojects (2 roots and 6 subprojects that are only vendor or bower packages,
  and the orphan's candidate missed); after, 28 and 5, all of them in the manifest, none missing.
- `internal/db`: the detection is persisted (`dependency_dir`, `project_review_reason`), the
  classification queue and the review lists leave dependency folders out, and the summary
  figures (`DependencyUses`). `internal/indexer`: the content policy leaves a vendor tree with
  no project around alone, and a folder called `Vendor` with documents is indexed.
- `internal/classify`: the summary names and counts a vendor tree and shows nothing of it
  (no request mentions what is in it), it is never classified even when queued, the orphan gets
  its marker decision with the reason; and a change of table corrects the verdicts: the old
  packages stop being projects, the folder above is queued with its ancestors, the stale
  decisions do not count.
- `cmd/cafi-client` acceptance: the API matches the manifest, `dependency_dir` included,
  and the review reason of the orphan.

## Identity: OIDC login and tokens (I1)

`internal/oidctest` is an in-process OIDC provider (discovery, JWKS with Ed25519, RS256 and
PS256 keys, authorization with PKCE, code and refresh grants, userinfo, end-session), with the
knobs the tests need: forge any token (`none`, HS256, expired, wrong audience, tampered), rotate
and retire keys, count JWKS fetches, revoke a user, take discovery down, inject the clock. CI
needs no Authentik.

- `internal/authn`: the configuration (unknown keys, bad durations, missing secrets, short session
  key), the cookie attributes (`__Host-`, `Secure`, `HttpOnly`, `SameSite`) and the ID token rules
  as run through go-oidc and our checks (nonce, audience, authorized party, issuer, expiry, issued-in-the-future,
  `alg` none/HS256/confusion, RS256 and PS256 keys, `at_hash`, a discovery document of another issuer).
- `internal/httpapi/oidc_test.go`: the whole browser flow with PKCE and cookies; state replay,
  a callback from another browser, a forged state, open redirects in `return`; CSRF and `Origin`
  on sessions and not on bearers; RP-initiated logout; absolute and idle lifetimes; revalidation
  ending the session when the user leaves `login_groups` or the account is revoked, and an
  unreachable provider not ending it; refresh tokens encrypted at rest; JIT, `pre_provisioned_only`,
  adoption by subject and by (verified) e-mail, `link_by_email`, username uniqueness and
  freezing, disabled users; bearer access tokens (every rejection class; web tokens untouched),
  key rotation, a retired key after a refetch, invented key ids, an unreachable JWKS (503, not 401); a server that boots
  with the provider down and recovers; and, with no `[auth.oidc]`, the behaviour of before.
- `internal/db`: users, identities, adoption links, sessions and login flows.
- `web`: the API client sends the CSRF token for sessions only, the bearer token alone otherwise.

## Identity: access control (I2)

- `internal/authz`: evaluation (allow and deny, whole path elements: `Perso` is not `Personal`, content
  implies browse, a deny of browse denies content, narrowing only reduces, `read` cap), roots and holes, the
  SQL condition (empty scope is FALSE, whole sources collapse to one `= ANY`, prefixes are escaped).
- `internal/db/scope_lint_test.go`: every exported method of `DB` takes an `authz.Scope` or is listed with
  the reason it does not; a new method fails until classified. The same for `duplicates.Store`.
- `internal/httpapi/authz_test.go` is the leak matrix. Two worlds are built from the same files, one with two
  hidden subtrees (one of them under a visible folder, with a copy of a visible photo and a visible document
  inside, the newest file of the source, a project, a classification and a taxonomy label of their own) and
  one that never had them. The partner (group grant plus two user denies) sees of the first exactly what the
  owner sees of the second, on every data endpoint with every order, filter and facet (about 90 requests:
  sources, stats, dashboard, folders, children, files, export, classification, review, projects, taxonomy,
  duplicates, blobs, search by name and by content), and no answer contains a word that exists only in the
  hidden part. Also: hidden folders, blobs, categories and labels are "not found" for reading and acting and
  nothing is recorded; a stranger sees nothing; viewer, reader and curator get what their permissions open;
  a content-only deny keeps names; a prefix grant shows a subtree as the tree (no parent); narrowed and
  disabled tokens; the figures above a hole (counts, sizes, MIME types, dates, folder count).
  Disabling the hole adjustment makes 18 of these fail.
- Groups: membership follows the provider's claim at login and revalidation, hand-made members and groups are
  left alone, and a grant to the group follows.

## Identity: attribution, conflicts, audit (I3)

- `internal/httpapi/attribution_test.go`: two people decide the same folder (both in the history with their names,
  the latest effective, the disagreement listed with both sides and their notes, closed by either, `voyage` and `Voyages`
  being the same theme, `conflict_resolved` audited); undo (the previous verdict returns, history keeps its rows,
  author or administrator only, refused after a newer decision, once, for a model, for a hidden folder, without the decide
  permission, and the model's verdict comes back when the last human one is undone); batch undo leaving alone the node
  decided since; `owner_priority` (the owner's decision holds against a newer one, in the tree as in the detail, until he
  changes it) and the default policy; the migration (existing human decisions become the owner's, model decisions keep no
  author, decisions stay append-only); the audit log (who reads it, rows of administrators and one's own, filters, JSON
  lines, no credential, query text, theme or content in any row, the query as a digest).
- `TestAuthEventsAreAudited` (fake provider): login, second login, provisioning, group sync, `login_denied`,
  `bearer_rejected`, `identity_linked`, `session_revoked`, `logout`, each exactly once, with no cookie, CSRF token or access token.
- `cmd/cafi-server`: the operator's commands (`group`, `grant add|list|rm --effective`, `policy`, `user disable|enable`,
  `webtoken create --narrow|revoke`, `audit purge`) against a database: the effective-rights report names the origin of
  each right, bad input is refused, each action leaves one `cli` row without a secret, the log refuses `UPDATE` and `DELETE`,
  a retention under 400 days is refused and the purge is itself logged.

## Tidy plans (T1–T4)

- `internal/tidy` unit tests (no database): the layout (the shipped `config/tidy.yaml` equals the embedded default,
  extension and replacement by id, every mistake refused), names (sanitising, the fold used for collisions), the proposer
  (rule targets, synonyms never forking a folder, every reason for leaving a folder alone counted, topmost folder only,
  order and determinism, archive) and a **property test**: whatever the input, no operation has a source or target in a
  protected tree or inside a project, none comes from a dependency directory, a mixed verdict, an empty folder or a
  doubtful model verdict, none lies below another moved folder, and a second run is identical; one fixture per conflict
  code over a fake index.
- Against the database (`store_test.go`, `staleness_test.go`, `approve_test.go`, `scope_test.go`, `dedup_test.go`):
  the proposal for a small household, generating twice changes nothing, a tidy tree and a pending theme, a human verdict
  never overridden, the state machine with its events, the ways out of a collision, bulk actions and their undo
  (leaving alone what was touched since), the tree and the filters; staleness by scripted change (a file added, a
  verdict corrected, a project's markers gone, a category validated, the layout edited, a folder gone) and refresh
  (silent or back to proposed); regeneration keeping people's work (edit, reject, re-proposal after a change);
  approval (immutable revision, stable hash, byte-identical renderings, `UPDATE` and `DELETE` refused, the subtree,
  stale and blocked left out, only an approver, a `delete_copy` not approved without the move it depends on); what a
  reader without access to part of the source never learns (operations, tree, summary counts, the operation named in a
  conflict, events, revisions); dedup (the oldest shallowest path stays, the same decision twice, a chosen path, a
  protected copy, the last live path, a hidden copy, near clusters needing an explicit choice, the decision surviving a
  rebuild); `TestStoreMethodsTakeAScope` fails for a new method that takes no scope.
- `fixtures_test.go`: the fixture tree of spec 05 classified as the oracle would (its manifest label, one verdict in seven
  doubtful): the plan equals exactly the moves the manifest implies (28 at the time of writing), nothing from Photos,
  from inside a project or from a dependency directory, every folder a proposal or counted under one reason, generating
  twice changes nothing, and creating a plan leaves the index byte-for-byte as it was (I1).
- `internal/httpapi/tidy_test.go`: the lifecycle over HTTP, every response validated against `api/openapi.yaml`, the read
  scope refused, bad edits and unknown parameters, the 409 of a blocked accept, the duplicate decision and the reviews.
- `cmd/cafi-server`: `tidy plan create|list|show|regenerate|export` print counts, never paths; `export` writes the revision.

## Triage queue (V2)

- `internal/triage` against the database: the order (bytes × uncertainty, exact figures, parents without a verdict as
  full-uncertainty questions), what is never a card (inside a project, dependency directories, `skip_paths`, Immich-imported
  folders, a decided folder), bytes that leave out dependency directories and decided subtrees, a decided parent covering its
  children and a mixed one covering nothing, a person's verdict asked again only when flagged `content_changed`, the filters,
  the cursor (stable while deciding, nothing shown twice), skips going to the end and back, and **hidden subtrees changing
  neither a visible card's bytes, nor its file count, nor its rank**; the card's evidence (verdict, types, samples, previews only
  with `content`, siblings, parent, tidy destination, dependency weight, previous author) and alternatives and
  signature-similar siblings with a fake embedder; decisions (accept, correct keeping what is not given, a refused batch
  writing nothing, `decide` on each folder, hidden folders as not found, covered count), similar siblings (same verdict,
  name pattern, never a project or a decided folder, never a folder outside the list), bulk batches and their undo, stats;
  `TestStoreMethodsTakeAScope`.
- `internal/httpapi/triage_test.go`: the flow over HTTP with every answer validated against `api/openapi.yaml`; the leak
  matrix (`authz_test.go`) now probes the queue, its variants, cards, similar lists and stats: the partner's view is the
  owner's view of a world without the hidden subtrees.
- `web`: the key map and the decision it sends (`triage.test.ts`).

## Previews (V1)

- `internal/previews` (a database, fake `pdftoppm`/`ffprobe`/`ffmpeg` scripts that log their arguments and write a real JPEG,
  an HTTP server for Immich): scaled upright with **the GPS payload and the EXIF segment absent from the bytes**, the larger
  variant never enlarging, every allowed format (PNG with alpha, GIF, BMP, TIFF, JPEG), PDF and video through the sandboxed
  tools (the frame at a tenth of the duration, a kind for its type only), refusals (SVG, HTML named `.jpg`, encrypted PDF, HEIC,
  text, a decompression bomb with a valid header, an input over the limit), an undecodable file failing once and being
  remembered, a file changed since the scan, a file gone, a source the server cannot read, a missing tool as `unsupported`;
  access (browse is not content, content on one live path of a duplicated blob is enough, a deny forbids again, a missing blob is
  forbidden like a hidden one, **the check runs on a cache hit**); the cache (a hit does not run the tool, bounded in size, the
  most recent kept), eight concurrent requests running the tool once, the daily budget, signed links (bound to user, blob and
  kind, tamper-proof, expiring); Immich (the thumbnail request, its key, GPS in Immich's own thumbnail removed, an unmatched
  file under Immich's subtree refused, a failing Immich remembered) with a source that has **no root on the disk at all**.
- Remote sources: `internal/previews` (a source with no root on the disk: artifacts served for a file the server cannot read, a
  missing one asked for and answered `pending`, never in the evictable cache, access checked all the same; PDF, video, text and bomb
  by type; the artifact quota refusing more without evicting anything kept; the previews of a vanished blob pruned),
  `internal/db/preview_queue_test.go` (preview-only rows: finished goes back to pending, in progress left alone, flag kept by a
  retry and cleared when done, carried by the claim, backfill candidates), and
  **`cmd/cafi-client/previews_acceptance_test.go` with the real client and the real gRPC server on the fixture tree as a
  remote-strategy source**: after the content session every previewable eligible file is served as a decodable JPEG within
  bounds and different from the original, none of what the content policy keeps out was pulled or previewed, staging is purged
  and no queue row is left; a preview lost is asked for (`pending`, a preview-only row) and exists again after the client's next
  session without the extraction being run again.
- Project catalogue: `internal/httpapi/catalogue_test.go` (the list with its states, idleness and suggestions on a fixed clock, `state=`/`idle_for=`/`order=` filters,
  `PUT /projects/{id}/state` end to end: the operation lands in the covering plan or the "Archive" plan, saying it twice makes one,
  changing one's mind withdraws it and archiving again proposes it again, refusals, the success figures in the stats) and
  `internal/tidy/catalogue_test.go` (a later plan follows the catalogue and a regeneration does not bring a withdrawn operation back; why a folder
  cannot be proposed; state without the plan permission; the append-only history).
- Owners and credentials (D247–D249): `internal/tidy/owners_test.go` (two owners with a source of the same code and the same content hash have independent
  clusters, decisions, plans, histories and rebuilds), `internal/tidy/dedup_test.go` (a cluster decision needs `decide` and `browse` on every copy and `plan`
  on those removed; a kept copy the credential cannot see keeps the review, operations, events and revision out of its reach), `internal/triage/card_test.go`
  (hidden dependency directories do not shape a visible card) and `internal/db/paperless_removal_test.go` (an instance with 00067 applied upgrades past the
  removal of Paperless).
- Space downloads end to end: `cmd/cafi-client/space_download_acceptance_test.go` (real client daemon, real gRPC server, HTTP API and relay on a fixture
  file: a content member gets the exact bytes, a metadata member `403`, a changed file `409`, an offline source `503`, a revoked membership `404`).
- `internal/httpapi/previews_test.go`: the route over HTTP (headers, ETag, a reading token, every error code, no name or path in the
  log), signed links used with no credential (and refused when forged, for another user, expired, or when the user is disabled),
  previews off by default, the per-user rate limit.

## Incremental rescan (C9)

- `internal/classify/rescan_test.go`, on PostgreSQL with the fake model: a source
  never classified is left alone; nothing changed queues nothing; a new file queues
  its folder and exactly its ancestors, and the model is asked about those and no
  other; a file modified in place is detected; a vanished folder changes its
  parent and leaves no queue or baseline row behind (its history stays); a new
  folder gets its verdict; folders classified before snapshots existed are
  baselined, not requeued; **a human decision is never overwritten, the model is
  not asked about it, it is flagged only when its folder changed a lot (1 file in
  10 does not, 1 in 2 does), the flag shows in the folder, the review list and
  the API, and confirming again closes it**; the change measure on its own.
- `cmd/cafi-client/rescan_acceptance_test.go`: **the real client and server**.
  Scan the fixtures, classify the whole tree, rescan untouched (nothing queued),
  edit a file in place (the folder and the root are looked at, the model is not
  asked: nothing it sees changed), add a file (the folder and the root go back to
  the model, nobody else).
- `cmd/cafi-client/schedule_test.go`: the schedule specs (nightly slot, interval,
  bad specs) and the loop on a fake clock (a failing scan is retried before the
  next slot and the schedule goes on; it stops with its context).
- `internal/folders`: the maintainer tells when a source was rebuilt (after a
  scheduled rebuild and after a refresh).

## Importer fixtures

The importers (`docs/specs/07-importers.md`) are tested against data the real
tools produce, never a copy of real data:

- **sist2**: `scripts/gen-sist2-fixture.sh` runs the official `sist2app/sist2`
  image on the fixtures tree (`cafi-fixtures --seed 42`) and writes
  `internal/importer/sist2/testdata/{scan,search}.sist2` (committed). The tests
  generate the same tree, index it in the database and import. The
  `CAFI_SIST2_FIXTURE_DIR` variable points the tests at freshly generated files
  (CI does this: job `sist2-fixtures`). If a Go toolchain change alters the
  encoded fixture files (their sizes), the committed files are stale: records
  show up `stale` and the tests say to regenerate.
- **Immich**: `scripts/gen-immich-schema.sh [version]` runs the official Immich
  server image on an empty database so that its own migrations build the schema,
  and extracts the tables the importer reads to
  `internal/importer/immich/testdata/immich-<version>-schema.sql` (committed).
  Tests load it in their private schema and insert assets that describe the
  fixtures.

## PDF extraction evaluation (I8)

`internal/pdfeval`, on PostgreSQL with the fixtures' PDFs on a local source and
the fake model: the sample is seeded and reproducible (a bigger sample contains the
smaller; another seed draws others); identical extracts agree 100 %, an extract
that says something else on every second PDF does not; times (mean, nearest-rank
p95), failures by kind (timeout, tool error), skipped methods left out of the
pairs, PDFs that moved or changed counted as unavailable and not as failures; the
excerpt bound and `--blind-names` as seen in the requests to the model; the real
command extractor (exit status, timeout, missing tool) and the real HTTP extractor
against a fake Docling service (health, multipart, JSON path, a 500); a remote source read from a mounted directory (`--root`: not sampled without it, sampled and
read with it, a corrupt copy with the same size and mtime or a missing file or a root that does
not exist counted as unavailable); config
validation; and that **neither the text nor the JSON report contains a file name,
a folder name, a hash or a word of any document**. `TestRealPdftotextReadsTheFixtures`
needs poppler (skipped without), and `TestRealToolsAndModel` needs
`CAFI_EVAL_LLM_URL` plus pdftotext and pdf2md (the toolchain image).
