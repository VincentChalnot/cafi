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
