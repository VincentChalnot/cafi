# Cafi — instructions for agents

Cafi is a content-addressable file indexer: `cafi-client` scans directories and
streams file metadata to `cafi-server` over gRPC; the server stores it in
PostgreSQL (ParadeDB). Read `docs/architecture.md` first (target architecture,
phase map, design invariants), then the spec of the phase you work on in
`docs/specs/`.

This repo is **generic product code**. Anything specific to one deployment
(compose files, paths, extra markers, prompts overrides, reports) belongs in
the deployment's own repo. If a deployment needs something Cafi cannot do, add a
generic extension point here, then use it from there.

## Commands

Tasks are in `mise.toml` (`mise run <task>`); without mise, run the underlying
command.

| Task | What it does |
|---|---|
| `mise run test` | `CGO_ENABLED=1 go test -short ./...` — no Docker, no database. Must always be green. |
| `mise run test-integration` | `go test ./...` including PostgreSQL tests. Uses `DATABASE_URL` if set (no container started), else a throwaway container. See `docs/testing.md`. |
| `mise run vet` / `lint` | `go vet ./...` / `golangci-lint run ./...` (config: `.golangci.yml`, v2). |
| `mise run build` | `bin/cafi-client` (CGO) and `bin/cafi-server`. |
| `mise run proto` | `buf generate`. Generated code in `internal/proto/` is committed; CI fails if it is stale. |
| `mise run migrate-up` / `migrate-down` / `migrate-status` / `migrate-create -- <name>` | goose migrations. |
| `mise run fixtures -- --out /tmp/home --seed 42 [--profile medium\|large] [--broken]` | Generate the fixture tree and its manifest, optionally a bigger corpus or with damaged files (`docs/fixtures.md`). |
| `mise run fakellm -- --listen :8089` | Run the fake OpenAI-compatible server (`docs/testing.md`). |
| `mise run docker-build` | Build the `cafi-server` and `cafi-client` images (one multi-target `Dockerfile`). |
| `mise run verify-client-migration` | Real-container check that the client state can move to another machine. |
| `mise run test-toolchain` | The C4 acceptance tests against the real extraction tools, in a container (`docs/processors.md`). Plain `go test` skips what the host lacks. |
| `mise run web-build` | `web/`: `npm ci`, generate the API client, `svelte-check`, `vitest`, `vite build`. No Node on the host? use a `node:24` container (see `web/README.md`). |
| `mise run smoke-api` | Real-image check of the HTTP API with `curl`, web token life cycle included. |
| `mise run run-server` | gRPC (:50051) and HTTP API (:8080); needs `CAFI_JWT_SECRET` (mise sets a dev one). `cafi-server webtoken create <user>` issues a web token, `cafi-server folders rebuild` recomputes folder statistics. |

No Go toolchain at hand? Use a throwaway container, e.g.
`docker run --rm -v "$PWD:/src:z" -w /src -v cafi-gocache:/root/.cache golang:1.25 go test -short ./...`.
The client links go-sqlite3: keep `CGO_ENABLED=1` for it, and a C compiler.

PostgreSQL-backed tests need a server: start ParadeDB (`docker compose up -d`,
port 5434) and export `DATABASE_URL`, or let the tests start a container.
**Never mount the Docker socket into a container to make tests work**: pass
`DATABASE_URL` instead.

## Conventions

- Go 1.25+ (see `go.mod`); `gofmt` clean; wrap errors with `%w` and context;
  prefer the standard library; no new dependency without a reason recorded in
  `docs/decisions.md`.
- Code, comments, commits, docs and specs are in **English**.
- Schema changes are goose migrations in `internal/db/migrations/`, each with a
  working `Down`. CI runs them up → down → up and compares the schemas.
- Tests:
  - Deterministic: no wall-clock sleeps standing in for synchronisation, no
    network, no real data. Use `internal/fixtures` for trees, `internal/fakellm`
    for LLM calls, `internal/testdb` for PostgreSQL.
  - Every test that needs PostgreSQL goes through `testdb.Pool(t)`.
  - A bug fix comes with a test that fails without it.
- Specs and README are part of the change: update `docs/specs/*`, `docs/testing.md`,
  `docs/fixtures.md` and `README.md` when behaviour, CLI or configuration moves.
- Every non-trivial choice (several plausible options, a trade-off, a deviation
  from a spec) is recorded in `docs/decisions.md`: date, context, options,
  choice, reason. Take the simplest option consistent with the specs, record it,
  move on.
- One branch and one PR per milestone; commits in logical steps. PR description:
  what and why, how it was verified (commands and results), decisions, and what
  the maintainer must do or check. A PR is ready when CI is green, migrations
  pass up/down/up, and specs and README are current. Do not merge your own PRs.

## Invariants

The design invariants of `docs/architecture.md` §2 hold. In short: the server is
UI-agnostic; gRPC for machines, HTTP/JSON for browsers; content extraction
happens on the server; storage is content-addressed (extraction, embeddings,
artifacts are keyed by blob); bytes on the server are transient; original
download is a live relay. Plus:

1. **Cafi never modifies, moves, renames or deletes a user's file.** Sources are
   read-only; deployments mount them read-only.
2. **The client state is portable.** `scan_state` is keyed by source code and
   *relative* path and holds no absolute path nor machine identity. Copying the
   SQLite file to another machine that sees the same files at the same path
   makes the next scan a no-op (nothing rehashed, nothing sent); a moved tree
   needs only `source update-path`. Do not break this
   (`cmd/cafi-client/migration_test.go`).
3. **A scan never turns "I cannot see the files" into "the files are gone".** A
   source root that is missing, not a directory, or empty while files are
   indexed fails the scan without sending deletions; an unreadable
   sub-directory or file leaves its indexed state untouched. Logs carry
   aggregates only (counts, error codes), paths appear at `-v`.
4. **Identity of a file is the BLAKE3 of its full content**; paths are
   normalised (`internal/paths`): forward slashes, no leading or trailing slash,
   `""` for the root.
5. **Tests and examples use generated fixtures only.** Real user data never
   enters this repo, its tests, logs or issues.

## Layout

```
cmd/cafi-server   gRPC server and admin CLI        cmd/cafi-client   scan client CLI
cmd/cafi-fixtures fixture generator                cmd/cafi-fakellm  fake OpenAI-compatible server
cmd/cafi-claimbench claim benchmark on a synthetic queue (test DB only, docs/testing.md)
cmd/cafi-procbench per-blob cost of a processor, with and without its helper (docs/testing.md)
internal/db       pgx pool, queries, goose migrations
internal/server   Sync/Ping handlers               internal/auth     machine tokens, interceptor
internal/scanner  walk, change detection, BLAKE3, MIME, SQLite state
internal/fixtures fixture tree + manifest oracle   internal/fakellm  fake LLM API
internal/testdb   PostgreSQL pool for tests        internal/paths    path normalisation
internal/markers  project marker table, detection  internal/httpapi  HTTP API (api/openapi.yaml)
internal/embed    embedding client, chunker, service  internal/aiconfig  CAFI_AI_FILE (config/ai.toml)
internal/llm      OpenAI-compatible chat client      internal/classify  summaries, prompts, decisions, coherence
internal/indexer  content queue, workers, pull       internal/processors  processor config, sandbox runner
internal/authn    OIDC login, sessions (go-oidc)     internal/oidctest  in-process fake OIDC provider (tests)
internal/authz    Scope: grants compiled into SQL    internal/authz/authztest  scopes for tests
internal/staging  transient staging store            config/processors.toml  reference processors
web/              Svelte + Vite UI (static bundle) internal/folders  folder maintenance worker
proto/            gRPC definitions                 docs/             architecture, specs, decisions
```
