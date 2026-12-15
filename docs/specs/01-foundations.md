# Phase 0 — Foundations

Small, self-contained repairs that everything else depends on. None of this is
user-visible; all of it becomes expensive to retrofit later.

## 1. Migration tooling

**Problem.** `internal/db/db.go` embeds a single `001_initial.sql` and executes
it on every startup. Every statement is `CREATE TABLE IF NOT EXISTS`, so the
file is idempotent but there is no version tracking, no way to express an
`ALTER`, and no down path. Phases 1, 3, 4 and 5 all need schema changes.

**Recommendation: `pressly/goose`.**

- Embedded migrations via `goose.SetBaseFS(embedFS)` — keeps the single-binary
  deployment model.
- Runs in-process at startup (`goose.Up`), so `cafi-server serve` keeps its
  current behaviour of self-migrating.
- Plain `.sql` files with `-- +goose Up` / `-- +goose Down` markers, so
  ParadeDB-specific DDL (`CREATE INDEX ... USING bm25`) passes through
  untouched.
- Supports Go migrations for the handful of cases needing data transformation
  (§3 below is one).

`jackc/tern` is the pgx-native alternative and would also work; `goose` is
chosen for the Go-migration escape hatch and the wider ecosystem.

**Work:**

1. Add `github.com/pressly/goose/v3`.
2. Move `internal/db/migrations/001_initial.sql` to the goose naming convention
   and wrap it in `Up`/`Down` markers. It becomes the baseline; existing
   databases need `goose fix`-style bootstrapping — since the only deployments
   are yours, the simplest path is a one-time manual
   `INSERT INTO goose_db_version` marking 001 as applied.
3. Replace `DB.RunMigrations` with a goose invocation.
4. Add `mise` tasks: `migrate-up`, `migrate-down`, `migrate-status`,
   `migrate-create`.
5. Add a `cafi-server migrate` CLI command so migrations can be run
   independently of `serve` (needed for a container init job).

**Acceptance:** `goose status` reports the baseline as applied against a fresh
database and against a database created by the current code.

## 2. Machine-token authentication

**Problem.** `Interceptor.authenticate` iterates over every token in memory and
runs `bcrypt.CompareHashAndPassword` against each one until a match. bcrypt at
the default cost is deliberately ~50–100 ms. With *n* tokens the expected cost
per request is *n*/2 × 100 ms. This is survivable for one long-lived sync stream
per day and completely unworkable for anything else. Tokens are also loaded once
in `serveCmd` and never reloaded, so a newly issued token requires a server
restart.

**Fix.**

Give tokens a parseable identifier so lookup is a single indexed row fetch
followed by exactly one hash comparison.

Token wire format:

```
cafi_<token_id_base36>_<43-char base64url secret>
```

- `token_id` is the existing `tokens.id`.
- The secret remains 32 random bytes.
- The prefix makes tokens greppable in logs and recognisable in secret scanners.

Verification:

1. Parse the prefix; reject malformed tokens without touching the database.
2. `SELECT ... FROM tokens WHERE id = $1` (primary key).
3. Check `expire_at > now()` — currently **never checked at all**, which is a
   correctness bug: expired tokens authenticate successfully today.
4. One `bcrypt.CompareHashAndPassword`.

Caching: keep an in-memory `map[int]tokenRecord` with a short TTL (60 s) plus
explicit invalidation, so a hot sync stream is not hitting Postgres per message.
Reload on `LISTEN`/`NOTIFY` from the CLI commands, or simply let the TTL expire
— 60 s of staleness after `token add` is acceptable and much simpler.

**Migration impact.** Existing tokens have no ID prefix and cannot be recovered
from their bcrypt hashes. They must be re-issued. Document this as a breaking
change; the `token refresh` command already exists for it.

**Acceptance:** authentication is a single bcrypt regardless of token count;
an expired token is rejected; a token created while the server is running
authenticates within 60 s without a restart.

## 3. Path normalisation

**Problem.** `server.go:189` uses `path.Split`, which returns the directory
*with* its trailing separator. A file at `documents/2024/invoice.pdf` is stored
as `folder='documents/2024/'`, `filename='invoice.pdf'`. A file at the source
root is stored as `folder=''`. `db.QueryFilePaths` then reconstructs the path as
`folder || '/' || filename`, producing `documents/2024//invoice.pdf` and
`/invoice.pdf` respectively. Nothing calls it today, so the bug is latent — but
it becomes a public API contract in Phase 1.

**Canonical form.**

- `folder` — source-relative directory, **no** leading slash, **no** trailing
  slash, `''` for the source root. Separator is always `/`, including for
  clients on Windows.
- `filename` — final path component, never empty.
- Full path is `folder = '' ? filename : folder || '/' || filename`.

Provide a single `SplitPath(rel string) (folder, filename string)` helper in a
shared package and use it on both sides so the client and server agree.

**Migration.** A Go migration that rewrites existing `file_paths` rows:
`UPDATE file_paths SET folder = rtrim(folder, '/')`. Must run before the unique
constraint is rebuilt (§4), since two rows could otherwise collide.

**Acceptance:** round-trip property test — for any relative path,
`join(SplitPath(p)) == p`.

## 4. `file_paths` surrogate key

**Problem.** `file_paths` has a composite primary key
`(source_id, folder, filename)`. ParadeDB's BM25 index requires a single
`key_field`. Phase 1 needs a BM25 index on `filename`.

**Fix.** Add `id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY` and demote
`(source_id, folder, filename)` to a `UNIQUE` constraint. Behaviour of
`ON CONFLICT (source_id, folder, filename)` in `UpsertFilePath` is unchanged.

Do the same for `blob_content`, which currently has **no primary key at all** —
it is `(blob_id, code, content)` with no constraint, so nothing prevents
duplicate rows. Phase 3 redesigns this table anyway (see
`04-content-indexation.md` §6), so it can be folded into that work if preferred.

## 5. `EventAck` source attribution

**Problem.** `EventAck` carries only `blake3` and `path`. The client's receiver
goroutine (`cmd/cafi-client/main.go:560`) therefore calls
`stateDB.MarkSent(src.Code, path)` for **every** configured source. With two
sources containing the same relative path, an ACK for one silently marks the
other as sent, and that file will never be retransmitted.

**Fix.** Add `string source_code = 3` to `EventAck`; the server already knows it.
Client marks exactly one row.

While there: the `mu sync.Mutex` guarding `stateDB` calls is held across the
whole loop over sources on ACK; once the source is known it guards a single
statement. `sqlite3` in the default configuration serialises writes anyway, so
this is cheap to simplify.

## 6. Retention and garbage collection

**Problem.** `file_paths.deleted_at` is set and never acted upon. Rows accumulate
forever. Once Phase 3 lands, a blob whose every path has been deleted still owns
extracted content, embeddings and thumbnails, all of which are far more
expensive than the metadata row.

**Policy.**

- A `file_paths` row with `deleted_at` older than the retention window
  (default 90 days, configurable) is hard-deleted.
- A `blobs` row with no live and no soft-deleted `file_paths` referencing it is
  *orphaned*. Orphans older than the retention window are purged along with
  their `blob_content`, `blob_metadata`, `blob_embeddings`, `blob_artifacts`,
  and their artifact-store objects.
- Purging is never implicit. `cafi-server gc [--dry-run]` reports what it would
  remove and requires an explicit run.

**Open question:** is 90 days the right default, and should orphan purging be a
scheduled background job or strictly manual? Manual is safer for a personal
archive where a source may be offline for months — a laptop that has not synced
in 100 days would otherwise have its content silently garbage-collected. Leaning
manual, with a `--older-than` flag.

## 7. Test and tooling repairs

> **Update (C0).** Integration tests now go through `internal/testdb`: they use
> `DATABASE_URL` when set (no container, one private schema per test), else a
> container, and skip without Docker; CI runs them against a ParadeDB service and
> checks migrations up/down/up. See `docs/testing.md`.

- `internal/server.TestSyncFlow` calls `testcontainers.GenericContainer`, which
  **panics** when no Docker daemon is reachable rather than skipping. Detect
  Docker availability up front and `t.Skip` with a clear message. `mise run test`
  should be green on a machine without Docker.
- Add `mise run test-integration` as the explicit opt-in for the container-backed
  tests, and keep `mise run test` short-mode by default.
- `compose.yaml` pins `paradedb/paradedb:latest`. Pin an explicit version tag —
  Phase 1 depends on `pg_search` index syntax, which has changed across ParadeDB
  releases, and a silent image update would break search without touching a line
  of code.
- `Dockerfile` uses `golang:1.26-bookworm` while `mise.toml` pins Go 1.25.0.
  Align them.
- No CI. A GitHub Actions workflow running `build`, `vet`, `lint` and short-mode
  tests on push would catch drift like the above.

## 8. README

Currently documents things that no longer exist:

- `cafi-search` and `bin/cafi-search` — deleted in `c730db7`.
- `CAFI_TOKEN` / `CAFI_SERVER` environment variables — the client reads server
  and token from its SQLite config, set via `cafi-client connect`.
- `cafi-client scan ~/Pictures --source=my-laptop` — `scan` takes no positional
  arguments and no `--source` flag; sources are registered with
  `cafi-client source add <code> <path>`.
- `cafi-server source add myuser my-laptop` omits `--strategy`/`--path`.

Rewrite against the actual CLI surface, and document `CAFI_DB_URL`,
`CAFI_SKIP_VERIFY`, and the `~/.config/cafi/ignore.txt` blocklist, none of which
are mentioned anywhere.

## 9. TLS

`cmd/cafi-client/main.go` hard-codes `insecure.NewCredentials()` in both
`connectCmd` and `runScan`. There is no way to enable TLS. Since Phase 6 has
clients streaming file contents to the server over the internet, this needs
fixing before then at the latest. Minimum viable: honour a `grpcs://` scheme or
a `--tls` flag on `cafi-client connect`, persist the choice in client config,
and use system roots. Server-side TLS stays a reverse-proxy concern.

## 10. Ordering

1, 3 and 4 are coupled (the path rewrite must be a migration, and the surrogate
key changes the same table) — do them together. 2 is independent and is the
highest-value item, since Phase 1's API cannot ship without it. 5, 7, 8 are
trivial and can land any time. 6 can wait until Phase 3 makes it matter, but the
retention columns should be decided now.
