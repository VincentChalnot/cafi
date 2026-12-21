# Decisions

Product and engineering choices that were not dictated by the specs. One entry
per choice: date, context, options, choice, reason. Newest last. Add an entry
whenever you pick between plausible options.

## C0 — Foundation (2026-12-15)

### D1. Fixtures: a library plus a CLI, seeded per path

- **Context.** Later milestones need a reproducible tree with an oracle. It
  must be generated (nothing binary or large in git) and stable when a file is
  added.
- **Options.** (a) Commit a tree. (b) Generator with one sequential PRNG.
  (c) Generator whose randomness derives from `seed + path`.
- **Choice.** (c), in `internal/fixtures` (importable by tests) with
  `cmd/cafi-fixtures` as a thin CLI. PCG seeded with the seed and an FNV hash of
  the file's path (or of the picture id).
- **Why.** Adding or reordering a fixture never shifts the content of the
  others; tests import the generator directly; the repo stays small.

### D2. Manifest conventions

- **Context.** The classification deliverable has three kinds (`project`,
  `thematic_block`, `mixed`) and the plan leaves edge cases open.
- **Choices.**
  - A directory holding several projects (`Projets/`, `Créations/`) is `mixed`;
    "parent of same-theme blocks is a block" applies to thematic blocks only.
  - Directories inside a project have no `kind` (`inside_project` instead);
    nested project roots carry `subproject` and are listed in the topmost
    project's `subprojects` (the topmost wins).
  - A weak marker alone (`Makefile`, `requirements.txt`) is a `project` with
    confidence `low`; a project without any marker is `project` with
    `marker_detectable: false`. Detection acceptance (C2) is "every
    `marker_detectable` project found, no thematic block flagged".
  - Themes come with `theme_aliases`: the LLM's free labels are compared against
    the set, not a single string.
  - `mime_sniffed` is what `net/http.DetectContentType` returns, because that is
    what the client reports today; it will have to be revisited if the client
    changes its detector (magika is planned on the server side).
  - Exclusion is an attribute of the manifest (`excluded`), not an absence: the
    files exist on disk so exclusion rules can be tested; statistics skip them.
  - The manifest is written next to the tree (`<out>.manifest.json`), never in it.
- **Why.** Simplest labelling that lets each later milestone state its
  acceptance criterion as a comparison against the manifest.

### D3. Fixture media are synthesized with the standard library

- **Options.** Commit sample files; depend on an imaging library; generate
  with `image/jpeg`, `image/png`, `compress/zlib`, hand-written PDF.
- **Choice.** Generate everything in-process, no new dependency. Pictures are
  procedural scenes; variants are derived through the stdlib encoders. PDFs are
  assembled by hand (Helvetica text, or a raster page for scans, with a 5×7
  bitmap font at 300 dpi, blurred so Tesseract can read it).
- **Checked.** `pdftotext` and `pdfinfo` (poppler) read the text PDFs; the scans
  have no text; Tesseract `fra` recovers most words of the scans (character
  errors remain, hence the tolerance advised for `expected_words`). A
  test-local 64-bit DCT perceptual hash separates variants (≤ 2 bits) from
  different pictures (≥ 20 bits), so the near-duplicate oracle is meaningful.
- **Cost.** Byte-level hashes depend on the Go version's encoders: the manifest
  must be regenerated, never used as a golden file.

### D4. Fake LLM server: a package and a command

- **Choices.**
  - `internal/fakellm` (handler for `httptest`) plus `cmd/cafi-fakellm`
    (standalone, JSON script file, `/_fake/*` control endpoints) so the
    instance's compose can run it too.
  - Answer order: scripted queue, then rules, then a default generated from the
    request's JSON schema (enum picks vary with a hash of the prompt, so the
    same prompt always gets the same answer).
  - A scripted answer that contradicts the schema the client sent is rejected
    with HTTP 500 `fakellm_script_error` unless marked `Raw`: a constrained
    decoder cannot emit it, so a test relying on it would be testing something
    that cannot happen. `Invalid()` is the deliberate escape hatch.
  - `stream: true` is rejected (400): the plan's client is non-streaming.
    Support it when a client needs it.
  - JSON-schema subset implemented by hand (no dependency); embeddings are a
    hashed bag of words, normalised, so shared words mean higher cosine.
  - "Unavailable" is HTTP 503 on every route; a mid-response cut sends the
    headers and half of the body and aborts the connection (client sees
    `unexpected EOF`); "hang" is a delay longer than the client's timeout.

### D5. One multi-target Dockerfile

- **Options.** Two Dockerfiles; one Dockerfile with targets.
- **Choice.** One, with targets `cafi-client` and `cafi-server`; `cafi-server`
  is the last stage so a plain `docker build .` still builds the server.
  - Builder `golang:1.25-bookworm` (floating minor, as before); runtime
    `debian:bookworm-slim` for both: the client needs glibc for CGO sqlite, the
    server base image is meant to be extended with `apt` tooling.
  - `linux/amd64` is selected by the workflow (`platforms`), not hard-coded in
    the Dockerfile, so developers on other architectures can build locally.
  - No `USER` directive: the client must read whatever the mounted tree
    requires; deployments choose `user:` in compose.
  - Client defaults: `CAFI_DB_URL=/var/lib/cafi/cafi.db` (a volume) and
    `CAFI_IGNORE_FILE=/etc/cafi/ignore.txt`.
- **`CAFI_IGNORE_FILE`.** New generic extension point: containers have no
  meaningful `~/.config`, and the deployment must provide its own ignore file.

### D6. Release workflow

- Tag `v*` publishes both images to `ghcr.io/<lowercased owner>/cafi-client` and
  `cafi-server` with tags `X.Y.Z`, `X.Y` and `latest` (not for pre-releases,
  detected by a `-` in the tag). Authenticates with `GITHUB_TOKEN`.
  The owner is lowercased in a step because GHCR rejects upper case.
- CI also builds both targets (not pushed) on every PR, so a broken Dockerfile
  is found before tagging.

### D7. Integration tests: `DATABASE_URL`, one private schema per test

- **Context.** The `dev` container has no Docker socket (it would be root on the
  host), so tests must run against a database provided from outside.
- **Options.** (a) If `DATABASE_URL` is set, use it as is. (b) Create a
  database per test. (c) Create a schema per test on the given database.
- **Choice.** (c): `internal/testdb.Pool(t)`; `DATABASE_URL` set → no container;
  unset → throwaway `postgres:16` container as before; no Docker → skip; short
  mode → skip.
- **Why.** Needs only `CREATE SCHEMA`, not `CREATEDB`; tests are isolated and
  clean up with `DROP SCHEMA … CASCADE`; even a wrongly aimed `DATABASE_URL`
  never has its tables touched. Goose follows the connection's `search_path`
  (verified against ParadeDB 0.22.2).
- **Caveat.** `mise.toml` exports `DATABASE_URL` for the *dev* database, so
  `mise run test-integration` shares that server (in its own schemas) unless a
  dedicated URL is exported. Documented in `mise.toml` and `docs/testing.md`.
- **CI.** The full suite runs in a job with a `paradedb/paradedb:0.22.2-pg18`
  service (same tag as `compose.yaml`).

### D8. Migration test: roll back everything, compare schemas

`TestMigrationsUpDownUp` applies all migrations, calls `Down` once per migration
until the schema is empty, applies them again, and compares columns, defaults
and constraints between the two "up" states. Data is not part of it (migration
00002's path normalisation is documented as irreversible).

### D9. Client: never read "cannot see the files" as "deleted"

- **Context.** The migration-lock test showed that scanning a source whose path
  does not exist (a volume not mounted, a wrong path after a move) made the
  walk return an empty file set without error, so the client sent a DELETED
  event for every indexed file and emptied its state. The same happens with an
  existing but empty mount point.
- **Choices.**
  - `WalkDirectory` fails on a root that is missing, not a directory or a
    dangling symlink, and follows a symlinked root (`filepath.Walk` does not).
  - A scan that skipped a source exits non-zero (it only logged before).
  - A source that walks to zero files while the state lists some is refused,
    unless `scan --allow-empty` is given.
  - Other sources are still scanned; the refused source's state is untouched.
- **Why.** A wrongly mounted NAS volume after the planned migration would
  otherwise cost a full rehash and a server-side mass soft-delete.

### D10. Migration lock test design

- **Choices.** The test runs the real `runScan` and CLI commands (`source add`,
  `source update-path`) in-process against a recording fake `Indexer`, in the
  short suite (no Docker, ~1 s). "Another machine" =
  state file copied, tree deleted and rebuilt from a copy at the same path (new
  inodes, same mtimes), new server address and token. A *tripwire* file with
  the same size and mtime but different bytes proves nothing is rehashed. A
  Docker version (`scripts/verify-client-migration.sh`) uses the real images,
  server, PostgreSQL and volumes; it was run once successfully (220 files seen
  on machine B, 0 candidates, 0 deletions).
- **Result.** The state format already satisfied the contract (relative paths,
  no machine identity); only the guards of D9 had to be added.

### D11. Unreadable sub-directories and files (supersedes the C0 limitation)

- **Context.** The first real scan covers a NAS home over read-only NFS, with
  possibly unreadable sub-directories. The walk used to skip them silently, so
  their indexed files were reported DELETED on the next scan; a file that could
  not be hashed aborted the whole scan.
- **Choices.**
  - `WalkDirectory` returns a `WalkResult`: the files, and the *unreadable*
    directories/entries with their error code (errno name: `EACCES`, `EIO`,
    `ESTALE`…, `ERR` otherwise). An unlistable *root* still fails the scan.
  - Deletions at or below an unreadable path are dropped (`FilterDeleted`), so
    their state rows are untouched. `ProcessCandidates` returns the files it
    could not read instead of failing: no event, state untouched, retried by the
    next scan.
  - The empty-source guard (D9) counts only the deletions that would really be
    sent, so an all-unreadable source does not trip it.
  - Logs are aggregates: `Unreadable: 3 directories/entries (EACCES 2, EIO 1); 120
    indexed files below them left untouched`, and the same for files. Paths are
    printed only with `-v`. Send errors no longer print the path either.
  - An unreadable path does **not** make the scan exit non-zero (on a real home
    it will be routine); the summary line is the signal. A skipped *source*
    still does (D9).
  - Something that is only visible once per file at scale is not logged per
    file at info level: the operator sees counts and codes.

### D12. Client: serialise sends on the gRPC stream

The scan sent events from up to `--parallelism` goroutines on one stream, and
gRPC streams do not support concurrent `Send` (data race). Sends now go through
a mutex; hashing and state updates are unchanged. The first scan of the
migration test runs with `--parallelism 4` (run the suite with `-race` to catch
a regression).

### D13. Scan state writes are batched

- **Context.** Each file cost two SQLite commits (upsert after hashing, mark
  sent on ack), each an fsync: scans were commit-bound (see numbers below).
- **Choice.** `scanner.StateWriter`: one goroutine applies queued upserts, acks
  and deletes in the order queued, in a transaction of up to 1000 operations or
  500 ms, whichever first; `Flush` before the state is read again and at the end
  of the scan. The state database now uses one connection (`busy_timeout` 5 s).
- **Not chosen.** WAL mode: it would put state in `-wal`/`-shm` side files and
  copying the single SQLite file to another machine (the migration contract)
  could silently lose recent rows. The rollback journal is kept.
- **Safety.** A crash loses at most one batch: the missing rows are hashed and
  sent again by the next scan, and ingestion is idempotent. Order is preserved,
  so an ack never precedes its upsert.


Measured with `BenchmarkScan` (`go test ./cmd/cafi-client -run '^$' -bench Scan
-benchtime 1x`; a complete first scan against a recording server, parallelism
4, container filesystem on the host disk, ext4/overlay with real fsyncs):

| Tree | Before (commit per op) | After (batched) |
|---|---|---|
| fixtures (220 files, 1.5 MB) | 4.51 s | 0.87 s |
| synthetic, 5000 small files | 90.5 s (≈ 18 ms/file) | 0.71 s (≈ 0.14 ms/file) |

The migration-lock test dropped from ~12 s to ~1 s. At that rate the state
writes no longer matter; a real home will be bound by NFS reads and hashing.

### D14. Finding: the `remote` source strategy does not exist yet

`sources.strategy` is written by `cafi-server source add|update` and never read.
The server never pulls: `PullRequest` in the proto is an empty reserved message
that is never sent, the client ignores every server message but acks, errors
and `Stop`, and the session ends at `EndOfQueue`. What is missing and where it
is specified:

- `specs/04-content-indexation.md` §2 (protocol: `PullRequest` with fields,
  `CancelPull`, chunks, errors; session lifecycle §2.2 where the server drains
  its pull queue between `EndOfQueue` and `Stop`; flow control §2.3; hash
  verification §2.4), §3 (acquisition from `local` sources), §4 (staging store),
  §6.3 (`index_queue` as the pull queue), §9 (acceptance criteria) — phase 3.
- `specs/05-artifacts-and-streaming.md` §2–§5 — phase 6: long-lived client
  daemon session, session registry, live download relay.

No code for either exists; both are scheduled after the API/UI phases.

### D15. Scan: parallel hashing, persisted and sent as it goes, with progress

- **Context.** The first real scan covers a 3.3 TB home over read-only NFS reached
  through Tailscale and Wi-Fi: a single stream reads at about 10-14 MB/s. The scan
  hashed every candidate sequentially inside `planSource` (two opens per file, 32 KiB
  reads) and only then wrote the state and sent the first event: at that rate, days with
  no output, nothing persisted until the end (an interruption lost everything), nothing
  visible on the server.
- **Choices.**
  - `scanner.ProcessCandidatesStream` hashes with a pool of `--parallelism` workers
    (default 4; reads are latency-bound, concurrent reads multiply the throughput) and
    hands each file to the caller as soon as it is ready. `ProcessCandidates` is kept
    as the one-worker, order-preserving wrapper.
  - `scanner.HashFile` computes the BLAKE3 and sniffs the MIME type with one open and
    one pass, reading 1 MiB at a time (it equals `ComputeBLAKE3` + `DetectMIME`, tested).
  - `planSource` no longer hashes. The scan loop persists each hashed file in the
    scan state (batched, D13) and sends its event immediately; ordering per file is
    unchanged (upsert queued before the send, ack after). A crash loses the files in
    flight only; the next scan resumes (pending retries, nothing rehashed).
  - A progress line (files, GB, average MB/s, ETA, unreadable count; aggregates
    only) is printed every 30 s while hashing, and once at the end.
  - `scan --dry-run` hashes in parallel too and prints in path order.
  - `WalkDirectory` lists directories with 16 concurrent workers instead of
    `filepath.Walk`. Measured on the real NFS home: the sequential walk made about
    150 lookups/s (each `lstat` is a round trip), i.e. 20+ minutes for a 190 k-file
    subtree and over an hour for the whole home, repeated by every incremental scan.
    Same contract: ignored entries are skipped without being stat'ed, an unlistable
    root fails the scan, an unlistable directory (not descended into) or an entry that
    cannot be stat'ed is reported in `Unreadable` (now sorted by path).
- **Tests.** `HashFile` equals the two separate steps (empty, small, multi-buffer);
  parallel and sequential runs give the same hashes and report the unreadable file
  once; progress counters add up; the parallel walk finds exactly the files of a
  256-directory tree, honours the ignore rules and reports an unlistable directory. The existing scan, migration and unreadable tests pass
  with `-race`.

## C1 — HTTP API and folders (2026-12-15)

### D16. Scope: phase 1 in full, plus folders

C1 delivers specs/02-web-api.md as written (HTTP listener, JWT web tokens with
revocation and CLI, session/sources/stats/search/blob endpoints, CORS, rate
limit, structured logs, OpenAPI) and the `folders` table with its tree
endpoints. The API is scoped to the token's user: sources, folders and blobs of
other users do not exist for it (404, or 422 `unknown_source` in a filter).

### D17. JWT implemented with the standard library

- **Options.** `golang-jwt/jwt` or a hand-written HS256.
- **Choice.** Hand-written (`internal/webauth/jwt.go`, ~100 lines). Only HS256
  is accepted and the header never selects the algorithm; `iss` must be `cafi`;
  `exp` required, `iat` with a 1-minute leeway; signature compared in constant
  time. The database record is authoritative for user and scope: a validly signed
  token whose claims disagree with its `web_tokens` row is refused.
- **Why.** One algorithm, one issuer, one verifier in the same process: a library
  would add a dependency and algorithm-agility we explicitly do not want.
  Tests cover `alg: none`, HS512, tampered payloads, wrong key, expiry.
- **Revocation.** The verdict on a token is cached 60 s, which is also how often
  `last_used_at` is written (once per cache period, never per request).

### D18. Folders are derived data, recomputed per source

- **Context.** The classification works on folder nodes with aggregated
  statistics; ingestion is a stream of one-file events.
- **Options.** (a) Update every ancestor's counters on each event (depth × writes
  per file; the root row is a hot spot; counters drift on any bug). (b) Recompute
  a source's folders with set-based SQL after its sync session.
- **Choice.** (b). `db.RebuildFolders(source)`: one transaction on a consistent
  snapshot (REPEATABLE READ) under a per-source advisory lock; direct aggregates
  per folder, each expanded to all its ancestors (recursive counts, sizes, MIME
  distribution, mtime range), markers, then an upsert level by level so existing
  folders **keep their ids**; folders that lost all their files are deleted.
  Stats cannot drift: they are a pure function of `file_paths` and `blobs`.
- **When.** A sync session records `sources.index_changed_at` when it ends
  (however it ends) and schedules the source; a background worker coalesces
  requests (2 s debounce) and rebuilds. The client never waits for it (the sync
  session ends with its `Stop` as before). `folders_built_at` is the rebuild
  transaction's start time, so a change committed during a rebuild leaves the
  source stale (`index_changed_at > folders_built_at`) and another rebuild is
  scheduled by that session. API responses expose `stale`/`folders_stale`.
  A first scan of a large tree is a single session lasting hours, so a session
  that keeps changing a source also schedules it every 2 minutes
  (`IndexerServer.FolderRefreshInterval`): the tree and its counters grow while
  the scan runs.
- **Existence.** A folder exists iff a non-deleted file is somewhere below it;
  directories that only contain excluded or deleted files have no row.
- **Cost.** A rebuild rewrites every folder row of the source (tens of thousands
  for a home directory); set-based, seconds. Incremental maintenance can replace
  it later behind the same function if rescans of huge trees demand it.

### D19. Backfill of a database populated before folders existed

The real scan runs before C1 is merged, so the migration only *adds* the empty
tables and columns (`folders`, `sources.folders_built_at`, …) and a rebuild fills
them:

- `cafi-server serve` detects sources that have paths and `folders_built_at IS NULL`
  at startup and schedules them (`folders.Maintainer.Backfill`); until done, the
  folder endpoints answer `409 folders_not_built` instead of pretending the
  source is empty.
- `cafi-server folders rebuild [--source CODE]` does it on demand (idempotent, safe
  with the server up, no restart), and is the way to refresh after a change of
  the marker table.
- Tested: a database migrated to version 2, populated, upgraded, detected and
  rebuilt (`TestBackfillOfAPopulatedDatabase`), and through the API with the
  fixtures (`TestFolderTreeMatchesManifest`).
- A data migration in SQL was rejected: the rebuild needs the Go marker table
  and should be re-runnable.

### D20. Folder API shape

- Folders are addressed by id (`/folders/{id}`, `/children`, `/files`) and
  resolved from a path with `GET /sources/{code}/folder?path=`: paths in a query
  parameter avoid slash and escaping traps in URL paths. `GET /folders?q=` finds
  folders by name; files inside a subtree are searched with `POST /search` and
  `path_prefix`.
- Children and files are separate collections (a UI composes them). Orders are
  explicit and byte-wise (`COLLATE "C"`: upper case sorts before lower case),
  independent of the database locale; ties are broken by id.
- No presentational fields: counts, bytes, RFC 3339 timestamps, and nothing else.
  Unknown parameters are 400.
- Source `code` is unique per user, not globally, so source codes resolve within
  the caller's user.

### D21. Project markers: a small default table, recorded per folder

C1 records which markers are directly inside each folder (`folders.markers`),
from `internal/markers`: ~60 entries covering the ecosystems and creative tools
of the plan and the fixtures (exact names, extensions, directory names; weak
markers flagged). It deliberately gives no verdict: priorities, nesting, the
"`.tex` with `.bib`" and "`.blend` with assets" rules belong to C2, which extends
this table. Stored as the matching keys (a file name, or a directory name plus
`/`), resolved to type/category at read time.

**Finding for C2: excluded markers are invisible** (resolved in D31). With the default exclusions
(`.git/` contents, `node_modules/`…), a `.git` directory has no indexed file, so
no folder and no marker; the manifest's monorepo has `.git/` as its only marker.
C2 must keep such markers, e.g. by excluding `.git/*` but keeping `.git/HEAD`
(gitignore negation), or by having the client report marker directories. The
acceptance test only requires projects with at least one non-excluded marker.

### D22. Search on `pg_search`

- Index on `file_paths (id, filename, folder)` with the `pdb.source_code`
  tokenizer (splits on punctuation, `_`, `-`, camelCase) and `ascii_folding`
  (`impots` finds `Impôts`), key field `id`.
- A query is split into terms (letters and digits, lower-cased, at most 10);
  each term must match the filename **or** the folder (`pdb.match`), terms are
  ANDed, and user input never reaches the query parser (no syntax errors from
  `:` or `"`). With no hit, one retry allows one typo in words of ≥ 4 letters,
  never in numbers (so `2025` never matches `2024`).
- Blob-centric: `DISTINCT ON (blob_id)` keeps the best path, then the page's
  paths come from a second query (capped at 5, true `path_count`).
- Counting is capped at 10 001 rows (`total_is_estimate` = lower bound); facets
  run over the 1 000 best blobs (`facets_approximate`); the three facets of the
  spec are implemented. Every search runs in a read-only transaction with
  `SET LOCAL statement_timeout` (10 s).
- Not done: highlights (`highlights` is always empty), ngram partial-word
  matching.

### D23. ParadeDB is now required

The migration runs `CREATE EXTENSION IF NOT EXISTS pg_search` and builds the
BM25 index, so plain PostgreSQL no longer works (README says so). `testdb` now
starts the pinned ParadeDB image (`paradedb/paradedb:0.22.2-pg18`, same tag as
`compose.yaml` and CI) and creates the extension under an advisory lock (test
packages run in parallel). The migration's `Down` leaves the extension: it belongs
to the database. Migration 00003 also adds the filter indexes of spec 02 §5.2
(`text_pattern_ops` on `blobs.mime_type` and `file_paths.folder` so prefix `LIKE`
can use them).

### D24. `serve` refuses to start without `CAFI_JWT_SECRET`

As the spec says; the other admin commands (`user`, `source`, `token`, `migrate`,
`folders`) do not need it, `webtoken create` does. This is a behaviour change for
existing deployments: `compose.yaml`, `mise.toml` (dev value) and the verification
scripts now set it. `HTTP_PORT` (8080) and `HTTP_CORS_ORIGINS` as specified;
`CAFI_LOG_LEVEL` added for the HTTP access log (`log/slog`, text, stderr; the
gRPC side keeps `log.Printf`).

### D25. The OpenAPI document is tested, not just written

`api/openapi.yaml` is hand-written (spec 03 wants it as a contract artifact). Two
tests keep it honest: its operations equal the server's route table
(`Server.Routes`), and live responses from every endpoint, errors included,
validate against its schemas. `gopkg.in/yaml.v3` (already in the module graph)
became a direct dependency for that.

### D26. How C1 is verified against the oracle

`TestFolderTreeMatchesManifest` runs the real client (with the exclusion
patterns of `fixtures.ExclusionPatterns()` as its ignore file) against the real
gRPC server, waits for the background rebuild, then walks the tree through the
HTTP API from the root and compares each folder with the manifest: counts, sizes,
MIME distribution, mtime range, sub-folders (and their order), direct files with
hash/size/type/mtime, markers (recomputed from the manifest with the same table),
no markers on thematic blocks, a marker on every project that has a non-excluded
one; excluded directories answer 404. It then edits a file (only its ancestors
change), wipes the folders (409 `folders_not_built`) and backfills.
Note the gitignore trap it found: `#recycle/` is a comment, the pattern must be
`\#recycle/`.

### D27. Measured at 1 million paths

Synthetic corpus on ParadeDB 0.22.2 (700 000 blobs, 1 000 000 paths in 5 102
folders, one source), warm, 60 requests per row, `curl` against `serve`:

| Request | p50 | p95 |
|---|---|---|
| one selective term (1 match), source + PDF filter | 53 ms | 55 ms |
| `facture 2021` (two terms), source filter | 60 ms | 63 ms |
| one very common term (matches 17 % of all paths), source + PDF filter | 247 ms | 259 ms |
| the same, no filter | 264 ms | 277 ms |
| browse (empty `q`), newest first, no filter | 511 ms | 521 ms |
| `GET /sources/{code}/folder` | ~1 ms | |
| `GET /stats` | ~30 ms | |
| `cafi-server folders rebuild` (1 M paths) | 2.6 s | |

Spec 02 §9 asks for < 200 ms p95 on a single-term filtered filename search: met
for selective terms; a term present in a sixth of the corpus costs ~250 ms (the
grouping of 167 000 matches per blob). Two changes got there: grouping the
matches per blob with a hash aggregate instead of sorting them (DISTINCT ON cost
2× more), and computing the page and the capped total in one pass over a
materialised `best` (they used to be two). The first query after a start is
slower (a cold index). Browse keeps the sort shape because every path matches;
a keyset cursor over `(mtime, blob)` is the way to make it cheap if the UI pages
through the whole corpus.

## C2 — Project detection (2026-12-16)

### D28. The marker table is YAML, embedded, extensible

`internal/markers/default.yaml` (embedded) replaces the Go table of C1. A rule
has an id, a type, a category, a priority, `weak`, matchers (`names`, `exts`,
`dirs`, `dir_exts`) and optional `requires` (names, extensions, directories, or
`any_subdir`) for "a `.tex` with a `.bib`/`.cls`", "a `.blend` with assets",
"`metadata.db` with a library below", "`DESCRIPTION` with an `R/`". `CAFI_MARKERS_FILE`
adds rules, replaces one with the same id, disables by id and adds `skip_dirs`;
mistakes (unknown field, bad category, empty rule) stop the server at startup
rather than silently detecting less.

The plan's "32 ecosystems of the Rust `project-detect` crate" was written from
my knowledge of the ecosystems, **not** from the crate (not consulted): the table
has 33 code ecosystems plus VCS, sites, 13 creative tools and games/KiCad/
Obsidian/Calibre. Priorities: sites (Hugo, Astro 70) > language manifests (50)
> build systems (35–45) > VCS (20) > Docker, requirements, Make (weak, 10–15).
Vincent should check the list against the crate; adding a missing one is a
YAML line.

### D29. Detection rules

Implemented in `markers.DetectProjects`, on the folders' markers, in memory (a
source has at most tens of thousands of folders):

- the folder carrying the marker is the root; the topmost wins; strong projects
  below it are sub-projects (counted, not classified); weak-only folders below
  a project are not noted at all;
- a weak-only folder is `confidence: low`, `needs_review`; but if a strong
  project lies below it, it is not a project (a `Makefile` over a monorepo
  must not hide the monorepo's services);
- the source root is never a project (a stray `package.json` at the top of a
  home directory would otherwise swallow everything);
- skipped directories (`node_modules`, `.git`, `target`, `__pycache__`, `.venv`,
  `@eaDir`, `#recycle`…) never hold a marker or a project;
- among several types in one folder: strong beats weak, then priority, then name.

### D30. The verdict is stored on `folders` (migration 00004)

Detection is derived data like the statistics and is computed in the same
transaction by `RebuildFolders`: `project_role`, `project_type`,
`project_category`, `project_confidence`, `project_markers`, `project_root_id`,
`subproject_count`, `needs_review`. `sources.folders_markers_hash` stores the
fingerprint of the table used; `SourcesNeedingFolders` also returns sources
whose fingerprint differs, so an upgrade to C2 (NULL fingerprint) or an edited
`CAFI_MARKERS_FILE` is applied by the startup backfill, with no manual step.
Down drops the columns. Stored in `folders` rather than a `projects` table
because a project *is* a folder and every consumer already joins on folders;
C3 attaches the LLM's verdict to the same ids (stable across rebuilds).

### D31. `.git` is detected from `.git/HEAD` (resolves the D21 finding)

The client stores files only, so a `.git` directory exists in the index only if
a file in it is indexed. Rather than adding a marker-directory report to the
client protocol, the ignore file keeps `.git/HEAD` and drops the rest of `.git`
(`**/.git/*`, `!**/.git/HEAD`). `fixtures.ExclusionPatterns` does exactly that
and the manifest marks every `.git` file but `HEAD` as excluded, so the
monorepo is now marker-detectable. The acceptance test scans with the real
client and these patterns. **For Vincent: the real instance's ignore file must
have those two lines**, or its repositories are only found via their other
markers.

### D32. API: `project` on folders, `GET /api/v1/projects`

Every folder carries `project` (null outside projects). The list endpoint is a
filter over the same rows: `source`, `q`, `type`, `category`, `confidence`,
`role` (root by default; `subproject`; `any`), `root_id`, `review`, `order`
(`path`, `-size`, `-file_count`, `-mtime`, `type`, `-subprojects`), paging, and
facets over the source's roots (so the UI can fill its filters). Facets ignore
the other filters on purpose. New capability string `projects`.

### D33. Web UI: Svelte 5 + Vite 7 + TypeScript, generated client

Plan §4 defaults. `openapi-typescript` generates `web/src/api/schema.d.ts` from
`api/openapi.yaml` (committed; CI regenerates and fails on a diff, like the
protobuf code) and `openapi-fetch` calls it. Choices:

- `config.json` is read at runtime next to the bundle; `api_base_url` is accepted
  with or without `/api/v1` because the generated paths carry the prefix.
- The CSP (`default-src 'self'`, no inline scripts or styles) is injected into the
  built `index.html` only: the dev server needs inline scripts for HMR.
  `connect-src` allows http(s) as the API origin is a runtime setting.
- All view state is in the URL hash (`#/projects?type=go&order=-size`); a request
  superseded by a newer one is aborted (`AbortController`); a 401 anywhere clears
  the token and returns to the setup screen; the error message of the server is
  displayed as is.
- Sorting and filtering of the project list are the server's (an order list the
  API documents), not client-side, so they hold for any number of projects.
- C2 builds the tree and project list only. Search, sources and blob screens are
  later milestones; the tree's detail pane is deliberately minimal.
- Verified by `svelte-check`, `vitest` on the pure functions, the build, and by
  driving the built bundle in a headless browser against the real images
  (token errors, tree, projects, sorting, filtering, 401). No component tests.
- Serving the bundle is not part of C2 (no image, no reverse-proxy recipe):
  `npm run build`, then copy `web/dist` behind the proxy that serves the API.

## C4 — Content retrieval and processors (2026-12-16)

### D34. Scope of C4, and what is deferred

Done: the `remote` pull strategy (spec 04 §2: drain after `EndOfQueue`, then
`Stop`), local acquisition, transient staging with purge, `index_queue` with
leases that survive restarts, the processor runner and its sandbox, the
processors of the plan (PDF text and Markdown, OCR only when needed, docx, odt,
text, code headers, magika, exiftool and ffprobe that step aside for a client
probe), priorities, the content policy, the per-session pull budget, migration
`00005_content_indexation.sql`.

Deferred, on purpose:

- **Client-side probes** (EXIF, ffprobe headers, pHash; plan §4). They need a
  new protocol field, an exec of exiftool/ffprobe in the client image and, for
  pHash, an image library that C5 brings. Not cheap, so not done. The server end
  is ready: `exiftool` and `ffprobe` carry `skip_if_metadata = ["exif."]` /
  `["ffprobe."]`, so whatever stores metadata under those prefixes (a client
  probe, an importer) makes them step aside and the file is not pulled for its
  headers.
- **A server-side scanner for local sources** (spec 04 §3). Local acquisition
  reads `sources.path` for the paths a client already recorded; nothing keeps
  `file_paths` current for a source no client scans. The scanner logic is
  reusable (`internal/scanner`) but its state layer is not: a later milestone.
- **Artifacts** (`output = "artifacts"`, thumbnails): spec 05. The config
  loader rejects it rather than ignoring it.
- **Page-level hits in search**: the schema is ready (`blob_content` blocks with
  `block_index`, BM25 index); the search endpoint is not part of C4.
- **An LRU original cache** (spec 04 §7): `staging.Store` is an interface and
  only the transient implementation exists.

### D35. Processors: a mounted TOML file, argv only, builtins for office formats

As spec 04 §5 recommends. `[[processor]]` entries with `code`, `match_mime`,
`match_extension`, `exclude_extension`, `max_size`, `timeout`, `command` (argv;
`{input}`, `{output_dir}`, `{mime}`, `{blake3}`, `{size}` substituted inside
elements, never concatenated), `output = text|json`, `text_file`, `block_mode`,
`block_kind`, `metadata_prefix`, `json_pointer`, `priority`, `enabled`, the
three skip conditions (D42), `skip_exit_codes`, and per-processor `max_memory`.
Unknown keys, a code used twice, an unknown placeholder, a processor that matches
nothing: the server refuses to start rather than run with a misspelt condition.

`docx`, `odt`, plain text and code headers are **builtins** (`builtin = "docx"`):
Go over `archive/zip` and `encoding/xml`, with the decompressed XML bounded. They
need no tool in the image, cannot be missing, and the format is simple. A
`.docx` that is not a zip (the fixtures have one that is plain text) is
`ErrNotApplicable`: recorded as skipped, not as an error.

MIME alone cannot select code (the client reports `text/plain` for every text
file) nor docx (`application/zip`): `match_extension` is the fallback of the
spec, and `exclude_extension` keeps source code out of the whole-file processor.
New dependency: `github.com/pelletier/go-toml/v2` (already in `go.sum` through
viper).

`config_hash` of a processor is the SHA-256 of its effective configuration (plus
a version of the builtins); `processor_runs` records it per blob. At startup the
server logs how many blobs hold results of an older configuration; re-running is
`cafi-server reindex --processor CODE [--stale] [--dry-run]`, never automatic.

### D36. Sandbox

Per run: no shell, a private directory (HOME and TMPDIR point to it), a fresh
`{output_dir}`, its own process group killed on timeout, cancellation or limit
(children included), a watchdog that kills when stdout exceeds `max_stdout` or
`{output_dir}` exceeds `max_output_dir`, a minimal environment, and the input
opened read-only through a link.

Resource limits (`RLIMIT_AS`, `RLIMIT_CPU` derived from the timeout,
`RLIMIT_FSIZE`, `RLIMIT_NOFILE`, no core) are applied by **re-executing the
server binary as a helper** (`cafi-server __sandbox --as=… -- cmd args`, handled
by `processors.RunSandboxChild()` first thing in `main`): Go cannot set the
rlimits of a child between fork and exec, and `prlimit(1)` would add a
dependency on util-linux. The helper `exec`s the command, so the limits bind it
and its children. `Pdeathsig=SIGKILL` makes processors die with the server;
because it is tied to the thread that started the child, the goroutine stays
locked to its thread until the child is gone.

Not done, as the spec allows for a first cut: seccomp, `bwrap`, a container per
run. **Deployment requirements**, documented in `docs/processors.md`: an
unprivileged user and a network namespace without egress (Go cannot drop the
network of a child portably). Linux only; elsewhere the limits are not applied.

### D37. `{input}` is a link whose name says what the file is

The first run on the fixtures with the real tools found that `pdf2md` decides
the input type from the extension and staged files are named by hash. Every
processor now gets `<private dir>/input<ext>`, a symlink to the file: the
extension comes from the MIME type for the types tools look at (a PDF saved as
`notes-reunion.txt` is `input.pdf`), else from the file name if it is safe
(`^\.[a-z0-9]{1,8}$`), else none. The name never contains anything from the user's
file name beyond that.

### D38. The queue: statuses, leases, priorities, retries

`index_queue.status`: `pending`, `awaiting_source`, `staging` (being pulled),
`staged` (pulled, verified, bytes in staging; **added to the spec's list** so a
worker can take over from the session), `processing`, `done`, `failed`,
`skipped` with a `reason` (`no_processor`, `no_path`, `policy`, `too_large`).

- A row is claimed with `FOR UPDATE SKIP LOCKED` under a lease (`locked_by`,
  `locked_at`), renewed while the job runs. Stale leases are reclaimed by a
  sweep (15 min by default), counting an attempt, so a blob that kills its worker
  ends `failed` after 3 attempts instead of looping. At startup the staging
  directory is emptied and every in-flight row goes back to `pending`
  (`processing` counts an attempt, the others do not): this assumes **one server
  process per database**, which is the deployment.
- Order: priority, then size, then age. Priority is a class (text, PDF and office
  documents 10; images 60; audio and video 120) plus a size bucket, so the small
  informative files come first and media trickle in last (spec 04 §8).
- Local blobs are claimed by the workers; remote ones only by a sync session of
  a client that holds them. A blob that also has a local path is read from disk,
  never pulled.
- `awaiting_source` is for what is not the blob's fault: the client vanished
  mid-transfer, a local root is not mounted. It does not count attempts. Session
  start wakes the rows of the session's sources; the sweep wakes the local ones
  after 5 minutes.
- A blob whose processors partly failed is `failed` (the errors say which, the
  results of the others are kept). Missing tools, timeouts, runaway output are
  `errors` rows (`step` 1 acquire, 2 process, 3 persist, 4 verify) and never stall
  the queue.
- `jobs` is dropped (spec 04 §6.4), with `errors.job_id`.

### D39. Content policy: projects and the Immich subtree

`[content] skip_projects` (default true) ignores a blob that only exists inside a
detected project (C2): the project is classified as a whole. `skip_paths =
["home:Photos"]` ignores subtrees another tool manages. A blob that also lives
elsewhere is indexed through that path.

The project verdict only exists once folders are computed, which is
asynchronous. So (a) a claim requires the source's folders to be fresh
(`folders_built_at >= index_changed_at`), and (b) at `EndOfQueue`, before it
pulls, the session refreshes the folders of the sources it changed synchronously
(`Maintainer.Refresh`, about 40 ms for the fixtures, 2.6 s for a million paths).
Without this the first session of a new source pulled every project file: the
acceptance test caught it. A periodic sweep skips pending rows that lost every
indexable path (`policy` / `no_path`) and revives skipped ones that regained one.

### D40. The pull protocol and the session

Spec 04 §2 as written, with one addition: `PullRequest.size` (the size the index
records) so a client whose file has another size answers `CHANGED` without
reading it. Capabilities are negotiated in the handshake
(`content-pull`, `max_concurrent_pulls`, `max_blob_size`, `source_codes`); an old
client, or `--max-pulls 0`, gets `Stop` at once as before.

After `EndOfQueue` one loop in the handler issues up to `min(server, client)`
concurrent requests, replenishing as they complete, until the queue is drained
or the budget (`[pull]`: transfers 1000, 2 GB, 30 minutes) is spent, and then
sends `Stop`; at the time limit it cancels what is in flight and waits 5 s for
the acknowledgements. Chunks are 512 KiB (at most 2 MiB: gRPC's limit is 4 MiB);
the server cancels a transfer idle for 60 s. Staging full: the session waits for
the workers to free space (a blob larger than the whole area is skipped).

Client: it **no longer closes its side of the stream after `EndOfQueue`** (that
would have made pulls impossible); it waits for `Stop` and treats 30 s of silence
in both directions as a dead server. Each transfer is a goroutine reading chunks
and sending them through the serialised sender, so transfers interleave
naturally; a request beyond the client's limit gets `BUSY` (the server then asks
for fewer). The client never reads outside a registered source: absolute paths,
`..`, symlinks and non-regular files are `NOT_FOUND`.

### D41. Verification, and what a mismatch does

The server checks size on arrival (a transfer cannot exceed what the index says),
and the BLAKE3 it computed while writing against both the requested hash and the
client's `BlobEnd.blake3`; a local file whose size or mtime differ from the index
is hashed before use. Bytes are never staged under a hash they do not have
(`staging.Upload.Commit` refuses). On mismatch: nothing staged, an `errors` row,
retry in an hour.

Spec 04 §2.4 says to mark the `file_paths` rows stale "so the next client scan
re-hashes them". There is nothing to mark: the client decides to re-hash from
its own state (mtime and size), so the next scan fixes the path by itself, which
leaves the old blob without a live path; the sweep then skips it (`no_path`).

### D42. OCR runs only when nothing else gave text

Three conditions on a processor, evaluated before each run and recorded as
`skipped` when they hold: `skip_if_content_from = ["pdftext", "pdf2md"]` (those
processors stored at least `min_text_chars`, 20, characters: a PDF whose
pdftotext output is whitespace has no text layer), `skip_if_imported = ["text",
"ocr"]` and `skip_if_metadata = ["exif."]`. The reference configuration puts the
first two on `ocrmypdf` and `tesseract`, the third on `exiftool` and `ffprobe`.

"Text or OCR was imported by another tool" is the interface
`indexer.ImportedContent` (`Has(ctx, blobID, kinds)`), **implemented by C3**
over its tables. Until then `NoImported` is used by the server and
`StaticImported` by the tests. The acceptance test of the OCR rule: it runs once
per distinct scan of the fixtures and is skipped for every PDF with a text layer.

`pdftext` extracts the first 5 pages, one block per page (classification);
`pdf2md` the whole document as one Markdown block (search). Page-level blocks
for the full text would need a page marker from pdf2md: later.

### D43. Staging is transient, behind an interface

`staging.Store` (`TryBegin`, `Begin`, `Path`, `Discard`, `Purge`, `Used`) with
one implementation, `Transient`: `<dir>/<request>.part` while transferring,
`<dir>/<blake3>` once verified, deleted after processing, everything deleted at
startup, a size cap (`CAFI_STAGING_MAX_BYTES`, 10 GiB) that makes the session
wait. Originals are not kept (spec 04 §7: decided later, when there is a real
reindex to run).

### D44. Configuration

`CAFI_PROCESSORS_FILE` (unset = content indexation off, the server says so),
`CAFI_STAGING_DIR` (`/var/lib/cafi/staging`), `CAFI_STAGING_MAX_BYTES`,
`CAFI_MAX_BLOB_SIZE` (2 GiB, never pulled above), `CAFI_INDEX_WORKERS` (2).
Everything else is in the TOML (policy, pull budget, sandbox, processors).
`cafi-server processors list|test`, `index status|run`, `reindex` need no
database for the first two. The server image ships the reference file at
`/usr/share/cafi/processors.toml`.

### D45. The toolchain, and how C4 was verified

`images/toolchain/Dockerfile` is the reference image (poppler, Tesseract fra+eng,
OCRmyPDF, exiftool, ffmpeg, magika, pdf2md pinned at `7b9ecf3`); the instance
extends `cafi-server` with its own. `scripts/test-toolchain.sh` (`mise run
test-toolchain`) runs the acceptance tests in it; the CI integration job installs
the same tools with apt (not magika, whose test skips) and builds pdf2md at the
pinned commit.

On the fixtures with the real tools, both strategies: 73 blobs extracted in
about 26 s each, the expected words of 23 text-layer PDFs found, 8 scans read by
OCR (at least 60 % of the expected words), OCR run once per distinct scan and
skipped for the others, nothing in the queue left unfinished, staging empty.
Note for the record: the host DNS was down while this was written, so the
toolchain image was assembled with `docker run --dns` + `docker commit` from the
same package list rather than with `docker build`; the Dockerfile itself was not
built here (CI builds the server image, not this one).


## C6 — Embeddings (2026-12-16)

(Numbering continues at D70 from here. After the stack was linearised, C3's importers are D105–D112 and C5's duplicates D113–D119.)

### D70. The model services have a configuration file of their own

`CAFI_AI_FILE` (TOML, `config/ai.toml`, package `internal/aiconfig`) holds the
`[embedder]` table; C7's `[llm]` joins it. It is not the processors file: the
embedder is an HTTP service with its own lifecycle, not a command run per blob
(spec 06 §3). Unset: no embeddings, the server says so and search keeps working
without the semantic arms. `CAFI_EMBEDDER_URL` overrides the endpoint and
`CAFI_EMBEDDER_API_KEY` carries a bearer token, so the file can be the same on
every machine. Unknown keys are errors.

### D71. Model: multilingual-e5-small, 384 dimensions (the plan's §4 choice)

The corpus is mostly French, the service runs on CPU, storage is `halfvec`, at
most 768 dimensions. `intfloat/multilingual-e5-small` through TEI (cpu-1.9) is
what the instance runs: 118 M parameters, 384 dimensions, 512 tokens of
context, trained on 100 languages. For the 2.3 M chunks of spec 06 §6 that is
1.8 GB of vectors and ~3.5 GB with HNSW, against 7 GB at 768 dimensions, and it
embeds on CPU at a rate a home server can sustain. Considered: e5-base (768
dimensions, twice the storage and the compute for a modest gain on retrieval),
bge-m3 (1024 dimensions: over the limit), nomic-embed-text (English-centric),
paraphrase-multilingual-MiniLM (384 dimensions but 128 tokens, too short for
pages). Which model is a configuration (`model`, `dimension`, three prefixes):
the code knows none of them.

The e5 family needs `query: ` on queries and `passage: ` on documents:
**prefixes are configuration** (`query_prefix`, `passage_prefix`, and
`label_prefix`, `query: ` for theme labels, which are compared with one another
— e5's symmetric-task recommendation). An empty prefix is no prefix, for models
that need none.

Chunks are at most 1500 characters (~400 tokens, inside 512) overlapping by 150,
cut at a paragraph, a sentence or a space, never across blocks.

### D72. Storage: unconstrained `halfvec`, one partial HNSW index per model

Spec 06 §2 fixes `halfvec(768)` at DDL time. With a 384-dimension model that
wastes half of every row, and a model change would be a migration. Instead the
column has no dimension (`public.halfvec`), `embedding_models` records each
model's, and HNSW indexes are **partial** (`WHERE model_id = N`) on a cast to the
model's dimension (`(embedding::halfvec(384))`): models of different sizes
coexist during a re-embed, and queries repeat the expression to use the index.
The dimension of a model code cannot change (`EnsureModel` refuses): a new
configuration gets a new code. Vectors are normalised on arrival and compared by
cosine distance. Everything is schema-qualified (`public.halfvec`,
`OPERATOR(public.<=>)`): the extension lives in `public`.

The index is built at startup while the model has at most `index_max_rows` (200
000) vectors; beyond, `cafi-server embed index` builds it on demand (it locks the
table for writes and wants `maintenance_work_mem`), and until then queries scan
exactly.

### D73. The embed stage: a queue of blobs, polled, bisecting

`embed_queue` (migration 00006) mirrors the extraction queue: a row per blob,
leases that survive restarts, backoff, `FOR UPDATE SKIP LOCKED`. A blob is queued
when its content is stored (`StoreResult`), by the backfill at startup for
content that has no vectors of the active model (a model change queues
everything again), and by `cafi-server embed`. The worker claims `batch_size`
blobs, cuts their blocks, and sends the chunks in batches of `batch_size`; it
needs neither the original nor a client (acceptance: a model change re-embeds
from `blob_content` alone).

- **Absent service**: connection refused, timeout, a cut response, 5xx, 429 are
  *transient*: the rows are released without counting an attempt and the workers
  poll every `poll_interval` (60 s), the same rule as the LLM (plan decision 7).
- **A rejected input** (4xx): the batch is halved until the culprit is alone;
  only its blob fails (`failed`, with the message), the others succeed. Retrying
  failed blobs is `cafi-server embed retry`.
- **A wrong dimension** is a configuration error: the batch fails hard.
- **Supersession**: `[embedder.supersede] pdftext = ["pdf2md"]`: the first pages
  of a PDF are not embedded again when its whole Markdown is.
- `max_chunks_per_blob` (2000) bounds what one blob can cost.

### D74. Search: three arms, reciprocal rank fusion, the filter pitfall

`mode`: `filename` (as before), `content` (BM25 over `blob_content`, terms ORed:
the ranking decides what a natural-language query keeps), `semantic`, `hybrid`
(all three). `auto` is `hybrid` with an embedder and a query, else `filename`.
Each arm returns its top K (200) blobs under the same filters; scores are never
mixed: `Σ weight / (rrf_k + rank)`, `rrf_k = 60`, weights in configuration. A tie
goes to the blob the filename arm found, so semantic recall cannot displace an
exact filename match. A fused search has at most 3·K results: `total` is exact
below that and `total_is_estimate` says when an arm was full; facets are computed
over the fused candidates (`facets_approximate`).

The filtered-HNSW pitfall (spec 06 §5.1): pgvector applies the filter after the
index scan. Mitigations: `hnsw.iterative_scan = relaxed_order` (pgvector 0.8,
which ParadeDB 0.22 ships) with a larger `ef_search` and `max_scan_tuples`, and,
when the filter leaves at most 20 000 candidate chunks (counted first), an exact
scan (`enable_indexscan = off`). Both return a full page for a selective filter
(tested).

Highlights are the best three blocks over the arms, each with processor, kind,
index, character range and `arm`; a content snippet is a 200-character window
around the first matching term with the terms in `<mark>`, a semantic one is the
chunk itself. Both are cut in SQL: no block is shipped whole.

An unreachable embedder degrades `hybrid` (the other arms answer, `degraded:
["semantic"]`) and fails `semantic` with 503 `embedder_unavailable`. The semantic
modes and capabilities (`search.semantic`, `search.hybrid`) exist only when an
embedder is configured; `search.content` is always advertised.

### D75. API changes

`highlights` of a result (an array that was always empty) become objects
(spec 06 §8); `mode_used` gains `content`, `semantic`, `hybrid`; new `degraded`;
503 `embedder_unavailable`. The client generated from the OpenAPI document is
regenerated.

### D76. Theme labels are embedded too

`label_embeddings (model, label)` stores the vector of a theme label;
`embed.Service.LabelVectors` embeds and caches the labels it has not seen (with
`label_prefix`). C7 groups labels by meaning with them. They are few: exact scan,
no index.

### D77. Measured performance of the semantic arm, and what is not measured

Measured on the test machine (ParadeDB 0.22.2 / pgvector 0.8.1, 384-dimension
vectors, synthetic, HNSW built with the defaults, `ef_search` 100, iterative
scan on), 200 000 embedded blobs, 30 runs each:

| Query | p50 | p95 |
|---|---|---|
| semantic, no filter | 45 ms | 71 ms |
| semantic, source + MIME filter (HNSW + iterative scan) | 254 ms | 295 ms |
| semantic, one folder (exact scan, ≤ 20 000 candidates) | 46 ms | 49 ms |
| hybrid, no filter | 185 ms | 192 ms |
| hybrid, source + MIME filter | 390 ms | 403 ms |

The synthetic corpus makes the content arm match every blob, which is the worst
case for the fusion; real queries match a fraction of that.

Not measured: 1 million vectors and beyond. A 1 M-vector run generated the data
in 2 min 25 s but the HNSW build (single worker, `maintenance_work_mem` 1 GB)
had not finished after 25 minutes, so it was stopped and no query figure exists
for that size. What it does tell: the index build is the cost to plan for, not
the query. That is why `index_max_rows` (default 300 000) stops the server from
building the index at startup on a big corpus and leaves it to
`cafi-server embed index`, to be run with a larger `maintenance_work_mem` and
parallel maintenance workers. Until the index exists, queries stay exact (a
sequential scan: correct but slow). The plan's 2 M-file target is therefore not
claimed.

## C7 — Classification by an LLM

### D78. The LLM client: "unavailable" is a moment, never a verdict

`internal/llm` calls `/v1/chat/completions` with `response_format: json_schema`
(llama.cpp builds a grammar from it). Everything that means "the endpoint did
not answer" — connection refused, DNS, timeout, a body cut in the middle (EOF
while reading), HTTP 408/429/5xx (a model still loading answers 503) and a body
that is not an answer — is an `UnavailableError`. The worker puts the folder
back untouched, **without counting an attempt**, and polls `GET /v1/models`
every `poll_interval` (60 s) until it answers, with no time window (decision 7).
Only an answer that arrives and is unusable, or a 4xx, counts against the folder
(`max_attempts`). Concurrency is a semaphore in the client (default 1) and the
request timeout (default 5 min) is the "mid-request cut" guard: a 35B model on a
desktop is slow, so it is generous. Our caller cancelling is not the endpoint's
fault and is not reported as unavailable.

### D79. Decisions: append-only, effective = human, else latest

One table for folders and files (`node_type`), a trigger refusing `UPDATE`, a
view `current_decisions` (human first, then the highest id). Kinds: the three of
the plan plus `file` and `unknown` (a "to review" mark when the model gave no
usable answer twice; never a guess). Idempotence is a **unique index** on node,
source, prompt version, model and input hash (not on `unknown` rows, which are
not verdicts and may be superseded by a later try); the runner also checks before
asking, so an identical re-run costs no request. Marker decisions are recorded
for project roots before the model runs (baseline theme from the tool, 0.9 or
0.4 for weak markers, *to review* when weak); the model's verdict goes on top,
and a disagreement with strong markers is flagged, not overridden. A human
decision is never sent to the model again.

### D80. The queue: folders worth a verdict, bottom-up, leases

`classify_queue` holds folders with files that are not inside or nested in a
project (a project is judged from its root). A folder is claimable only when no
queued folder one level below it is pending or processing; order is priority,
then depth descending. `prioritize` lowers the priority of a subtree. Leases and
the reset at startup follow the other queues (one server per database).
Enqueueing is explicit (`classify enqueue`): classifying a NAS is a decision of
the owner, not a side effect of a scan. `[classify] run = true` lets `serve`
work the queue.

### D81. The summary: bounded, deterministic, versioned

A JSON object (`summary_version` 1): path segments with an informative/generic
flag, stats, a sample of names, sub-folders with their decisions, text excerpts,
the project detection, the validated vocabulary and the few-shot examples.
`Fit` shrinks it to `max_chars` by dropping the least valuable parts first. The
sample is proportional per extension and evenly spread through the sorted names,
so it is deterministic and covers the whole range. Generic names: a built-in
French/English list, camera/hash/short-number patterns, trailing counters
stripped ("Nouveau dossier (2)"), and `generic_names`/`generic_patterns` to
extend. Only **validated** categories form the vocabulary: using the themes in
use would make the input of a folder depend on the order of processing, and break
idempotence. The coherence score is deliberately not in the summary.

### D82. Prompts: English files in the repository, versioned, overridable

`internal/classify/prompts/{folder,files}.md`, first line `version: folder.4`,
embedded. `[llm] prompts_dir` overrides a prompt by file name; an override's
version is its declared version plus a hash of its text. A test pins the hash of
each shipped version, so editing a prompt without bumping its version fails the
build. The theme is written in French whatever the prompt's language. Output
schemas are in Go; values are checked after decoding (kind, confidence range,
theme presence, reasons, one entry per file index). Unusable: one retry with the
reason appended to the request, then `unknown` + *to review*.

### D83. Coherence: a score and a candidate flag, not a second verdict

`coherence(score, theme_share, date_score, prefix_score, candidate,
same_theme_children, disagreement)` is derived data recomputed with each
classification. Theme share groups the children's labels by embedding cosine
(`theme_similarity` 0.85) weighted by file count, a mixed/undecided child weighing
against; dates decay as `exp(-span/365 days)`; prefixes are the first two
alphabetic words of the names, ignoring generic starts. The "parent of blocks of
one theme becomes a block" rule and the threshold produce a **candidate** flag
rather than a decision row: the plan says the disagreement between score and
model is kept, and a rule-made decision with no author (`marker`, `llm` or
`human`) would hide it. A UI or `classify status` can surface candidates and
disagreements as the review list. Weights and thresholds are untuned defaults to
judge on real data.

### D84. Files of a mixed folder

Classified in batches of `file_batch` (20) with the folder summary (without
names, excerpts and examples), the vocabulary, and per file name, size, MIME,
date and a short excerpt; one entry per index is required, else the batch is
retried then marked *to review*. Each file gets a `file` decision with a theme;
the batch hash is the input hash, so a batch is not asked twice. At most 5000
files per folder are classified.

### D85. Few-shot examples from human corrections

A correction (`classify correct`) stores the embedding of the folder's
*signature* (path, top types, a few names). For a folder to classify, the nearest
corrections by cosine are its examples; without an embedder (or when it does not
answer) the corrections nearest in the tree complete or replace them. Examples
are in the summary, hence in its hash: a new correction re-opens the folders it
resembles, which is the point.

### D86. Taxonomy consolidation

`classify taxonomy consolidate` embeds the distinct theme labels (normalised:
case, accents), attaches each to the nearest existing non-rejected category when
at least `similarity` (0.88) similar to its canonical name or a member, otherwise
starts a **pending** category named by its most used spelling. Nothing a human
touched moves (pinned labels, validated and rejected categories). Validate,
rename, merge (pins), reject are CLI commands; a rejected category's labels are
not proposed again. Comparison and evaluation resolve a theme to its category, so
"Billing" and "Factures" agree once grouped.

### D87. Reclassify, compare, evaluate

`reclassify` requeues a subtree; with another prompt (a directory or an edit) the
version differs, so the model is asked and the new verdicts sit beside the old
ones. `compare --a V1 --b V2` reports per folder. The evaluation harness scores
decisions against the fixtures manifest: confusion on `kind`, theme agreement
(label, alias or category), coherence candidates against expected blocks. CI runs
it with an oracle fake (answers read from the manifest, optionally wrong on
purpose): that validates the pipeline and the harness, **not the quality of any
model**. A real endpoint is evaluated on demand (`CAFI_EVAL_LLM_URL`).

### D88. Not done in C7

- No real model was run (none reachable from the build host): prompts are
  untested against a real LLM and the thresholds are guesses. The evaluation
  harness exists to tune them.
- No API or UI exposure of decisions, candidates and the review list
  (`classify status` and the SQL views are the interface); the Folder DTO does not
  carry the classification yet.
- Files outside mixed folders are not classified (a block's files follow their
  folder); a mixed folder's sub-folders are classified as folders of their own.

### D89. A reasoning model must be told not to think; answers get a token budget that fits

First run against the real endpoint (llama.cpp serving Qwen3.6-35B): the model
"thinks" before answering, the grammar does not apply to the thinking, and the
thinking ate `max_tokens` — the answer came back empty with `finish_reason:
length` (20 s per request instead of 3). `[llm.extra_body]` merges any fields into
the request body; for llama.cpp, `[llm.extra_body.chat_template_kwargs]
enable_thinking = false` fixes it. It is a generic pass-through because other
servers reject unknown fields. Second finding: a batch of 20 files needs about
1 700 tokens of answer, not 1 024: a batch gets `max(max_tokens, 80 × files +
200)`, and an answer cut by the limit is asked again with **twice** the budget
(the identical request would be cut at the same place).

### D90. Evaluation of the real model on the fixtures tree, and the prompt iterations

`classify` against `qwen3.6-35b` (llama.cpp, thinking off, concurrency 1,
temperature 0), the 59 labelled directories of the fixtures tree (synthetic),
seed 42, 65 requests, ~4 min 10 s per run (**≈ 800–860 folders/hour**, 3–4 s per
request; the file batches are the slow part):

| Prompt | Kind accuracy | Theme agreement | Unusable first answers | Marked to review |
|---|---|---|---|---|
| `folder.1` | 53/59 (90 %) | 12/45 (27 %)¹ | 1/65 (cut by thinking budget) | 1 |
| `folder.2` | 58/59 (98 %) | 31/46 (67 %)¹ | 1/65 | 20 files (batch cut at 1 024 tokens) |
| `folder.3` (+ token budget) | 56/59 (95 %) | 30/45 (67 %)¹ | 0/64 | 0 |
| `folder.4` (shipped) | 57/59 (97 %) | 37/46 (80 %)² | 0/64 | 0 |

¹ strict label comparison; ² plural folded ("Jeux vidéo" = "Jeu vidéo").

What the runs showed, and what changed in the prompt: (1) containers of projects
("Créations/3D") were called blocks → "a folder that merely groups projects is
mixed"; (2) sub-folders that are blocks of one broad domain make a block of that
domain ("Photos"), not "mixed"; (3) themes carried details (years, project names:
"Impôts 2021", "Montage vidéo Vacances Corse 2021") → "name the broad domain, not
the details", children keep the parent's theme; (4) software projects were all
"Développement logiciel" → domain list (games, websites, electronics, data
analysis, video, music, photos), which in turn made a Reaper project a "Montage
vidéo" until music and photos were listed too.

Remaining misses of `folder.4` are arguable rather than wrong: `Créations/Photo`
(one Lightroom catalogue) and `Notes` called a block, `Photos/2019` called "Photos
de voyage" and not "Photos" (the model names the subject of the year folder),
"Dossiers médicaux" for "Santé". The confusion matrix: 0 projects missed, 0 blocks
called mixed, 2 mixed folders called blocks. Coherence candidates: 10 of the 20
expected blocks, 4 false positives among mixed folders, 5 score/model
disagreements.

**Caveat on overfitting.** The prompt was tuned on this synthetic tree, which also
produced the expectations; the examples in the prompt were chosen not to repeat
the manifest's themes, but the 59 folders are the only evidence. The numbers say
the pipeline and the prompt work on a model of this class; they do not predict
the accuracy on the real NAS, which Vincent has to judge (and correct: the few-shot
examples are made for that).

Operational data: the model is free of rate limits but the box is shared; at
~800 folders/hour a home of 20 000 folders is a day of GPU time, bottom-up and
resumable.

## C8 — Review UI

### D91. Actions need the `admin` scope; `read` tokens exist

Until C8 the API only read, and `admin` was the only scope. Actions (correct,
validate, prioritise, taxonomy changes) require `admin` and answer `403
forbidden` otherwise; reads accept any valid token. `webtoken create --scope
admin|read` (default `admin`, as before). It is the minimum that makes "auth per
spec 02" meaningful for writes: a token left in a shared browser can look, not
change. Every action goes through the folder's owner check (`GetFolderByID` with
the user id), so another user's folders answer 404. CORS now allows `PATCH`.

### D92. The classification is part of every folder

`Folder.classification` (kind, theme, confidence, source, needs_review,
decided_at, coherence score/candidate/disagreement) comes from a lateral join on
the decisions index plus the coherence row, in every folder query (tree
children, search, projects, review lists): the tree is coloured without a second
request per folder. The JSON confidence is rounded to 3 decimals (it is stored
as a `real`). The detail endpoint carries the rest: reasons, prompt, model, the
full history, the components of the score, the queue row, and the file decisions.

### D93. Human actions are decisions, and need no model

*Validate* inserts a human decision copying the current verdict (append-only
history keeps the model's); *Correct* inserts one with the user's kind and
theme; both feed the few-shot examples and stop the folder from being sent to the
model again. `classify.Curator` (corrections, validation, prioritising, taxonomy)
is separate from `Service` (the model), so the API works with no LLM configured
and the CLI and API share the code. *Prioritise* queues the subtree (decided
folders only with `force`) and sets its priority (default 10, the rest is 100),
and wakes the workers of the process if there are any.

### D94. Review lists

Scope: folders worth a verdict (files, not inside a project). `unclassified` (no
decision), `low_confidence` (a model or marker verdict under `max_confidence`,
default 0.6), `disagreement` (score vs model), `needs_review`, `candidates` (the
score says one theme, the verdict does not say thematic_block), `all`. A human
decision settles a folder: it leaves every list but `all`. Counts of every filter
come with the page so the tabs show them. Lowest confidence first for
`low_confidence`, biggest first otherwise.

### D95. The state of the model endpoint is data, not a probe

The API process may not be the one working the queue (`classify run` is a CLI).
Workers write `llm_state` (up/down, since when, last success, last error, model,
endpoint without credentials) when the state changes or every 30 s; the
dashboard reads it. The API never calls the model. "Unknown" means no worker ever
ran; the dashboard says what it knows, with the time it was last seen.

### D96. Export

`GET /folders/{id}/export` is Markdown: one bullet per folder (nested by depth)
with file count, size, date range, kind, theme, confidence and who decided, the
flags (to review, score vs model), the reasons indented under it. **No file
names and no content**, so it can be pasted into another tool or a chat without
leaking either. Depth 4 by default (1–12), cut at 3 000 folders with a note. The
UI saves it from a Blob, because the token travels in a header.

### D97. Taxonomy actions

`PATCH` a category: rename (a name already taken is `409 conflict`),
validate/reject/reopen. Merging and moving a label pin the labels (consolidation
leaves them). The taxonomy is the instance's, not per user (the instance has one
owner); label use counts are over all decisions. Consolidation is synchronous in
the request: a few hundred labels embed in well under a second once cached.

### D98. Not done in C8

- No browser end-to-end tests in CI (no browser in the pipeline): the API is
  covered by Go tests on PostgreSQL, the helpers and routing by vitest; the screens were
  exercised by hand once, against the real model (see the PR).
- The tree does not dim folders that do not match a filter; the filters are
  lists (Review) that link into the tree.
- No live push: the dashboard polls every 5 s.
- No bulk validation (validate-all-above-0.9): one folder at a time, on purpose.

## C9 — Incremental rescan

### D99. Change detection: a signature per folder, a baseline per classification

The server cannot tell "changed" from "re-sent" with `last_seen_at`, so
`folders.direct_sig` (md5 of the direct files' name, blob and mtime, computed in
the same pass as the other folder statistics) says what a folder holds, and
`classify_state` keeps what it held when it was last classified or decided. A
rescan compares the two: changed = own files differ, new eligible folder with no
verdict, or a folder that vanished (its parent changed). It is set-based SQL in
one transaction under the source's advisory lock, like the rebuild. Folders
classified before C9 have no baseline and take their present state as one at their
first rescan (changes between their classification and the upgrade are not seen).

### D100. Ancestors are requeued, siblings are not; the model is still not asked twice

The changed folders and every ancestor up to the root that is worth a verdict
return to the queue (a change inside a project requeues its root, which is the
eligible ancestor). Bottom-up order and the idempotence of D79 do the rest: a
folder requeued because a child changed is asked again only if its summary (the
child decisions are in it) differs, and a file modified in place changes the
signature but not what the model sees, so costs nothing. A source never
classified is skipped, so a nightly rescan cannot start a classification of the
whole NAS nobody asked for.

### D101. Human decisions are flagged, not touched

Append-only decisions cannot carry a flag, so `review_flags` does: a rescan
flags a human decision when its folder changed by at least
`[classify.rescan] human_change` (default 0.3) since the decision. The measure is
the biggest of three things anyone would call "a lot": files added or removed
(recursive count), names that differ (Jaccard on hashes of the direct names, at
most 512 kept), size change. The flag is open while it is newer than the
decision; *Validate* (re-confirm) or *Correct* writes a newer human decision and
closes it, and snapshots the folder again so the next rescan measures from there.
The folder reports `needs_review` with `review_reason: content_changed`; Review's
"To review" list, the dashboard and the export include it. Validate on a human
decision is `409 nothing_to_validate` unless it is flagged.

### D102. Where the rescan runs

After every rebuild of a source's folders (`Maintainer.OnRebuilt`), i.e. after any
sync session, in the rebuilding goroutine; workers are woken if the process has
any. `cafi-server classify rescan` does it by hand (rebuild + rescan, reports what
changed). `[classify.rescan] enabled = false` turns the requeue off. Every rescan
is logged in `rescan_log` (changed, requeued, flagged, baselined), shown on the
dashboard.

### D103. The schedule is the client's

Scanning is the client's job (it owns the file system and the size+mtime state;
the server has no scanner for client sources), so "scheduled rescan" is
`cafi-client scan --schedule 03:00|6h`: a long-running mode, not a cron emulation
on the server. A failed scan (server down, volume not mounted) retries after
`--retry` or at the next slot, whichever first; it never exits on its own. Run it
under systemd or a container with a restart policy.

### D104. Not done in C9

- No server-initiated scan: the server has no way to ask an offline client to
  scan (daemon mode is a later phase).
- The change measure is deliberately crude (counts, names, size). A document
  rewritten in place with the same size is a change the signature sees (the folder
  is requeued) but the human measure does not flag.
- A moved folder is a vanished folder and a new one: its human decision stays on
  the old path.


## C3 — Importers (2026-12-16)

(Written as D41–D48 on its own branch; renumbered D105–D112 when the stack was linearised after C9, because C4 already holds D41–D45. Where C5's entries refer to "C3's D41–D48", read D105–D112.)

### D105. Imported data lives in its own tables, attached to blobs only when matched

- **Context.** sist2 and Immich already extracted text, OCR, EXIF, hashes, CLIP
  vectors and duplicate groups for the files Cafi indexes. Phase 3 will
  redesign `blob_content`/`blob_metadata` (spec 04 §6); importing into them now
  would be rewritten there and would lose provenance.
- **Options.** (a) write into `blob_content` / `blob_metadata`; (b) own tables
  keyed by an imported record, linked to the blob when matched.
- **Choice.** (b): `imports` (tool, version, prefix map, report), `imported_files`
  (external record, status, `blob_id` when matched), `imported_texts`,
  `imported_metadata`, `immich_clip_embeddings`. Migration `00020` (C1 uses
  `00003`, C2 `00004`/`00005`; the stack is rebased onto them later, expect a
  renumbering, and note that goose needs `allowMissing` for a database that
  applied `00020` before `00003`).
- **Why.** Provenance and import date stay visible (plan §6 data model); phase 3
  chooses between imported and extracted content per blob; deleting an import
  cascades; nothing of Cafi's own data is touched.

### D106. Matching is path + size + mtime, in SQL, with four statuses

- **Choice.** One `UPDATE … FROM file_paths JOIN blobs` on `(source, folder,
  filename)` classifies every record: `matched` (size and mtime equal),
  `stale` (path indexed, size or mtime differs, or the tool did not record the
  size), `orphan` (`not_indexed`, or `deleted` when soft-deleted). `blob_id` is
  set only for `matched`; details are fetched only for them.
- **Why.** Plan §3.18 (import only if the file did not change). Equal size and
  mtime is the only identity available before hashing; the external hash is not
  comparable (sist2 SHA-1 vs Cafi BLAKE3; Immich `sha1-path` hashes the path).
  A file modified after the import: its rescan creates a new blob, imported rows
  stay on the old one (they describe that content), the next import marks the
  record `stale`: the new blob never inherits (tests in `importer_test.go`,
  `sist2_test.go`). Limit, accepted: same size and mtime with other content is
  undetectable.
- **mtime precision.** Whole seconds: Immich stores sub-second times, the Cafi
  client records `Unix()`. Immich's `fileModifiedAt` is floored.

### D107. Prefix mapping is a repeatable `--map-prefix FROM=TO`, stored with the import

- **Choice.** Whole-component prefixes, longest `FROM` first, `TO` may be empty;
  no mapping means "external paths are source-relative"; with mappings, paths
  outside every `FROM` are counted (`outside_map`) and not stored. The table is
  saved in `imports.prefix_map`.
- **Not chosen.** A config file or a database table of mappings: one import
  command takes one source and a handful of prefixes; the instance keeps them in
  its scripts. Easy to add later without changing the stored form.

### D108. sist2: pure-Go SQLite driver, two layouts, no Elasticsearch

- **Dependency (reason recorded as required).** `modernc.org/sqlite` v1.58.0
  (go ≥ 1.25.0, matching this module; newer releases need Go 1.26). The server
  binary is built `CGO_ENABLED=0` (D5) and the importer runs in it; `mattn/go-sqlite3`
  (the client's driver) needs CGO. It was already in the module graph (testcontainers).
- **Layouts.** `sist2 scan` output (`document`, `descriptor` with the version) and
  `sist2 sqlite-index` output (`document_index`, path/name/extension split). Real
  dumps from sist2 ≤ 4.0.2 keep the text in the search index; 4.1+ keep it only in
  the scan index (observed with the official 4.2.3 image), so the importer takes
  either file and imports text from whichever has it. Missing columns or tables
  fail with "unsupported sist2 index format".
- **OCR.** sist2 has no OCR field. Text of `image/*` documents is imported as
  `ocr` (an image has no other source of text), the rest as `text`. A scanned PDF
  is indistinguishable from a native one: reported as `text`.
- **Archive members.** `a.zip#/member` records are skipped and counted
  (`archive_member`): they have no path of their own. In the search index they are
  recognised by a segment `.ext#` (a directory named `C#` is not one); in the scan
  index by `parent IS NOT NULL`.
- **Version.** Recorded from `descriptor`; a search index records none.
- **Elasticsearch snapshots** are out of scope: the dump format is SQLite.

### D109. sist2 CI fixture: the official image on the Cafi fixtures, committed small and regenerated in CI

- **Choice.** `scripts/gen-sist2-fixture.sh` (Docker) writes `scan.sist2` and
  `search.sist2` (sist2 4.2.3, `--checksums --content-size 32768`) from
  `cafi-fixtures --seed 42` into `internal/importer/sist2/testdata/` (~0.5 MB,
  committed). CI job `sist2-fixtures` regenerates them and runs the tests with
  `CAFI_SIST2_FIXTURE_DIR`; a sist2 or fixture change that breaks the contract
  fails there. Layout of 4.0-era dumps (text in the search index) is covered by a
  database created in the test from the DDL of that layout.
- **Not committed:** thumbnails (`--thumbnail-count 0`) and OCR (the test pictures
  hold no text).

### D110. Immich: read-only, versioned, explicit failure on another schema

- **Target.** v3.4.2, last migration `1792568637987-AddAssetOwnerIdUpdateIdIndex`.
  The newer v4 line adds migrations (e.g. a CLIP-model one): refused until checked.
- **Safety.** DSN from `$IMMICH_DB_DSN` only; `default_transaction_read_only=on` on
  the connection; every query in a `READ ONLY` transaction; the API is only asked
  `GET /api/server/version` (`--api-url`).
- **Schema check.** Required columns and types of five tables, then the last
  migration; mismatch = explicit error naming both versions;
  `--allow-other-schema` relaxes the migration check only (columns are always checked).
- **What is imported.** `originalPath`, size (`asset_exif.fileSizeInByte`), mtime
  (`fileModifiedAt`), checksum (algorithm kept: `immich:sha1-path` marks a hash of
  the path), `duplicateId`, visible OCR lines (reading order), EXIF row (GPS
  included, never logged) with type, width, height and duration, CLIP embedding.
  Trashed assets are skipped and counted. Assets without a size cannot be verified
  (`stale/unknown_size`).
- **Fixture.** `scripts/gen-immich-schema.sh` runs Immich's server image on an empty
  database and extracts the schema of the tables read: built from Immich's
  migrations, never from a real database.

### D111. CLIP embeddings: own table, `halfvec(512)`, model recorded

- **Choice.** `immich_clip_embeddings(imported_file_id, model, embedding public.halfvec(512))`.
  The model name is read from Immich's configuration (`system-config`), else its
  default `ViT-B-32__openai` for 3.4, or `--clip-model`.
- **Why.** The dimension and the model differ from Cafi's text embeddings (spec 06);
  halfvec halves the storage (≈ 120 k vectors on the real library). The vector
  extension is created in `public` by the migration under an advisory lock (two
  concurrent `CREATE EXTENSION IF NOT EXISTS` collide) and referenced qualified.
  No ANN index yet: nothing queries it.

### D112. An import is one transaction and replaces the previous one

- **Choice.** Records are staged with `COPY`, matched with one `UPDATE`, details
  attached in pages of 500 matched files, the previous import of the same
  (kind, source, label) deleted at the end, all in one transaction: a failure
  leaves the previous import intact; two labels coexist.
- **Not incremental.** Re-importing re-reads the origin. Acceptable: the origin is
  static (a dump, an Immich database), and a re-run is what turns "not scanned
  yet" orphans into matches once the scan is complete.

### D120. The indexer reads the importers' tables (glue of C3 and C4)

C4 defined `indexer.ImportedContent` and shipped `NoImported`; C3 filled
`imported_texts` without a reader. `indexer.DBImported` joins them: a blob has
imported content when a `matched` imported file (any import) points at it with a
non-empty text of the requested kind. `stale` and `orphan` records are ignored:
they do not describe the current bytes, so a file that changed after the import
is OCR'd like any other. `cafi-server serve` and `index run` use it, so `ocrmypdf`
and `tesseract` (`skip_if_imported`) do not run on files an import already covers.
(Written D67 on the integration branch; carried here, the later of the two sides
to land in the stack, and numbered after the rest.)

## C5 — pHash and duplicates (2026-12-16)

(Written as D60–D66 on its own branch; renumbered D113–D119 when the stack was linearised after C9 and C3.)

### D113. One pHash implementation, in `internal/phash`, no dependency

- **Context.** The fixtures test carried a test-local 64-bit DCT hash used to check the
  oracle. The server now needs the same thing; `goimagehash` was the candidate library.
- **Choice.** Promote the test's algorithm (32×32 luma by area averaging, 8×8 DCT block
  thresholded at the median of the AC terms) to `internal/phash`; the fixtures test calls
  it, so there is exactly one implementation. JPEG is read through its Y plane (the luma,
  no colour conversion); alpha is composited over white; decoding is bounded (150 MP,
  256 MiB). WebP via `golang.org/x/image` v0.45.0 (the last release that needs only Go 1.25).
- **Equivalence.** Not bit-compatible with `goimagehash` (different resize and transform
  sizes, as far as its documentation states): hashes are only compared with each other,
  never with an external hash, so nothing needs to match. Verified instead on what matters:
  the fixtures' oracle (variants ≤ 2 bits apart, unrelated pictures ≥ 20) holds with the
  promoted implementation, and `internal/phash` tests resize, recompression, format
  changes and alpha.

### D114. Near-duplicate search by multi-index hashing; BK-tree rejected on measurement

- **Choice.** Four 16-bit bands, probe the band values within ⌊t/4⌋ bits of the query's,
  verify on 64 bits (exact, no false negatives; tested against brute force for t = 0…15,
  edge band values included). The plain "equal in one of 4 bands" pigeonhole only covers
  t ≤ 3; probing neighbouring band values extends it to t ≤ 15 at 17 or 137 probes per band.
- **Why.** At 1,000,000 hashes and t = 6: 19–30 µs per query against 5.8–8.4 ms for a
  BK-tree (~300× faster, 1,000× fewer nodes touched), and 2.6 s to cluster the whole set;
  the BK-tree degrades quickly with t because Hamming distances of random hashes
  concentrate around 32. Table in spec 08 §3. The BK-tree lives only in the benchmark file.
- **Also stored in SQL.** The same four bands are generated, indexed columns of
  `blob_phash`, so "neighbours of this blob" is an indexed query for the API.

### D115. Clusters: three kinds computed independently; single linkage with the diameter recorded

- **Choice.** `exact` (blob with several live paths, empty files excluded; members are
  paths), `near` (blobs, pHash within the threshold, default 6 bits), `visual` (Immich
  duplicate groups of matched assets, spec 07). A build replaces the previous one in a
  transaction. Single linkage can chain; each near cluster stores its largest pairwise
  distance and the build counts the chained ones (0 on the fixtures), rather than
  splitting clusters on a guess. Flat images (no contrast) are hashed but never grouped.
- **Why 6 bits.** Fixture variants are ≤ 2 bits apart and different pictures ≥ 20; 6
  leaves a margin on both sides, and is the oracle's own bound.

### D116. Likely original: documented weighted score, not a verdict

- **Choice.** Resolution 0.5, size 0.2 (relative to the same MIME type only), EXIF
  fields 0.2, path age 0.1; ties by older path, larger file, lower id. Exact clusters:
  oldest mtime, then shallowest path, shortest name, lexicographic. Spec 08 §5.
- **Why same-MIME size.** On the fixtures a PNG re-encode of a JPEG is always the
  largest file: comparing bytes across formats made it win. Resolution is the signal that
  cannot be recovered, so it weighs most; age weighs least (copies reset mtimes).
- **Acceptance.** On the fixtures the picked original of every near cluster has the
  largest pixel count of its cluster.

### D117. Pixels come through a `Provider` interface; Immich previews through the API

- **Choice.** `duplicates.Provider.Open(blob)`: `LocalFiles` (files the server can read,
  verified against the blob's BLAKE3; a changed file is never hashed as the old blob),
  `ImmichPreviews` (`GET /api/assets/{id}/thumbnail?size=preview`, `x-api-key`, needs only
  `asset.view`; never the original), `Chain`. The remote pull of phase 3 will be one more
  implementation (C4 is not available yet); the client probe is later and needs a protocol
  field (the `origin` column already accepts it).
- **Logging.** No path, asset id or content is logged or put in an error: failures are
  classes (`undecodable`, `too_large`), reports are counts. A blob nobody can serve is
  retried by the next run; undecodable ones are remembered (`blob_phash_errors`).
- **Photos.** Hashed on the preview (plan §4). Dimensions for scoring come from the Immich
  asset when imported (the preview is smaller), else from the hashed image.

### D118. API as a mountable package; UI deferred to the rebase

- **Context.** The HTTP server and the web UI are on C1/C2's branches, not on this stack.
- **Choice.** `internal/duplicates/api` implements the four endpoints with the wire
  conventions of `docs/api.md` (error envelope, unknown parameters rejected, limits) and
  no dependency on `internal/httpapi`: `Routes()` gives `{pattern, handler(w, r, userID)}`;
  `Handler()` wires a user resolver for the tests. After the rebase, registration is three
  lines in `Server.routes()` plus the capability and the OpenAPI entries (spec 08 §6). The
  UI view is specified (spec 08 §6) and left to `web/` after the rebase.
- **Why not copy the server.** Duplicating C1's router and auth here would conflict at
  the rebase and test a copy of the real thing. All queries are scoped to the user's
  sources (tested: a second user sees only its own paths and no other cluster).

**Mounted.** After the stack was linearised the package is mounted in
`internal/httpapi` (`duplicateRoutes`): the HTTP server's authentication (web
token), rate limit and error logging apply, the handlers and the user scoping are
the package's, the capability `duplicates` is advertised, and `api/openapi.yaml`
describes the four routes (the conformance test checks the responses against it).
The web UI for duplicates is D129.

### D119. Migration `00030`

`blob_phash` (hash as the same 64 bits in a signed bigint, flat flag, origin, band
columns), `blob_phash_errors`, `duplicate_builds` / `_clusters` / `_members`. Down drops
them. Numbered after C3's `00020`; renumbering expected at the rebase.

## C10 — I8 harness (PDF extraction for classification), generic part

### D121. Aggregates only, by construction

The report type holds counts, rates and durations; there is no field in which a
path, a name, a hash or a text could go, and tool errors are reduced to a kind
(`timeout`, `tool_error`, `output_limit`, `other`) because a tool's stderr can quote
the document. A test searches the text and JSON output for every file name, folder
name, hash and expected word of the fixtures. The rationale is plan I8: whoever
reads the results must not see the archive.

### D122. Methods are configuration; Docling is optional and reported, not assumed

`[pdf_eval]` lists methods: an argv run through the processors' sandbox runner
(the same limits as indexing), or an HTTP service (multipart `files` + `to_formats=md`
to a configurable path, text read at a configurable JSON path). A tool that is not
installed, a service that does not answer its health check, or a method with
neither command nor url is **skipped** with its reason and left out of the
agreement table. The default Docling shape is docling-serve's as I know it
(`/v1/convert/file`, `document.md_content`); it was **not** run against a real
Docling here (none was available), only against a fake of that shape, which is why
every part of it is a setting.

### D123. What is classified, and what "kind" is for a file

The file classifier of C7 is reused (`classify.Service.JudgeDocument`, the `files`
prompt asked for one document in the context of its folder, nothing recorded), with
the extract clipped to what classification really sends. A file decision has no
project/block/mixed kind, so "kind" agreement is on the **outcome**: a verdict the
model stands behind, an unsure one (under 0.5) or none. Theme agreement folds case,
accents and plurals and honours the taxonomy's categories. `--blind-names` hides
the file name, because names carry the topic and then hide what the extract adds.
Empty extracts (scans: none of these methods OCR) classify on the name alone and are
counted, not hidden.

### D124. Sampling

`ORDER BY md5(seed || blake3)`: the same seed on the same data draws the same PDFs
independently of insertion order, and a larger sample contains a smaller one (no
shuffling per call). Only PDFs reachable through a local source are sampled; those
that live only on remote sources are counted and reported as unreadable here. A
file that moved or changed since it was indexed is *unavailable* (hash checked, as
the indexer does through the newly exported `indexer.AcquireLocal`), never a
failure of a method.

### D125. Verified, and what is not

CI: fixtures + fake model, the real command and HTTP extractors against fakes.
Run once with the real tools (poppler, pdf2md from the toolchain image) and the real
model on the fixtures: both methods extract 12/12, 5 of the 12 are scans (empty
for text methods), the decisions agree 100 % on those fixtures (a synthetic tree
whose PDFs say little: it proves the harness, not the question). Not measured: the
answer to I8 itself (needs real PDFs and Docling), Docling's real API.

### D126. `pdfeval --root CODE=DIR`: a remote source read from a mounted directory

Asked by the instance worker: the harness sampled only local sources, but the
instance's PDFs live on a remote one. `--root CODE=DIR` (repeatable) is the same flag
as `duplicates phash --root`: it says where a source's files are on this machine. A
source with a root is readable like a local one (it enters the sample and the
population); the rest is still counted as "only on remote sources". Two choices:
the check is **always the BLAKE3** of the file, by asking the indexer's guard-railed
`AcquireLocal` with a size and mtime that never match (a mount shows other mtimes, a
copy can be corrupt, and the sample must never classify content under the wrong
blob), and a file that fails it, is missing or lies outside the root is
*unavailable*, never a failure of a method. The root is a command-line matter, not
configuration: where a mount lives is a fact of one machine and one session.

### D127. `scan --only`: a scan can be scoped, and deletions are then decided inside the scope only

- **Context.** On the instance, staged first scans were done by prefixing the ignore
  file with `/*` and `!/Dir` rules. Re-running a narrower stage made the client send
  DELETED for 84k files outside the stage: an ignored path is, by D9/D11's own
  reasoning, a path that is "no longer there", and the server soft-deleted them
  (repaired by hand). There was no way to say "look only here".
- **Choices.**
  - `cafi-client scan --source CODE --only PREFIX[,PREFIX…]` (repeatable): prefixes
    relative to the source root, `/`-separated, whole path elements (`Photos` does not
    cover `Photos2`), no `.`/`..`/empty element. Nested and duplicate prefixes are merged.
    `--only` needs one source: `--source`, or a single configured source; `--source`
    alone scans one source.
  - The walk lists only those sub-trees (the rest is not even stat'ed), and the state
    rows compared with it are only those in scope (`scanner.ScopeState`). Rows outside are
    not read into the comparison, so no deletion, no event and no state change for them:
    by construction, not by filtering afterwards.
  - **Exclusions keep their meaning.** Inside the scope the ignore file applies as ever:
    a path it now excludes is treated as removed, a prefix that is ignored (or below an
    ignored directory) walks to nothing. Documented in the README and the command help.
  - The guards hold, per prefix. A missing root or an unlistable one still fails the scan
    (D9); unreadable directories inside the scope shield what is indexed below them (D11),
    including when the prefix itself is unreadable; and the empty-source guard becomes an
    **empty-prefix guard**: a prefix that walks to no file while files are indexed under it
    (not mounted, not there, ignored as a whole) is refused, the source left untouched, exit
    non-zero, unless `--allow-empty`. A prefix with nothing indexed under it, or that does not
    exist yet, is merely empty. A prefix that goes through a file or a symlink is an error
    (a full walk never follows symlinks, so the scope must not either).
  - `--reset-state` clears the state of the scope only (the whole source for `--source`,
    everything without it, as before).
- **Why a flag and not a better ignore file.** The ignore file says what is *not part of the
  source*; a stage says what is *not looked at this time*. Mixing them is what turned "not
  looked at" into "deleted".

### D128. Interrupting a scan: stop, save, carry on

- **Context.** The client handled no signal outside `--schedule`: `Ctrl-C` killed it with the
  state batch (up to 500 ms or 1000 writes) still in memory, and under `--schedule` the signal
  was swallowed until the running scan ended.
- **Choices.**
  - One context for the command, cancelled by the first SIGINT or SIGTERM (a second one
    quits at once, state or not). The walk and the hashing (between 1 MiB chunks) stop; files
    that were abandoned mid-read are neither emitted nor reported unreadable.
  - The stream is closed without EndOfQueue (the server ends the session on the closed
    stream, and its folders are recomputed as for any session), the ACKs still in flight are
    awaited for up to 5 s so the state rows are marked sent, then the `StateWriter` is flushed.
    The summary is printed, and the command exits with **130** (SIGINT) or **143** (SIGTERM).
    Under `--schedule` the same applies to a scan in progress and ends the loop without a
    retry; a signal while it waits for the next slot is a normal stop (exit 0).
  - **A deletion's state row is removed only if its DELETED event was sent.** Interrupted or
    failed sends keep the row, so the next scan finds the deletion again (before, a failed
    send dropped the row and the server never heard of it). The "Deleted" count is what was
    sent.
  - Found on the way: `runScan` shadowed its context with the gRPC stream's, which would
    have defeated the cancellation; the stream keeps its own context so that it can still
    deliver the last ACKs.
- **Verified.** A test cancels a 3000-file scan halfway while the server stops reading (so the
  client cannot have finished): the scan returns the interruption, no deletion was sent,
  every event sent has its state row, marked sent if acknowledged, the deleted files keep
  their rows, and the next scan sends exactly the rest.

### D129. The duplicates view: read-only, no thumbnails

- **Context.** The plan (C5) asks for a read-only duplicates UI ("consultation seulement"); D65 and
  spec 08 §6 deferred it until the stack was linear.
- **Choices.**
  - A `Duplicates` view in `web/` (nav entry when the `duplicates` capability is advertised), built
    on the four existing routes through the generated client, with **no API change**. List: tabs per
    kind with clusters and recoverable size from `GET /duplicates`; filters = kind, source; sort =
    recoverable space (default) or members, as the API documents (server-side, so it holds for any
    number of clusters); 50 per page; "Open" keeps the filters, so "← All clusters" returns to the
    same page. The state is in the URL hash like the other views.
  - Cluster page: members side by side, likely original first with its badge (a guess, said so in
    the tooltip), size, resolution, **EXIF field count** (`details.exif_fields`, recorded for near and
    visual clusters; "–" for exact ones), every path linked to its folder in the tree, and for near and
    visual members the score with its four components and their weights (50/20/20/10, spec 08 §5;
    a test pins the weights to the spec). An exact cluster has one member per path and no score.
  - **No thumbnails.** The API serves no image content: no blob, preview or thumbnail route exists
    (`api/openapi.yaml`), and serving originals to a browser is not a decision to take inside a
    read-only view (access control per blob, size, formats, Immich previews that are the server's
    to proxy, not the page's). The view says so rather than guessing at URLs. A later milestone that adds
    a safe preview route can add the `<img>`; nothing else in the view depends on it.
  - No action: nothing moves, deletes or marks a cluster (spec 08 §8).
- **Verified.** `svelte-check`, vitest (helpers), build; and a headless Chromium on the built bundle
  against the real server image with the fixtures after `duplicates phash` and `duplicates build`
  (9 exact, 4 near clusters): list, tabs, sort, a 4-image near cluster, an exact cluster, back link,
  404 for an unknown cluster, empty visual tab, no console error from the view.

### D130. Dependency directories: a declarative list, with conditions for the ambiguous names

- **Context.** Real aggregates of the instance after stage 2: 804 project roots, 612 (76 %)
  under a `vendor/` (569 PHP `composer.json`, 42 Node), plus 2,226 PHP subprojects, and 33 % of
  the indexed files under `vendor/`. Their trees have no marker above (0 PHP roots with a
  project parent): detection read every Composer package as a project, extraction and the model
  worked on other people's code. `node_modules` and the virtualenvs were already `skip_dirs`.
- **Choices.**
  - `dependency_dirs` in `markers.yaml` (and in `CAFI_MARKERS_FILE`, added to or replaced by
    name; `disable_dependency_dirs` removes by name; the table's fingerprint covers it). An entry
    is a bare name or `{name, type, next_to, contains_projects}`; unknown fields are refused.
    `node_modules`, `.venv` and `venv` moved from `skip_dirs` to it: a `node_modules/` with no
    manifest above is a project's tell, which a skipped directory could not say.
  - Defaults, each justified in `default.yaml` and `docs/projects.md`: unconditional for the
    tool-generated names (`node_modules`, `bower_components`, `jspm_packages`, `Carthage`,
    `site-packages`, `dist-packages`, `.venv`, `venv`); **conditional** for the names people also
    give their own folders. A condition is `next_to` (the parent is a project of these types) or
    `contains_projects` (a strong marker below); any one suffices. `vendor`: next to php/go/ruby/rust
    or with a project below (also a folder of supplier invoices); `Pods`, `third_party`, `_deps`: a
    project below (their own manifests are there); `deps`: next to elixir/erlang only (otherwise
    "deps" is a folder of expenses); `packages`: next to a dotnet project only, because a
    JavaScript monorepo's `packages/` holds its own projects (the fixtures have one). Names left
    out as too generic: `lib`, `libs`, `external`, `modules`, `build`, `dist`, `env`.
- **Why conditions and not a bigger list.** A wrong yes costs a thematic folder its verdict and its
  index; a wrong no costs what was already the case. The fixtures carry thematic folders named
  `packages`, `deps` and `Vendor`, and the test fails if one is taken for a dependency directory.

### D131. What a dependency directory does to the detection

- **Choices.**
  - A marker at or below one never makes a root nor a subproject, and the weak-marker rule
    (no weak root over a strong project below) no longer counts the strong markers inside it.
    Their `folders.markers` are not recorded: the tree stops showing marker badges at its door.
  - The directory is `inside` the project that encloses it. With none, **the parent folder becomes a
    low-confidence candidate**, `needs_review`, `review_reason` `dependency dir without manifest`,
    marker `vendor/`, type = the most frequent project type among the packages below, else the
    directory's hint, else `unknown`. Not when a strong project lies elsewhere below that parent
    (it is the real project, the vendor tree is then a dependency of it without a role), and not at
    the source root (never a project). A weak candidate already on the parent (a `Makefile`) is kept
    as it was.
  - Stored with migration **00010**: `folders.dependency_dir` (the outermost directory's name, on it and
    everything below) and `folders.project_review_reason`. Exposed as `dependency_dir` on every folder
    and `review_reason` on `project` (OpenAPI regenerated, the web shows a "dependency" badge and the
    reason).
- **Not done.** Dependency directories nested in a project but not recognised (a `vendor/` with
  neither a Composer package below nor a `php` manifest next to it) stay inside the project as before:
  its content is skipped as project content and no marker below exists to mislead.

### D132. Content, model and summaries

- **Choices.**
  - Extraction: the content policy `skip_projects` (default true) also skips the files whose folder is
    in a dependency directory, project or not (a `vendor/` at the source root has no project around).
  - Classification: dependency folders are not queued (enqueue, rescan, review lists, the review
    progress), and a queue entry left over is skipped with a reason. A folder's summary does not list
    their files: it **names and counts** them (`dependency_dirs`: name, number of directories, number of
    files), takes their files out of `files_total`, the size and the top types, and flags the sub-folder
    entry `dependency_dir`. The project evidence carries the review reason.
  - **The prompt and `summary_version` are not changed**: the new keys are omitted when empty, so every
    folder without a dependency directory renders the same summary, hashes the same and is not asked
    again. A new prompt version would have sent every folder of the instance back to the model.
  - `ThemeUses` and the child decisions of a summary ignore folders that are no longer worth a verdict:
    after the upgrade, the 612 stale "project" verdicts on vendor packages stay in the history but
    do not weigh on the theme counts.

### D133. The upgrade corrects the verdicts without a rescan of the client

- **Context.** C2 already recomputes the folders of every source at startup when the marker table's
  fingerprint changed. That was not enough: C9's rescan looks at the files directly in a folder, so
  a folder whose project detection changed (the one above a vendor tree, a former root now inside a
  dependency directory) had nothing to queue it, and kept its old verdict and old summary.
- **Choice.** `RebuildFolders` compares each folder's project detection (role, type, confidence,
  markers, review flag and reason, dependency directory) with the previous row and marks the
  classification snapshot of those that differ (`DetectionChanged`). The rescan that follows every
  rebuild sees them as changed and queues them with their ancestors; the model is still not asked
  again for a summary it has answered. No new scan of the client is involved.
- **Verified** by a test: classify under the old table (vendor packages are projects), switch to the
  default table, `RebuildFolders` + rescan: the folder above the vendor tree and its ancestors are
  queued (and nothing else), it gets its verdict, the packages' decisions stay on record and no longer
  count. And before/after on the fixtures (`TestDependencyDirsOnTheFixtures`): 29 roots / 11 subprojects
  before (2 and 6 of them wrong, the orphan's candidate missed); 28 / 5 after, all in the manifest.

## Next phase: tidy, triage, identity, search (specs 09–11)

Product direction decided by Vincent: **users** are a household first (two people), a company later; the
**priority** is tidying (triage, deduplication, a proposed tidy plan), then search; Cafi **never moves or deletes
files by itself**: it proposes, people validate, execution is a later, separately approved step. These entries
record the design of the three specs; nothing is implemented by them.

### D134. The tidy plan is data: operations, states, invariants

- **Choices.** A plan is a set of **operations** proposed by a deterministic function of the index, the verdicts
  (kind/theme/confidence, projects, taxonomy, duplicate clusters) and a declarative **layout** (`config/tidy.yaml`:
  rules mapping a verdict to a target template, conservative: a tidy tree gives an empty plan). Kinds: `move_folder`
  (a folder moves whole), `move_file` (v2), `merge_folders`, `archive_project`, `delete_copy` (a move to a quarantine,
  never a deletion; the likely original or a chosen member stays), `copy_to_paperless` (a copy; execution v2).
  States: `proposed`, `accepted`, `edited` (target changed by a person), `rejected`, `applied`, `failed`, `undone`;
  *stale* is a flag, not a state, so a person's acceptance survives until the index disagrees.
- **Invariants** (each with a test): the server never writes under a source; nothing is deleted; `Photos/` and every
  Immich-managed subtree is never source nor target of an operation; a project is never split and nothing moves *into*
  a project (dependency directories travel inside their project); a human decision is never overridden by the proposer;
  below `min_confidence` or with a pending theme nothing is proposed (the node is a triage card).
- **Conflicts** are coded facts on an operation (name/case/NFC collisions, two operations to one target, target inside source
  or in a project, protected paths, path length, disputed decision, last live copy…), blocking or warning, each with its
  ways out. Only validated taxonomy categories name folders: consolidating themes is what unlocks proposals.
- **Why.** A reviewable plan needs identity (an operation keyed by kind and source path survives regeneration with
  its state), blocks (moving folders whole keeps the review at the scale of decisions, not of files) and a place for the
  user to say no that is remembered. Files moved singly out of mixed folders are v2.

### D135. Review per subtree; approval makes an immutable, signed revision; staleness follows the index

- **Choices.** Review is by **subtree** with bulk actions over a filter, each bulk a batch that can be undone. Each operation
  stores its **basis** (folder signature, counts, decision id, layout and taxonomy fingerprints); a rescan, a new decision, a
  changed marker table (D133), layout or taxonomy marks the dependent operations stale; stale operations cannot be approved;
  *refresh* revalidates unchanged ones silently and returns the others to `proposed`. Rejections stay rejected for the same
  basis. **Approval** is per scope and per revision (permission `approve`, never implied): it freezes the exact operations in an
  immutable `tidy_revisions` row with a hash (and, v2, an Ed25519 signature). v1 stops at the approved revision and its
  Markdown/JSON dry-run rendering.
- **Why.** The index moves under a plan (C9 rescans every night); without a basis and staleness, an accepted operation is a
  statement about a tree that no longer exists.

### D136. Execution is a separate v2 module run by the client, with journal, undo and quarantine

- **Choices.** `cafi-client tidy plan|apply|undo|quarantine`: dry-run by default and on its own; `apply --execute` needs the
  server's signature on the revision (pinned public key), `--revision <sha256>` typed by a person, an interactive count
  confirmation, and a recent dry-run on this machine. Per operation, journaled first (`intent`, then `done`, fsynced): verify
  BLAKE3 or the folder signature, refuse an existing target, rename on one filesystem or copy-verify-rename across, move
  originals to a **same-volume quarantine** (`.cafi-quarantine/<plan>-r<rev>/…`, excluded from scans), verify after.
  Stop on first failure, resumable, **undo** reverses the journal in reverse order (also as a readable `undo.sh`).
  The only deletion in the system is `tidy quarantine purge --older-than`, explicit. After execution the client posts results
  and the server re-keys what moved (decisions carried over, no reclassification, no re-extraction). The reconciling scan
  never uses `--allow-empty` implicitly (D127).
- **Why the client.** It has the files, already hashes with BLAKE3, and keeping writes out of the server keeps "the server
  never modifies a file" true by construction.

### D137. Triage is a queue ordered by impact, keyboard-first, with batches

- **Choices.** The queue orders eligible, not-covered folders by `bytes × uncertainty` (uncertainty = 1 − confidence, raised for
  needs-review and disagreement; dependency-directory bytes excluded; a folder under a human-decided block or project is
  covered and not asked). A card carries the evidence to decide in place (verdict and reasons, MIME bars, samples, previews,
  siblings, proposed destination). One key per action (`a` accept, `c` correct, `A` apply to similar siblings, `z` undo…); the
  *similar siblings* are computed server-side and shown for trimming before a bulk. Decisions are attributed, grouped in
  **batches** and undoable. Dedup (`K` keep the likely original), project catalogue (active/archived/abandoned), admin
  documents → Paperless (copy) and the plan review use the same card/keyboard language and feed the tidy plan.
- **Measured**: decisions/minute, coverage of bytes by a human or confident verdict, volume freed (planned/approved/applied);
  the first target numbers are hypotheses to be replaced by real ones.

### D138. A safe preview route (supersedes the "no thumbnails" of D129)

- **Choices.** `GET /api/v1/blobs/{blake3}/preview?kind=thumb|page|poster|preview`: generated server-side **in the C4 processor
  sandbox** from bytes verified against the BLAKE3 (PDF first page, video poster, non-`Photos/` image thumbnails; EXIF and GPS
  stripped; allow-listed formats; never SVG/HTML), with size, pixel, CPU and concurrency bounds, a content-addressed cache,
  forced content type and `nosniff`. **Per-blob ACL**: a `content` grant on a live path of the blob. Photos are **proxied from
  Immich**, never read from the NAS. Browsers get **short-lived signed URLs** bound to the user (no token in a query string);
  there is **no route that returns original bytes**. Nothing about content, names or paths is logged.
- **Why.** Triage and dedup cards are much faster to decide with something to look at; the bounds are what makes serving
  derived images from untrusted files acceptable.

### D139. OIDC is the identity mechanism; Authentik is the reference; Tailscale headers are dropped

- **Choices.** People authenticate through a **standard OIDC provider**, configured by issuer discovery (client id/secret,
  scopes, claims mapping for username/email/groups); **Authentik** (Vincent's homelab) is the reference and the one tested,
  without vendor-specific code. Identity is `(issuer, sub)`, never the e-mail; users are provisioned just in time or
  pre-provisioned; an existing local user (Vincent's) is **adopted** by an explicit link. Cafi stores no passwords. The server
  boots with the IdP down (web tokens remain: break-glass). **Tailscale identity headers are dropped**, not kept as a second
  mechanism: a header trusted from a proxy is weaker, has no company equivalent and would need its own tests; Tailscale remains
  usable as a *network* layer in front of an OIDC login. No "no-IdP" mode in v1 beyond the break-glass token.
- **Why.** One mechanism that works for the household and the company and that the user already runs.

### D140. Browser sessions are server-side (BFF), cookie only, same origin

- **Choices.** The Cafi server is the confidential OAuth client: code flow with **PKCE** (S256), state and nonce, strict ID-token
  validation; IdP tokens never reach the browser. The browser holds an opaque `__Host-` session cookie (`HttpOnly`, `Secure`,
  `SameSite=Lax`, rotated at login). **CSRF**: an `X-Cafi-CSRF` header plus an `Origin` check on state-changing requests;
  bearer credentials are exempt. Sessions have an absolute and an idle lifetime and are **revalidated** against the IdP
  (refresh token, encrypted at rest) every 15 minutes so a disabled user or a changed group bites quickly; **RP-initiated logout**
  is supported, back-channel logout is v2. Cookie sessions are same-origin only; cross-origin SPAs keep bearer credentials.
- **Why.** No credential usable outside the page lives in JavaScript reach (the web-token design this replaces for people).

### D141. Non-browser access: device grant, IdP bearer tokens, web tokens for automation, machine tokens unchanged

- **Choices.** CLI: **device authorization grant**, then the IdP access token as a bearer. The API and the MCP endpoint act as an
  **OAuth resource server**: signature through a rotating JWKS cache (unknown `kid` refetches once, rate-limited), exact `iss`,
  `aud` from configuration, `exp`/`nbf` with skew, an algorithm allow-list (never `none`, never `HS*`), required scopes, no token
  passthrough. Cafi **web tokens stay** for automation: bound to a user, revocable, and now **narrowable** (a token can only
  reduce its user's rights). **The gRPC scan clients keep the per-source client token: machines, not users**, with no OIDC,
  no user permissions, events attributed to the source.
- **Why.** Each actor gets the credential that fits it; the validator is one piece of code behind all of them.

### D142. Authorization: permissions, grants on source and subtree, deny holes, a `Scope` in every query

- **Choices.** Permissions `browse`, `content`, `decide`, `plan`, `approve` (never implied), `admin`; roles are presets
  (`viewer`, `reader`, `curator`, `approver`, `admin`). **Grants** are rows on a user or a group, a source and a path prefix
  (whole elements), `allow` or `deny`; deny always wins. A request's grants compile into one `authz.Scope` that every
  data-layer function takes and expresses **in SQL** (no fetch-then-filter, a forgotten check does not compile). Aggregates
  above a deny hole are adjusted by subtracting the hole's statistics. A single-user deployment behaves exactly as today;
  `sources.user_id` becomes the owner, with an implicit `admin` grant.
- **Why.** "The partner cannot see `Perso/`" is the first household requirement and it must hold for counts, search,
  clusters and previews alike.

### D143. Attribution, conflicts, undo, audit, and the org model

- **Choices.** Human actions record **who** (`decided_by`, batch ids, event authors); the *via* is in the audit log. Two people
  correcting a node: the latest human decision stays effective (`last_writer`, per-source `owner_priority`, `quorum` is v2) and
  the **disagreement is shown** (`decision_conflicts`, a triage card) and **blocks the tidy operations built on it**. Undo is an
  append-only `decision_undos` table that `current_decisions` honours, so history is never rewritten. An append-only `audit_log`
  records auth events, grants, decisions in batches, plan states and approvals, previews and every MCP call (no content, no
  tokens). **Org model**: one org per deployment in v1 with `org_id` already on the tables and in `Scope`; a **company starts as a
  separate deployment** (isolation, per-deployment heavy work); multi-org in one deployment with row-level security is v2.

### D144. MCP: a resource server with three scopes, allow-lists and bounds

- **Choices.** OAuth 2.1 as in the MCP authorization spec (protected-resource metadata, PKCE, resource indicators, audience =
  the MCP resource URI) with the IdP as authorization server; a local stdio wrapper uses a web token. Scopes `metadata`
  (aggregates, no names), `paths` (names and paths), `content` (bounded excerpts), each **intersected with the user's grants**;
  file names are their own step because they are sensitive. **No tool returns original bytes**; v1 has no write tool (v2: `propose`
  creates `proposed` operations only). Default deny: a new MCP client has no subtree until set. Result, excerpt and
  character-budget bounds, rate limits, configurable redaction, excerpts marked `untrusted`, static tool descriptions, and an
  audit row per call.
- **Why.** The caller is a model: the output goes to a context that may follow instructions found in the archive.

### D145. Search stays in ParadeDB; an external engine only if a measured criterion fails

- **Choices.** No Typesense, Meilisearch or Elasticsearch. File names, paths and content chunks use `pg_search` BM25 (with its fuzzy
  matching), meaning by `pgvector`, fused in SQL, **in the same transaction as the index**, with the ACL filters (D142) in the same
  statement: no synchronisation or reindex pipeline, no second copy of the corpus, no second ACL implementation. **Milestone P2
  includes a benchmark** at the real scale (~1.5 M documents, ~5 G characters, the Sist2 corpus) with stated thresholds
  (content query p95 ≤ 300 ms with ACL, facets p95 ≤ 500 ms and exact, hybrid p95 ≤ 600 ms, typo and known-item recovery rates,
  nDCG@10 ≥ 0.80, zero ACL leaks, ≤ 10 s freshness, bounded RAM and disk: `docs/architecture.md` §7). A failure is first tuned; only a
  failure that survives tuning opens an evaluation of an external engine behind the same `Search` interface, recorded with the
  numbers.
- **Why.** The failure modes of a synchronised second store (stale results, results the ACL should hide) are exactly the ones
  that matter in a multi-user archive; a measurement should decide, not a preference.

### D146. Roadmap and what is not planned

- **Choices.** P1 tidy (plan, triage, previews, identity/household), P2 search (unified UI, read-only MCP, a KRunner runner with a
  path mapping), P3 a **new standalone front-end repository** (React Aria Components + Tailwind, built in CI and **served by the
  deployment itself, not by Cloudflare or another third-party edge**: the bundle handles the session and sees the archive; the
  supply-chain and account-compromise risk is disproportionate) and an **email/mbox processor**. **Not planned**: Nextcloud-like
  sharing and synchronisation, Immich-like photo features (`Photos/` stays Immich's), any server-side file execution.

## Identity implementation (I1)

### D147. OIDC login is a server-side session; the protocol work is go-oidc and x/oauth2

- **Choices.** The server runs the authorization-code flow with PKCE (S256), `state` and `nonce`; the browser keeps only an
  opaque `HttpOnly` cookie (`__Host-cafi_session`, `Secure`, `SameSite=Lax`, no `Domain`; `cafi_session` without `Secure` when the
  public URL is http, for a development machine). The session row holds the **hash** of the cookie value and the refresh and ID
  tokens **encrypted** (AES-256-GCM, `CAFI_SESSION_KEY`). Lifetimes: absolute 168 h, idle 24 h, revalidation every 15 min by
  refreshing the token and re-checking `login_groups` (`invalid_grant` or a disabled user ends the session, an unreachable
  provider does not). The CSRF token is an HMAC of the cookie value (nothing stored) sent as `X-Cafi-CSRF`, plus an `Origin` equal
  to the public URL, on every non-GET request that relies on the cookie; bearer credentials are exempt. Logout is RP-initiated
  (`id_token_hint`, `post_logout_redirect_uri`, `state`). **Discovery, the JWKS key set and the JWS verification are
  `github.com/coreos/go-oidc/v3`** (verifiers restricted to RS256, PS256, ES256 and EdDSA; `none` and HS* are refused by the
  parser), **the code flow, PKCE, refresh and token requests are `golang.org/x/oauth2`**; ours are the configuration, the
  claims-to-user mapping, sessions, cookies and CSRF, the extra checks the libraries leave (authorized party, `iat`, `exp`/`nbf`
  with `clock_skew`, the accepted audiences and scopes of access tokens, nonce, `at_hash`) and the failure classes for the logs.
  The server starts with the provider down and discovers it lazily (5 s retry). Versions are the newest that build with the
  repository's Go (`oauth2` v0.36, `go-oidc` v3.17).
- **Key rotation behaviour (go-oidc's, not reimplemented).** `RemoteKeySet` caches keys until a signature fails to verify with
  them, then refetches the JWKS (concurrent fetches are shared; no lock is held during the HTTP call). So a rotation is followed
  on the first token of the new key; a key withdrawn at the provider keeps verifying until the next refetch; and a token with an
  unknown `kid` costs one JWKS request each. The last point is the cost of not owning the cache: unauthenticated traffic to the API
  should be rate-limited at the reverse proxy (documented in `docs/identity.md`).
- **Why.** The archive's browser must hold no token a script can read; JWS/JWK handling is security-critical code that is better
  maintained and audited by many users than by this project; what is left to us is policy, which the fake provider's forged tokens
  test.
- **Rejected.** A token in `localStorage` (readable by any script of the page); a stateless signed cookie (no revocation); a
  hand-written JWT/JWKS implementation (written first, replaced on review: more code to audit forever for no gain).
- **Later.** The device authorization grant of the CLI (I4) uses `oauth2.Config.DeviceAuth` / `DeviceAccessToken`.

### D148. Mapping a login to a user, and adopting the existing one

- **Choices.** A login resolves, in order: a known `(issuer, subject)` identity; a pending adoption link (`cafi-server auth adopt
  --user U --email|--sub`, consumed once; the e-mail counts only if `email_verified` or `trust_email`); the optional bootstrap
  `link_by_email` (verified e-mail, logged); else a new user (`jit`) or a refusal (`pre_provisioned_only`). `login_groups` gates
  every login and every revalidation; a disabled user is refused and loses their sessions. The username is made unique at creation
  and then **frozen**; the display name and e-mail follow the provider. Access tokens presented as bearers need the scope
  `cafi:api` and an accepted audience, and the user they resolve to is re-resolved every 5 minutes.
- **Why.** An e-mail is not an identity unless the provider says it is verified; the owner of the sources must be reachable
  without editing the database; a changing username would rewrite history in logs and URLs.

### D149. Until grants exist, a signed-in user has the rights of a web token

- **Choices.** I1 gives sessions and provider tokens the legacy scope `admin` on the user's own rows (what `webtoken create`
  does today); a user with no source sees nothing. The access rules (`authz.Scope`, grants, deny holes) are the next milestone and
  replace this; single-user deployments without `[auth.oidc]` are unchanged.
- **Why.** The identity layer can be reviewed and shipped on its own; the rights model touches every data function and deserves
  its own review.

### D150. Open questions of specs 09–11: the defaults are taken, **provisional pending Vincent**

- **Choices** (each can be reversed with a migration of policy, not of data):
  1. The partner **cannot see hidden subtrees at all**, and the totals shown to them are adjusted (no hint that something is hidden).
  2. Tidy plans are **household-owned**, with per-operation attribution (who proposed, who reviewed).
  3. **No auto-accept** in triage: every decision is a user action, however bulk.
  4. Paperless in v1: **send the file and accept a rejected duplicate** (no pre-check, no custom matching).
- **Why.** These are the specs' proposed defaults, the least permissive or the simplest; Vincent has not answered yet, so they are
  recorded as provisional and nothing built so far depends on the other choice.

## Access control implementation (I2)

### D151. A Scope per request, compiled into SQL, enforced by the shape of the code

- **Choices.** `authz.Scope` is compiled for every authenticated request from the sources the user owns (implicit
  administrator), the grants of the user and of their groups, the narrowing of the credential and the `read` cap
  (migration 00061: `groups`, `group_members`, `grants`, `web_tokens.narrow`, `sources.org_id`). It is a value that every
  data-layer function returning rows a user may see takes (`DB.*`, `duplicates.Store.*`), and it is expressed in the
  statement (`Scope.Cond`): a whole source is one `source_id = ANY(...)`, a prefix grant or a hole adds its own clause,
  paths match whole elements, LIKE metacharacters are escaped. No endpoint fetches rows and filters afterwards, so
  pages, totals and facets are those of the visible rows. `TestDataFunctionsTakeAScope` fails the build when a method of
  `DB` neither takes a scope nor is listed with the reason it has none. Semantics: `content` implies `browse`; a deny of
  `browse` denies `content`; nothing implies `approve`; the owner has every permission on their sources; narrowing
  intersects (a prefix under a prefix keeps the longer one); a `read` token never exceeds browse and content; deny beats
  every allow. Handlers check `decide` per folder, `decide` somewhere for the instance-wide taxonomy, `admin` somewhere to
  consolidate it, `content` somewhere for the content and semantic search modes (`auto` falls back to filename).
- **Why.** The failure to avoid is a forgotten check; making it a compile error plus a reflection test is cheaper than
  reviewing every query forever. One SQL fragment keeps the single-user path (one `= ANY`) as fast as before.
- **Single-user parity.** The owner's scope is "all my sources": every existing test passes unchanged, except two
  expectations that had pinned a cross-user leak (D152).

### D152. A hidden subtree is not found, and nothing above it carries its weight

- **Choices.** A path denied to a user is "not found" everywhere. The recursive statistics of the folders above a hole
  are adjusted at query time: counts, sizes, folder count and MIME distribution by subtracting the hole roots' own totals
  (nested holes once, at the outermost); modification range and sub-project count recomputed over what is visible; folder
  and review lists that order by size or count order by the adjusted figure (children of a folder with a hole below are sorted
  after adjustment); the source totals, `stats` and `dashboard` count visible paths and the blobs that have one; a prefix grant
  shows its subtree as the tree (`roots` in the source list, no parent id above it, the server-side path only for an
  administrator); a taxonomy label used only by hidden folders, and a category whose labels all are, are not shown, and cannot be
  addressed by id; duplicate figures (members, reclaimable bytes, the original shown) are those of the visible members, and a
  cluster with fewer than two visible members is not shown at all (it would tell that a copy exists where the user cannot look).
  Two earlier expectations changed: a user used to be told about other users' copies in a cluster's `member_count` and
  `reclaimable_bytes`, and a user holding one copy saw a "cluster" of it.
- **Residuals, recorded.** BM25 scores use corpus-wide statistics (a hidden document changes a visible one's score and so
  possibly the order of near ties); timing is not equalised; the classification pipeline runs as the system on every source,
  and its few-shot examples (`HumanDecisions`, `NearestHumanDecisions`) can come from decisions on other sources, so a theme
  label could surface in the verdict of a visible folder. Restricting examples to the folder's own source or organisation is a
  decision for Vincent (it trades classification quality for isolation); it matters only when several people share an instance.
- **Why.** "The partner cannot see `Perso/`" is the first household requirement; a total, a date or a label that reflects the
  folder is a leak even if no row is.

### D153. Groups follow the provider; grants follow groups

- **Choices.** `[[auth.group_map]]` maps provider groups to Cafi groups (origin `idp`); at every login and revalidation the
  membership in mapped groups is exactly what the claim says, hand-made members and groups are never touched. Grants are
  managed with `cafi-server grant add|list|rm` and `group add|join|leave|list`; `grant list --effective --user U` prints,
  per source, what the user can do and which grant says so. Web tokens can be narrowed (`webtoken create --narrow`); a disabled
  user's tokens stop working within the verifier's cache period. Source codes are unique per owner, not per instance: when two
  visible sources share a code the caller's own is meant (a follow-up could make codes unique per organisation).
- **Why.** The household maps to one provider group; an administrator should never need SQL to answer "why can't I see my folder".

## Attribution, conflicts and audit implementation (I3)

### D154. Who decided, undo without rewriting history, disagreements shown

- **Choices.** `decisions.decided_by` and `batch_id` (migration 00062; existing human decisions go to the source owner); `decision_undos`
  (append-only) and `current_decisions` redefined to ignore undone decisions, so the previous verdict is effective again with
  nothing copied; the effective classification joined onto folders follows the same rule (one definition of "effective" in
  two places, both changed). Undo: author or administrator of the source, while the decision is still the node's effective one,
  never a model's, and a batch is undone node by node leaving alone what was decided since. `decision_conflicts` lists the nodes
  where the latest human decision of each author differs in kind or theme under the theme resolver's folding (`theme_key`:
  case, accents, spacing, a plural *s*); a new decision by either closes it. `sources.decision_policy`: `last_writer` (default) and
  `owner_priority` (the owner or an administrator outranks others until they change it); `quorum` is refused until v2.
  `HasConflict` is there for the tidy planner (spec 09 §5 `decision_conflict`).
- **Why.** The household's two people will disagree about a folder; silently overwriting is wrong and refusing is annoying: show it,
  keep both, let either settle it.

### D155. The audit log

- **Choices.** An append-only table (trigger; deletion only inside the retention command that sets a session flag, which refuses
  under 400 days without `--allow-short` and logs itself). Written by the server and by the operator's commands (`via: cli`), a failure
  to write is logged and never blocks the action. Rows hold identifiers, counts, failure classes and a digest of a search text:
  never content, a query, a theme, a path beyond the prefix concerned, or a token. Read by administrators (rows about sources they
  administer entirely and rows about no source) and by each person for their own. Plan and preview events of spec 11 §6.4 arrive with
  those milestones.
- **Residual.** One `bearer_rejected` row per invalid token: unauthenticated traffic should be rate-limited at the proxy.

## Tidy plans implementation (T1–T4)

### D156. Migration number: 00063, not 00040

- **Choice.** The tidy tables are `00063_tidy_plan.sql`. Spec 09 proposed 00040, but plans belong to an organisation and are
  attributed to users (`orgs`, `users` of 00060), and a migration numbered 00040 would be applied before the tables it references
  exist. The text of the spec is unchanged; the number is a detail of the order in which milestones landed.

### D157. The identity of an operation, and what makes it stale

- **Choices.** An operation is identified by (plan, kind, source, source path) among those that are not rejected
  (`tidy_ops_key` is a partial unique index), so a rejected record and a new proposal for the same folder can both exist: a
  rejection holds for the basis it was made on, and the folder comes back — with a note saying why — only when its basis changes.
  The basis is the folder's signature, file count, size and last modification, the verdict that placed it, whether it is a project
  root, and the fingerprints of the layout and of the validated taxonomy. Staleness is a **flag** (`stale_at`, `stale_reason`)
  beside the state, not a state, so a person's yes is not lost when a file is added: the operation says what changed and `refresh`
  re-bases it (silently when the proposer still wants exactly that, which is the common outcome of editing the layout or
  validating a category that does not concern it).
  `generation` of the plan increases whenever the operations change.
- **The sweep is one SQL statement**, run when a plan is read, after the folders of a source are rebuilt (the count is written to
  `rescan_log.tidy_stale`) and every ten minutes. The effective decision is computed with the same lateral join as the folder
  queries (`folderDecisionLateral`), so "which verdict is current" has one definition.
- **Why.** The cost of a staleness check must not depend on the number of operations, and "the index moved" must never silently
  carry an approval over to something nobody looked at.

### D158. Proposals follow the layout literally, collisions are conflicts

- **Choices.** The default layout is the one of the spec: a thematic block moves to `Documents/{theme}` (the folder takes the name
  of its validated category), so two blocks of one theme share a target. That is a `dst_taken_by_op` conflict, not an automatic
  merge or rename: the layout's `on_collision` is the way out *suggested* in the conflict (`suffix`, `merge`, `ask`) and a person or a bulk
  action applies it. A model verdict is proposed only above `min_confidence`; a human verdict always is, and is never overridden.
  Only the topmost folder of a subtree becomes an operation. A project verdict on a folder that the marker detection does not see as
  a project root is left alone (counted), as is anything in a protected tree: the layout's `protected`, the content policy's
  `skip_paths` and every folder Immich imported from or above.
- **Why.** Surprising automatic merges of someone's folders are exactly what a plan is there to avoid; the person decides, the tool
  shows the options and the consequences.
- **Residual.** `unreadable_below` is part of the vocabulary and produced by nothing (there is no data yet about unreadable files).
  `archive_project` is produced only for a project a person marked archived, and nothing records that yet (the project catalogue,
  spec 10 §C, comes later).

### D159. Revisions: what is hashed, what is shown

- **Choices.** A revision stores its operations as JSON and the SHA-256 of a canonical encoding of (scope, layout, operations in
  execution order); the hash can be recomputed from the stored operations by anyone holding the whole revision (`VerifyRevision`) and the stored form is immutable (a trigger refuses `UPDATE` and `DELETE`).
  The Markdown and JSON renderings are pure functions of the stored revision: byte-identical on every request. Approval takes
  the accepted, current, unblocked operations of a subtree for which the caller holds `approve`, and leaves out — counting them by
  reason — the stale, the blocked, those whose permission is missing, and those depending on an operation that is not in the
  revision (a copy to quarantine whose kept file is moved by another operation). A person who cannot browse every operation sees a
  `partial` revision, whose hash they cannot verify and which they cannot export. Signing (T5) is absent: `signature` is null.
- **Why.** An approval is a promise about exactly what an executor will be allowed to do; it must be reproducible by anyone and
  must not leak what the reader may not see.

### D160. Duplicate decisions create operations the person already chose

- **Choices.** `POST /duplicates/clusters/{id}/decision` with `keep` puts the other paths in a plan as **accepted** `delete_copy`
  operations: choosing which copy to keep *is* the decision, there is nothing to propose. The plan is the one named or the caller's
  "Duplicates" plan, created on demand (a manual plan the proposer never touches). Only paths the caller sees and may plan on become
  operations, protected paths never do, and the kept path is chosen among the visible ones: a hidden copy is neither kept nor
  removed and still counts as a live path. "Never leave no live path" is checked at creation and again in the conflict
  computation (`kept_is_last_live` blocks an operation and with it the approval). A near cluster needs an explicit member to keep
  (different files are not interchangeable); a visual cluster belongs to Immich. The decision is stored by content (`dedup_reviews`,
  key: the blob, or the sha256 of the sorted BLAKE3s) and survives rebuilds.
- **Why.** The failure to avoid at all costs is a cluster left with no copy.

### D161. Plan visibility follows the operation's source (D150 applied)

- **Choices.** There is no "plan permission" that exposes a plan as a whole: an operation exists for a reader if they can browse its
  source folder, may be edited with `plan` on it, approved with `approve` on it. Summaries count only what the reader sees; the
  skip counts and the waiting themes, which describe the whole scope, only go to someone who sees the whole scope. A conflict naming
  another operation or an existing path the reader cannot see omits it. Each `Store` method takes the caller's scope except the
  system sweeps (guarded by a test). This follows the provisional defaults of D150 (household-owned plans, per-operation
  attribution, the partner does not see hidden subtrees).
- **Residual.** Operation targets come from the layout or from what a person typed: a target that names a hidden folder is shown to
  whoever sees the operation.

## Triage queue implementation (V2)

### D162. The queue is ranked in SQL, over what the caller can see

- **Choices.** One query ranks every eligible folder by `bytes × uncertainty` (spec 10 §A.1) and pages with a cursor that names
  the last card (skipped flag, impact, file count, source, path), so a decided card never comes back and nothing shifts. `bytes` is
  the folder's size minus the subtrees that are not in question: dependency directories, subtrees a person already decided as
  a whole (the **topmost** decided folder of each), and the hidden ones, so that a size the caller may not know never moves a
  rank or a total. File counts leave out the same. A parent without a verdict is a card like any other (full uncertainty over
  the bytes below it): the queue is top-down, and deciding it covers the rest. A human decision is never a card unless its folder
  changed a lot since (flag `content_changed`), then at half uncertainty. The "effective decision" join is the one the folder
  queries use (`db.FolderDecisionLateral`), exported rather than copied.
- **Not taken from the spec.** Processors' `skip_paths` and Immich-imported folders are left out; the tidy layout's `protected` is
  not (it concerns moving, not deciding). `who=me|all` is the only ownership notion: a household has no "assignment"; what the
  partner may not see is simply not in her queue.
- **Residual.** Bytes of a dependency directory inside a decided subtree, or a deny inside a dependency directory, can be
  subtracted twice in a corner case (the overlap is handled for decided subtrees, not for those two). The ranking scans the
  excluded set per candidate: fine for a household archive, to revisit if a source reaches hundreds of thousands of folders.

### D163. Decisions in a batch, validated whole

- **Choices.** `POST /triage/decisions` checks every action (visibility, `decide`, what can be accepted, kind and theme) before
  writing the first, then writes one human decision per folder with the author and a batch id, and records the action (accept,
  correct, bulk) for the measures. `accept` of a verdict a person already gave is refused (`nothing_to_validate`) unless the folder
  was flagged. `correct` keeps what it is not given (a theme alone keeps the kind). The kind `unknown` cannot be recorded by a
  person. Bulk application takes only ids the server's similar list shows for that card, recomputed at the time of the request.
  Undo is the I3 batch undo.
- **Similar siblings.** Same verdict, a shared name pattern (case and accents folded, a trailing copy counter removed, numbers as
  `#`, at least three letters left) or an embedding cosine over 0.85 computed on the fly for at most 50 siblings; never when a
  hidden subtree lies below the card (the signature would be built from names the caller may not see), and the same rule
  withholds the alternative themes.

### D164. Metrics: the caller's own counts

- **Choices.** `triage_actions` (one row per decision made through triage) and `triage_skips`. Decisions per minute count minutes
  in which the person did something; coverage counts bytes under a human decision, or a verdict of 0.9 and above with no
  disagreement or review flag, or under a decided block or project. A person sees their own counts; an administrator sees
  everyone's: the "setting" of the spec for the partner is not implemented (provisional, D150).
- **Not implemented.** Previews on a card are references (`blake3`, file name, preview kind); the route that serves them is the
  previews milestone. Targets such as "4 decisions per minute" remain hypotheses to be replaced by measured values.

## Previews implementation (V1)

### D165. Previews: our own pixels, rights checked on every request

- **Choices.** One route, kinds `thumb`, `page`, `poster`, `preview`. Pictures are decoded and **re-encoded as JPEG from the pixels** (Go decoders for
  JPEG, PNG, GIF, WebP, BMP, TIFF; the EXIF orientation is read and applied, nothing else is kept), so EXIF, GPS and profiles
  cannot reach a preview by construction. The type is sniffed from the bytes. PDFs and videos go through `pdftoppm`, `ffprobe` and
  `ffmpeg` with the content processors' runner (`Runner.RunFile`: same sandbox, limits and watchdog); a missing tool is `unsupported`.
  Local files are verified against the BLAKE3 (streaming) before use. The cache is content-addressed with a generator version, bounded
  by least-recent use, with negative entries for failures (an hour); one generation per key at a time (singleflight), two at once,
  a daily budget per person, 120 a minute. Signed links: HMAC over `blake3|kind|user|exp`, key derived from the JWT secret, five
  minutes, **the user and the grants are looked up on every use**, so a disabled user or a removed grant stops a link at once.
  Cards carry the signed URL of up to six files, for people with `content`.
- **Immich.** A blob matched in an Immich import is served from Immich's thumbnail (`thumbnail` or `preview`), re-encoded through the same
  pipeline; a file under a `skip_paths` subtree that is not matched is `unsupported` and the disk is not read.
- **Audit and logs.** Nothing about content, names or paths is logged; a serve is logged at debug level by the first 12 characters of the blob's hash,
  a denial is an audit row (`preview_denied`, same prefix). A serve is not an audit row: a gallery of cards would write thousands a minute.
- **Residual.** (1) The spec's "queued" answer (a pull of a remote file at low priority) is not implemented: a file the server cannot read is
  `not_local`. (2) A link is signed for the user, not for a narrowed web token: a token narrowed to a subtree gets links that the user's whole
  grants would allow, for five minutes. (3) ~~Between the verification of a local file and the moment the tool reads it, the file can change~~ (closed by D203
  in `processing-integrity.md`: the verified private snapshot is what is read). (4) Videos are read by the tool from the
  verified path; hashing a multi-gigabyte file costs a read of it on every cache miss.

### D166. Previews of remote files are made while the bytes are in staging, kept as artifacts

- **Choices.** The real deployment's sources are remote: the server never mounts the NAS and only sees file bytes through the pulls of
  content indexation. So the previews of a pulled blob are made by the extraction worker, as soon as the bytes are claimed from staging and
  before the processors (a failure of a preview never fails the blob), two renditions per type (thumb and preview, page and preview, poster and
  preview), with the same sandbox, limits and generator version as on-demand previews. They go to a separate **artifact store**
  (`<previews dir>/artifacts`), not to the evictable cache: what cannot be remade must not be evicted. It has its own quota (default 5 GiB, `CAFI_PREVIEWS_ARTIFACT_SIZE`);
  when it is full nothing more is made (never an eviction), and a preview is deleted only with the last live path of its blob. The queue gains a
  `preview_only` flag (migration 00065): a blob no processor matches is still pulled when its type is previewable (it used to be skipped), and
  a row for previews only does not run the extraction again. Local sources keep on-demand generation into the cache.
- **On-demand pull: yes.** The shared mechanism made it cheap: a preview missing for a remote file queues a preview-only row (`EnqueuePreview`) and the
  route answers `pending` with `Retry-After`; at startup the same is done for finished remote blobs whose previews are missing (backfill: a deployment
  that turns previews on later gets them at the next sessions). It needs content indexation enabled, since that is what pulls.
- **Not done / residual.** The policy that keeps project internals and Immich subtrees out of content indexation also keeps them out of previews (they are
  not cards anyway); a `pending` request for such a blob stays pending. The 1024 px variant doubles the work per picture: it was kept because a card's full-size view
  needs it and a remote file cannot be remade later. Quota exhaustion is logged per blob, not as a metric.

### D167. Project catalogue: states are statements, archiving is an operation (V4)

- **A state is a statement, not a flag.** `project_states` is append-only (latest wins, who and when kept), keyed by source and path like decisions, so a project
  that moves keeps no state (its new path is a new project; the folder rebuild redetects it). Only roots and subprojects take one.
- **`archived` creates the operation whatever the idleness** (spec: "setting `archived` creates it"); the layout's `archive_after` only drives the `suggest_archive`
  badge. The proposer's own input is the table of archived projects, so a generated or refreshed plan agrees with the catalogue, and nothing is double-counted:
  an open archive operation is found first and returned (`existing`).
- **Which plan.** The person's latest proposer-managed plan whose scope holds the project; else their manual "Archive" plan (created on demand,
  like "Duplicates"). Operations are never put in someone else's plan. The state itself is recorded even when the operation cannot be (`no_plan_permission`, or the
  proposer's reason), so the catalogue stays the person's word and the plan review shows what is missing.
- **Undoing** is saying something else: the open operation (proposed, accepted or edited) is rejected with an event naming the reason; one already in a revision stays
  in it and the plan needs a new approval, like any change after approval. An executed one is not touched (the executor is a later milestone).
- **Not done.** No keyboard front (P3 front); bulk is a loop of `PUT` for now.

### D168. Paperless candidates and decisions (V5) — superseded by D249 (removed)

- **The category flag decides, the file decides the rest.** `theme_categories.paperless` marks a validated category; a candidate is a file of a Paperless-taking type
  in or below a folder whose effective verdict is a thematic block of such a category. The exclusions are the spec's (projects, Photos, duplicates beyond the kept path)
  plus the protected and Immich subtrees (never the source of an operation) and the paths a plan quarantines.
- **One decision per content, not per path.** Candidates are grouped by BLAKE3 and represented by the oldest, shallowest path, so "duplicates sent = 0" holds by
  construction; the decision (`paperless_decisions`, append-only, latest wins) is what hides a document from the list. The spec's `paperless_sent` tracking is the
  `send` rows of that table, which also holds "not an administrative document" (remembered per file).
- **A send is an accepted operation in a manual "Paperless" plan** of the person (like "Duplicates" and "Archive"), idempotent, withdrawn if the person says
  "not administrative" later; execution is T7. Documents named by hand are sent whatever their folder's verdict, except under protected subtrees.
- **Folder-wide send needs the count.** `folder_id` takes `expected`, the number the person confirmed, and fails with 409 when it changed: no document the person
  has not seen is sent in bulk.
- **Not done.** The "already in Paperless" check (open question 1: another hash), editable title and tags, the executor. Merging categories keeps the target's flag.

### D210. Folder freshness is a generation advanced with the path, not a timestamp

- **The path mutation invalidates, in the same statement.** `UpsertFilePath` and `MarkFileDeleted` advance `sources.index_generation` in the statement that changes
  the path, before the ACK, the queue row or the worker wakeup can exist. A rebuild records the generation it read first (`folders_generation`) and publishes
  `folders_built_at` only if nothing moved since; a change that raced it leaves the source stale, never falsely fresh. `skip_projects` claims require
  `index_generation = folders_generation`.
- **Recovery needs no live path.** A source whose generation differs from the one built, or with an owed notification (`folders_notify_at`, cleared only after the
  rescan hook succeeded), is rebuilt at startup even when its last file was deleted. Deleting an already deleted path changes nothing and invalidates nothing.
- **The rebuild is no longer a repeatable-read transaction.** It froze its snapshot and then updated the row that every ingested event updates, which failed with
  SQLSTATE 40001 at publication (reproduced by `TestRebuildAmidstIngestionNeverFailsToSerialize`). It copies the live inputs into a temporary table instead.
  `Rescan` keeps its isolation level and is retried on serialization failures and deadlocks (`db.RetryTransient`, 5 attempts), as are the ingestion statements.

### D211. A silent server is not a dead one: heartbeats, and a watchdog for a silent stream

- **The 28 ACK timeouts.** The server recomputes folders synchronously between `EndOfQueue` and the pull phase, and waits for staging space or a slow claim in the
  pull loop, saying nothing for minutes while the client allowed 30 s. The server now sends `Heartbeat` (every 5 s) in both waits; an older client counts any message
  as activity and ignores the unknown one. The client watchdog also covers the scanning phase (a `Send` blocked on flow control against a server that stopped
  reading) and cancels the stream when ACKs or the Stop are owed and nothing came for `ackIdleTimeout`.
- **Rejected events are told and logged without data.** The client gets the SQLSTATE class, never the database's text (it quotes the row); the log carries the source id
  and the class. Paths and full errors appear only with `--verbose`. Failed pulls log the source and blob, no path.

### D212. Live downloads: the daemon attaches, the relay verifies before releasing

- **A separate `Attach` stream.** `cafi-client daemon` stays attached (heartbeats both ways every 30 s, dropped after 90 s of silence, reconnect with backoff 1 s to 5 min and
  jitter) independently of scans, so downloads need neither content indexation nor a scan session. Scans keep serving pulls under `--max-pulls`; downloads have their
  own opt-out and limits (`--max-downloads 0` never attaches; `PullRequest.download` keeps the two channels apart, each refusing the other's requests).
- **Exact identity only.** `download.Service` takes a `Target` (source, relative path, BLAKE3, size) already authorized by the caller. The relay asks the client holding
  exactly that source for exactly that path; it never looks for another holder of the digest and an unattached source is `ErrOffline`. The client opens each component
  relative to the previous one without following links and streams the descriptor it stat'ed.
- **Store and forward.** The relay writes the stream into a private file unlinked at creation (a crash leaves nothing), bounded by a disk budget, a per-client slot count,
  a stall timeout and a total timeout, and releases it only when size and BLAKE3 equal the indexed ones. A file changed since the scan is `ErrChanged` and none of its bytes leave.
  Cost: the first byte reaches the user after the whole transfer. Cancelling sends `CancelPull`; the file is deleted on `Close`.
- **A newer attachment of a source replaces the older** (which is told to stop and does not retry quickly); the registry is in memory, one server instance.
- **Not done.** `Range` requests, and a pre-verification pass on the client (the relay already refuses wrong bytes, a pass would only save the transfer).

### D220. A triage verdict is accepted by identity, not by folder

- A card shows `verdict.decision_id`; `accept`, and a `correct` that leaves out the kind or the theme (it keeps the shown verdict's value), send it back as
  `expected_decision_id`. A request without it is refused (422). One that no longer names the decision in force is refused with 409 `stale_card`
  (details `folder_id`, `recorded: 0`): the person reloads the card and decides what they now see. A `correct` that says everything depends on no verdict.
- A model that changes its mind while a card is open therefore never becomes a human acceptance of a verdict nobody reviewed.

### D221. A triage batch is atomic and serialized

- All the decisions of a request, their examples and their `triage_actions` rows are written in one transaction, after the folders are locked in id order.
  The expected decisions are checked again once the locks are held, so overlapping submissions of one card (a key held down, two tabs) record one decision;
  the later ones get `stale_card`.
- A failed request records nothing: there is no partial batch to undo, and the API no longer returns `batch_id`/`recorded` on errors. The slow part (the
  embedding of the folder signature) is prepared before the transaction; the baseline and the signature are written inside it.

### D222. Plan mutations lock the plan, validate, then publish

- `PatchOp`, `Bulk`, `UndoBatch`, `SyncArchive`, the archive withdrawal and `ResolveCluster` take the plan's row lock first and run the conflict recomputation in
  the same transaction as the edit. `Approve` takes the same lock, so it only ever sees an operation with the validation of its current target.
  A recomputation error rolls the edit back instead of leaving an accepted edit without its conflicts.
- A duplicate decision records its quarantine operations, their validation, the last-live-copy check and its `dedup_reviews` row in one transaction: a refused
  `keep` leaves no accepted row, no review and no history.
- The queries those paths need run through `db.Queries`, which holds either the pool or the caller's transaction: code inside a transaction cannot reach the pool by mistake.

### D223. Revision format 2 hashes the verification basis

- Each operation of a revision carries its `basis` (folder signature, file count, size, newest mtime, decision, layout, taxonomy, rule, target, BLAKE3, kept
  paths) inside the hashed payload, and the scope carries `format: 2`. Two folders with equal counts and sizes but different signatures give different digests;
  an executor verifies the live folder against the revision alone.
- Revisions approved before have no format and no basis: they still verify against their hash, are marked `review_only` and cannot be exported
  (409 on `/export`, an error from `cafi-server tidy export` without `--md`). Approving the plan again produces a format 2 revision. No migration: the format lives in the hashed scope.

### D224. Concurrent imports of one logical import publish one generation

- Before the replacement, a run takes a transaction advisory lock on `(source, kind, label)`, then deletes the other generations in a separate statement, so the run
  that waited sees the one that has just published. Two first imports no longer both survive; other labels are independent. A failed run still changes nothing.
- The tests hold writers at a precise point with `testdb.Hold` (a trigger blocked on an advisory lock) and wait on the real lock chain, never on a delay.

### D230. `${NAME}` references in the auth file

- **One generic mechanism, not per-field `*_env` settings.** Any string in `CAFI_AUTH_FILE` (`public_url`, `issuer`, `client_id`, `login_groups`, `audiences`, group-map entries...) may contain `${NAME}`;
  it is replaced by the environment variable when the file is loaded, so one file serves every deployment and the instance's address and provider live in its environment.
- **Never silently empty.** An unset or empty variable, an unterminated `${` or a `${...}` that is not a variable name is a load error naming the variable (or the setting, for a malformed
  reference): the server and `cafi-server auth check` refuse to start rather than run with a blank issuer. `$NAME` and a lone `$` are literal.
- **Secrets stay out of it.** The `*_env` settings name a variable and are not expanded; the client secret and the session key are read only from those variables, and neither they nor a
  referenced variable's value appear in an error, a log line or `auth check`.

### D231. The search contract is the same on every page and in every arm

- **Fuzzy fallback** is decided by the exact search's `total` alone, not by the page: a misspelled query answers every page (and a page past the end) with the same fuzzy search and total.
- **`has_content`** is one predicate for all arms. `false` contradicts the content and semantic arms (they rank extracted text), so they are skipped and the filename arm alone answers;
  `true` is satisfied by every row they read. No query vector is requested when the filter makes the semantic arm moot.
- **Distinct blobs per arm.** An arm reads blocks/chunks until it holds K distinct blobs: the window starts at 3·K and grows by 4 up to 20 000 rows, so a long document cannot take
  the place of the others. If the cap is hit with fewer than K blobs and rows left, the arm counts as full: `total_is_estimate` is true.
- **Exact filename first.** In `hybrid` a blob among the filename arm's candidates with a live, visible path whose whole name equals the query (case-insensitive) is placed before the
  fused order (D74's tie-break alone did not guarantee it: a two-arm winner scores 2/61 against 1/61). Not a "contains" or a stem match.

### D232. HTTP diagnostics are correlated and private

- Every response carries a server-generated `X-Request-ID` (128 random bits, hex; a caller-supplied value is ignored), repeated in `error.request_id`; the access log records it with the
  route template (never the URL, query, credentials or JTI), status, duration and, for errors, the code. Slow searches (≥ 500 ms) log timing and result count at WARN, never the request body.
- 5xx answers never contain the text of the underlying database, provider or embedder error: a message is a fixed phrase.
- The cause is not lost: every 5xx access-log line (level `error`) carries the request ID, the route, the Go types of the error chain, the PostgreSQL SQLSTATE and constraint name, and whether a
  context was canceled or timed out; never the query, paths, file names, tokens or search bodies. Panics log the ID, route and value type.
- `CAFI_LOG_SENSITIVE=1` (dangerous, off by default, announced by a warning at startup) also logs the full error text, and the panic value and stack, for debugging.

### D240. One owner per source, one inventory per owner

- **Decision.** A source has exactly one owner (immutable) and a blob belongs to one owner: `blobs.owner_id`, unique with `blake3` (migration 00080), and
  file paths, imported files and machine tokens can only be bound to the owner's own blobs and sources (triggers). A digest held by two people is two blobs;
  it is never an authorization and never joins two inventories. A source removed through `cafi-server` is **retired** (`retired_at`), not deleted: audit,
  decisions and plans keep a valid reference and its code can be reused.
- **Upgrade.** A single-owner installation keeps every row, derivative and identity; nothing is re-hashed. A digest held by several owners gets one blob per
  owner and its old derivatives stay on a pathless row that nobody reads (assigning them to the first claimant would be a trust decision nobody made).
  Down merges the rows again (only on a trusted installation).

### D241. Owner-only authority replaces grants, groups and delegation

- **Decision.** The access list (`grants`, groups and their synchronisation from the provider, decision policy, administrator undo) is removed. The owner of a source
  is its only administrator, decider and planner; token ceilings and web-token narrowing stay (they can only reduce), and a narrowing or machine binding with
  no entry means no access, never everything. Migration 00080 deletes the grants and does not restore them on Down.
- **Why.** Cross-user delegation was the source of the access-control review items (P1-06..09, P1-11, P2-07, P2-10): every private derivative had to be filtered per path
  for people who were not the owner. Private by construction is simpler to prove than filtered by path.

### D242. Spaces share a selection read-only to individual members

- **Decision.** A space (migration 00081) is owned by one user and has members with `metadata` or `content` access. Selections are a file pinned to its version or a folder
  included dynamically. Reads go through the views `space_access` and `space_files`, which require the live file, the live source, the enabled owner and the
  membership. There is no re-sharing and no write by a member. Details in [spaces.md](spaces.md).
- **Why a file version id.** `file_paths.version_id` changes whenever the path, the blob or the deleted flag changes: a pin cannot follow a replacement, and a file id from an
  old link stops working instead of opening whatever now sits at the path. The id is an address; every use re-authorizes it.

### D243. Members read public paths only

- **Decision.** A space exposes folders rooted at the name of the selected folder and explicit files at its root; the owner's source and path never leave. The hits of a received
  file have no hash and no snippet without content access. Search across own and received files is one request (`scope`), personal hits first.
- **Alternatives rejected.** Merging received files into the blob-grouped personal search (it would expose hashes and private paths); a mirrored copy of the metadata (stale on revocation).

### D244. Previews and downloads are resolved from the file, never from a hash

- **Decision.** `/files/{file_id}/previews/{variant}`, `/availability` and `/download` resolve the file for the caller and pass the exact tuple to the previews service or to
  `internal/download.Service`, which rechecks it and never uses another holder. `/blobs/{blake3}/preview` resolves the digest among the caller's own blobs only. Renditions
  made on demand are cached per owner (an Immich thumbnail comes from an inventory claim); renditions made from verified bytes (the artifact store) are keyed by the digest
  and only served after the access check.
- **Download.** Content access only, `attachment`, `no-store`, `nosniff`; access is checked again after the transport has opened the file; the rate is limited per user.
  The transport's errors are told apart (`source_offline`, `original_changed`, `download_busy`, `download_timeout`).

### D245. Spaces need an unrestricted credential

- **Decision.** A web token narrowed to some sources reaches no space (owned or received), search `scope: all` omits received files for it, and `scope: received` is `403`. A space
  speaks of all of a user's sources, so a partial credential cannot be intersected with it; the safe reading is "no space". `can_manage_spaces` in the session tells the UI.

### D247. Duplicate clusters, builds and decisions belong to one owner

- **Decision.** A source belongs to one user and a blob to one owner (migration 00080). A duplicate build is per owner (`duplicate_builds.owner_id`,
  migration 00085): two owners with the same content hash or the same source code have separate clusters, scores and histories, and a build for
  one owner (`cafi-server duplicates build --user`) leaves the other's in place. Every read, decision and count uses the caller's own build.
- **Upgrade.** A single-owner installation keeps its build. A build over several owners cannot be split (single linkage and the likely original depend on
  the whole input) and is dropped for a rebuild. Down keeps one build only; the old reader can interpret one.
- **Operator input.** Directories and Immich credentials given to `duplicates hash` belong to one owner: `--user`, or the only owner when there is one.
- **Authority.** A cluster decision concerns every copy: the credential needs `decide` on each member, `browse` on each, and `plan` on each copy it
  removes; otherwise nothing is recorded (a copy it cannot see makes the cluster not found). The decision is the caller's own: a scope cannot decide
  in another user's name.

### D248. Plans, their history and triage figures are the owner's

- **Decision.** A plan, its operations, events, revisions, the duplicate reviews and the triage figures (decisions per minute, coverage, clusters resolved,
  quarantined bytes, plan-review counts) are read and written by the user who made them, on the sources they own, through the credential's scope.
  A legacy plan that reaches another user's source (a delegated plan from before 00080) is `quarantined` (migration 00086): kept for the operator, served to
  nobody and never assigned by matching a code.
- **Secondary references.** A `delete_copy` operation and a duplicate review store the source-qualified locations they name (`duplicate_locations`,
  `locations`, 00086), authorized at read time with the caller's scope. A credential that cannot see every location named by an operation, an
  event, a revision or a review does not see it; a revision is withheld whole (its checksum covers all of it). History without qualified locations
  is shown to the unrestricted owner only when the installation has a single owner; ambiguous history is not shown.
- **Latest word first.** The latest review of a cluster is chosen before the scope is applied, so a credential never reads an older decision the latest one replaced.
- **Triage.** A card's dependency directories come from the same authorized relation as its other figures: a hidden dependency directory is neither
  counted nor subtracted twice, and the hidden subtrees inside a visible one come off its weight.

### D249. Paperless is removed from Cafi

- **Decision.** Cafi does not prepare, record or copy documents for Paperless: no `paperless` capability, endpoints, flag on categories, `paperless_decisions`, or
  `copy_to_paperless` operation (migration 00087). It supersedes D168 and the Paperless choice among the provisional defaults.
- **Why.** A copy to Paperless is a duplicate of a file Cafi already indexes, a second index of the same documents and a second source of truth for their
  metadata. Per-document metadata (correspondent, date, type) is a future Cafi extraction by the LLM, kept in Cafi.
- **Data.** The migration deletes the `copy_to_paperless` operations with their events (none was ever executed), drops the decisions and the category flag, and
  removes the empty manual "Paperless" plans that were never approved. Approved `tidy_revisions` are immutable and keep the kind they recorded. Down restores the
  schema (table, column, kind) but not the deleted data.
- **Consequences.** The review items on Paperless confirmation and send races (P1-07, P1-13) no longer apply. Spec 09 §2.6 and T7 and spec 10 §D and V5 are
  marked removed and keep their numbers.

### D250. A claim reads the queue in index order and looks only at rows it can take

- **Context.** On an instance with 735k blobs and ~221k rows waiting, a claim took seconds and the database sat at 200 % CPU. `ORDER BY priority, size, created_at` had
  to be applied to the whole waiting queue after each row's path lookup and policy check (folder flags, skipped prefixes, local copy), so every claim paid for
  every waiting row, whether or not it could ever be claimed: the files of project or dependency folders, the blobs held only by a remote source when a local
  claim looked, everything when the folders of the source were being rebuilt.
- **Decision.** (1) The blob's size is copied into `index_queue.size` (a blob's size never changes; a trigger fills it on insert and follows the blob), so the claim
  order is the order of three partial indexes (`index_queue_claim_local_idx`, `index_queue_claim_pull_idx`, `index_queue_staged_idx`) and the scan stops at the
  first row that can be taken. (2) `index_queue.route` records where a row is reached (remote only, local, nothing, or not looked at yet): `ClaimLocal` reads the
  rows that are local or unclassified, `ClaimPull` the rows that are remote or unclassified. The exact eligibility (live path, policy, local copy, fresh folders)
  is still checked by every claim on the rows it reaches: the hint only decides which rows it has to look at, and a wrong hint costs time, never a wrong claim.
  (3) A claim first asks whether any source can be claimed from now (`strategy`, `ids`, fresh folders) and looks at no row if none can. (4) The local-copy test of a
  pull is part of the path lookup of the row, not a condition on the whole queue.
- **Ordering and eligibility** are unchanged: priority, smaller first, oldest first (then blob id), the same paths and the same freshness rule (D40). One consequence of the hint: a blob
  with an indexable copy on a local source is left to the local claim, even while the folders of that local source are being rebuilt (before, the pull took its remote copy in the meantime).
- **Alternatives rejected.** Claiming in batches (the lease, `claim_id` and retry semantics are per row and the first row is already cheap once the scan stops);
  a materialized view of eligible rows (stale by construction); dropping the freshness gate.
- **Upgrade.** Migration 00090 backfills `size` and adds the indexes, then the first sweep classifies the whole queue (chunked). Down drops all of it.

### D251. The policy sweep classifies what changed, and everything when the policy or a source changed

- **Decision.** `PolicySweep` classifies the rows whose hint is stale (`route = 0`). The triggers of migration 00090 reset a row when a path of its blob appears, moves or
  disappears, when a folder holding one of its paths becomes or stops being a project or a dependency directory (the folder rebuild writes the flags; nothing else
  changes what the policy says of a path), and when a finished row comes back to the queue. It classifies every waiting row (and every row skipped by policy, which may be
  revived) only when the policy or the configuration of a source changed: `queue_policy_state` keeps a stamp of the policy and of each source's `strategy`, `path` and
  retirement (the upgrade has none: the first sweep classifies the whole queue, in chunks). A row with no indexable path is skipped (`no_path` / `policy`), one that
  regained one is pending again, as before. `route_seq` counts invalidations, so a chunk that read the paths before a change never overwrites the reset the change made.
- **Why.** The sweep ran every 30 s over the whole queue; it now costs as much as what changed. Folder detection decides what is inside a project and runs after every scan:
  a rebuild that changes no flag changes nothing in the queue.
- **Cost.** One indexed update of the queue row for each path inserted, moved or deleted, and for each folder whose flag changes (a rescan that changes nothing writes nothing).

### D252. A processor whose tool is slow to start gets a long-lived helper

- **Context.** With the claims fixed (D250) the next cost was the `magika` processor: one process per blob, each loading a neural network before reading two kilobytes of the file. Measured on the fixture tree under the load of the instance host (24 threads, load average ~50): 330 ms of wall time and 500 ms of CPU per blob with 2 workers, 107 ms and 527 ms with 8 (the inference runs on every core of the machine in each of the eight processes), more than all the other processors together.
- **Decision.** A `[[processor]]` may name a `service` (`"magika"`): a helper process, started on the first request and kept, that answers a request per line (`{"id","path"}` → `{"id","output"}` or `{"id","error"}`) with the document the processor's `command` prints. The command is kept: it defines the output, and it runs whenever no helper can (no `python3`, no `magika` package, a helper that does not start or does not say it is ready in 60 s: logged once, retried after five minutes). The helper for magika is a short Python script embedded in `cafi-server` that uses the package the command line is installed with, with the model's threads capped (`service_threads`, default 1) so that workers share the CPU instead of fighting for it.
- **Same output.** The helper builds the JSON the command prints (same model, same labels and descriptions, the score cut to three decimals as a 32-bit float as the command does); `TestTheMagikaHelperGivesWhatTheCommandGives` compares the stored metadata of both paths, value by value, on every file of the fixture tree and on edge cases (empty, 7 and 8 bytes, noise, text without an extension). The service settings are left out of the processor's hash: turning the helper on does not make 735k results stale.
- **Bounds and failure.** Same sandbox as every processor (own process group, `max_memory` as RLIMIT_AS, `max_file_size`, 1024 files, private directory, minimal environment, `Pdeathsig`); no CPU rlimit, which would count the life of the process, so the per-request `timeout` is enforced by killing the helper. It reads the one link it is given in its own directory. At most `service_workers` helpers run; one request at a time each. A helper is replaced when it dies (the request is asked once more of a new one), after `service_recycle` requests, or when it holds more than `service_max_rss` after a request. `Runner.Close` (server shutdown, after the workers) closes its input and kills it after two seconds.
- **Alternatives rejected.** Batching blobs into one `magika` call (the command line takes several paths): it does not fit a worker that handles one blob at a time, and at the rate of the instance a batch would hold one blob; a helper in Go (no ONNX runtime in the dependencies); changing the command line tool (not ours).
- **Other processors** (`cafi-procbench`, same host and load, CPU per blob): `pdftext` 13-14 ms, `pdf2md` 10-18 ms, `exiftool` 110-120 ms, `ffprobe` 87-93 ms; `plaintext`, `codehead`, `docx` and `odt` are in-process (0 ms). `exiftool` is the one that would pay for a helper (it has a `-stay_open` mode with its own protocol and exit-status semantics, so it is not the same adapter); not done here.

### D253. One verified, resumable transfer for pulls and downloads: Bao slices of BLAKE3 groups, asked for by the receiver

- **Context.** A pull filled a staging file with a stream the client chose to send and hashed it whole; a download did the same into an unlinked temporary file (in the instance, a 1 GiB tmpfs: 768 MiB at most, a 1 GB file refused, and the first byte waited for the last). Neither could resume, and a corrupt byte was found only at the end.
- **Decision.** A `PullRequest` with `chunked = true` (only sent to a client announcing the capability `transfer.Capability`, `"chunked-transfer"`) opens a receiver-driven transfer: the client reads the file once, builds its BLAKE3 tree (outboard Bao encoding, 64 bytes per group), answers `BlobOpened` (reporting `BlobProgress` while it reads) and then serves `ReadRange` requests, one group each, with a `BlobSlice`: the group's bytes and the tree nodes between it and the root. The server verifies every slice against the BLAKE3 it knows from the index (`bao.DecodeSlice`) before a byte is stored or released, so nothing the holder says is trusted and bytes of two versions of a file can never be mixed (they cannot both verify against one root). Groups are 1 MiB by default (`CAFI_TRANSFER_GROUP`, a power of two from 2 KiB to 2 MiB: a slice stays under gRPC's 4 MiB message limit, and a `ReadRange` is exactly one group), eight in flight (`CAFI_TRANSFER_WINDOW`). The client also verifies its own slice before sending, so a file modified under the transfer is reported as changed at once.
- **Library.** `lukechampine.com/blake3` v1.5.3 (`bao`): the vetted decoder/verifier, in the Sia ecosystem and maintained; `zeebo/blake3` (already used) has no verified streaming. The library has no random-access extractor over an in-memory outboard, so `Tree.Slice` cuts a slice in O(log n) from the tree; it is checked byte for byte against `bao.ExtractSlice` for several group sizes and file sizes, and every slice it produces is accepted only if the library's decoder accepts it. Not used: re-hashing the whole file at the end (finds corruption too late and cannot resume), a hash list per group computed by the server (the index holds only the root).
- **Failure and bounds.** A group that fails verification or stalls is asked for again alone: 4 attempts, 100 ms backoff doubling to 5 s with jitter; a holder that keeps sending bytes that do not belong to the file is treated as a changed file (`ErrChanged`, as before). Stall is by activity: a transfer is stalled when nothing at all arrived for the stall timeout (60 s; `[pull] stall_timeout` for pulls), so a slow link serving a window of requests is alive. A holder with the file moved under it answers `PULL_ERROR_CHANGED` and the transfer stops; the groups already received are dropped (a pull) or were released only after verification (a download).
- **Alternatives rejected.** Chunks pushed by the client with a hash list sent first (the server would trust the list); fixed 256 KiB chunks (4x the messages for no gain; the tree is cheaper with larger groups); an HTTP side channel (a second port and authentication for the same data).

### D254. The holder builds the tree on open; no outboard is stored

- **Decision.** The server stores only the BLAKE3 root, so the tree is built by the holder (or by the server for a local source) with one sequential read of the file when a transfer opens. It is kept in a 64 MiB LRU keyed by device, inode, size and modification time, so a resume or a Range request on the same file does not read it again; a stale entry costs a failed verification, never a wrong byte. The cost is a **cold-start latency before the first byte equal to one read pass over the file** (the NAS disk speed; the client reports progress meanwhile so the server does not give up), after which bytes flow group by group. This is the price of never sending an unverified byte; it is documented rather than hidden.
- **Alternatives rejected.** Storing the outboard in the database at scan time (the scan hashes the file anyway, but it changes the scan protocol and 64 bytes per MiB across 700k blobs is ~26 GB of rarely read data: a possible later step, not needed for correctness); streaming without a tree (the first byte could not be verified until the last).

### D255. Resume state: partial copies in the staging quota, bounded, parked for 30 minutes, gone after a crash

- **Decision.** A chunked pull writes into a `staging.Partial`: a file of the blob's final size with a bitmap of verified groups, accounted in the staging quota from the start. When the transfer is interrupted (link, session, cancellation, time budget) the partial is *parked*: kept for `CAFI_TRANSFER_RESUME_TTL` (30 minutes), at most 64 of them, and the first thing given back when the quota is needed; the next transfer of the same blob takes it back with its marks and asks for the missing groups only. A partial holding nothing is dropped, one whose file changed (`ErrChanged`) is dropped, and the key is the owner's source and the blob (`s<source>-b<blob>-<digest prefix>`), never the digest alone: two owners of the same content never share partial state. Success commits the file (rename, as an upload does); a parked partial of a complete file commits instantly at the next session.
- **Crash.** The state lives only in the staging workspace, which the next server start removes (owned, locked and recovered as a whole: `docs/processing-integrity.md`), so a crash leaves nothing; the cost is that a crash during a long pull restarts it. Persisting marks across a crash was rejected: it would need a durable format for a recoverable inconvenience, and break the rule that the workspace is erased at startup.
- **Downloads** keep no server-side state: the browser resumes with an HTTP Range request, which opens a new transfer at the right offset.

### D256. Downloads stream through a window of the staging quota; local sources use the same reader

- **Decision.** `download.Relay` (remote) and `download.Local` (the server's own disk) return a `transfer.Reader`, an `io.ReadSeekCloser` whose bytes exist only once their group verified. Its window is `CAFI_TRANSFER_WINDOW` groups in a private file of the staging directory, unlinked at creation, counted in the staging quota while the download is open and given back at `Close` (cancellation and failure included). A download therefore costs at most window x group (8 MiB by default) whatever the size of the file, in the staging directory the instance already provides, not in `/tmp`; a multi-GB file works under a quota of a few groups. The quota is shared with extraction: pulls cannot take the last `CAFI_DOWNLOAD_RESERVE` (128 MiB, capped at a quarter of the quota) so a download is never starved, and downloads give parked partials back when they need room. A full quota is `ErrBusy` (429 `download_busy`, as before). The server opens one staging store (shared by the indexer and the relay); without a usable staging directory (content indexation off and no writable `CAFI_STAGING_DIR`) it logs once and downloads use the whole-file path, local sources not being served, as before.
- **Local sources** were never served by the relay (a local file was `source_offline`); `download.Local` opens the file relative to the source root without following links, requires its size and tree root to be the indexed ones, and verifies each group as a remote one: same code, same refusals, same Range behaviour.
- **Revocation.** The route rechecks the caller's right (exact file, source and digest) once the file is open, exactly as before, and the reader rechecks it before the first group it releases and every 30 s while it streams (`download.WithCheck`).
- **`CAFI_DOWNLOAD_DIR` and `CAFI_DOWNLOAD_MAX_BYTES`** now apply only to the whole-file path of older clients.

### D257. Older clients keep working through the whole-file path

- **Decision.** The server chooses per client by capability: a client that does not announce `chunked-transfer` (all released clients) is asked the way it always was (stream, whole-file BLAKE3, no resume, `CAFI_DOWNLOAD_MAX_BYTES` and `CAFI_DOWNLOAD_DIR` for downloads, `chunk_size` for pulls), and a new client facing an old server is never sent a chunked request (it serves the old protocol when `chunked` is not set). The proto change is additive (new messages and fields, no renumbering).
- **Why not refuse.** The clients run on the user's NAS, the server moves to a homelab: neither is upgraded atomically, and a refusal would turn a version skew into an outage. The cost is keeping the old code; it can be deleted when no old client remains.

### D258. HTTP: Range through `ServeContent`, an opaque validator, no unrequested bytes, a cut connection for a failed stream

- **Decision.** The download route still resolves the exact source, path, digest and size from the caller's authorization (metadata-only members refused) and `http.ServeContent` answers `Range` (start, middle, open-ended, suffix, trimmed, 416 for an unsatisfiable or malformed range) over the reader. The response carries `ETag`, derived from the digest (`sha256("cafi-download-etag:" + blake3)[:16]`, so the digest is not disclosed) so that browsers resume with `If-Range` instead of restarting. The reader reads ahead one group and doubles while reads are sequential, up to the window: a short Range request pays for the groups it reads, a full download reaches the full window after three groups. Time to first byte is the open of the transfer (D254) plus one group. Once the headers left, a failure (changed source, link, revocation) cannot change the status: the connection is cut short of the announced `Content-Length` (the same rule as before), and the error is logged with the request id.
- **Budget.** Range requests count as downloads in the per-user budget of 30 a minute (each opens a transfer and may read the holder); unchanged, a media player scrubbing can be throttled.

### D259. Details that keep the protocol small

- Chunk requests are exactly one group (`MaxSliceGroups = 1`), validated on unsigned arithmetic on both sides (alignment, bounds, no overflow). Size 0 is not a special case: the holder opens the file and the tree of nothing must equal the indexed BLAKE3, so a modified or missing "empty" file is refused like any other. `Groups()` and the tree-size limit (256 MiB, 4 TiB at 1 MiB groups) cannot overflow. A client with a transfer idle for 5 minutes forgets it.

### D260. New files are filed from an inbox by reviewed suggestion; the server only proposes

- **Context.** New files land on a laptop; the owner wants them on the NAS, in the right folder, without Cafi writing a file or keeping an original. The laptop and the NAS are served by **separate
  clients**, each dialling out to the server; no share is mounted on either, nor on the server.
- **Decision.** An owner declares **inbox** folders on a source. Existing machinery discovers and reads them (client scan, scoped rescan, gRPC pull into the transient staging area, extraction,
  classification; inbox blobs get a higher queue priority). A proposer rule yields one `transfer_file` operation per file with the rule that chose the destination (decided siblings, layout, near
  neighbours, otherwise nothing); the owner reviews it on the triage surface. Isolation is the one-owner rule (D240–D248): space members are read-only and outside the workflow, a destination under a space
  selection is a warning, and a move **between owners** is not specified (a space is read-only sharing, not a transfer). Execution needs the server, the laptop client and the NAS client all up; if one is
  missing the operation waits and resumes, and no remote transfer is ever reported successful without a stored destination receipt.
- **Why.** It reuses every existing step and adds one operation kind; v1 (F1–F2) is read-only and useful alone.
- **Rejected.** An upload of the file to the server (the server stores no original); a watcher that files without review (spec 09 I6, I9); a mounted share on the laptop or the server as the primary topology.
- Spec: [12](specs/12-inbox-filing-and-transfer.md) §§0–3.

### D261. A transfer runs between two opt-in client executors through a bounded relay, under a narrow versioned contract

- **Decision.** `transfer_file` extends the executor of spec 09 §8. The **destination client** owns the write: its local allowlist, `.part`, fsync, whole read-back verified by BLAKE3, atomic no-replace publish and a
  **receipt signed by its device key**. The **source client** serves exactly the approved file and quarantines its own copy only on a verified, journaled receipt (never an unlink). The server opens a session per approved
  operation between exactly one source device and one destination device (each with its own machine token bound to its own source, and its own key) and relays the bytes as a **bounded transient window in memory**,
  with credit flow control, no disk and no storage; unlike the download relay (store-and-forward) the verifier is the destination. The revision (`scope.format` 3, `transfer/1`) fixes the exact source (path, BLAKE3, size, mtime),
  the exact target, both device key ids, the conflict policy (`refuse` default, `skip_identical`, `suffix`, `new_version`; never overwrite) and the source disposition (`keep` default, `quarantine`). Resume verifies a journaled
  prefix hash on both sides; server, laptop or NAS interruptions leave journals and resume; `kill -9` at any step ends in the state of an uninterrupted run. A local mode for a client with both roots is optional.
- **Amends** spec 09 I3/T5: an executor may remove its own journaled temporaries, and nothing else, outside `quarantine purge`.
- **Rejected.** Trusting a copy because it was written (the read-back is the check); a mounted NFS/SMB share as the topology; a direct client-to-client channel; a receipt that is not tied to a key named in the approval;
  automatic retry of a failed transfer (one whole-copy fallback inside an operation is allowed).
- Spec: [12](specs/12-inbox-filing-and-transfer.md) §§4–7, 9 (F3).

### D262. Differential transfer reuses what the destination already holds locally, when it pays

- **Decision.** When the target (or a near duplicate under an allowed root of the same owner) already holds an earlier version, the destination computes its own chunk map of the old file from local disk, the source sends
  a manifest of the new file (about 40 bytes per MiB), and only the missing ranges cross the relay; the reusable pieces are copied locally into the `.part`. It is used only if the file is at least 8 MiB, at least max(4 MiB, 25 %)
  is reusable, and the estimate (hashing the old file, local copy, the missing bytes at the measured bandwidth, the manifest) beats a whole transfer. Same-size edits use fixed 1 MiB verified ranges; size-changing edits use
  content-defined chunks (`cdc/1`, FastCDC 256 KiB/1 MiB/4 MiB), which re-synchronize after an insertion where fixed ranges lose everything after it. The `.part` is still read back whole and compared to the approved BLAKE3; any
  mismatch falls back to one whole transfer, a second to failure. The F4 benchmark can demote `cdc` if it does not at least halve the bytes on insertions.
- **Why.** The destination has the old bytes for free; the link is what costs. No remote helper and no stored manifest are needed.
- **Rejected.** rsync-style checks against remote old bytes (reading them over the link defeats the saving); trusting a manifest for reused pieces; a cached manifest in receipts (the destination can hash locally).
- Spec: [12](specs/12-inbox-filing-and-transfer.md) §8, §9 (F4).

### D270. `duplicates phash --skip-local-prefix`: a subtree whose originals are never read by the server

- **Context.** Plan §4 hashes `Photos/` on the Immich preview, never on the original. `LocalFiles` read any path of a blob that a root or a `local` source reached, so `--root home=DIR` also read the originals of `Photos/`, preview or not.
- **Decision.** `--skip-local-prefix SOURCE:PREFIX` (repeatable) removes the paths under PREFIX of SOURCE from what `LocalFiles` may read, whether the root comes from `--root` or from the source's own path. The paths are removed in the SQL that lists a blob's paths, before its `LIMIT 5`, so a copy of the same bytes outside the subtree is still found however many skipped copies sort first. A blob whose paths are all skipped is `unavailable` to `LocalFiles`: the next provider (the Immich preview) is tried, and when it has none the blob is left unhashed for a later run, never read from the original. `ImmichPreviews` and every other command that reads files (`pdfeval`, which does not use `LocalFiles`; `duplicates build`; the claims) are unchanged; with no flag the provider behaves as before.
- **Values.** PREFIX is a source-relative path of whole elements, validated with the helpers of the product (`scanner.NormalizePrefixes` for the elements, the canonical form of `internal/paths` for the separators): `Photos` is `Photos` and `Photos/**`, a file of that exact path, not `Photos2`, `PhotosX.jpg` or `photos`. Refused, before any file is read: no colon, an empty SOURCE or PREFIX, a leading or trailing slash, a backslash, surrounding space, an empty, `.` or `..` element, a SOURCE that is not a live source of the owner, and a SOURCE that two of the owner's codes make ambiguous (`a:b:x` with sources `a` and `a:b`). Equal values are merged.
- **Owner.** The rule is that of the other operator inputs (D247): `--user`, or the only owner when there is one, and mandatory with the flag. SOURCE is looked up among that owner's sources only, and the SQL condition carries the owner as well as the code, so another owner's source of the same code and path is never excluded. The values are built only by `duplicates.ParseSkipPrefixes` (the fields of `SkipPrefix` are private): `LocalFiles.Skip` cannot hold an unchecked or empty prefix.
- **Alternatives rejected.** Filtering after the query (a `LIMIT 5` filled with skipped paths would hide the eligible copy); excluding by source id (the roots are keyed by code, and a retired source of the same code would not be covered); dropping the images from the candidates (a blob with a copy outside the subtree still has bytes to hash); ignoring unknown sources (a typo would read the originals it was meant to protect).

### D271. A classification claim finds the children of a folder by their parent path

- **Context.** `ClaimClassification` leases a folder only when none of its direct children is pending (delayed or not) or processing. The test was a prefix match, `left(c.path, length(q.path) + 1) = q.path || '/'`, next to `c.depth = q.depth + 1` and the source. PostgreSQL could hash the join on source and depth only, then apply the prefix as a filter on every pair of one depth: on a source with 32k folders waiting at shared depths (many siblings below few parents) a claim took more than 31 s, quadratic in the number of folders of a depth.
- **Decision.** The child is matched by equality with its immediate parent: `CASE WHEN strpos(c.path, '/') = 0 THEN '' ELSE left(c.path, length(c.path) - strpos(reverse(c.path), '/')) END = q.path`. All three conditions are equalities, so the anti join is hashed on (source, depth, parent) and costs one pass over the waiting rows. `depth + 1` is kept, the root (`''`, whose children have no `/`) needs no special case, and the string functions count characters, so multi-byte names are cut at the last `/` like any other. No existing SQL function or column gave the parent of a queue row (`folders.parent_id` is not on the queue; the `parent_path` of the folder rebuild is a temporary column), so the expression stays in the claim, with no migration. Claim order, eligibility (retired sources, delay, `SKIP LOCKED`) and the rows that block are unchanged.
- **Measured** on a generated queue in a private schema of the test database (one source, three depths, 1 row at the root, 40 + 1,600 + 4,800 folders pending): 1.24 s before, 7.5 ms after (`EXPLAIN ANALYZE`, same data). The same claim on 36k pending folders (40 + 4,000 + 32,000): 44 ms. Old and new conditions were also compared on random queues (three sources, one retired, all statuses, delayed rows, missing intermediate folders, names that look alike: `a`, `a b`, `ab`, `é`, `日本`), with the same set of claimable folders every time.
- **Alternatives rejected.** A stored `parent_path` column on `classify_queue` (a migration and a backfill for what one expression gives); a recursive or index range probe (the queue is indexed by `(source_id, path)` in the database collation, not in `C`, so a prefix range cannot use it).

### D272. `online` is the presence of a client; `daemon --presence` keeps it without serving files

- **Context.** `GET /api/v1/sources` always said `online: false` and the web UI printed "(offline)" for every source, although the relay already knew
  which sources have an attached client. A deployment that keeps `--max-downloads 0 --max-pulls 0` by policy (the NAS only scans) had no way to
  be seen as connected between two scans, since only a download attachment opened a stream.
- **Decision.** (1) `online` is `true` while a client holds an `Indexer.Attach` stream for the source id, authorized by its token. (2) A new client
  option, `cafi-client daemon --presence`, attaches when downloads are off: handshake with the capability `presence` alone (no `download`, no
  slot, no size limit), then heartbeats. The existing `Attach` RPC and messages are used: capabilities are strings, no proto change. (3) The relay
  accepts `presence` only alone and strictly, keeps a per-source count apart from the download sessions, and never lets it reach `Available`/`Open`
  nor replace or be replaced by a holder. (4) The client builds no pull server in this mode: requests for files get a refusal and nothing is read.
  (5) `online` is not widened: a `strategy=local` source has no client and stays `false`, `Local.Online` asks its fallback only (no query per source),
  and `availability.online_sources` and `/files/{id}/availability` keep meaning "an original can be served".
- **Why.** The flag has to mean what a user reads into it, and the policy "no content leaves the machine" has to be enforceable on the client whatever
  the server asks. Reusing `Attach` keeps the transport, the heartbeats (30 s, dropped after 90 s) and the reconnection backoff.
- **Alternatives rejected.** Deriving `online` from `last_seen_at` (it only moves at a scan: a stale, false positive); a new RPC or a status message
  (proto and generated code for what a capability string says); letting a presence be `download` with zero slots (the relay would list it as a holder
  and the client would still need a pull server); replacing the older presence of a source like downloads do (two live clients are both online; a
  count is simpler and cannot take a live client offline).
- **Operator.** `--presence` changes nothing unless `--max-downloads 0`; a server older than this change refuses the handshake
  (`FailedPrecondition`) and the client retries with its backoff, so the flag is safe to set before the server is upgraded.

### D273. An embedding batch renews its leases and stores each blob as soon as it is complete

- **Context.** `embed.Service.Step` claimed a batch of blobs (`locked_at = now()`), computed the vectors of **every** chunk of the batch, and only then stored them blob by blob. The sweep (`ReclaimStaleEmbeds`, every minute) puts back to pending any `processing` row whose `locked_at` is older than `Lease` (15 minutes), and nothing renewed the lease. With many chunks per blob a batch took longer than that: the rows were reclaimed under a live worker, its `StoreEmbeddings` got `ErrLostEmbedClaim` and stored nothing, and the blobs were claimed again and lost the same way. The embedding service was busy all the time, the `done` counter stayed at 0, and the log counted the lost claims.
- **Decision.** Two changes in `Step`, no schema, protocol or configuration change.
  1. **Lease renewal.** While `Step` works, a goroutine renews the leases of the batch every `Lease/3` (never at the start: a batch that finishes sooner writes nothing), with `RenewEmbedClaims`, one `UPDATE` that sets `locked_at = now()` on the rows that are still `processing` under the very `(blob_id, claim_id)`. A row that was stored, failed, released, reclaimed, re-queued by new content or claimed again by another worker is therefore never touched, and its old claim cannot revive it (the claim list is fixed, the conditions are in the statement). The goroutine stops with the context of the `Step` and `Step` waits for it before returning. A renewal that fails is logged and tried again at the next period (the lease has room for two misses). The sweep is unchanged: a worker that died or hung stops renewing, and its rows are reclaimed after `Lease`.
  2. **Per-blob storage.** A blob is stored (`StoreEmbeddings`, one transaction, claim checked first) as soon as all its chunks have their vectors, not when the whole batch is embedded, and a blob without any chunk at once. A blob whose chunk the service rejects is failed at that moment as before. Atomicity per blob is unchanged: a blob is never partly stored. If the service goes away later in the batch, only the blobs not stored yet are released (`ReleaseEmbed` and `HardFailEmbed` are conditional on the claim, which a stored blob no longer has), without counting an attempt.
- **Why the second change.** It is not needed to stop the reclaims, but it bounds what a crash or a cancellation loses to the unfinished blobs, frees the memory of the vectors as they are stored, and makes the throughput visible (the `done` counter moves during a long batch) instead of after hours.
- **Alternatives rejected.** Raising `Lease` or disabling the sweep (a dead worker would hold its rows for hours; the lease is a liveness bound, not a duration estimate); one renewal per claim at each chunk batch (a write per request on small batches); smaller claim batches by chunk count (the chunk count is only known after the claim, and a single blob can still exceed the lease); a `Touch` by the sweep (it cannot tell a slow worker from a dead one).

### D274. Only 400, 413 and 422 reject an embedding input; other client errors mean "service unavailable"

- **Context.** `embed.Rejected` was every 4xx that `Transient` did not name (it only named 408, 425, 429 and 5xx). A gateway answering 404 to everything (a route that was shadowed for a few minutes) made the worker treat each request as a verdict on its text: it halved every batch down to single chunks and failed 106 blobs (`HardFailEmbed`) instead of waiting. A 401 or 403 (a wrong or missing key) did the same.
- **Decision.** `Rejected` is true for 400 (malformed), 413 (too large) and 422 (the model's validation) only, the statuses of the supported APIs that speak about the input. `Transient` is true for every other 4xx as well as 408, 425, 429 and 5xx: the worker polls every `poll_interval`, no bisection, the rows go back to pending without an attempt. A 3xx that reaches the client stays neither. The error is not rewrapped: `cafi-server embed` (`RunOnce`) still returns it with its status and the service's (truncated) answer, and the worker logs it at each poll.
- **Alternatives rejected.** Counting an attempt for these errors (a configuration or routing fault would burn the attempts of the whole corpus); a list of "unavailable" 4xx (401, 403, 404...) with the rest rejected (the next unexpected 4xx would fail blobs again).

### D276. Fixture profiles (small, medium, large) and deliberately broken files

- **Context.** The fixture tree is 255 files in 167 directories (1.8 MB, measured): enough to test labels, too small to exercise
  a browser (no folder with more than a few dozen entries, no pagination, a handful of duplicate groups, no file a processor
  cannot read). A UI and the classification screens need a corpus with the shapes of a real archive, a small one for quick work
  and a big one that is awkward on purpose. The real instance the product is built for has about 1.2 M files, 735 k unique
  contents and 142 k folders (the redesign brief); that cannot be generated, scanned and processed in a bounded time on one
  machine, and nothing here claims to.
- **Decision.** `Options{Seed, Profile, Broken}` (`GenerateWith`; `Generate` is unchanged). `small` is the historical tree,
  byte for byte (the test compares manifests): every existing test and acceptance suite keeps its expectations. `medium` and
  `large` add a **bulk** to it (`bulk.go`, scale table in `profile.go`): photo events with near-duplicate variants and exact
  copies, flat folders of thousands of files, one folder per customer (thousands of sub-folders), supplier invoices by year,
  hundreds of projects sharing one `LICENSE`, chains of folders up to 26 levels, names in five scripts, names of 228 bytes,
  files without extension, zip archives. Everything is labelled in the manifest and is a pure function of the seed; pictures
  are drawn, encoded and decoded on every CPU and emitted in index order, so the output does not depend on scheduling.
  `--broken` (always on in `medium` and `large`) adds `Téléchargements/Interrompus/`: nine files damaged in nine ways
  (`FileLabel.Broken`), so processing errors come from real backend behaviour: against the reference toolchain five of them end in
  `failed` in the content queue (garbage, truncated and encrypted PDFs, truncated JPEG, corrupt PNG), four do not fail. The pictures of the bulk are 640x480 for events
  (a preview worth looking at) and 320x240 for the thousands of the phone import.
- **Measured** on this machine (24 CPUs, 30 GiB, local Docker, `cafi-client` and `cafi-server` + toolchain images built from
  this branch, ParadeDB 0.22.2, source strategy `remote`, one run each, nothing else loaded unless stated):

  | | small | medium | large |
  |---|---|---|---|
  | files / directories | 255 / 167 | 5,076 / 633 | 52,267 / 4,909 |
  | size on disk | 1.8 MB | 54 MB | 525 MB |
  | `cafi-fixtures` wall time | 1.35 s | 4.9 s (100 MB RSS) | 30.8 s (131 MB RSS) |
  | `cafi-client scan` of the source | 2.2 s | 27.8 s (4,836 files, an earlier build of the profile) | 206.9 s |
  | scan rate | | 174 files/s | 253 files/s |
  | most entries directly in one folder | | 689 | 6,821 |
  | deepest folder | | 16 levels | 28 levels |
  | exact / near duplicate groups | | 219 / 482 | 2,002 / 4,702 (largest exact group: 241) |
  | projects detected by the server vs the manifest | | 76 and 76 | 308 and 308 |

  Content extraction (the processors of `config/processors.toml`, toolchain image): about 6.6 blobs/s with the default 2 workers
  (medium, 1,081 blobs in the first 2.5 minutes), and **8.3 blobs/s with 8 workers and 8.4 with 20** on `large`: more workers
  did not help, so something other than the worker count limits it (not investigated here). At that rate the roughly 31,000
  blobs of `large` that the policy keeps take about an hour; the pull of all their contents into staging takes about 90 s with
  `concurrency = 6` and `max_transfers = 100000` (the reference `max_transfers = 1000` per sync session would need dozens of
  sessions). Server CPU was 244-377 % during extraction.
- **Why these sizes.** They are design parameters, not measurements of the product. `large` is about 4 % of the real instance's
  files and 3 % of its folders; it is the largest corpus that generates in half a minute, scans in under four minutes and fits
  in 525 MB, and it still has what breaks a naive screen: a folder of 6,821 files, 3,000 sibling folders, 28 levels, thousands of
  duplicate groups to page through. Doubling it would double every figure above and add no new shape. `medium` is what a demo needs
  to feel populated and finishes scanning in half a minute. Performance at a million files cannot be measured with it; that needs
  a corpus generated differently (a streaming generator that writes no files, or a synthetic database as `cafi-claimbench` does).
- **Pictures.** Distinct pictures are random scenes; among 2,340 of them (medium) the closest unrelated pair is 12 bits apart,
  against 20 in the small tree. The default grouping threshold is 6 bits, and the tests require 8 for the profiles, so no cluster
  is built across two pictures at the defaults.
- **Alternatives rejected.** Making the small tree itself bigger (it would invalidate every test's expectations and slow the short
  suite); a single `--scale N` multiplier (the shapes would not change with it: a folder of thousands of children does not come out of
  doubling a tree of dozens); keeping the damaged files out of the generator and breaking files in the demo repository (every
  deployment that wants to see an error state would repeat it, and the manifest could not label them).
### D277. The fake LLM can answer from a fixtures manifest, with deterministic noise

- **Context.** `cafi-fakellm` answers a classification request with a value generated from the response schema: confidence 0 (the
  schema's minimum), theme "exemple". An instance built on it (the demo environment of the web UI) has no usable classification: no
  right verdicts, no low-confidence ones, no disagreement, no synonym for the taxonomy to consolidate. The classification tests had
  their own manifest-reading oracle, private to `internal/classify`, with a constant confidence and no noise. `WithEmbeddingConcepts`
  existed in Go but not on the command line, so the theme labels of such an instance were never close to one another.
- **Decision.** `fakellm.Oracle` (in `internal/fakellm`, over `fixtures.Manifest`) answers folder and file requests from the manifest
  and is switched on with `cafi-fakellm --manifest` or `Server.UseOracle`. It sits at the *default* position (after the queue and the
  rules, before nothing), so scripted replies and faults still win. Requests are recognised by their response schema, not by prompt
  text, so a deployment's prompt overrides do not break it. Imperfection is explicit and seeded: `DisagreeRate`, `LowConfidenceRate`,
  `AliasRate`, `InvalidRate`; each is a hash of the seed, the folder and the purpose, so a retry, a second run and a second server agree.
  The embeddings get concept groups derived from the manifest's themes and single-word aliases (`Oracle.Concepts`), and script files
  accept `embedding_concepts`. Defaults on the command line are a plausible model (10 % wrong, 20 % unsure, 25 % synonyms, 2 % cut);
  the Go options default to perfect.
- **Why.** The brief for the demo is real backend behaviour, not mocks in the front end: the states of the review screens must come from
  the classification pipeline. The oracle is a few hundred lines in the fake, nothing in the product.
- **Alternatives rejected.** Scripting per-folder rules in a JSON script (`contains` matches the whole message, children names
  included, and 167 folders is a file nobody maintains); making the classify test helper public (it is a perfect model, and test code); a
  random answer instead of a hash (not reproducible across runs, so no stable demo state); using alias words at the embedding level only
  (the theme labels the model writes must differ for consolidation to have anything to do).
- **Not done.** The classify test helper `oracle()` is left as it is (constant confidence 0.9, files all "Divers"): several
  tests depend on those values.

### D278. `GET /folders/{id}/files` takes `order`, `mime_prefix` and `q`; `total` follows the filter and `order` echoes the request

- **Context.** The Explore screen of the redesigned UI lists the files of a folder and needs to sort them, show one kind of file and find a name inside a folder; the endpoint only paged in filename order (`cafi-webui` `docs/ia.md` §10, G4). The folder search (`/folders?q=`) and the global search (`/search`, `mime_prefixes`, path prefix) already exist but answer another question (all folders; a ranked cross-folder result window), so they do not replace a stable, exactly counted page of one folder.
- **Decision.** (1) `order` is `name` (default, byte order of the filename), `-size` or `-mtime`, the spelling of `/folders/{id}/children`; every order ends by the filename (byte order) and the row id, so offset paging is stable. (2) `mime_prefix`: the MIME type starts with the value (a literal prefix, `LIKE` with its wildcards escaped; the MIME type is stored as detected, so the match is case-sensitive like `filters.mime_prefixes` of `/search`); a file with no MIME type never matches. (3) `q`: the filename contains the value, case-insensitively, as a literal (`strpos(lower(..))`, as `/folders?q=`); no search index is involved because the set is one folder's direct files, already bounded by the folder and the scope. (4) `total` is the number of files that match the filters, so a client can page a filtered list; without filters it is still the folder's `direct_file_count` (no extra query), with filters it is one `count(*)` over the same predicate. (5) The `order` field of the answer now echoes the order used (`name` by default) instead of the fixed word `filename`, for consistency with `/children`; nothing in this repository read the old value.
- **Alternatives rejected.** Reusing `/search` with `path_prefix` (it is recursive, ranked, capped to a 10,000 window and cannot list one folder's direct files in a stable order); `order=mime` and a multi-valued `mime_prefix` (no screen asks for them: a client wanting two kinds makes two requests or filters the page it holds); keeping `"order": "filename"` (two names for the same order in one API); a window count in the page query (it returns no total when the offset is past the end).

### D279. A deep link is one request: `GET /sources/{code}/folder/chain`

- **Context.** Opening a tree on a deep path costs one request per level (`GET /folders/{id}/children` for each ancestor, 16 sequential requests for a depth-16 folder, `cafi-webui` audit F16). The IA proposal (`docs/ia.md` §10, G3b) was `GET /sources/{code}/folder?path=&ancestors=true`, or a `children_of=chain` variant.
- **Decision.** A new read-only endpoint `GET /sources/{code}/folder/chain?path=&order=&limit=` answers `{order, levels: [{folder, children, total}]}`: the folders from the top of what the caller sees down to the folder at `path` (the last level), each with its first `limit` (≤ 500, default 100) direct sub-folders in `order` (the values of `/children`) and the number of sub-folders (`total`). The first level is the source root, or, when the caller was given a subtree (a grant or a narrowed token), the topmost folder they see: the ancestors above it are never named. Every level is the same data as `GET /folders/{id}` and `GET /folders/{id}/children` would give, produced by the same scoped functions (`FolderAncestors` is one query for the whole chain; each level's sub-folders go through `ListChildFolders`, so the hidden subtrees are taken out of the figures as before). Not found, unknown source and statistics-not-built answers are those of `GET /sources/{code}/folder` (one shared lookup).
- **Why not a parameter of the existing endpoint.** `…/folder?ancestors=true` would make one URL answer two shapes (a `Folder`, or a `Folder` plus a list), which a typed client and the OpenAPI document cannot express without `oneOf`; a sibling resource has one schema, one test and one cache behaviour. It carries the sub-folders of every level, not only of the last one: a tree drawn open at each ancestor needs them all, and the siblings of the last folder are the children of the one above it.
- **Alternatives rejected.** Returning ancestors only (the client would still make one `children` request per level); returning every level's children without a bound (a flat directory of 100,000 sub-folders); positioning the requested folder inside a level's page (needs a rank per order and holes make it a second query; the client pages with `offset` when `total` exceeds what it holds).

### D280. The review list carries the reasons of each verdict, as `classification.reasons`

- **Context.** The Decisions list of the redesigned UI shows verdicts without their reasons; to read one the user had to open the folder (`cafi-webui` `docs/ia.md` §10, G7). The IA proposal was `reasons` (the first one) on the folder classification of `ReviewList`, or one `triage/cards/{id}` call per selected row.
- **Decision.** Each `classification` of `GET /classification/review` has `reasons`: all the reasons of the effective decision, or the note of a human decision that has no reasons (what `GET /folders/{id}/export` already prints). It is read for the page's decisions with one query (`DecisionReasons`, scoped like every decision read), after the page itself. The field is omitted when there is nothing to say and on every other endpoint that returns a folder (`/folders/{id}`, `/children`, the tree, projects, triage): those carry a classification on every row and would pay for text nobody asked for.
- **Alternatives rejected.** The first reason only (the list is the client's to truncate; the second reason is often the useful one, and a cut sentence is not ours to choose); adding the column to the folder query for all endpoints (a text array on every folder row of every tree level); one request per selected row (the N requests of rule 2 of `docs/ia.md` §9).

### D281. Duplicate clusters carry the caller's latest decision, and can be filtered by it

- **Context.** The duplicates screen of the redesigned UI lists the clusters still to decide first (`cafi-webui` `docs/ia.md` §10, G5; spec 10 §B). Decisions were readable only through `GET /duplicates/reviews`, keyed by a cluster key (the BLAKE3, or the digest of the sorted set of BLAKE3s) that a client cannot compute, so a list could not say which cluster was decided nor page "unresolved" ones.
- **Decision.** (1) `decision` (`review_id`, `action`, `plan_id`, `decided_at`, or null) on `DuplicateClusterRow`, therefore on the list, the cluster itself and the clusters of a blob. (2) `state=all|unresolved|decided` on `GET /duplicates/clusters`; `total` counts the matches and paging applies after the filter. (3) The default stays `all`: the existing web UI lists everything, and a default that hides clusters would change what an unchanged client shows; the redesigned UI asks for `unresolved` explicitly (ia.md said "unresolved by default"; it is a one-parameter difference for the client). (4) The cluster key is computed in SQL, in the same statement, with the exact rule of `tidy.clusterKey` (the distinct BLAKE3s of the live paths of the owner's members, whoever can see them: the digest alone when there is one, else the SHA-256 hex of the digests in byte order joined by commas), and the latest `dedup_reviews` row of the caller for that key is chosen first, then kept only if every location it recorded is visible to the credential (`db.DuplicateLocationsVisible`, as `Reviews` does): a decision a narrowed credential cannot fully see reads as none, never as an older one. (5) Only the caller's own decisions are read (`decided_by` = caller), as `GET /duplicates/reviews` does; `keep` (which names paths) is not repeated on the row. (6) The decision is joined to the page after paging, and to every cluster only when a state filter needs it.
- **Alternatives rejected.** Storing the key on `duplicate_clusters` at build time (a member losing its last live path between the build and the decision would make the stored key differ from the one `ResolveCluster` writes, and the decision would silently stop matching; computing it from the live paths is what the writer does); computing keys in Go for the page (cannot filter before paging); a join table maintained by `ResolveCluster` (a second source of truth for a fact `dedup_reviews` already holds and rebuilds do not touch).

### D282. The state of the scans of a source is recorded when a sync session opens and closes

- **Context.** The Activity and Home screens of the redesigned UI must say "a scan is running", "the last one ended at …", "it failed" (`cafi-webui` `docs/ia.md` §10, G1). The API only had `last_seen_at` (moved at a handshake), `online` and `folders_stale`; the sync stream is not persisted.
- **Decision.** Five columns on `sources` (migration 00091, with its `Down`): `sync_active` (sessions open now), `sync_started_at`, `sync_finished_at`, `sync_files_received`, `sync_error`; `GET /sources` exposes them as `sync: {state: idle|syncing, started_at, finished_at, files_received, error}`. (1) A session opens on the sources of its handshake (`source_code`, `source_codes`) and on any source it sends an event for, and closes exactly once, however it ends (a wrapper around the handler). (2) A *burst* is what the API describes: several sessions on one source (two clients) are counted with `sync_active`; the first one resets the counters and the error, the last one to close sets `finished_at`, the first failure of the burst is kept. (3) The scan ends at the client's `EndOfQueue`, not at the end of the stream: pulling contents afterwards is the extraction stage's work, shown by its queue, and would otherwise keep a source "syncing" for as long as originals are fetched. A stream cut before that (client gone, server error) ends with an error; an end of stream without `EndOfQueue` counts as clean. (4) `files_received` counts events recorded (upserts and deletions; a rejected event is not counted), written every `SyncProgressInterval` (10 s) while syncing and when the session ends: one `UPDATE` per interval, never one per event. (5) `error` is a class, never data: `grpc <code>` for a stream error (`grpc canceled`, `grpc unavailable`), `sqlstate <code>`, `timed out`, `internal error`, or `server restarted`. (6) `cafi-server serve` closes the sessions a previous run left open at start (`InterruptSourceSyncs`): their streams are gone with the process. (7) A caller who sees only part of a source (a grant on a subtree, a hole) gets the state and the times but `files_received: null`: the figure counts events of the whole source.
- **Alternatives rejected.** A separate `source_syncs` history table (nobody asked for history, and a "last session" row is what the columns hold; a table can replace them if history is wanted); deriving `syncing` from `last_seen_at` (it moves once, at the handshake); an in-memory registry served by the HTTP layer (lost at a restart, and not what a second replica would see); keeping a source "syncing" until the pull phase ends; per-event writes of the counter.
- **Operator.** Nothing to do: the migration runs at start. A source that was syncing when the previous server stopped shows `idle` with `error: server restarted` after the upgrade restart.

### D283. The dashboard says whether each queue moves: `last_progress_at`, `oldest_pending_at`, `awaiting_sources`

- **Context.** Queue counts do not say whether anything moves: 40 pending can be a busy worker or a dead one (`cafi-webui` `docs/ia.md` §8.3 and §10, G2). The Activity screen needs "active", "idle" and "blocked, and why".
- **Decision.** On `extraction`, `embedding` (when enabled) and `classification` of `GET /dashboard`: (1) `last_progress_at`: the latest `updated_at` of a row in status `done`; (2) `oldest_pending_at`: the earliest `created_at` of a row in status `pending`; both null when there is none. They are computed in the query that already groups each queue by status (`max(updated_at)`, `min(created_at)` next to `count(*)`): no extra scan of the queues on every poll. (3) A `failed` or `skipped` row is not progress (a stage that only fails is not moving, and the policy sweep touches skipped rows); a row `awaiting_source`, `processing` or `staging` is not "pending" (it is in flight or blocked for a stated reason). (4) `extraction.awaiting_sources`: for the blobs in `awaiting_source`, the sources of their live paths the caller may browse, each with `blobs`, `since` (the oldest `updated_at`, when the first of them began to wait) and `online` (same definition as `GET /sources`, read from the relay's memory), most blobs first. A blob with a visible copy in two sources is counted under both, since either client coming back wakes it (`WakeAwaiting`). (5) Everything is over the rows the caller can browse, like the counts: another person's queue, or the part of a source outside a narrowed credential, reads as empty.
- **Alternatives rejected.** A heartbeat table written by the workers (state to keep correct, and unreadable for a worker that died); `updated_at` of any row as "progress" (a failing or sweeping stage would look alive); a separate endpoint per queue (the screen polls the dashboard once); source codes as a plain string list (the screen needs the count and the age to rank the blockers).
- **Note.** `EmbedCounts` became `EmbedStats` (queue, vectors and activity in one value); the CLI's `EmbedCountsAll` is unchanged.

### D284. `GET /index/failures`: the failed rows of the three queues, as one cursor-paged list

- **Context.** The dashboard only counts failures; the Activity screen has to say which file failed, at which stage, why and how many times (`cafi-webui` `docs/ia.md` §10, G3; spec 03 §3.5). The data is in the queue rows (`status = 'failed'`, `attempts`, `last_error`, `updated_at`).
- **Decision.** (1) One list over the three queues that keep failures: extraction (`index_queue`), embedding (`embed_queue`, active model) and classification (`classify_queue`); `stage` narrows it and `source` limits it to one source's files or folders. Fields: `stage`, `source`, `path`, `path_count`, `blake3`, `size`, `mime_type`, `attempts`, `error`, `last_attempt_at`. (2) A blob has no single path: `path` is its first live path the caller can browse (source code, then folder, then name, byte order) and `path_count` says how many there are; a blob with no visible live path does not appear, so a failure never reveals a file the caller cannot see. A classification failure is about a folder: its path, and null blob fields. (3) Order: `last_attempt_at` (the row's `updated_at`) newest first, then the stage name, then the row (blob id, or source id and path), all descending but the stage: a total order, so a keyset `cursor` (an opaque base64 JSON of the last item's position) never repeats or skips a row even when rows fail between two pages. Each stage is read with its own keyset condition and a limit, then merged in Go: three small queries, no `UNION` over differently shaped rows. (4) `total` counts all matches whatever the page (one `count(*)` per stage, the same visibility condition as the dashboard). (5) `error` is cut to 500 characters in SQL (`left(...)`): it is the stage's own message, which can quote a path or a tool's output, and is therefore shown only to callers who can browse the file; the logs are unchanged (no path in them). (6) Capability `index.failures`. Nothing here retries or clears a failure: that is the pipeline's and the operator's job.
- **Alternatives rejected.** One endpoint per queue (the screen shows one list with a stage filter); offset paging (the list moves while the screen is open); a `failures` table fed by the workers (a second copy of what the queue rows say, to keep correct on every retry); returning every path of a blob (unbounded: `path_count` is enough, `GET /blobs/{blake3}` has the rest); the embedding failures of every model (only the active one is being worked on).

### D285. Taxonomy edits can be previewed (`dry_run`) and undone (`taxonomy_changes`); categories can list their nearest names

- **Context.** The taxonomy screen merges categories, moves labels and runs consolidation without telling beforehand what moves, and nothing can be put back (`cafi-webui` `docs/ia.md` §10, G6). Decisions have an undo (`decision_undos`, batches); taxonomy edits had none.
- **Decision.** (1) **Preview.** `?dry_run=true` on `POST /taxonomy/consolidate`, `/taxonomy/categories/{id}/merge` and `/taxonomy/labels/move` answers what the call would do and changes nothing. All three speak one vocabulary: `moves`, a list of labels each going `from` a category (null: none) `to` a category (null: none) with the `folders` that carry it, and for a merge the `removed_category`. A category a consolidation would create has id 0. Merge and move preview only what the caller can browse (labels used under visible folders, their counts); the merge itself still moves every label of the category, as before. A consolidation preview needs the same credential as the run, and writes only the cache of label vectors the run writes too. (2) **Undo.** Merge and move are recorded in `taxonomy_changes` (migration 00092) with what they overwrote: the removed category (id, name, status, dates) and the labels it held with their pin and similarity; or the label's previous category, spelling, pin, similarity and whether it had a row. `POST /taxonomy/changes/{id}/undo` re-creates the category under its old id, and puts back each label that is still where the merge put it; labels moved since stay (`skipped`). It refuses with 409 when that would be a guess: already undone, the name or id is taken, the target is gone, a moved label moved again. A change is its owner's (the taxonomy is personal): another user's id is `404`. Consolidation is not recorded: it only proposes pending categories, which can be rejected. (3) **Answer of merge and move.** They now answer 200 with the change (and `undo_id`) instead of 204, so a client can say what moved and offer "Undo"; the shipped client accepts any 2xx there. **This changes the status of two existing endpoints and is a breaking change for API clients that only accept 204**; it is called out in `docs/api.md` and in the PR. (4) **Similar categories.** `GET /taxonomy?similar=N` adds to each category the N other categories whose names are closest by the cosine of their embeddings (`similar_categories`: id, name, similarity). It is opt-in because it embeds names that are not cached yet; when the embedding service is missing or does not answer the lists are left out and the rest of the taxonomy is returned. The server picks no threshold: the cosine is given, the client decides what is "close".
- **Alternatives rejected.** Keeping 204 and returning the undo id in a response header, or in a separate `GET` of the latest change (a header is easy to lose behind proxies and client wrappers, a separate `GET` is racy when two edits are in flight, and either way the UI would need a second call for the "what moved" data it wants for its confirmation message; the cost of 200 is the contract change above, accepted because no other consumer than the shipped client is known in this repository); a global `dry_run` middleware (each operation's preview is its own computation); undoing only the latest change (conflict checks are enough and let an older merge be put back when nothing touched it); recording consolidation (a run can attach hundreds of labels, and rejecting a category already reverts a proposal); a fixed similarity threshold for `similar_categories` (consolidation's 0.88 is for attaching labels, not for suggesting merges).

### D286. `ETag` / `If-None-Match` on `/dashboard` and `/sources`: a digest of the body, computed after the queries

- **Context.** The Activity screen polls the dashboard and the source list (`cafi-webui` `docs/ia.md` §10, G8). Most polls return the same bytes.
- **Decision.** Both answers carry a strong `ETag` (the first 16 bytes of the SHA-256 of the exact JSON body, hex, quoted) and `Cache-Control: private, no-cache`. A request whose `If-None-Match` lists that tag (weak `W/` prefix ignored, or `*`) gets `304` with no body. The server still runs the queries: the tag saves the transfer and the client's parse and re-render, not the database work. Because the tag digests the caller's own answer, it follows every field (`online`, counters, the activity timestamps of D283) without a separate version counter to keep correct, two callers get the same tag only for byte-identical answers (never a `304` on somebody else's view), and it reveals nothing about the data. `writeJSONRevalidated` (`internal/httpapi/etag.go`) is generic: other read endpoints can adopt it.
- **Alternatives rejected.** A version counter or `max(updated_at)` per table as the tag (it would skip the queries, but every writer of every table the answer reads must bump it, or the screen shows stale data: a bug that stays silent); a short `max-age` (a stale dashboard that looks live); weak tags (the body is byte-exact, a strong tag is true).

### D287. A standalone fake OIDC provider: `internal/oidcfake` core, `internal/oidctest` wrapper, `cmd/cafi-oidc-fake`

- **Context.** Demos and manual tests of single sign-on need an OIDC provider that runs without Authentik. `internal/oidctest` was one, but it was only reachable from tests: its constructor took a `testing.TB` and started an `httptest` server.
- **Decision.** (1) The provider moves, unchanged in behaviour, to `internal/oidcfake` (no `testing`, no `net/http/httptest`: `go list -deps ./cmd/cafi-oidc-fake` has neither), constructed from a `Config` and served through `Handler()`. `internal/oidctest` becomes a 30-line wrapper (embedding the provider, adding the `httptest` server and cleanup); no test changed. (2) `cmd/cafi-oidc-fake` serves it. For a tool that signs anyone in, it is safe by construction: no default client secret, account or redirect (it refuses to start without `-client-secret`, one `-user` and one `-redirect-uri`); `redirect_uri` must match one given exactly (`AllowedRedirects`; tests leave it empty); it signs with keys drawn at start, because the seeded test keys are public in the source and would let anyone forge tokens for a deployment trusting it; it logs a warning at start; with several accounts and no `login_hint`, `/authorize` shows a chooser (`Interactive`). (3) Docker target `cafi-oidc-fake`, placed above `cafi-server` (which stays the last stage, hence the default target). It is not in `compose.yaml`, not in the release workflow's matrix (never published) and not in any configuration; the README and `docs/testing.md` say demo/testing only.
- **Alternatives rejected.** Making `oidctest.New` skip `testing` (it needs `t.Cleanup` and `httptest`, and `httptest` registers a flag in every binary that links it); writing a second, smaller provider (two fakes to keep in step with the real flow, when this one is already exercised by the I1 tests); building the fake into `cafi-server` behind a flag (a production binary that can sign anyone in, one configuration mistake away from being on); publishing the image (it would be pulled into a deployment because it exists).


### D288. A `huge` fixture profile: about a million tiny files, summary instead of labels, metadata only

- **Context.** The UI has to stay usable with more than a million files (the redesign brief: about 1.2 M files, 735 k unique contents, 142 k folders on the real instance; figures of the brief, not measured here). The largest profile, `large` (D276), has 52,267 files. Nothing showed what a 1 M-file index does to the browser, the search, the duplicate and triage lists.
- **Decision.** `cafi-fixtures --profile huge [--scale F] [--dry-run]` (`internal/fixtures/huge.go`, `GenerateHuge`). (1) Files are tiny: 48 B to about 16 KiB of text derived from a content number, about 1% empty; no picture, no PDF. (2) The shape is chosen to hurt, with design parameters (not a model of any real tree): photo events by year (one in twelve also copied whole), 44,000 customer folders under one folder, five flat dumps of 15,000 to 80,000 direct children, suppliers by year and month, 1,500 projects sharing a `LICENSE` and a `.gitignore`, 1,500 chains of generic folders 6 to 32 levels deep, names in other scripts (about 3% with a non-ASCII byte) and names over 200 bytes (about 0.2%). Many contents recur (copies in backups, downloads, mail, templates). (3) It is a pure function of `(--seed, --scale)`: the planner is single-threaded and seeded, the writers only differ in completion order; a test generates twice and compares paths, sizes, times and bytes. (4) No label manifest: one entry per file does not fit in memory at this size and nothing could check it; the output is a summary (`HugeSummary`: counts, duplicate clusters, largest folders, depth), and a test checks the summary against what is on disk. (5) Metadata only: extraction, embedding and classification of a million blobs are out of reach on one machine; run the server without `CAFI_PROCESSORS_FILE` and build the duplicates from the hashes (`cafi-server duplicates build`).
- **Measured** (one run each, seed 42, scale 1; machine: 24 CPUs, 30 GB RAM, Btrfs on LUKS; Postgres is `paradedb/paradedb:0.22.2-pg18` in Docker with its default settings, cafi-server and cafi-client built from `demo-integration` as of D287):
  - Planning only (`--dry-run`): 6 s. Generation: 49 s wall (48 s user, 84 s sys). Output: 995,822 files (8,648 empty), 110,495 directories, 826,964,195 bytes, 681,829 distinct contents, 169,977 duplicate clusters holding 483,970 files, 6 directories with more than 10,000 children (the largest 80,000), depth 34. On disk 789 MB apparent, 4.1 GB by `du` (a block per file).
  - Scan (`cafi-client scan`, 4 hashing workers, default; it was interrupted once at 56k files and resumed, state kept): 4 min 02 s + 1 h 35 min 54 s = 1 h 40 min for 995,822 files (about 165 files/s on average; the rate fell from about 280/s at the start to about 150/s, [INFERENCE: the server also rebuilds the folders periodically during a long session (`sessionEnded`, `internal/server`), a candidate cause of the slowdown; not isolated]); client memory peak 570 MB. Server side afterwards: 995,822 paths, 681,829 blobs, 110,485 folders (the summary counts 10 more directories than the index has folders [not investigated]), database 990 MB. The folder rebuild that follows the end of the session took about 50 s. `duplicates build`: 59 s, 169,976 clusters, 475,322 members, 233.1 MiB reclaimable.
  - The latencies of the API endpoints on this corpus are in the decisions that followed from measuring them: D289 (pool settings), D290 (duplicate clusters), D291 (folder decisions), D298 (dashboard), D299 (an index by date).
- **Alternatives rejected.** Raising `large`'s counts (the label manifest and the in-memory builder would not survive 1 M files, and its pictures cost minutes per thousand); real-looking content (days and tens of GB for a result nobody can check); a generator streaming labels to disk (a second manifest format to keep correct, for an oracle the huge profile has no use for).

### D289. The server's sessions run with JIT off and custom plans

- **Context.** Two effects seen on the ~1 M-file corpus of the `huge` profile (D288), both with PostgreSQL's defaults:
  - *JIT.* `GET /triage/queue` answered in 2.5 s with `jit = on` and 0.9 s with `jit = off`, same server, database and request (curl, two requests each: 2.55 s and 2.52 s against 0.96 s and 0.90 s). The planner's cost for the queries that walk every folder is above `jit_above_cost`; `auto_explain` showed about 1.7 s of JIT time (inlining, optimisation, emission) on one such statement. The dashboard and the review list did not move.
  - *Generic plans.* `GET /folders/{id}/files?order=name` on a folder of 80 000 files took 57–76 ms for the first four requests of a connection and 414–459 ms from the fifth on (curl, same connection pool). pgx prepares each statement; PostgreSQL plans the first five executions with the actual parameters and then may switch to a generic plan. The generic plan is a nested loop planned for 40 rows (`rows=40` on `file_paths_source_folder_idx`) that did 80 000 primary-key lookups in `blobs`; the custom plan does not.
- **Decision.** `db.NewPool` opens the pool of `cafi-server` and sets `jit=off` and `plan_cache_mode=force_custom_plan` on every session, unless the connection string sets that parameter itself. The queries of the API are short and their cost depends on the value of the parameters (a folder, a prefix, a user's number of decisions); planning each one costs far less than a wrong plan.
- **Alternatives rejected.** `ALTER DATABASE … SET` or `postgresql.conf` (the server cannot make sure of it for a database it does not administer, and the setting is lost with a restored dump); raising `jit_above_cost` (a threshold to tune, no benefit on these queries); the simple query protocol (loses prepared statements for the queries that do not suffer from this).

### D291. The decisions of many folders are read in one pass, those of a page are looked up

- **Context.** The effective decision of a folder (a human one first, the owner's first under `owner_priority`, then the latest, undone ones ignored) was a `LEFT JOIN LATERAL` evaluated per folder. For a query that reads a large share of the folders (the dashboard's classification progress, the review counts and lists, the triage queue) that is one index lookup per folder: 17 microseconds each once decisions exist, 1.7 s for the folders of the 995,822-file corpus (`EXPLAIN ANALYZE` of the progress aggregate: 1738 ms with the lateral, 453 ms with the pass below). The `children` list of a folder of 44,000 subfolders and the review lists paid it for every row they sorted, though they return a page of 50.
- **Decision.** (1) `FolderDecisionsCTE` computes the decision of every folder of the scope's sources in one pass (`DISTINCT ON` in the same order as the lateral) and the queries that scan many folders join it by hashing; point lookups (one folder, a page already chosen) keep the lateral. (2) Lists that can be paged first (`ListChildFolders` when the order does not depend on the decision, the decision-free filters of `ListReview`) choose their 50 folders, then look their decisions up.
- **Measured** (`/tmp`-local harness, 50 requests after 5 warm-ups, p50/p95 ms, warm, the corpus above with 77,412 synthetic decisions inserted by SQL for this measurement, source `llm`, prompt version `synthetic-perf`; "before" is the unmodified `b8a4364`, "after" the integration build with D289, D290, D291): children of a 44,000-subfolder folder 700/771 → 47/51; review `all` 6193/6387 → 532/719, `unclassified` 6075/6410 → 1221/1468, `needs_review` 6508/6721 → 1110/1249; triage queue 4008/4249 → 972/1025, with `min_bytes` 3883/4076 → 911/948; dashboard 4719/4974 → 2226/2451 (1555/1616 with D298). Part of the review and triage gain is D289 (JIT off).
- **Not solved.** The review lists, the triage queue and the dashboard still pay about 0.25 s per read of the current decisions of all folders (the `DISTINCT ON` over the decisions table sorts every decision of the source). Removing it takes a stored current decision per folder, kept up to date where decisions are written and undone; it is a schema and invariant change that is proposed, not made here.
- **Alternatives rejected.** A view over `current_decisions` (the same pass, hidden); caching per caller (staleness while a user reviews).

### D299. An index for the files of a folder by date

- **Context.** On the 995,822-file corpus, `GET /folders/{Mail/export, 80,000 files}/files?order=-mtime` took 544 ms at p50 and 734 ms at p95 (50 requests, warm). `EXPLAIN (ANALYZE, BUFFERS)` of the query: an index scan on `file_paths_source_mtime_idx` over the whole source, filtering the folder's rows (`Rows Removed by Filter: 411879` to return 42 rows, 1.31 s on a cold cache), because the planner assumes the folder's rows are spread evenly through the source's dates.
- **Decision.** A partial index `file_paths (source_id, folder, mtime DESC) WHERE deleted_at IS NULL` (71 MB on that corpus). The same query: `Execution` 0.93 ms in `EXPLAIN ANALYZE`. The other orders already had a way: `name` the unique `(source_id, folder, filename)` index, `-size` the blob size index.
- **Alternatives rejected.** Rewriting the query to hide the source index from the planner (a hint that breaks on the next planner change); an index including `filename` and `id` for a fully ordered scan (a third of the size again for a tie-break that the incremental sort already handles).

### D290. The list of duplicate clusters reads the stored figures while they hold

- **Context.** On the ~1 M-file corpus of the `huge` profile (D288; 169,976 clusters, 475,322 members) `GET /duplicates/clusters?state=unresolved` took 9.0 s at the median (p95 9.9 s; 50 requests after 5 warm-ups, warm). The plans (`auto_explain`) showed three costs: the visibility test of every member (`EXISTS` over `file_paths` with `m.file_path_id IS NULL OR fp.id = m.file_path_id`, which the planner ran as a semi-join hashing all 995,822 paths: about 4.4 s of 5.9 s), the same pass run twice (once for the total, once for the page), and, with decisions, the cluster key computed for every cluster (D281).
- **Decision.**
  - The member test is written as two branches (`CASE WHEN m.file_path_id IS NOT NULL THEN` a primary-key lookup `ELSE` the lookup by blob), so each branch has an index. On the same corpus, forced onto this path with `source=home`, the first page took 4.7 s instead of 12.5 s with the old query (single requests, curl).
  - The total comes with the page (`count(*) OVER ()` before the limit): one pass, not two. A page past the end carries no total, so that case counts separately.
  - When the figures stored with the build are exactly what the visible members would give, the list reads them from `duplicate_clusters` (which holds the member count, reclaimable bytes, distance and original blob) and does not visit the members. That is the case when the caller sees, whole, all of their own active sources and nothing else, asks for no source, and none of their sources has changed its paths since the build (`sources.index_changed_at` is not after `duplicate_builds.built_at`). Otherwise the figures are computed from the live paths, as before. On the corpus the stored path and the live path return the same 100 clusters for both orders (compared byte for byte). Measured the same way as the baseline, with the stored path: `order=reclaimable` 9042/9883 ms → 154/207 (p50/p95), `order=members` 8992/10884 → 108/116, `offset=100000` 9051/9217 → 196/219, `kind=exact` 8887/9272 → 111/124.
  - `state=unresolved|decided` does not join the decisions when the caller has none: nothing is decided then.
- **Alternatives rejected.** An index only (the cost is the pass over the members, not the sort); caching the figures in memory (they would need the invalidation that `index_changed_at` already gives, in a second place); always reading the stored figures (a path deleted since the build would still count in a list that the cluster page contradicts).
- **Limits.** After a rescan that changed paths the list is computed live (4.7 s on this corpus) until the next `duplicates build`.

### D293. A cluster decision replaces the previous one; `retract` takes it back

- **Context.** `ResolveCluster` only added: a `keep_all` after a `keep` left the first operations `accepted` in the plan (seen in the demo, exact cluster 36), and nothing could take a decision back. Spec 10 §B says a decision is the owner's and survives rebuilds, spec 09 that a revision is immutable and later changes never alter it.
- **Decision.**
  - Any new decision (also `keep_all`, `not_duplicates`) first withdraws the caller's active `delete_copy` operations of this cluster (found by `rationale.cluster_key`, which survives rebuilds, in their own non-quarantined plans) that the new decision does not repeat: state `rejected`, a `rejected` event with reason `decision_superseded`, the plans recomputed. Operations the new decision repeats are left alone, so the same decision twice is still a no-op (`already_planned`).
  - A new action `retract` withdraws the operations and records a review row (migration `00093` widens the check constraint; `dedup_reviews` stays append-only). The latest row being `retract` reads as "no decision" in the cluster list and detail (`decision: null`, `state=unresolved`), in `GET /duplicates/reviews` and in `clusters_resolved` of the triage stats. Retracting with no decision is `409`.
  - An operation an approved revision carries (it has an `approved` event) is never withdrawn: the revision is immutable and the executor would still do what it says. It is counted in `operations_approved`; a `keep` that would keep a path such an operation quarantines is `409`, because the two would contradict each other.
- **Alternatives rejected.** Deleting the review rows (the table is append-only on purpose); withdrawing approved operations too (it would not change the revision, only hide it); making the client reject each operation (it cannot know which operations a cluster created).
- **Migration down.** Drops the retraction rows (they cannot satisfy the old constraint); the decisions they took back stay.

### D292. Listing the folders of a theme: `category_id` and `label` on the review list

- **Context.** The UI shows a category with its labels and use counts (`GET /taxonomy`) and needs the folders behind a count, paged and scoped to what the caller sees.
- **Decision.** `GET /classification/review` takes `category_id` (a category of the caller's own taxonomy; another user's or an unknown id is `404`) or `label` (not both: `422`). The folders listed are those whose effective decision carries one of the theme spellings that fold (`classify.Normalize`) to a label of the category, or to the label. The match is done in Go on the spellings the caller sees (`VisibleThemeUses`, the figures the taxonomy shows) and passed to the query as `cd.theme = ANY(...)`, so a category lists exactly the folders its `uses` count. `counts` follow the theme; the other filters, `source`, `path`, `kind`, `limit` and `offset` combine with it.
- **Alternatives rejected.** Reproducing the folding in SQL (`theme_key()` is a different, older rule: plurals and accents but not the same table, so the list could disagree with the count); a new endpoint (the review list already has the folder shape, scope, paging and counts).

### D294. Pending rows that only a client can supply are named on the dashboard

- **Context.** On a `done` demo, five extraction rows (the damaged files of `Téléchargements/Interrompus`) stayed `pending` for good after a server restart, with no `awaiting_source` and no error. Read-only look at that database: `attempts = 0`, `route = -1` (no local copy: only a client can supply the bytes), no back-off (`available_after` in the past), no `last_error`, and an `updated_at` equal for the five within 60 ms, which is the stamp of `ResetInFlight` (a restart puts back to `pending` what was being fetched); the source is a pulled one (`strategy 2`). So they are correct: the bytes of a pulled source only move during a session that the client opens (`Drain`), and nothing had opened one since. `[INFERENCE]` that a restart happened at that moment: the server's earlier logs were gone with the container; the other writers of that stamp (`Release`, `WakeAwaiting`) are session-driven too. The dashboard had no way to say it: `awaiting_source` is set only when a pull is attempted.
- **Decision.** `extraction.waiting_for_client` lists, like `awaiting_sources`, the visible sources of the `pending` blobs with `route < 0`: count, since when, and whether a client is attached. The queue counts and `awaiting_sources` do not change.
- **Alternatives rejected.** Marking those rows `awaiting_source` at restart (it is a state the clients' sessions already wake: `WakeAwaiting`; it would hide that they were never tried); the server starting a session (the client is the one that connects).

### D295. The embedding service's availability is the outcome of the workers' own batches

- **Context.** The dashboard said whether the classification endpoint answers (`llm.state`, recorded by the classification worker) but nothing about the embedding service: an embedding queue that does not move could be a dead service or a slow one, and a user could not tell.
- **Decision.** The embedding worker records after each batch whether the service answered (a refusal of an input, or an answer of the wrong size, is an answer; a failed call is "down"; a shutdown is neither), in the one-row table `embedding_service_state`, and the dashboard shows it as `embedding.service` in the shape of `llm`. The write happens on a change and then at most once a minute, so a busy worker pays one write a minute at most; nothing polls the service. The `last_error` is a fixed sentence and `endpoint` keeps scheme and host (`aiconfig.PublicEndpoint`, formerly private to the classifier), because the service's own text and URL can carry credentials.
- **Alternatives rejected.** A probe request from the API or a timer (a request the user did not cause, to a paid service, on every dashboard load); reusing `llm_state` with a pseudo-owner (it is per user and tied to `users`).

### D296. A failure's text hides the server's directories, and its class is recorded, not parsed

- **Context.** `GET /index/failures` returned the raw error of the stage: for an extraction, the tool's own message, which carries the server's staging and temporary paths. A client wanting to say "this file is encrypted" or "the tool timed out" could only match text.
- **Decision.** (1) The API replaces any path under the server's own directories (`CAFI_STAGING_DIR`, `CAFI_PREVIEWS_DIR`, the temporary directory) by `<server path>` before it cuts the text to 500 characters; it reads more from the database so that a path at the cut is not left half visible. The stored text is unchanged, so rows recorded earlier are scrubbed too, and the raw text stays available to the operator (the server's own logs, at the existing verbosity). The user's own paths are kept: they are what the user is looking at. (2) A nullable `error_class` is stored next to `last_error` (`index_queue`, `embed_queue`) where the failure is recorded, from the Go error (`processors.ErrTimeout`, `ErrOutputLimit`, `ErrToolMissing`, the new `ErrNoOutput`, `exec.ExitError`, `staging.ErrChanged`, `ErrUnsafePath`, `fs.ErrNotExist`), never from the text. The vocabulary is in the OpenAPI description. A failed processor run is `tool_error` whatever the file's fault (encrypted, damaged, unsupported): the tools do not tell them apart in a form that is not their text, so no finer class is offered. When several processors fail on a blob, the class is that of the first. Classification and rows that failed before the column exist have `null`.
- **Also (the `attempts` question).** `attempts` counts retries a row used. `MarkFailed` is for failures that are final at the first try (a processor failed on these bytes; a path was refused), so such a row is `failed` with `attempts` 0 by design; it is documented in `docs/api.md`.
- **Alternatives rejected.** Parsing the text for a class (brittle across tools and languages); replacing the text by the class (the text is what an operator needs); scrubbing at write time (loses the raw record and does not fix existing rows).

### D298. The dashboard runs its aggregates side by side

- **Context.** `GET /dashboard` ran its six reads one after the other (index stats, classification progress, folder count, embedding stats, rescan, model state). On a million files each of the first two is a scan of seconds; the dashboard took their sum.
- **Decision.** The independent reads run in an `errgroup` (the connections come from the same pool; the first error cancels the others), so the dashboard takes as long as its slowest read. Measured on the 995,822-file corpus with 77,412 synthetic decisions (`curl`, 8 requests after a restart, same database, binary of the integration branch with and without the change): 2.13 to 2.50 s before, 1.52 to 1.79 s after. The remaining time is the one slowest read, the per-folder current decision of `ClassificationProgress` (see D291); only a stored current decision removes it.
- **Alternatives rejected.** Caching the dashboard for a few seconds (stale counts while a user watches a queue move, and per-user scopes make a cache per caller).

### D297. The fake embeddings give the labels of the manifest themes structured closeness

- **Context.** `Oracle.Concepts` (D277) mapped single-word aliases to the first word of a theme: a multi-word wording ("Voyage au Japon", "Impôts locaux") only shared words by accident, and two related themes had a cosine of about 0, so the taxonomy and the "similar categories" list had nothing to show in a demo.
- **Decision.** `Oracle.ConceptMap` maps every label of the manifest (theme name or alias, as a normalized phrase) to two tokens, its theme and its family, and `EmbedWith` replaces a text that is exactly a known label, or a known word of a longer text, by the tokens it stands for. Themes that share a label form a family; a label that several themes claim as an alias means the family's head (the theme most others use as a label). Results (tested): labels of one theme cosine 1; two themes of a family 0.5; different families 0. 0.5 is deliberate: with the default taxonomy `similarity` it proposes, never merges.
- **Alternatives rejected.** Word-level groups only (cannot make "Voyage au Japon" equal "Japon"); one shared token for a whole family (the cosine of two trips would be 1 and the taxonomy would merge Japon and Corse).

### D301. The current decision of every folder is stored, as a derived table kept by triggers

**Maintainer review needed: new invariant.**

- **Context.** D291 left every read of the current decisions of all folders (dashboard progress, review lists, triage queue and coverage) at about 0.25 s of `DISTINCT ON` over the whole decisions table (77,412 synthetic decisions in the huge corpus). The user authorised a stored current decision on the condition that it stays a derived, rebuildable structure.
- **Decision.** Migration `00097` adds `folder_current_decisions (source_id, path, decision_id)`, one row per folder that has an effective decision. `decisions` (append-only) and `decision_undos` stay the source of truth, and the rule is unchanged (the view `current_decisions`: a human decision first, the owner's first under `owner_priority`, then the latest, undone ones ignored). The row of a folder is recomputed by `refresh_folder_current_decision` in the transaction that writes the decision or the undo, from three triggers: `AFTER INSERT` on `decisions` (folder nodes), `AFTER INSERT` on `decision_undos`, and `AFTER UPDATE OF decision_policy, retired_at` on `sources` (the two things that change the order for a whole source; the owner of a source cannot change, D240). Triggers rather than application code, so a path that writes a decision tomorrow (or by hand) cannot forget it. Writers of one folder are serialized with a transaction advisory lock on `(source_id, hashtext(path))`: without it two concurrent writers each compute the winner without the other's uncommitted decision and the later commit can store the older one (the test `TestStoredCurrentDecisionOfAFolderDecidedConcurrently` fails without the lock). A deletion of a source or a decision cascades to the table. The backfill is `rebuild_folder_current_decisions()`, the same function `cafi-server classify rebuild-current [--source S]` runs, and `--check` counts the folders where the table differs from the history (0 when exact, it changes nothing). `Down` drops the triggers, the functions and the table.
- **What is read from it.** `FolderDecisionsCTE` and `FolderDecisionLateral` (the dashboard, review, triage queue and coverage, children, folder cards, the tidy staleness sweep) and the two human-decision sets of the triage queue and coverage. The review flag (`review_flags.flagged_at > created_at`, a person's verdict that changed on disk since) is still joined at read time: it is not a decision and changes on its own schedule. The readers of the `current_decisions` view that are not on the hot paths (taxonomy, signatures, `classify correct` lookups) are unchanged.
- **Test.** `TestStoredCurrentDecisionsFollowTheHistory`: twelve seeded random histories of 60 steps (model verdicts, a person's verdicts by the owner and by someone else, alone and in batches, file decisions, repeated writes, undo, batch undo, policy changes) with the table compared to the view `current_decisions` after every step; the rebuild repairs a deleted row and a wrong one. Verified that it fails when the undo trigger is removed.
- **Measured** (same harness, 50 requests after 5 warm-ups, p50/p95 ms, warm; the huge corpus, 77,412 synthetic decisions, one source; "before" is the integration build with D289 to D299 and no stored table, "after" adds this change; `top` showed no busy process when the run started, `uptime` a 1-minute load average of 8.98 from the work just before): dashboard 1555/1616 → 685/914; review `all` 532/719 → 325/360, `unclassified` 1221/1468 → 579/637, `needs_review` 1110/1249 → 446/551; triage queue 972/1025 → 409/464, with `min_bytes` 911/948 → 347/366. Migration `00097` took about 4 s on this corpus (77,412 decisions; the goose timestamps of 00096 and 00097 are 4.05 s apart, and a re-run of `migrate up` after a `migrate down` took 5.9 s wall including process start). `classify rebuild-current` took 6.8 s wall on it.
- **Cost.** One indexed query per folder decision written, and one per undo.
- **Not solved.** The dashboard still takes about 0.65 s for the count and size of the blobs that have a visible path (`blobs b WHERE EXISTS (SELECT 1 FROM file_paths ...)`, a semi-join over the 995,822 paths). No cheap rewrite found: the same query with `work_mem` at 64 MB took 781 ms against 625 to 693 ms at the default 4 MB, with hash and merge joins disabled 729 ms. Counting by owner would include blobs whose paths are all deleted, which the dashboard does not count today; keeping the figure in a counter is a different change.
- **Alternatives rejected.** A materialized view refreshed periodically (stale after every decision, which is what a review session produces); recomputing in the application after each write (a new write path silently skips it); storing the kind and theme in the table (a second copy that can drift from the decision itself; the pointer is enough and the join is a primary-key lookup).

### D300. Documents say what the code does about unknown, grants and groups

- **Context.** Spec 10 gave the triage key `u` ("unknown, also clears the theme") although `POST /triage/decisions` refuses `unknown` (D163, with D79: `unknown` is the model's "no usable answer", never a person's verdict). `docs/testing.md` described tests of group grants, a partner with user denies, disagreements between people, `owner_priority` and the commands `group`, `grant`, `policy`, none of which exist since D240-D241 (migration 00080); `docs/architecture.md` listed groups and grants under I2.
- **Decision.** The docs are changed to match the code, each point checked against the test or command it names: spec 10 has no `u` key and says why; `docs/testing.md` describes the leak matrix as it is (a partner owning another source, a stranger, narrowed tokens, spaces), the attribution tests that exist, and the commands that exist; `docs/architecture.md` marks the superseded parts of I2 and I3. Spec 11 already carries its "superseded in part" notice.
- **Not changed.** The `sources.decision_policy` column and its use in the current-decision view are still in the schema; with one decider they have no effect, and removing them is a change to the schema, not to a document.

### D302. Rebuilding the filename search index is an operator note, not a command

- **Context.** On the huge fixture profile (995,822 paths) dropping and recreating `file_paths_search_idx` made filename searches 2 to 3 times faster (`IMG_1234` 356/506 to 107/118 ms p50/p95), see the note in `docs/api.md`.
- **Decision.** Documented as an operator note with the measured figures and the exact statements; no `cafi-server` command. The statement would duplicate the index definition of migration 00003 (and the parameters of the ParadeDB version in use), which can then drift from the schema; the cause of the gain is not established and the effect on a corpus that keeps growing is not measured, so an automatic rebuild would be a guess.
- **Alternatives rejected.** A command that runs `DROP INDEX` and `CREATE INDEX` (a second copy of the definition, an unmeasured availability window for search); a scheduled rebuild (the same, without an operator deciding when).
### D303. `original_path` on every duplicate cluster row

- **Context.** `DuplicateClusterRow` named the likely original as a blob only (hash, size, type), because a blob has no name. A client that shows a list of clusters wants the original's file name and folder, and had to read the whole cluster (`GET /duplicates/clusters/{id}`: every member and every path) once per visible row to get them; the independent review of the web UI counted that as the one per-row request left in the list.
- **Decision.** `DuplicateClusterRow` (the list, and the clusters of a blob) and `DuplicateCluster` (the detail) carry `original_path`: `{source, folder, filename}` or null (null exactly when `original` is). It is the first live path of the original member that the caller's scope shows, ordered by mtime then id, which is the path the detail lists first for that member (`members[0].paths[0]`; the test checks they are the same). For an exact cluster the member is one path, so it is that path; for a near or visual cluster the member is a blob and the path is chosen among its live paths the scope shows (and, in a list filtered by `source`, in that source). A path outside the scope is never named: the original is already chosen among the visible members, and its path among the visible paths. Additive: no migration.
- **Cost.** One more column group in the list query: the page is cut first (a CTE `LIMIT`/`OFFSET` over the aggregated clusters), and only its rows look up a path (`LEFT JOIN LATERAL ... LIMIT 1` on `file_paths`). Not measured on the large profile: the lookup is per page row, so its cost does not grow with the number of clusters `[INFERENCE: from the query shape]`.
- **Alternatives rejected.** A single `"source:folder/filename"` string (the client would split it again for its two displays); the path of the stored `original_file_path_id` of the build (it may have been deleted, or be outside the caller's scope, and would need the same filtering); filling it only in the list (the detail would then disagree with its own row).

### D304. A provider that dies after the server started is reported, and login does not redirect to it

- **Context.** The server discovers the OIDC provider lazily and keeps the result for good. Before this change, a provider that was up at the first discovery and died later was still reported `ok` by `GET /api/v1/auth/config`, and `GET /auth/login` redirected the browser to its authorization endpoint (a dead address, shown as the browser's own connection error). Only a provider that was down at boot gave `status: unavailable` and `503 auth_unavailable` (`TestTheServerBootsWithTheProviderDown`).
- **Decision.** One probe, `authn.Service.Reachable`: it fetches the discovery document of the issuer (`GET {issuer}/.well-known/openid-configuration`, 3 s timeout, `200` expected) and keeps the answer for 5 s (`ProviderProbeEvery`, the retry delay the discovery already had; the timeout is a design parameter too, neither measured). Callers that arrive while a probe runs wait for its answer. `Status` (so `auth/config`) says `unavailable` when the probe fails, and `StartLogin` returns `ErrProviderUnavailable` before it creates a flow, so `GET /auth/login` answers `503 auth_unavailable` ("the identity provider is unavailable: try again in a moment") with `Retry-After: 5`, no redirect and no flow cookie. The endpoints discovered at boot are kept: when the probe succeeds again, login works with no restart. Live sessions, web tokens and the bearer path are unchanged (they never depended on this probe).
- **What it does not do.** `status` can be up to 5 s behind. A provider that answers its discovery document but fails at the authorization or token endpoint is not detected by the probe. One related case is covered separately: a provider that dies between the redirect and the callback made the token exchange fail with a transport error, which the callback answered as `500 internal`; `Exchange` now reports no answer (and a `5xx`) as `ErrProviderUnavailable`, so the callback answers `503 auth_unavailable` like the other outages. A refusal by the provider (`4xx`: a wrong client, a malformed request) stays an internal error, as a configuration fault. The server does not poll in the background: the probe runs when `auth/config` or `auth/login` is asked, so an idle server makes no request to the provider.
- **Alternatives rejected.** Polling in a goroutine (a request to the provider with nobody waiting, a timer to stop); probing the authorization endpoint (it needs a valid client request and redirects by design); re-running the whole discovery (it replaces the verifiers and the key set for a transient failure); letting the frontend discover it from the browser's failed navigation (the person lands on the browser's error page, away from the app).

### D305. A callback without a flow cookie names the address to sign in from

- **Context.** Cafi's demos were opened at `http://localhost:18082` while their `public_url` (and the redirect URI registered with the provider) is `http://127.0.0.1:18082`. Chromium sent the flow cookie only to `localhost`; the provider sent the browser back to `127.0.0.1`, where the callback saw no cookie and answered `403 login_denied: state does not match this browser`. Reproduced in Chromium against a local server: the callback request carries no `Cookie` header, and the same flow started at `127.0.0.1` completes. Nothing is wrong in SameSite (`Lax`, top-level navigation) nor in the provider; the message did not say what to do.
- **Decision.** `CompleteLogin` tells apart a callback that has a `state` but no flow cookie from one whose cookie differs from the state. The first answers the same `403 login_denied` with a message that names `public_url` and says that a sign-in started on another address cannot finish; the second keeps "state does not match this browser". No new status, code or field, and `/auth/login` is unchanged.
- **Why `/auth/login` does not refuse or redirect a request whose `Host` differs from `public_url`.** Behind a proxy that rewrites `Host` that would refuse or loop every login. A login that cannot finish is told at its end instead.
- **Test.** `TestSignInStartedOnAnotherAddressSaysSo`: a cookie jar that follows redirects (cookies per host name, as a browser) signs in at the public address, then starts at `localhost` and must get the 403 naming the public URL; it fails without the change ("state does not match this browser").

### D306. The session and flow cookies carry the port of the public URL in their name

- **Context.** A browser keeps cookies per host name and sends them to every port of it. The two demos run at `127.0.0.1:18080` and `127.0.0.1:18082`, both with `cafi_session` and `cafi_flow` at `Path=/`: measured in Chromium, a `cafi_session` set by an instance on `:18090` is sent as is to another listener on `:18091` of the same host. Signing in to one instance replaces the session cookie of the other, and a login started on one then finished on the other (flow cookie replaced) fails with "state does not match this browser".
- **Decision.** `Settings.CookieSuffix` is `_<port>` when `public_url` has an explicit port, else empty; both cookie names end with it (`cafi_session_18082`, `__Host-cafi_flow_8443`). A public URL without a port (the production case, `https://cafi.example.net`) keeps today's names.
- **Cost.** A deployment whose `public_url` has a port is signed out once at the upgrade (the old cookie is no longer read; it expires on its own). Nothing else reads these cookies: the UI never sees them (`HttpOnly`).
- **Alternatives rejected.** A `Domain` attribute (it widens the scope, and `__Host-` forbids it). A per-instance random name (every restart would sign everyone out). Documenting "one instance per host" (the demos are exactly two).
- **Test.** `TestTwoInstancesOnOneHostKeepTheirOwnCookies` puts the cookies of two instances in one cookie jar, as the browser does, and checks that each reads its own; it fails without the suffix (A reads `session-of-b`).

