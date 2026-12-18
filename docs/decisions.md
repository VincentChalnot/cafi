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

