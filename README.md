# Cafi (Content Addressable File Indexer)

Cafi is a fast, content-addressable file indexing system. Clients scan local
directories and stream file metadata to a central server over a bidirectional
gRPC connection. Files are indexed by their BLAKE3 hash, enabling efficient
deduplication tracking across multiple sources (a laptop, a NAS, …).

> **Status.** The sync protocol, the metadata index, the folder tree with its
> statistics, and the read HTTP API (filename search, folders, blobs) are
> working. Content extraction, thumbnails and vector search are designed but not
> yet implemented — see `docs/architecture.md` for the phase map. This README
> documents the **current** CLI surface only.

## Features

- **BLAKE3 content hashing** for deduplication across sources.
- **Bidirectional gRPC streaming** sync with per-event ACKs.
- **Multi-source support** — track files from several machines as independent
  sources.
- **Stateful client** — a local SQLite database tracks what has already been
  sent, so re-scans only transmit deltas.
- **Gitignore-style blocklist** for excluding paths.
- **MIME type detection** from magic bytes.
- **Project detection** from names alone (33 ecosystems, version control, creative
  tools, games, vaults; extensible table), topmost project wins, weak markers
  flagged for review ([docs/projects.md](docs/projects.md)).
- **Embeddings and semantic search**: vectors of the extracted content from an HTTP
  service (TEI, OpenAI-compatible), BM25 + vector + filename retrieval fused in
  one ranking ([docs/semantic-search.md](docs/semantic-search.md)).
- **Classification by an LLM**: every folder is a project, a thematic block or
  mixed, with a theme and reasons; bottom-up, append-only decisions, human
  corrections win, coherence score, theme taxonomy, prompt comparison and an
  evaluation harness ([docs/classification.md](docs/classification.md)).
- **PDF extraction evaluation (I8)**: `cafi-server pdfeval` compares pdftotext,
  pdf2md and Docling on a seeded sample of PDFs by what they change in the
  classifier's decision, and prints aggregates only ([docs/pdf-eval.md](docs/pdf-eval.md)).
- **Incremental rescan**: `cafi-client scan --schedule 03:00` rescans every night;
  the server queues only the folders that changed and their ancestors, never
  overwrites a human decision and flags it when its folder changed a lot
  ([docs/classification.md](docs/classification.md#rescan)).
- **Review UI**: tree coloured by kind and confidence, review lists (unclassified,
  low confidence, score vs model), validate/correct/prioritise, theme taxonomy,
  Markdown export, progress dashboard ([docs/api.md](docs/api.md#classification-review-and-themes-c8)).
- **Duplicates view** (read-only): clusters by kind (exact, near, visual) with filters,
  sorted by recoverable space, and a cluster page with its members side by side, the
  likely original and the score breakdown ([docs/specs/08-duplicates.md](docs/specs/08-duplicates.md)).
- **Dependency directories** (`vendor/`, `node_modules/`…, configurable in the marker table):
  never projects, not indexed, not classified; a folder known only by its `vendor/` is a
  low-confidence candidate flagged for review ([docs/projects.md](docs/projects.md#dependency-directories)).
- **Next** (specifications only, [roadmap](docs/architecture.md#7-roadmap-after-v1)): the tidy plan
  ([09](docs/specs/09-tidy-plan.md)), triage workflows and previews ([10](docs/specs/10-triage-workflows.md)),
  OIDC identity and multi-user ([11](docs/specs/11-identity-and-multi-user.md)), inbox filing and transfer ([12](docs/specs/12-inbox-filing-and-transfer.md)): every source has one owner and a private organization, shared as read-only spaces ([docs/spaces.md](docs/spaces.md)).
- **HTTP API and web UI** — folder tree with statistics, search, project list
  ([docs/api.md](docs/api.md), [`web/`](web/README.md)).
- **Content extraction** on the server with sandboxed, declarative processors
  (PDF text and Markdown, OCR only when there is no text layer, docx, odt, text),
  pulling file contents from remote clients under a per-session budget
  ([docs/processors.md](docs/processors.md)).
- **Goose-managed schema migrations**, runnable in-process or standalone.

## Architecture

```
 cafi-client (scan + sync)  ──gRPC (bidi)──►  cafi-server  ──SQL──►  ParadeDB (Postgres)
                                                 :50051  ▲
 browser / curl / scripts   ──HTTP + JWT───────► :8080 ──┘
```

- `cmd/cafi-server` — gRPC server (ingestion) and HTTP API (read side), database, auth.
- `cmd/cafi-client` — CLI that scans local directories and syncs to the server.
- `cmd/cafi-oidc-fake` — a fake OpenID Connect provider for demos and manual testing of single sign-on
  (Docker target `cafi-oidc-fake`). **Demo and testing only**: it signs in anyone without a password; it
  is not published, not in `compose.yaml`, and refuses to start without an explicit secret, account and redirect.
- `internal/` — database layer, auth, gRPC handlers, scanner, HTTP API
  (`httpapi`), web tokens (`webauth`), folder statistics (`folders`).
- `api/openapi.yaml` — the HTTP API contract; `docs/api.md` — how to use it.
- `proto/` — Protocol Buffer definitions for the gRPC service.

The server speaks plaintext gRPC on `:50051` and plaintext HTTP on `:8080`; TLS
is expected to be terminated by a reverse proxy in front of both (see [TLS](#tls)).

## Prerequisites

- **Go 1.25.7+** (see `go.mod`)
- **ParadeDB** (PostgreSQL with the `pg_search` extension), pinned in `compose.yaml`:
  the filename index uses BM25
- **[mise-en-place](https://mise.jdx.dev/)** (optional, for task management)
- **Docker & Compose** (optional, for running the database and integration tests)
- A C toolchain is required for the client, which links `go-sqlite3` (`CGO_ENABLED=1`).

## Quick start

### 1. Start the database

The provided `compose.yaml` runs ParadeDB (Postgres + `pg_search`), pinned to an
explicit version:

```bash
docker compose up -d
```

The schema needs the `pg_search` extension (BM25 filename search): use ParadeDB, or a
PostgreSQL that has the extension.

### 2. Build

```bash
mise run build
# or manually:
CGO_ENABLED=1 go build -o bin/cafi-client ./cmd/cafi-client/
CGO_ENABLED=0 go build -o bin/cafi-server ./cmd/cafi-server/
```

### 3. Configure the server

The server reads its database URL, ports and signing key from the environment and
runs migrations automatically on startup. The HTTP API refuses to start without
`CAFI_JWT_SECRET`:

```bash
export DATABASE_URL="postgres://cafi:cafi@localhost:5434/cafi"
export CAFI_JWT_SECRET="$(./bin/cafi-server secret generate)"   # keep it: it signs the web tokens
./bin/cafi-server serve
```

Create a user, a source, and a token (in a separate shell):

```bash
./bin/cafi-server user add vincent
./bin/cafi-server source add vincent laptop --strategy=remote
./bin/cafi-server token add vincent laptop-token
# prints: Token: cafi_<id>_<43-char secret>
./bin/cafi-server token add-source vincent laptop-token laptop
```

For the HTTP API, issue a **web token** (a JWT, shown once; a machine token does
not work there) and call it with `curl`:

```bash
TOKEN=$(./bin/cafi-server webtoken create vincent --name browser --ttl 90d)
curl -s -H "Authorization: Bearer $TOKEN" localhost:8080/api/v1/sources
```

See [docs/api.md](docs/api.md) for the endpoints, the folder tree and its
statistics, search, and the backfill of a database populated before folders
existed (`cafi-server folders rebuild`).

### 4. Connect and scan a client

```bash
./bin/cafi-client connect localhost:50051 --token "cafi_..."
./bin/cafi-client source add laptop ~/Pictures
./bin/cafi-client scan
```

`scan` walks every configured source, hashes new/modified files, and streams the
deltas to the server. Re-runs only send what changed.

To scan part of a source (a new directory first, a staged first scan), name it:
`cafi-client scan --source nas --only Documents,Photos/2023`. Only those sub-trees
(relative to the source root) are walked and only deletions inside them are
considered; the state of everything else is untouched and nothing is sent for it.
Don't emulate it with the ignore file: an excluded path is read as removed.
`Ctrl-C` or `SIGTERM` stops a scan cleanly (state saved, exit status 130/143) and the
next one carries on.

## Token format

Machine tokens use a parseable wire format:

```
cafi_<token_id_base36>_<43-char base64url secret>
```

The server looks up the token by its embedded id (one indexed row fetch) and
performs a single bcrypt comparison, rather than iterating over every token.
Issued tokens are cached for 60 s, so a token created while the server is
running authenticates within a minute without a restart.

> **Breaking change (Phase 0).** Tokens issued by earlier versions lack the id
> prefix and cannot be recovered from their bcrypt hashes. Re-issue every token
> with `cafi-server token refresh <user> <name>` (or `token add`).

## Migrations

Schema migrations are managed with [goose](https://github.com/pressly/goose) and
embedded in the binary. They run automatically when the server starts, but can
also be driven explicitly:

```bash
./bin/cafi-server migrate up        # apply all pending
./bin/cafi-server migrate down      # roll back the most recent
./bin/cafi-server migrate status    # show applied/pending
./bin/cafi-server migrate create add_foo   # scaffold a new SQL migration
```

Or via mise: `mise run migrate-up`, `migrate-down`, `migrate-status`,
`migrate-create -- <name>`.

## Docker images

One `Dockerfile`, two targets, published to GHCR for `linux/amd64` when a `v*`
tag is pushed (`.github/workflows/release-images.yml`):

| Image | Target | Notes |
|---|---|---|
| `ghcr.io/vincentchalnot/cafi-server` | `cafi-server` | Pure-Go binary on Debian slim; `serve` by default. A **base image**: deployments extend it (`FROM cafi-server`) with their extraction toolchain. Runs as the numeric user `10001:10001` (no named account; `USER root` to install packages, then back to `10001:10001`); mounted writable directories must belong to that id. Network isolation is the deployment's job ([docs/processors.md](docs/processors.md)). |
| `ghcr.io/vincentchalnot/cafi-client` | `cafi-client` | CGO build (go-sqlite3) on Debian slim. State in the `/var/lib/cafi` volume (`CAFI_DB_URL`), optional blocklist at `CAFI_IGNORE_FILE` (default `/etc/cafi/ignore.txt`). Mount the scanned tree read-only at the path the source was registered with. |

```bash
docker build --target cafi-server -t cafi-server .
docker build --target cafi-client -t cafi-client .   # or: mise run docker-build
```

The client state is portable: copy the volume to another machine that sees the
same files at the same path and the next scan sends nothing; if the path
changes, run `cafi-client source update-path <code> <new path>`
(see [docs/testing.md](docs/testing.md#the-client-migration-lock)).

## Importing what other tools know

`cafi-server import sist2 <index> --user U --source CODE` and
`cafi-server import immich --user U --source CODE` (database URL in
`$IMMICH_DB_DSN`) attach the text, OCR, hashes, EXIF, CLIP embeddings and
duplicate groups of sist2 and Immich to the blobs Cafi indexed, **only** when
the source-relative path, size and mtime are identical: a file that changed since
inherits nothing. Paths are rewritten with `--map-prefix FROM=TO`. Both are
read-only on their origin, the output is aggregate counts (matched / stale /
orphan, per first-level folder). See [docs/specs/07-importers.md](docs/specs/07-importers.md).

## Duplicates

`cafi-server duplicates phash` computes a 64-bit DCT perceptual hash of the
images (from readable files, verified against their BLAKE3, or from Immich
previews), `duplicates build` groups **exact** copies, **near** duplicates (same
picture, other size or encoding; multi-index hashing, 1,000,000 hashes clustered
in about 3 s) and Immich's **visual** groups, and ranks a likely original in each
cluster (resolution, size, EXIF, path age). Read-only API endpoints expose the
clusters. See [docs/specs/08-duplicates.md](docs/specs/08-duplicates.md).

## TLS

The server speaks plaintext; terminate TLS at a reverse proxy. The client opts
into TLS for its own connection to the proxy in either of two ways:

```bash
./bin/cafi-client connect grpcs://cafi.example.com:443 --token "cafi_..."
./bin/cafi-client connect cafi.example.com:443 --tls --token "cafi_..."
```

The choice is persisted in the client config and reused by `scan`. System roots
are used for verification.

## Configuration

### Server

| Variable       | Default | Meaning                                  |
|----------------|---------|------------------------------------------|
| `DATABASE_URL` | —       | PostgreSQL connection string (required). Sessions run with `jit=off` and `plan_cache_mode=force_custom_plan` unless the string sets them (D289). |
| `PORT`         | `50051` | gRPC listen port.                        |
| `HTTP_PORT`    | `8080`  | HTTP API listen port.                    |
| `HTTP_CORS_ORIGINS` | *(empty)* | Comma-separated allowed browser origins. |
| `CAFI_JWT_SECRET` | —    | HMAC key (≥ 32 bytes) signing web tokens; required by `serve` and `webtoken create`. |
| `CAFI_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` (HTTP access log). |
| `CAFI_LOG_SENSITIVE` | *(unset)* | `1`: **dangerous**, also logs the full text of internal errors and panics, which can quote queries, paths, file names and tokens. Off, a 500 is logged with its request ID, route, error types, PostgreSQL SQLSTATE and constraint. Debugging only. |
| `CAFI_AI_FILE` | *(unset: off)* | Model services configuration: embeddings ([docs/semantic-search.md](docs/semantic-search.md)) and the classification LLM ([docs/classification.md](docs/classification.md)); `CAFI_EMBEDDER_URL`, `CAFI_EMBEDDER_API_KEY`, `LLM_BASE_URL` and `LLM_API_KEY` override the endpoints and carry the keys. |
| `CAFI_AUTH_FILE` | *(unset: web tokens only)* | Sign-in with an OIDC identity provider ([docs/identity.md](docs/identity.md), example `config/auth.toml`); `CAFI_SESSION_KEY` (32 random bytes, base64) encrypts the stored refresh tokens and `CAFI_OIDC_CLIENT_SECRET` carries the client secret. |
| `CAFI_PROCESSORS_FILE` | *(unset: off)* | Content processors configuration ([docs/processors.md](docs/processors.md)). |
| `CAFI_STAGING_DIR`, `CAFI_STAGING_MAX_BYTES`, `CAFI_MAX_BLOB_SIZE`, `CAFI_INDEX_WORKERS` | `/var/lib/cafi/staging`, `10GiB`, `2GiB`, `2` | Staging area, its cap, the largest blob pulled, parallel extractions. |
| `CAFI_TRANSFER_GROUP`, `CAFI_TRANSFER_WINDOW`, `CAFI_TRANSFER_RESUME_TTL` | `1MiB`, `8`, `30m` | Chunked transfers (pulls and downloads): the size of the groups every transfer is verified in (a power of two, 2KiB to 2MiB), how many are in flight, and how long the verified groups of an interrupted pull are kept for a resume. See [docs/download-relay.md](docs/download-relay.md). |
| `CAFI_DOWNLOAD_RESERVE` | `128MiB` | Part of the staging quota that extraction never uses, so a download can always get its window (a download holds `CAFI_TRANSFER_WINDOW` x `CAFI_TRANSFER_GROUP`, 8 MiB, whatever the size of the file). |
| `CAFI_DOWNLOAD_DIR`, `CAFI_DOWNLOAD_MAX_BYTES` | system temporary directory, `4GiB` | Only for clients that do not speak chunked transfers (older releases): where their original is verified as a whole (private, unlinked files) and the most all such downloads hold at once. |
| `CAFI_MARKERS_FILE` | *(empty)* | YAML file extending the project marker table ([docs/projects.md](docs/projects.md)). |
| `CAFI_PREVIEWS_DIR`, `CAFI_PREVIEWS_CACHE_SIZE`, `CAFI_PREVIEWS_ARTIFACT_SIZE` | *(unset: off)*, `2GiB`, `5GiB` | Enables previews of files (thumbnails, PDF pages, video posters) and holds their cache and the previews made while remote files are pulled ([docs/previews.md](docs/previews.md)); `CAFI_IMMICH_URL` and `CAFI_IMMICH_API_KEY` add Immich's own thumbnails for the photos it manages. |
| `CAFI_TIDY_FILE` | *(empty)* | YAML file extending the tidy layout, the target tree of tidy plans ([docs/tidy.md](docs/tidy.md), default `config/tidy.yaml`). |

### Client

The client stores its server address, token, and source registry in a local
SQLite database (default `~/.local/share/cafi/cafi.db`). Configure it with
`cafi-client connect`, not environment variables.

| Variable           | Default | Meaning                                                             |
|--------------------|---------|---------------------------------------------------------------------|
| `CAFI_DB_URL`      | *(XDG)* | Override the path to the client's SQLite database.                  |
| `CAFI_SKIP_VERIFY` | `0`     | Set to `1` to skip the connectivity/token check during `connect`.   |
| `CAFI_IGNORE_FILE`  | *(XDG)* | Override the path of the gitignore-style blocklist.                 |

A gitignore-style blocklist at `~/.config/cafi/ignore.txt` (if present, or the
file named by `CAFI_IGNORE_FILE`) is applied to every scan to exclude paths.

## CLI reference

### `cafi-server`

```
serve                              Run the gRPC and HTTP servers
secret  generate                   Print a value for CAFI_JWT_SECRET
webtoken create|list|revoke        Manage web (JWT) tokens for the HTTP API
folders rebuild [--source CODE]    Recompute folder statistics (backfill / force)
user    add|remove|list <username> Manage users
source  add|remove|update|list     Manage sources (--strategy, --path)
token   add|remove|refresh|        Manage tokens and their source links
        add-source|remove-source|
        list
migrate up|down|status|create      Manage database migrations (goose)
duplicates phash|build|report  Perceptual hashes of images, exact / near / visual duplicate clusters
                                   (docs/specs/08-duplicates.md)
import  sist2|immich|report         Import text, OCR, EXIF, CLIP embeddings and duplicate groups
                                   produced by sist2 / Immich onto the indexed files
                                   (docs/specs/07-importers.md)
```

### `cafi-client`

```
connect <server> [--token T] [--tls]   Configure the server connection
source  add|remove|list|               Manage local sources and the stored token
        refresh-token|update-path
scan [--parallelism N] [--dry-run]     Scan all sources and sync to the server
     [--source CODE]                   (one source only)
     [--only PREFIX[,PREFIX...]]       (only these sub-trees of the source, relative to its
                                        root: deletions are considered inside them only;
                                        a path newly ignored inside is still removed;
                                        a prefix that is empty while files are indexed
                                        under it is refused without --allow-empty)
                                       (N concurrent file readers, default 4: raise it on a
                                        network filesystem; progress is logged every 30 s)
     [--allow-empty]                   (a source that is missing, or empty while files are
                                        indexed, is refused so a missing mount is never read
                                        as "everything deleted")
                                       (unreadable sub-directories and files are left
                                        untouched and reported as counts per error code;
                                        -v prints their paths)
search                                 (not yet implemented)
```

Run any command with `--help` for the full flag list.

## Development

Common tasks are defined in `mise.toml`:

| Task                  | Description                                            |
|-----------------------|--------------------------------------------------------|
| `mise run proto`      | Regenerate protobuf code with `buf`.                   |
| `mise run build`      | Build both binaries.                                   |
| `mise run vet`        | `go vet ./...`                                         |
| `mise run lint`       | `golangci-lint run ./...`                              |
| `mise run test`       | Unit tests in short mode (no Docker required).         |
| `mise run test-integration` | All tests, including Docker-backed integration tests. |
| `mise run docker-build` | Build the `cafi-server` and `cafi-client` Docker images. |
| `mise run fixtures -- --out DIR [--profile medium\|large] [--broken]` | Generate the fixture tree and its oracle manifest, optionally a bigger corpus or with damaged files ([docs/fixtures.md](docs/fixtures.md)). |
| `mise run fakellm` | Run the fake OpenAI-compatible LLM server. |
| `mise run verify-client-migration` | Check, with real containers, that the client state can move to another machine. |
| `mise run test-toolchain` | Run the content extraction acceptance tests against the real tools (OCR, poppler…) in a throwaway container ([docs/processors.md](docs/processors.md)). |
| `mise run web-build` | Install, check, test and build the web UI into `web/dist` ([web/README.md](web/README.md)). |
| `mise run smoke-api` | Check the HTTP API with real images and `curl` (web token life cycle and revocation included; `--skip-revocation` saves 65 s). |

`mise run test` skips the integration tests so it stays green on a machine without
Docker. Integration tests use the PostgreSQL named by `DATABASE_URL` when it is
set (no container is started; each test works in its own schema), otherwise a
throwaway container. CI (`.github/workflows/ci.yml`) runs the short-mode suite,
then the full suite against a ParadeDB service (migrations up/down/up included),
and builds both Docker images on every push. See [docs/testing.md](docs/testing.md)
(fixtures, fake LLM server, the client migration contract) and
[docs/decisions.md](docs/decisions.md); agents: [AGENTS.md](AGENTS.md).

## License

See [LICENSE](LICENSE).
