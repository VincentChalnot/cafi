# Cafi — Target Architecture

Status: design document. Nothing in this file is implemented yet unless the
"Current state" section says so. The state of the project and what comes next:
[§7 Roadmap after v1](#7-roadmap-after-v1).

## 1. Current state (as of commit `1680bc7`)

### Implemented and working

- **Client scan loop** — recursive walk, `.gitignore`-style filtering, BLAKE3
  hashing, MIME sniffing from magic bytes, local SQLite state so re-scans only
  transmit deltas.
- **Sync protocol** — bidirectional gRPC stream. Client sends `Handshake`, then
  `FileEvent`s (upsert/delete), then `EndOfQueue`; server ACKs each event and
  replies `Stop`.
- **Server ingestion** — `blobs` and `file_paths` rows written from file events.
- **Auth** — bearer tokens, bcrypt-hashed, scoped to a set of sources via
  `token_sources`.
- **Admin CLI** — `cafi-server user|source|token`, `cafi-client connect|source|scan`.
- **HTTP API and folders (milestone C1)** — JWT-authenticated read API (session,
  sources, stats, filename search, blobs) and a `folders` table with recursive
  statistics, derived from the indexed paths (`docs/api.md`).
- **Test infrastructure (milestone C0)** — deterministic fixture generator with
  an oracle manifest (`docs/fixtures.md`), fake OpenAI-compatible server,
  integration tests on an external `DATABASE_URL`, multi-target Docker images
  published to GHCR (`docs/testing.md`, `docs/decisions.md`).

### Schema that exists but has no code behind it

`blob_content`, `blob_metadata`, `index_queue`, `jobs`, and `errors` are created
by the initial migration and **no Go code reads or writes any of them**. There is
no content extraction of any kind, in either direction.

`sources.strategy` (`none`/`local`/`remote`) is written and validated by the CLI
and **never read by the server**. There is no server-side walker for `local`
sources; `sources.path` is stored and forgotten.

### Missing entirely

- **Any read API.** The gRPC service has exactly two methods, `Sync` and `Ping`.
  `cafi-search` was deleted in the v1 rewrite, `cafi-client search` is a stub,
  and `db.QueryFilePaths` is dead code called from nowhere. Nothing can query
  the index today.
- **Any HTTP surface.** The server speaks gRPC only.
- **Content extraction, thumbnails, embeddings, vector search, full-text search.**
  `compose.yaml` runs ParadeDB, but no migration uses `pg_search` or `pgvector`.

## 2. Target architecture

```
                        ┌──────────────────────────┐
   static files ────────│      Web UI (static)     │
   (any host / CDN)     │  SPA, JWT in localStorage│
                        └─────────────┬────────────┘
                                      │ HTTPS + JSON
                                      │ Authorization: Bearer <JWT>
                        ┌─────────────▼────────────┐
                        │      cafi-server         │
                        │                          │
                        │  :8080  HTTP/JSON API    │◄── UI-agnostic read API
                        │  :50051 gRPC Sync        │
                        │                          │
                        │  ┌────────────────────┐  │
                        │  │ index worker pool  │  │
                        │  │  stage → process   │  │
                        │  │  → extract → embed │  │
                        │  └────────────────────┘  │
                        │  ┌────────────────────┐  │
                        │  │ session registry   │  │
                        │  │ source → live conn │  │
                        │  └────────────────────┘  │
                        └──┬───────────────────┬───┘
                           │ SQL               │ gRPC (bidi, client-initiated)
              ┌────────────▼──────────┐   ┌────▼─────────────────┐
              │ ParadeDB (Postgres)   │   │  cafi-client         │
              │  pg_search  (BM25)    │   │  scan + serve pulls  │
              │  pgvector   (HNSW)    │   │  (laptop, NAS, ...)  │
              └───────────────────────┘   └──────────────────────┘
              ┌───────────────────────┐
              │ artifact store (FS)   │  thumbnails, previews
              │ staging dir (FS,tmp)  │  pulled bytes, transient
              └───────────────────────┘
```

### Design invariants

1. **The server is UI-agnostic.** The HTTP API exposes the domain (blobs, paths,
   sources, search) and never a view model. No field exists because a particular
   screen wants it. See `specs/02-web-api.md` §8 for the concrete rules.
2. **Two protocols, two audiences.** gRPC for machine clients (streaming,
   long-lived, mutual sync). HTTP/JSON for the browser. No gRPC-Web, no
   grpc-gateway — the two APIs are shaped differently on purpose because their
   consumers are.
3. **All content extraction happens on the server.** Processors are shell
   commands configured by the administrator; the packages they need live in the
   server container. Clients never extract anything. This is why the server must
   be able to pull file bytes from clients.
4. **Content-addressed dedup is preserved end to end.** Extraction, embeddings,
   thumbnails and previews are keyed by blob, never by path. A file present at
   five paths is processed once.
5. **Bytes on the server are transient by default.** Pulled originals live in a
   size-capped staging area and are deleted after processing. Only *derived*
   artifacts (thumbnails, previews, extracted text) persist.
6. **Original file download is a live relay.** The server never serves an
   original from its own storage; it pulls from a client that is online and
   streams through. If no holder is connected, the download is unavailable.
7. **The client state is portable.** `scan_state` is keyed by source code and
   relative path and holds no machine identity: copied to another machine that
   sees the same files at the same path, it makes the next scan a no-op. A scan
   never reads "cannot see the files" (missing or empty source) as "files
   deleted". Locked by `cmd/cafi-client/migration_test.go`.

8. **Folder statistics are derived data.** `folders` is a pure function of
   `file_paths` and `blobs`, recomputed per source (`db.RebuildFolders`), never
   edited and never updated by the ingestion hot path. They may lag a sync by a
   few seconds; the API says so (`stale`).

9. **The server never writes a user's file and never keeps an original.** Moving or copying a file is done by `cafi-client` for a plan the owner
   approved (spec 09 §8, spec 12): the client that holds the destination writes it, locally; a transfer between two clients passes the server only as a
   bounded, in-memory, transient relay window (like invariant 6's relay), never stored.

## 3. Phase map

Each phase is independently shippable and leaves the system in a working state.

| Phase | Deliverable | Spec | Blocked by |
|---|---|---|---|
| 0 | Foundations: migration tooling, auth fix, schema repairs | `specs/01-foundations.md` | — |
| 1 | HTTP/JSON API + JWT + metadata search (BM25 on filenames) + folder tree (**implemented**, see `api.md`) | `specs/02-web-api.md` | 0 |
| 2 | Static Web UI v1 — search, browse, blob detail | `specs/03-web-ui.md` | 1 |
| 3 | Content pull protocol + staging + processor framework | `specs/04-content-indexation.md` | 0 |
| 4 | Derived artifacts: thumbnails, previews, serving | `specs/05-artifacts-and-streaming.md` | 3 |
| 5 | Embeddings + vector search + hybrid ranking | `specs/06-vector-search.md` | 3 |
| 6 | Client daemon mode + live original download relay | `specs/05-artifacts-and-streaming.md` §4 | 3 |

Phase 1 and 2 deliberately precede content indexation. A searchable index of
~1M filenames with source/MIME/date filters is genuinely useful on its own, and
shipping it first validates the auth model, the API shape and the UI stack
before the expensive machinery lands.

Phases 3, and then 4/5/6 in any order, follow. Phase 3 defines the processor
interface that 4 and 5 both build on.

### Imported data (milestone C3)

`cafi-server import sist2|immich` attaches data other tools produced to blobs
(text, OCR, EXIF, hashes, duplicate groups; CLIP embeddings in their own table).
Provenance-tagged, in `imports` / `imported_*`, never mixed into Cafi's own
extraction tables: `specs/07-importers.md`.

### Duplicates (milestone C5)

Perceptual hashes (`internal/phash`) and duplicate clusters (`internal/duplicates`):
exact (BLAKE3), near (pHash, multi-index hashing), visual (imported Immich
groups), each with a scored likely original: `specs/08-duplicates.md`.

## 4. Scale targets

Design for these numbers; they drive several decisions below.

| Quantity | Target |
|---|---|
| `file_paths` rows | 1,000,000 |
| distinct `blobs` | ~700,000 (dedup factor ~1.4) |
| sources | < 20 |
| concurrent web users | 1 (admin only) |
| `blob_content` blocks | ~2–3M (documents average several pages) |
| embedding vectors | ~2–3M |

The embedding count is the one that hurts. See `specs/06-vector-search.md` §6
for the capacity analysis — at 768 float32 dimensions this is ~9 GB of raw
vector data before index overhead, which is why half-precision and/or smaller
models are recommended rather than optional.

## 5. Deployment assumptions

- Single server instance. The session registry (which client is online) is
  in-process memory, so a multi-instance deployment would need session affinity
  or a shared registry. Out of scope; documented as a constraint.
- Server runs in a container that also carries the extraction toolchain
  (`poppler-utils`, `exiftool`, `ffmpeg`, ImageMagick, …). The image will be
  substantially larger than the current `debian:bookworm-slim` + static binary.
- TLS is terminated by a reverse proxy in front of both the HTTP and gRPC
  listeners. The server itself speaks plaintext on both. This should be stated
  in the README rather than left implicit — the client currently uses
  `insecure.NewCredentials()` with no way to opt into TLS, which is a Phase 0
  or Phase 1 fix depending on urgency.
- Persistent volumes required: Postgres data, artifact store, staging dir.

## 6. Open questions

These are tracked here rather than in the individual specs because they affect
more than one phase. Each is flagged at its point of use.

1. **Processor configuration location** — mounted config file vs. database table.
   Recommendation: file. See `specs/04-content-indexation.md` §5.1.
2. **Re-pull cost on config change** — if originals are discarded after
   processing, changing a processor's configuration means re-pulling every
   matching blob, which requires the holding clients to be online again.
   A size-capped persistent original cache would avoid this. See
   `specs/04-content-indexation.md` §7.
3. **Embedding backend** — HTTP service (Ollama / TEI / OpenAI-compatible) vs.
   another shell command. Recommendation: HTTP, for batching. See
   `specs/06-vector-search.md` §3.
4. **Web UI repository** — decided separate [VincentChalnot/cafi-webui](https://github.com/VincentChalnot/cafi-webui),
   pinning cafi as submodule. See `specs/03-web-ui.md` §1 and `docs/decisions.md` D275.
5. **Orphan retention** — how long a blob's derived data survives after its last
   path is deleted. See `specs/01-foundations.md` §6.

## 7. Roadmap after v1

Product direction (decisions D134–D146): **users** are a household first (two people), a company later; the
**priority** is *tidying* (triage, deduplication, a proposed tidy plan), then *search* (finding a lost document in the
archives); Cafi **never moves or deletes a file by itself**: it proposes, people validate, and execution is a later,
explicitly approved, separate step run by the client. The specs: `specs/09-tidy-plan.md`, `specs/10-triage-workflows.md`,
`specs/11-identity-and-multi-user.md`, and `specs/12-inbox-filing-and-transfer.md` (a new file on a laptop, a reviewed suggestion of its place on the NAS, and the later opt-in copy between the laptop's and the NAS's clients: the server writes no file and keeps no original).

### P1 — Tidy: plan, triage, previews, identity

| order | milestone | spec | note |
|---|---|---|---|
| 1 | **I1** identity layer: OIDC (Authentik reference), BFF session, validators, fake provider in CI | 11 | unblocks everything that has a second user; web tokens and gRPC machine tokens unchanged |
| 1 | **V1** safe previews route (PDF page, video poster, non-Photos thumbnails, Immich proxy) | 10 §G | independent of the rest; the triage cards need it |
| 1 | **T1** tidy layout + proposer + read-only plan | 09 | pure function of the index and the verdicts; needs no identity |
| 2 | **I2** users, groups, grants, `authz.Scope` in every query | 11 | before a partner gets access |
| 2 | **I3** attribution, conflicts, undo, audit | 11 | prerequisite of triage with two people |
| 2 | **V2** triage queue (impact order, cards, keyboard, bulk on similar siblings) | 10 §A | the main working surface |
| 2 | **T2, T3** conflicts, state machine, staleness | 09 | |
| 3 | **V3, V4, T4** dedup decisions, project catalogue, approval + revision + dry-run rendering | 10 §B–C, 09 | v1 ends here: *everything proposed and approved, nothing executed* |
| 3 | **V6** plan review UI | 10 §E | |
| 4 (v2) | **T5** executor in the client (dry-run, journal, undo, quarantine, signed revisions), **T6** carry-over/files/cross-source | 09 §8 | a separate module with its own approval; only after the review has been used on real plans |
| 3 (v1) | **F1–F2** inbox discovery, `transfer_file` proposals and their review (read-only) | 12 | uses the scan, the pull, the classification and the triage surface that exist |
| 4 (v2) | **F3–F4** executors for transfers: the NAS client's local allowlist and verified write with a signed receipt, the laptop client's optional quarantine, a bounded relay, differential transfer | 12 | opt-in, after T5; no mount anywhere; the server keeps no byte |
| 4 (v2) | **I4–I5** CLI device grant, bearer validation, MCP resource server; **I6** multi-org | 11 | I4/I5 are v1 deliverables of the identity track but land after the UI needs |

Measured by decisions/minute and volume freed (spec 10 §F), not by features shipped.

### P2 — Search: find a lost document in the archives

1. **Unified search UI**: one box, filename / path / content / semantic modes and their hybrid (C6), facets (type, source, theme,
   year, project), results grouped by blob with the paths, previews (V1), ACL-filtered.
2. **MCP, read-only** (spec 11 §8): `search`, `get_folder`, `find_duplicates`… with scopes `metadata`/`paths`/`content`,
   subtree allow-lists and audit.
3. **KRunner runner** (Linux desktop): a D-Bus runner querying the API (device-flow login) and opening the file through a
   **path mapping** (`home:/Documents/x.pdf` → `/mnt/media/homes/vincent/Documents/x.pdf`, configured per source and machine;
   a result with no local mapping opens the Cafi page instead).

**No external search engine.** Typesense, Meilisearch and Elasticsearch are **out**: search stays in ParadeDB —
`pg_search` BM25 for file names, paths and content chunks, `pgvector` for embeddings, one SQL statement for the hybrid
fusion — **in the same transaction as the index**, with the ACL filters (spec 11's `authz.Scope`) written in SQL beside the
ranking. That means no sync or reindex pipeline, no second copy of the corpus, no second ACL implementation to keep
correct, and a freshness of "visible when committed". (Operational cost of the alternative: three more moving parts and a
class of bugs — stale or leaking results — that the single-database design cannot have.)

It is **revisited only if a measured criterion fails**, which makes the benchmark part of P2, not an afterthought:

**P2 acceptance: the full-text benchmark (a deliverable with its own report in `docs/`).**

- **Corpus**: ~1.5 M documents / ~5 G characters of extracted text — the size and shape of the Sist2 corpus (restored from the
  dump, or a generator reproducing its length distribution, languages (French and English), mime mix and path depth), loaded the
  way the indexer loads it (`blob_content` blocks), not a synthetic table. Hardware: the homelab target (Ryzen, 32 GB, NVMe),
  ParadeDB with the production settings, 4 concurrent clients, **cold and warm cache** both reported.
- **Queries**: a fixed set of ≥ 300 (kept in the repository): single terms, multi-term AND/OR, phrases, prefixes, accented and
  unaccented French, filename and path queries, typo queries (edit distance 1 and 2 on distinctive terms), each with the
  production **filters** (ACL scope with allow and deny holes, source, mime, date range, theme/kind) and the **facet**
  aggregations the UI shows (mime, source, theme, year).
- **Thresholds (all must hold)**:

| criterion | threshold |
|---|---|
| content query, top 20, with ACL + one filter | **p95 ≤ 300 ms**, p50 ≤ 80 ms (warm); p95 ≤ 1 s (cold) |
| filename/path query | p95 ≤ 100 ms |
| facets (mime, source, theme, year) on a filtered query | p95 ≤ 500 ms; **equal to the exact SQL aggregates** on the same filter |
| hybrid (BM25 + vector, fused) top 20 | p95 ≤ 600 ms |
| typo tolerance (`pg_search` fuzzy matching) | known-item recovered in the top 10 for ≥ 90 % of the edit-distance-1 queries, ≥ 75 % at distance 2 |
| relevance, known-item (query = a distinctive phrase of a known document) | in the top 5 for ≥ 95 % |
| relevance, judged set (≥ 100 queries with graded judgements, built from the fixtures and hand-labelled real data) | nDCG@10 ≥ 0.80, and not below the Postgres `tsvector` + `ts_rank_cd` baseline on any query class |
| ACL correctness | **zero** hidden results over the property test (allow/deny/hole matrices of spec 11) |
| freshness | a document extracted and committed is findable in ≤ 10 s, with no job in between |
| resources | index build for the corpus in ≤ 12 h on the target; steady RAM ≤ 8 GB; on-disk index ≤ 2× the text size |

- **What a failure means**: first *tune* (chunk size, index parameters and tokenizer/analyzer, partitioning by source,
  pre-filtering the ACL, `work_mem`, a materialised facets table); a re-measure is part of the same milestone. Only if a
  threshold still fails after tuning is an external engine evaluated — **behind the same `Search` interface**, with its sync
  pipeline and its ACL filtering designed and tested first, and the decision recorded with both sets of numbers (a new D-entry
  that supersedes D145).

### P3 — A new front end, and mail

- **A standalone front-end repository**: React Aria Components (accessible primitives; the keyboard maps of spec 10 are the point)
  with Tailwind, consuming the OpenAPI document through a generated client (the contract stays `api/openapi.yaml`). It is
  built in CI and **served by the deployment itself** (the Cafi server or the reverse proxy in front of it, same origin as the
  API, because the session is a cookie, spec 11 §3.3). **Not hosted on Cloudflare (Pages/Workers)** or any third-party
  edge: the bundle is the code that handles the user's session and sees the whole archive's metadata, so a supply-chain or
  account compromise there is out of proportion; dependency pinning, lockfile review and a build with no postinstall
  scripts are the front-end's own supply-chain rules. The existing Svelte UI has moved to [VincentChalnot/cafi-webui](https://github.com/VincentChalnot/cafi-webui) (D275) and the redesign will use Svelte 5 for now, with the same OpenAPI contract.
- **Email / mbox processor**: `mbox`, `eml`, Maildir as a source type: messages become blobs (headers + text parts, attachments
  as their own blobs linked to the message), thread grouping, extracted by the same sandboxed processor mechanism as C4;
  addresses are PII, so the processor goes behind a content-policy switch and the audit log counts reads.

### Not planned

- A Nextcloud-like product: file **sharing, synchronisation**, public links, WebDAV, calendars.
- Immich-like **photo features** (albums, faces, maps, sharing): `Photos/` stays Immich's; Cafi indexes, proposes and previews,
  never manages photos.
- Cafi **executing** anything outside the client's approved, journaled tidy module (spec 09 §8): no server-side file writes.
