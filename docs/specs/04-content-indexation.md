# Phase 3 — Content Indexation

> **Implementation status (C4).** Built: §2 (pull protocol, drain-then-Stop, flow
> control, verification), §3 (local acquisition; the server-side scanner is not),
> §4, §5 (TOML processors, builtins, sandbox; `artifacts` output is not),
> §6 (schema in migration 00005; `jobs` dropped, status `staged` added),
> §7 (transient staging behind an interface). See `docs/processors.md` and
> `docs/decisions.md` D34–D45.

The core of the system, and the largest single piece of work. Everything from
here rests on one architectural commitment: **only the server extracts
content.** Processors are shell commands configured by the administrator, so the
tools they need live in the server container and cannot be assumed on clients.
The consequence is that the server must be able to obtain the bytes of any blob
it wants to index — which means pulling them from clients.

## 1. Pipeline

```
  file event                                            ┌─ processor A (text)
      │                                                 ├─ processor B (metadata)
      ▼                                                 └─ processor C (artifacts)
 ┌─────────┐   ┌────────────┐   ┌──────────┐   ┌────────────┐   ┌──────────────┐
 │ blobs   │──►│index_queue │──►│ acquire  │──►│  process   │──►│ persist +    │
 │ upsert  │   │  pending   │   │  bytes   │   │  (sandbox) │   │ discard bytes│
 └─────────┘   └────────────┘   └──────────┘   └────────────┘   └──────────────┘
                                     │
                        ┌────────────┴────────────┐
                        │                         │
                 strategy=local            strategy=remote
                 read from disk            pull over gRPC
                                           (requires online client)
```

Steps:

1. **Enqueue.** On blob upsert, if any configured processor matches the blob's
   MIME type and size, insert into `index_queue` with status `pending`. Blobs
   matching nothing are marked `skipped` immediately so the queue reflects
   reality.
2. **Acquire.** A worker claims a queue row and materialises the bytes into the
   staging directory. Either a direct filesystem read (`local` source) or a
   gRPC pull from an online client (`remote` source). If neither is possible,
   the row goes to `awaiting_source` and is retried later.
3. **Process.** Each matching processor runs as a sandboxed subprocess against
   the staged file.
4. **Persist.** Extracted text into `blob_content`, key/values into
   `blob_metadata`, produced files into the artifact store.
5. **Discard.** The staged original is deleted. Only derived data survives.

## 2. Protocol additions

### 2.1 New messages

```proto
// Server → client: send me the bytes of this blob.
message PullRequest {
  string request_id  = 1;   // correlation id, unique per session
  string blake3      = 2;
  string source_code = 3;   // which of the client's sources holds it
  string path_hint   = 4;   // "folder/filename" the server believes holds it
  uint32 chunk_size  = 5;   // server's preferred chunk size in bytes
}

// Server → client: stop sending, discard this transfer.
message CancelPull {
  string request_id = 1;
}

// Client → server: one chunk of blob data.
message BlobChunk {
  string request_id = 1;
  uint64 offset     = 2;   // byte offset of this chunk within the blob
  bytes  data       = 3;
}

// Client → server: transfer complete.
message BlobEnd {
  string request_id = 1;
  uint64 total_size = 2;
  string blake3     = 3;   // as recomputed by the client while reading
}

// Client → server: transfer failed.
message BlobError {
  string        request_id = 1;
  PullErrorCode code       = 2;
  string        message    = 3;
}

enum PullErrorCode {
  PULL_ERROR_UNSPECIFIED       = 0;
  PULL_ERROR_NOT_FOUND         = 1;  // path no longer exists
  PULL_ERROR_CHANGED           = 2;  // content no longer matches the hash
  PULL_ERROR_PERMISSION_DENIED = 3;
  PULL_ERROR_IO                = 4;
  PULL_ERROR_TOO_LARGE         = 5;  // exceeds the client's own limit
  PULL_ERROR_CANCELLED         = 6;  // acknowledging a CancelPull
  PULL_ERROR_BUSY              = 7;  // too many concurrent transfers
}
```

Envelope changes:

```proto
message ClientMessage {
  oneof message {
    Handshake  handshake    = 1;
    FileEvent  file_event   = 2;
    EndOfQueue end_of_queue = 3;
    BlobChunk  blob_chunk   = 4;   // new
    BlobEnd    blob_end     = 5;   // new
    BlobError  blob_error   = 6;   // new
    KeepAlive  keep_alive   = 7;   // new, Phase 6
  }
}

message ServerMessage {
  oneof message {
    EventAck    event_ack    = 1;
    PullRequest pull_request = 2;   // finally emitted
    SyncError   sync_error   = 3;
    Stop        stop         = 4;
    CancelPull  cancel_pull  = 5;   // new
    KeepAlive   keep_alive   = 6;   // new, Phase 6
  }
}
```

`Handshake` gains capability negotiation so a server can tell an old client from
a new one:

```proto
message Handshake {
  string client_version         = 1;
  string source_code            = 2;
  repeated string source_codes  = 3;  // all sources this session serves
  repeated string capabilities  = 4;  // e.g. "content-pull", "keep-alive"
  uint32 max_concurrent_pulls   = 5;
  uint64 max_blob_size          = 6;  // 0 = unlimited
}
```

`source_codes` fixes a current wart: the client sends `Handshake` with only
`sources[0].Code` but then sends events for every source, relying on the
per-event `source_code`. The server should know the full set up front so it can
register the session as a holder for all of them.

`EventAck` gains `source_code` (foundations §5).

### 2.2 Session lifecycle in Phase 3

The current handler replies `Stop` immediately on `EndOfQueue`
(`internal/server/server.go:79`, where the placeholder comment already
anticipates this). Instead:

1. Client sends `EndOfQueue`.
2. Server queries `index_queue` for rows in `pending`/`awaiting_source` whose
   blobs are held by any source in this session.
3. Server issues up to *N* concurrent `PullRequest`s, replenishing as each
   completes, until the queue is drained or a per-session budget is hit
   (max transfers, max bytes, or max wall-clock — all configurable).
4. Server sends `Stop`.
5. Client closes.

This gives useful content indexation with a cron-driven one-shot client and no
daemon. A long-lived session (Phase 6) uses exactly the same messages, just
without the `EndOfQueue` → drain → `Stop` framing.

**Budget matters.** A first sync of a 1M-file source could enqueue hundreds of
gigabytes of pulls. The default per-session budget should be conservative
(e.g. 2 GB or 30 minutes, whichever first), so indexation converges over many
runs rather than saturating a laptop's uplink on the first one. Priority
ordering in the queue decides what gets pulled first.

### 2.3 Flow control

Everything shares one bidirectional stream, so a large transfer must not starve
event ACKs or other pulls.

- Server issues at most `min(server_max, handshake.max_concurrent_pulls)`
  concurrent pulls per session. Default 2.
- Chunk size default 512 KiB, negotiated down by the client if it prefers.
  Keep below the 4 MiB default gRPC message limit with generous headroom.
- The client interleaves chunks across active transfers rather than draining one
  transfer at a time, so a 4 GB video does not block a 20 KB text file behind it.
- The server cancels a transfer that goes 60 s without a chunk.
- The client refuses a pull it cannot serve with `PULL_ERROR_BUSY` rather than
  queueing unboundedly.

gRPC's own HTTP/2 flow control handles backpressure on the wire; these limits
exist to bound *concurrency and memory*, which it does not.

### 2.4 Verification

The server computes BLAKE3 incrementally while writing to staging and compares
against both the requested hash and the client's reported `BlobEnd.blake3`.

On mismatch: discard the staged file, record an error, and mark the relevant
`file_paths` rows as stale so the next client scan re-hashes them. A mismatch
almost always means the file changed between the scan that produced the event
and the pull — normal, not an error condition to alarm about, but it must not
result in indexing the wrong content against the wrong hash.

Size is checked against `blobs.size` before the first byte is written; a
mismatch aborts immediately.

## 3. Acquisition from local sources

For `sources.strategy = 'local'`, the server reads directly from
`sources.path + '/' + folder + '/' + filename`. No copy into staging is needed —
processors can run against the original path, read-only.

This is the first code anywhere to read `sources.strategy` or `sources.path`.
Guard rails:

- Resolve the final path and verify it is still inside `sources.path` after
  symlink resolution, before opening. A source containing a symlink to `/etc`
  must not let a processor read it.
- Verify the file's BLAKE3 before processing if `mtime`/`size` differ from the
  indexed values; otherwise trust the index.
- `local` sources have no client, so nothing keeps `file_paths` current for them.
  **A server-side scanner is required** — the same walk/hash/detect logic the
  client uses, driven by a `cafi-server scan <source>` command or a periodic
  job. The scanner logic in `internal/scanner` is already independent of the
  client's transport and should be reusable directly; the client's SQLite state
  layer is the only part that needs a server-side equivalent (the server can
  diff against `file_paths` instead).

This is a meaningful chunk of work hiding inside "local sources" and should be
scoped explicitly rather than assumed free.

## 4. Staging store

Transient, size-capped, on local disk.

| Setting | Default | Meaning |
|---|---|---|
| `CAFI_STAGING_DIR` | `/var/lib/cafi/staging` | Where pulled bytes land |
| `CAFI_STAGING_MAX_BYTES` | 10 GiB | Total cap; workers block when reached |
| `CAFI_MAX_BLOB_SIZE` | 2 GiB | Blobs above this are never pulled |

Layout `<staging>/<request_id>` while transferring, renamed to
`<staging>/<blake3>` on successful verification. Anything left over from a
previous run is deleted at startup — a crash mid-transfer must not leak disk.

Files are deleted immediately after all processors finish. See §7 for whether
this is the right default.

## 5. Processors

### 5.1 Configuration location

**Open question, with a recommendation.**

A processor definition is a shell command line. Storing shell commands in a
database table means anyone with write access to that table has remote code
execution on the server, and it makes the server's behaviour depend on mutable
state that is invisible in the deployment. Storing them in a mounted
configuration file makes the extraction toolchain declarative, reviewable,
diffable, and immutable within a container image.

**Recommendation: a mounted TOML file.** The database stores only *results*.
`cafi-server processors list` and `processors test <file>` provide inspection
and a dry-run path.

Trade-off accepted: changing a processor requires editing a file and restarting
(or sending SIGHUP), rather than a CLI command. For an admin-only, containerised
deployment that is the correct direction.

### 5.2 Format

```toml
[[processor]]
code        = "pdftext"
match_mime  = ["application/pdf"]
max_size    = "200MB"
timeout     = "120s"
command     = ["pdftotext", "-layout", "-enc", "UTF-8", "{input}", "-"]
output      = "text"
block_mode  = "formfeed"      # split stdout on \f into one block per page
block_kind  = "page"

[[processor]]
code        = "exif"
match_mime  = ["image/*", "video/*"]
timeout     = "30s"
command     = ["exiftool", "-json", "-n", "-fast", "{input}"]
output      = "json"
metadata_prefix = "exif."

[[processor]]
code        = "thumbnail"
match_mime  = ["image/*"]
timeout     = "60s"
command     = ["convert", "{input}[0]", "-auto-orient",
               "-thumbnail", "512x512>", "{output_dir}/thumb.webp"]
output      = "artifacts"
  [[processor.artifacts]]
  code = "thumbnail"
  file = "thumb.webp"
  mime = "image/webp"

[[processor]]
code        = "plaintext"
match_mime  = ["text/*"]
max_size    = "10MB"
command     = ["cat", "{input}"]
output      = "text"
block_mode  = "whole"
```

Fields:

| Field | Meaning |
|---|---|
| `code` | Stable identifier; becomes `blob_content.processor_code`. Never reused for a different meaning. |
| `match_mime` | Prefix or exact MIME patterns; `image/*` matches by prefix. |
| `match_extension` | Optional fallback when MIME sniffing is unhelpful. |
| `max_size` | Blobs above this are skipped for this processor. |
| `timeout` | Wall-clock limit; the process group is killed on expiry. |
| `command` | argv array. **Never a shell string** — no shell is spawned, so no quoting or injection surface. |
| `output` | `text` (stdout is text), `json` (stdout is a flat or nested JSON object → metadata), `artifacts` (files appear in `{output_dir}`). |
| `block_mode` | For `text`: `whole`, `formfeed`, or `lines:<n>`. Determines how stdout becomes content blocks. |
| `block_kind` | Label stored on each block: `whole`, `page`, `sheet`, `slide`, `segment`. |
| `priority` | Ordering hint within a blob. |
| `enabled` | Defaults true. |

Placeholders: `{input}`, `{output_dir}`, `{mime}`, `{blake3}`, `{size}`.
Substituted into argv elements only — never concatenated into a string.

### 5.3 Sandboxing

Processors run untrusted input through parsers with a long history of
memory-safety bugs. ImageMagick and PDF parsers are the classic examples. The
threat is real even for a personal archive: one malicious file in a downloads
folder becomes code execution.

Minimum:

- No shell. `exec.CommandContext` with an argv array.
- Dedicated empty working directory per run; `{output_dir}` is a fresh temp dir.
- Input opened read-only.
- Run as a non-root uid inside the container.
- `RLIMIT_AS`, `RLIMIT_CPU`, `RLIMIT_FSIZE` set on the child.
- Kill the whole process group on timeout — children of the processor outlive a
  plain `Process.Kill()`.
- Cap `{output_dir}` total size; abort if exceeded.
- Cap stdout capture (e.g. 64 MiB) so a runaway extractor cannot exhaust memory.
- No network. Best achieved with a container-level network namespace; document
  it as a deployment requirement since Go cannot portably drop network access
  for a child.

Stronger isolation (seccomp, a nested container per run, `bwrap`) is worth
considering later but is not required for the first cut. Record the decision.

### 5.4 Configuration change detection

If a processor's definition changes, previously extracted content is stale.

```sql
CREATE TABLE processor_runs (
    blob_id        INT  NOT NULL REFERENCES blobs(id) ON DELETE CASCADE,
    processor_code TEXT NOT NULL,
    config_hash    TEXT NOT NULL,
    status         TEXT NOT NULL,   -- ok | failed | skipped
    ran_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    duration_ms    INT,
    PRIMARY KEY (blob_id, processor_code)
);
```

`config_hash` is a digest of that processor's effective configuration. On
startup the server reports how many blobs have a stale hash. Re-running them is
**never automatic** — for remote sources it means re-pulling every matching
blob, which requires the clients to be online and may be hundreds of gigabytes.
It is an explicit `cafi-server reindex --processor pdftext [--dry-run]`.

## 6. Schema

### 6.1 `blob_content` (redesigned)

The current table is `(blob_id, code, content)` with no primary key, so nothing
prevents duplicates and BM25 has no `key_field`. It also cannot express the
page-level structure that embedding requires.

```sql
DROP TABLE blob_content;

CREATE TABLE blob_content (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    blob_id        INT  NOT NULL REFERENCES blobs(id) ON DELETE CASCADE,
    processor_code TEXT NOT NULL,
    block_index    INT  NOT NULL DEFAULT 0,
    block_kind     TEXT NOT NULL DEFAULT 'whole',
    block_label    TEXT,
    content        TEXT NOT NULL,
    char_count     INT  NOT NULL,
    UNIQUE (blob_id, processor_code, block_index)
);

CREATE INDEX blob_content_blob_idx ON blob_content (blob_id);

CREATE INDEX blob_content_search_idx ON blob_content
USING bm25 (id, content)
WITH (key_field = 'id');
```

Dropping is safe: the table has never held a row.

Block structure is what makes page-level embedding possible without a second
parse, and it lets search results point at "page 7" rather than "somewhere in
this 300-page PDF". It is the reason to get this table right now rather than
after Phase 5.

### 6.2 `blob_metadata` (extended)

```sql
ALTER TABLE blob_metadata ADD COLUMN processor_code TEXT NOT NULL DEFAULT '';
ALTER TABLE blob_metadata ADD COLUMN value_num  DOUBLE PRECISION;
ALTER TABLE blob_metadata ADD COLUMN value_ts   TIMESTAMPTZ;
-- primary key becomes (blob_id, processor_code, code)
```

Typed columns matter: EXIF `DateTimeOriginal`, GPS coordinates, image
dimensions, page counts and durations all want range filtering and sorting. A
text-only table would force casts in every query. The processor declares or the
server infers the type when parsing JSON output; unparseable values fall back
to `value` only.

Index `(code, value_num)` and `(code, value_ts)` for the metadata filters the UI
will inevitably want ("photos taken in 2019", "documents over 50 pages").

### 6.3 `index_queue` (extended)

```sql
ALTER TABLE index_queue ADD COLUMN priority        SMALLINT NOT NULL DEFAULT 100;
ALTER TABLE index_queue ADD COLUMN attempts        SMALLINT NOT NULL DEFAULT 0;
ALTER TABLE index_queue ADD COLUMN available_after TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE index_queue ADD COLUMN locked_by       TEXT;
ALTER TABLE index_queue ADD COLUMN locked_at       TIMESTAMPTZ;
ALTER TABLE index_queue ADD COLUMN last_error      TEXT;

CREATE INDEX index_queue_claim_idx
  ON index_queue (status, priority, available_after);
```

`status` enum: `pending`, `awaiting_source`, `staging`, `processing`, `done`,
`failed`, `skipped`.

Claiming:

```sql
UPDATE index_queue SET status = 'staging', locked_by = $1, locked_at = now()
WHERE blob_id = (
    SELECT blob_id FROM index_queue
    WHERE status = 'pending' AND available_after <= now()
    ORDER BY priority, created_at
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING blob_id;
```

`SKIP LOCKED` gives a correct multi-worker queue without an external broker.

The statement above is the idea; the real claims (`internal/db/index.go`) add the
blob's path, the content policy and the freshness of the folders, and are written so
that the cost of a claim does not grow with the length of the queue (D250, D251):
the row's size is copied into the queue (`index_queue.size`) so the order `priority,
size, created_at` is an index order, `index_queue.route` tells whether a local claim
or a pull is the one that reaches the row, and rows the policy keeps out are skipped
by the sweep instead of being looked at by every claim. `cafi-claimbench`
(`docs/testing.md`) measures it on a synthetic queue the size of a real instance.
Stale locks (`locked_at` older than a timeout) are reclaimed on a sweep, which
also covers server crashes mid-processing.

Retries use exponential backoff via `available_after`, capped at a maximum
attempt count after which the row goes to `failed`. `awaiting_source` rows are
not retried on a timer — they are woken when a client holding the blob connects,
which is much more efficient than polling.

### 6.4 `errors` and `jobs`

`errors` is usable as designed for per-blob processor failures; it needs
`created_at` and an index on `blob_id`. `jobs` is currently a bare
`(id, created_at, finished_at)` with no notion of what the job *is* — either
give it a type, parameters and a status, or drop it and track reindex runs
separately. Recommendation: drop `jobs` in Phase 3 and reintroduce it only when
there is a concrete need, rather than carrying an empty abstraction.

## 7. Should originals be kept?

**Open question, and the most consequential one in this phase.**

The default assumed above is discard-after-processing: pull, extract, delete.
Storage stays proportional to derived data only.

The cost surfaces the first time a processor is added or changed. Adding OCR, or
switching the PDF extractor, means re-pulling every matching blob — which
requires every holding client to come online, and may be hundreds of gigabytes
over domestic uplinks. For a corpus of 1M files this could take weeks of
opportunistic transfer.

The alternative is a **size-capped persistent original cache**: keep pulled
originals under an LRU budget (say 200 GB), so reindexing hits the cache for hot
blobs and only re-pulls the cold tail. It also makes Phase 6 downloads instant
for cached blobs instead of requiring the source to be online.

This interacts with the stated invariant "the server never serves an original
from its own storage" — a cache would make that invariant a policy choice rather
than a structural guarantee, which may or may not be what you want for privacy
reasons.

Recommendation: build the staging layer behind an interface that can be either
transient or LRU-cached, default to transient, and defer the decision until
there is a real reindex to run. The interface boundary is cheap now and
expensive later.

## 8. Capacity notes

- 1M blobs, average extracted text 8 KB → ~8 GB in `blob_content` before TOAST
  compression, comfortably less after. Not a concern.
- BM25 index on that content: roughly comparable in size to the text. Budget
  ~2× the content size for index plus text.
- The queue is the operational bottleneck, not storage. At 2 concurrent pulls
  and a 2 GB per-session budget, a 500 GB remote source takes ~250 sessions to
  fully index. Priority ordering (by MIME type, by recency, by whether a path is
  in a user-flagged folder) is therefore not a nice-to-have — decide the default
  ordering deliberately. Suggested default: smallest first, so the queue drains
  in file count quickly and large media trickle in behind.

## 9. Acceptance criteria

- A blob on a `local` source is extracted end to end with no client involved.
- A blob on a `remote` source is pulled, verified, extracted, and the staged
  original is gone afterwards.
- Killing the server mid-transfer leaves no orphaned staging files and no
  permanently locked queue row.
- A processor that times out, crashes, or writes 10 GB to `{output_dir}` is
  contained, recorded in `errors`, and does not stall the queue.
- A blob whose file changed between scan and pull is detected by hash mismatch
  and does not produce content attributed to the wrong hash.
- Content search returns page-level hits with the correct block index.
