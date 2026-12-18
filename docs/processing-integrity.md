# Processing integrity: staging, claims, local snapshots

Decisions D200 to D207 (review of 2026-12-17: P0-01, P1-04, P2-03, P2-04, P2-05, P2-11, deployment safety).
The numbered decisions of the main log stop at D168; this topic file holds the next ones to keep the log free of
merge conflicts, and is folded back into `decisions.md` when the workstreams have landed.

### D200. The staging directory belongs to one server process

- `CAFI_STAGING_DIR` is a dedicated absolute directory, opened without following links, **locked exclusively**
  (a second server on it fails to start) and required to belong to the server user and not be writable by others.
- Startup recovery only touches a private workspace the store itself created (marked); it never deletes whatever
  else happens to be in the configured directory. An administrative open (`OpenAdmin`) takes the lock and recovers nothing.

### D201. Staged bytes are keyed by the transfer, not by the hash

A staged file is named after the **claim of the pull that produced it** (`index_queue.claim_id`, kept by
`MarkStaged` and carried to the processing claim as `Claim.StageID`), never after its BLAKE3. Two leases of the same
blob (a reclaimed worker and its successor) therefore never share, overwrite or discard each other's file, and a
file left by a lost lease is only removed by its own owner or by startup recovery. The hash is still verified before
a transfer is committed.

### D202. Every write of a worker names its claim (P2-03)

- `index_queue.claim_id` and `embed_queue.claim_id` (migration 00068) hold a random key generated at each claim.
  An instance identifier names a process, not an attempt, so it proves nothing about one lease.
- Settlement (`MarkStaged/Done/Skipped/Failed`, `Retry`, `AwaitSource`, `DeferClaim`/`Release`), the lease renewal
  (`Touch`), `RecordError`, `RecordRun` and `StoreClaimResult` are conditional on `(blob_id, claim_id)` and a leased
  status, and return `ErrLostClaim` otherwise. `StoreClaimResult` locks the row and checks ownership **before**
  replacing any derived data, in the same transaction. Same for the embedding queue: `StoreEmbeddings` locks the row,
  verifies the claim, and only then deletes and inserts vectors; `FailEmbed`, `HardFailEmbed` and `ReleaseEmbed`
  require it (`ErrLostEmbedClaim`).
- New text for a blob resets its embedding row to pending **and clears the claim**: the worker that was embedding
  the earlier blocks loses its claim and stores nothing; the blob is embedded again from the richer content.
  Reclaiming a stale lease, the startup reset and a model change clear the claim too.
- `StoreResult` (no claim) remains for results that do not come from a worker lease (client probes).

### D203. Content published from a local file is verified bytes in a private snapshot (P1-04)

The scan fast path (size and second-resolution mtime, shared with the portable client) is an optimisation for
*finding changes*; it never establishes the identity of content that is stored or shared. For a file of a `local`
source the server therefore:

1. opens it **component by component without following links** (a symlink anywhere in the path is refused, the
   same rule inside and outside the source root);
2. copies at most the indexed size into a private, read-only file, hashing as it copies;
3. publishes nothing unless the BLAKE3 equals the blob's: otherwise the file is `changed` and the temporary copy is deleted;
4. makes **every consumer read that snapshot**: processors (path), previews (sniffing, decoding, rendering),
   duplicate perceptual hashes, the PDF evaluation harness.

A replacement with the same length and mtime is thus caught by the hash, and a swap of the path after the
check cannot change what is rendered. Snapshots for content processing live in the staging store and count
against its quota (`Transient.Local`, never waiting, so workers cannot deadlock the pulls that free space; a full
store defers the claim); previews use a snapshot in the temporary directory bounded by their input limits, the duplicates provider a bounded in-memory copy (`phash.MaxBytes`).
The price is one extra sequential read of the file per processing, accepted over the shortcut. The preview cache
version moved to `g2` so artifacts made before this rule are regenerated rather than trusted.

### D204. A local copy has priority only when it can be indexed (P2-04)

`ClaimPull` leaves a blob alone only if a local path **that satisfies the content policy** exists, the same predicate
`ClaimLocal` uses. A blob whose only local copy is in a skipped project is pulled from its remote copy; when the
local copy becomes eligible it regains priority and is read from disk without being pulled again.

### D205. A preview request never rewrites the extraction outcome (P2-05)

`EnqueuePreview` on a **failed** row borrows it: the extraction's attempts and error are kept in
`extraction_attempts` / `extraction_error` (migration 00069) while the row is pending as preview-only. Whatever ends
the preview job (success, a logged preview failure, exhausted retries, a skip), a trigger puts the row back to
`failed` with the original attempts and diagnosis, so ordinary failed-job retries still find it. Finished and skipped rows
behave as before.

### D206. Embedding backfill: one candidate set, no side effect on `--dry-run` (P2-11)

The candidates of `embed` (and of its `--dry-run`) are one query: blobs with content that are not queued, or are
queued for another model, ordered and **bounded once** by `--limit`. `embed --dry-run` looks the configured model
up (`FindModel`) without creating or activating it; it fails on a dimension mismatch like the real run and
reports exactly what the real run would queue. Only a real run activates its model.

### D207. The sandbox is not an isolation boundary; deployment prerequisites are explicit

- The sandbox (`docs/processors.md`) limits resources and gives a private directory. Network denial, filesystem
  namespaces and the user are **deployment prerequisites**, documented as such in `processors.md` and
  `previews.md`, which no longer claim a "no network" sandbox.
- The `cafi-server` image runs as the numeric user `10001:10001` (`HOME=/home/cafi`, `/var/lib/cafi` owned by it) and
  creates no named account; derived images (`images/toolchain`) go back to the numeric id after `apt`.
- The development database published by `compose.yaml` listens on `127.0.0.1` only.
