# Download relay: attached clients, exact originals

The server stores no originals. A download is a relay from the client that holds the
file, behind one Go interface, `internal/download.Service`; the HTTP route and the
authorization that builds its `Target` belong to the API layer.

```go
type Target struct { SourceID int; Path string; Blake3 string; Size int64 }
type Service interface {
    Available(context.Context, Target) (bool, error)
    Open(context.Context, Target) (io.ReadSeekCloser, error)
}
```

`Open` returns a private, verified snapshot (size and BLAKE3 equal the indexed ones);
`Close` deletes it. Errors: `ErrOffline` (no client attached for that source),
`ErrChanged` (the file is gone, moved, replaced or no longer matches), `ErrBusy`
(per-client slots or disk budget), `ErrTimeout`, `ErrRefused` (the holder's opt-out or
limit). The relay never retries with another path or another source, whatever
holds the same digest.

## The client

```
cafi-client daemon [--schedule 03:00|6h] [--run-now] [--max-downloads 2] [--max-download-size N]
                   [--max-pulls 2] [--max-blob-size N] [--parallelism 4]
```

- Attaches (`Indexer.Attach`) with the capability `download` and the codes of all
  configured sources; `--max-downloads 0` never attaches. Sources added later are
  picked up at the next reconnection.
- `--presence` (with `--max-downloads 0`) attaches only to be seen: the handshake announces
  the capability `presence` alone, with no pull slot and no size limit, and the attachment
  carries heartbeats and nothing else. The client has no pull server on it at all: a request
  for a file, from a wrong server, is answered with a refusal and no file is looked at. With
  downloads enabled the ordinary attachment is its own proof of presence and the flag changes
  nothing; without the flag and with `--max-downloads 0` nothing attaches, as before.
- Heartbeats both ways every 30 s; a silent peer is dropped after 90 s. Reconnects with
  exponential backoff (1 s to 5 min) and jitter. A client replaced by another one for the
  same source waits the maximum before trying again.
- With `--schedule` it also rescans (same behaviour as `scan --schedule`), and the scans
  serve content pulls as usual. Downloads and pulls are separate channels with separate
  limits.
- Reads each file relative to the pinned source root without following links, and streams
  the descriptor it stat'ed. Errors to the server carry no local path.

## The server

`IndexerServer.Relay` accepts `Attach` streams; nothing else (processors, content
indexation) needs to be enabled. A newer attachment of a source replaces the older.

A **presence** attachment is accepted strictly: capability `presence` alone, no pull slot, no
size limit, at least one source of the handshake allowed by the token (otherwise
`InvalidArgument` or `PermissionDenied`); anything but heartbeats from the client ends it. The
relay counts it per source id and never feeds `Available` or `Open` with it: it neither replaces
nor is replaced by a client serving downloads, several presences of one source add up, and the
count goes down when the stream ends, goes silent (90 s) or is lost. `Relay.Online(sourceID)`
(also through `Local`, which asks its fallback and looks nothing up) is what
`GET /api/v1/sources` reports as `online`.

### Chunked transfer (clients announcing `chunked-transfer`)

The file is verified group by group (1 MiB by default) against the BLAKE3 the index holds,
and streamed as the groups arrive: the first bytes reach the browser before the file has been
transferred, and no byte is sent that was not verified. See spec 05 §10 and decisions D253-D259.

What an operator needs to know:

| | |
|---|---|
| **Disk** | A download holds a window of `CAFI_TRANSFER_WINDOW` x `CAFI_TRANSFER_GROUP` bytes (8 MiB) in a private, unlinked file of `CAFI_STAGING_DIR`, counted in `CAFI_STAGING_MAX_BYTES`, never in `/tmp` and never proportional to the file. A multi-GB file downloads under a quota of a few groups. `CAFI_DOWNLOAD_RESERVE` (128 MiB, at most a quarter of the quota) is kept free of pulls, so extraction cannot starve a download. A full quota answers `429 download_busy`. |
| **Memory** | A window of groups per download and per pull in flight; the BLAKE3 tree of a file is 64 bytes per group (64 KiB for a GB), kept in a 64 MiB cache on the client and on the server for local sources. |
| **First byte** | After the holder has read the file once to build its tree (disk speed of the machine holding the file; it reports progress, the server waits while it does) and one group has arrived. A second request for the same file (a Range request, a resume) reuses the tree. |
| **Resumable** | A **download**: yes, by the browser (`Range`, `If-Range`; the response has an `ETag`): the new request fetches only what it reads. A **pull** (indexation): the verified groups of an interrupted transfer are kept for `CAFI_TRANSFER_RESUME_TTL` (30 min; at most 64 transfers; evicted first when room is needed) and the next session asks for the missing groups only. A server restart or crash forgets them (the staging directory is emptied at start). |
| **Retries** | A corrupt or stalled group is asked for again alone, 4 attempts with a backoff; a holder that keeps sending bytes that do not belong to the file is a changed file (`original_changed`). A transfer with no activity for 60 s (`[pull] stall_timeout` for pulls) is given up (`download_timeout`). |
| **Changed source** | A file modified, replaced or deleted at its holder, before or during the transfer, stops it: `409 original_changed` before the first byte, a connection cut short of the announced length after it. Bytes of two versions are never sent. |
| **Rights** | Resolved as before for the exact file; rechecked when the transfer is open, before the first group is released and every 30 s while it streams. |
| **Local sources** | A source the server reads from its own disk is served the same way (opened without following links, size and BLAKE3 required to match the index, each group verified), with the same Range answers. |
| **Limits** | 30 downloads a minute per user (Range requests count); the holder serves `--max-downloads` at once and refuses files over `--max-download-size`. The 4 GiB cap of earlier releases does not apply. |

### Older clients

A client that does not announce `chunked-transfer` is served as before, by **store and forward**:
bytes land in a file unlinked at creation (`CAFI_DOWNLOAD_DIR`, default the system temporary
directory), are verified as a whole, and only then reach the caller (no resume, the first byte
arrives after the whole transfer; `CAFI_DOWNLOAD_MAX_BYTES` bounds what these hold, a transfer
may stall 60 s and last an hour). Cancelling the caller's context sends `CancelPull` and frees
the slot. Upgrade the clients to leave this path unused.

Without a usable staging directory (content indexation off and no writable `CAFI_STAGING_DIR`)
every client uses the older path and local sources are not served.

## Tests

`internal/download/relay_test.go` (protocol: changed, short, long, gapped and lying
streams, cancellation, stall, limits, replacement, silence), `presence_test.go` (presence:
online but never available or openable, strict handshake, granted sources only, heartbeats
only, no eviction either way, counting, silence, `Local`), `internal/httpapi/sources_online_test.go`
(`GET /sources` `online` follows live attachments by source, separate from file availability),
`cmd/cafi-client/presence_acceptance_test.go` (a real client in presence mode: capability
alone, heartbeats only, refuses any request for a file, reconnects; the ordinary attachment
unchanged), and
`cmd/cafi-client/download_acceptance_test.go` (a real client against the relay and the real
server: exact files, same-size replacements, links, traversal, other sources, reconnection).
`internal/transfer` (the Bao slices against the reference extractor, refusal of any slice that is not the file's, resume, window,
read-ahead), `internal/staging/partial_test.go` (parked partials, TTL, quota shared with the download reserve, crash recovery),
`internal/download/chunked_test.go` and `local_test.go` (the relay and the local service against a scripted holder: window under
a tiny quota, first bytes before the end, corrupt group, stall, silent holder, session end, cancellation, older client),
`cmd/cafi-client/chunked_acceptance_test.go` (real client and relay behind a proxy that counts and cuts: drop and resume with
byte counts, a corrupted group, a lost answer on a slow link, a source modified mid-transfer, cancellation, a file far over the
quota), `chunked_pull_test.go` (the same faults for pulls into staging with the real server and database: groups kept and only
the missing ones asked for again), and `range_acceptance_test.go` (Range over the HTTP route for remote and local sources).
`cmd/cafi-client/space_download_acceptance_test.go` runs the whole path: the real client (scan, then daemon), the real gRPC
server, the HTTP API with the same relay (`cafi-server` gives `httpapi.Config.Downloads` the relay the gRPC server attaches
clients to) and a space: a member with content access downloads a fixture file byte for byte, a metadata member gets
`403 content_forbidden`, a file changed since the scan gets `409 original_changed`, a source whose client is gone gets
`503 source_offline` (and `available: false`), a revoked membership reaches nothing (`404`).
