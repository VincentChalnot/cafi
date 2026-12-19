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

`CAFI_DOWNLOAD_DIR` (default: the system temporary directory) and
`CAFI_DOWNLOAD_MAX_BYTES` (default 4GiB) bound the private files; each client serves at
most two downloads at once, a transfer may stall 60 s and last an hour.

A **presence** attachment is accepted strictly: capability `presence` alone, no pull slot, no
size limit, at least one source of the handshake allowed by the token (otherwise
`InvalidArgument` or `PermissionDenied`); anything but heartbeats from the client ends it. The
relay counts it per source id and never feeds `Available` or `Open` with it: it neither replaces
nor is replaced by a client serving downloads, several presences of one source add up, and the
count goes down when the stream ends, goes silent (90 s) or is lost. `Relay.Online(sourceID)`
is what `GET /api/v1/sources` reports as `online`.

A download is **store and forward**: bytes land in a file unlinked at creation, are verified
as a whole, and only then reach the caller. A file changed after the scan is never exposed
under the indexed identity; the cost is that the first byte arrives after the whole
transfer. Cancelling the caller's context sends `CancelPull` and frees the slot.

## Tests

`internal/download/relay_test.go` (protocol: changed, short, long, gapped and lying
streams, cancellation, stall, limits, replacement, silence), `presence_test.go` (presence:
online but never available or openable, strict handshake, granted sources only, heartbeats
only, no eviction either way, counting, silence), `internal/httpapi/sources_online_test.go`
(`GET /sources` `online` follows live attachments by source, separate from file availability),
`cmd/cafi-client/presence_acceptance_test.go` (a real client in presence mode: capability
alone, heartbeats only, refuses any request for a file, reconnects; the ordinary attachment
unchanged), and
`cmd/cafi-client/download_acceptance_test.go` (a real client against the relay and the real
server: exact files, same-size replacements, links, traversal, other sources, reconnection).
`cmd/cafi-client/space_download_acceptance_test.go` runs the whole path: the real client (scan, then daemon), the real gRPC
server, the HTTP API with the same relay (`cafi-server` gives `httpapi.Config.Downloads` the relay the gRPC server attaches
clients to) and a space: a member with content access downloads a fixture file byte for byte, a metadata member gets
`403 content_forbidden`, a file changed since the scan gets `409 original_changed`, a source whose client is gone gets
`503 source_offline` (and `available: false`), a revoked membership reaches nothing (`404`).
