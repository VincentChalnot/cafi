# Phases 4 & 6 — Derived Artifacts and Live Download

Two features that both concern serving bytes to the browser, from opposite ends
of the persistence spectrum: thumbnails and previews are small, derived, and
stored forever; originals are large, never stored, and streamed live from
whichever client holds them.

---

# Phase 4 — Derived artifacts

## 1. Model

An artifact is a small file derived from a blob by a processor with
`output = "artifacts"` (`04-content-indexation.md` §5.2). It is content-derived,
so it is keyed by `(blake3, artifact_code)` and is immutable for the lifetime of
that pair — which makes cache headers trivial and correct.

Initial artifact codes:

| Code | Applies to | Produced by | Typical size |
|---|---|---|---|
| `thumbnail` | images, video, PDF first page | ImageMagick / ffmpeg / pdftoppm | 10–60 KB WebP |
| `preview` | PDF, office documents | LibreOffice → PDF → raster, or pdftoppm | 100–400 KB |

"Quick preview for other document types" is deliberately a *rendered image*, not
an embedded viewer. Rendering server-side means the browser needs no PDF.js, no
office viewer, and no ability to fetch the original — which is exactly right
given originals are not stored.

## 2. Schema

```sql
CREATE TABLE blob_artifacts (
    blob_id     INT  NOT NULL REFERENCES blobs(id) ON DELETE CASCADE,
    code        TEXT NOT NULL,
    mime_type   TEXT NOT NULL,
    size        BIGINT NOT NULL,
    width       INT,
    height      INT,
    page_count  INT,
    storage_key TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (blob_id, code)
);
```

## 3. Storage

Interface over the filesystem now, object storage later:

```go
type ArtifactStore interface {
    Put(ctx, key string, r io.Reader) error
    Open(ctx, key string) (io.ReadSeekCloser, error)
    Delete(ctx, key string) error
    Stat(ctx, key string) (Info, error)
}
```

Filesystem layout, fanned out so no directory holds a million entries:

```
<artifact_root>/<b3[0:2]>/<b3[2:4]>/<blake3>/<code>.<ext>
```

`CAFI_ARTIFACT_DIR`, default `/var/lib/cafi/artifacts`. Needs a persistent
volume.

Capacity: 700k blobs, assume 60% are previewable, ~40 KB average →
roughly 17 GB. Add previews at ~250 KB for the document subset and it can reach
50–80 GB. Worth a `--max-artifact-bytes` budget and a `cafi-server gc artifacts`
path that drops artifacts for cold blobs, since they are always regenerable
(given the original can be re-acquired — which loops back to
`04-content-indexation.md` §7).

## 4. Serving

```
GET /api/v1/blobs/{blake3}/artifacts/{code}
```

- 200 with the artifact bytes, correct `Content-Type` and `Content-Length`.
- `ETag: "<blake3>-<code>"`, `Cache-Control: public, max-age=31536000, immutable`.
  Content-addressed data is the ideal case for aggressive caching — the bytes
  for a given key can never change.
- 404 if the blob is unknown or the artifact was never generated. The blob detail
  response lists which artifacts exist, so the UI should not be guessing.
- Supports `Range` (trivially, via `http.ServeContent` on the opened file).

**Authentication caveat.** Browsers do not send `Authorization` headers on
`<img src>`. Three options:

1. Fetch the artifact with `fetch()` + the header, convert to a blob URL. Correct
   and simple, but defeats HTTP caching and holds images in memory.
2. Short-lived signed URLs: the blob detail response includes
   `?sig=<hmac>&exp=<ts>` on artifact URLs, verified without the JWT. Keeps
   normal caching and `<img>` semantics.
3. Serve artifacts unauthenticated, relying on the blake3 being unguessable.
   Effectively capability-based; acceptable for a single-user deployment but
   worth stating rather than stumbling into.

Recommendation: option 2. It preserves browser caching, which matters when a
result grid shows 50 thumbnails, and it keeps the guarantee that access requires
a valid token at some point. The signing key is `CAFI_JWT_SECRET`; expiry
matched to the session (e.g. 1 h) with the UI refetching detail on expiry.

## 5. API additions

`blobs` in search results and detail gain:

```json
"artifacts": [
  {
    "code": "thumbnail",
    "mime_type": "image/webp",
    "size": 38210,
    "width": 512,
    "height": 384,
    "url": "/api/v1/blobs/af09.../artifacts/thumbnail?exp=...&sig=..."
  }
]
```

Server capability: `artifacts.thumbnail`, `artifacts.preview`.

---

# Phase 6 — Live original download

## 1. Principle

The server never stores originals, so a download is a relay: the browser asks
the server, the server asks a client that is online and holds the blob, and the
bytes flow through in one pass. If no holder is connected, the download is
unavailable — that is a property of the design, not a failure, and the UI must
say so clearly.

```
browser ──HTTP GET──► cafi-server ──PullRequest──► cafi-client (daemon)
        ◄──chunks────             ◄──BlobChunk────
```

## 2. Prerequisite: client daemon mode

One-shot `cafi-client scan` (Phase 3) can only serve pulls during the window
between `EndOfQueue` and `Stop`. Live download needs a client that is connected
whenever the machine is up.

```
cafi-client daemon [--scan-interval 1h]
```

- Opens the sync stream, handshakes with `capabilities: ["content-pull",
  "keep-alive"]` and the full `source_codes` list.
- Optionally rescans on an interval, pushing events on the same stream.
- Otherwise idles, serving `PullRequest`s.
- `KeepAlive` in both directions every 30 s; the server drops a session with no
  traffic for 90 s. gRPC keepalives handle the transport, but an application
  ping is what proves the *client loop* is alive, not just its TCP connection.
- Reconnects with exponential backoff and jitter (1 s → 5 min).
- Should ship with a systemd unit and a launchd plist; a daemon nobody installs
  correctly serves no downloads.

## 3. Session registry

In-process, in the server:

```go
type SessionRegistry interface {
    Register(sourceIDs []int, s *Session)
    Unregister(s *Session)
    FindHolder(blobID int) (*Session, int, bool)  // session, sourceID, ok
    Online(sourceID int) bool
}
```

`FindHolder` joins `file_paths` for the blob against currently-registered
sources, preferring one whose `deleted_at IS NULL` and whose `mtime`/`size`
still match the blob. Ties broken by most recently active.

Duplicate connections for the same source: last writer wins, previous session
gets `Stop`. Two daemons for one source code is a misconfiguration, and silently
allowing both makes pull routing nondeterministic.

The registry is memory-local, so this design assumes a single server instance.
Documented in `architecture.md` §5.

## 4. Endpoint

```
GET /api/v1/blobs/{blake3}/content[?source=<code>]
```

Flow:

1. Resolve the blob; 404 if unknown.
2. If a `local` source holds it, serve from disk with `http.ServeContent` —
   full `Range` support, no client involved.
3. Otherwise find an online holder. If none, **409** with:
   ```json
   { "error": { "code": "source_offline",
                "message": "No online client currently holds this blob.",
                "details": { "holding_sources": ["laptop"],
                             "last_seen": { "laptop": "2026-07-28T19:02:00Z" } } } }
   ```
4. Set `Content-Length` from `blobs.size`, `Content-Type` from `blobs.mime_type`,
   `Content-Disposition: attachment; filename="..."` using the requested path's
   filename.
5. Issue a `PullRequest` with a sink wired to the `ResponseWriter`; flush each
   chunk. Verify BLAKE3 incrementally.
6. On completion with a matching hash, the response ends normally.

## 5. Failure semantics

The hard part. Once `Content-Length` is sent and the first byte written, HTTP
offers no way to signal failure — there are no trailers on HTTP/1.1 responses in
practice, and the client has already seen a 200.

- **Failure before the first byte** → clean 409 or 502 with a JSON error.
- **Failure after streaming starts** → abort the connection without writing the
  promised `Content-Length`. Browsers surface this as a failed/incomplete
  download, which is the correct outcome: a truncated file must never look
  complete. Log it server-side with the request id.
- **Hash mismatch detected mid-stream** → same abort. Do not finish the response.
- **Browser disconnects** → server sends `CancelPull`; the client stops reading.
  Detected via the request context.

Trailing hash validation via `Trailer: X-Cafi-Blake3` is worth adding for
non-browser clients (`curl --raw`, scripts) that can check it, but browsers will
ignore it, so it cannot be the primary mechanism.

## 6. Range requests

Not supported on the relay path in the first cut. The pull protocol streams from
offset 0, so satisfying `Range: bytes=500000-` would mean transferring and
discarding the prefix.

If it becomes necessary — video scrubbing being the obvious case — add
`start_offset` and `length` to `PullRequest` and have the client `Seek` before
reading. This is a small protocol change and should be anticipated in the field
numbering now, even if unimplemented. Until then, respond
`Accept-Ranges: none`.

## 7. Concurrency and abuse

A download occupies a pull slot on the client session, competing with
indexation. Reserve capacity so a large download does not stall the index queue
indefinitely: separate slot budgets for interactive (download) and background
(indexation) pulls, with interactive prioritised — a human is waiting.

Cap concurrent downloads per session (default 2) and return 429 beyond that.

## 8. API additions

Server capability: `download.live`.

Blob detail `availability` becomes meaningful:

```json
"availability": {
  "holding_sources": ["laptop", "nas"],
  "online_sources": ["nas"],
  "local_sources": [],
  "downloadable": true
}
```

## 9. Acceptance criteria

- A 2 GB file downloads through the relay with constant server memory usage —
  no buffering of the whole blob.
- Killing the client mid-download results in a failed, incomplete browser
  download, never a truncated file that appears complete.
- Closing the browser tab mid-download stops the client reading within seconds.
- A download and a background indexation pull run concurrently on one session
  without either stalling.
- Requesting an offline blob returns 409 with the holding sources named, and the
  UI can tell the user which machine to turn on.
