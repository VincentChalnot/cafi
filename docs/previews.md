# Previews

A card of the triage queue needs something to look at. `GET /api/v1/blobs/{blake3}/preview?kind=` serves a
small, safe rendition of a file ([spec 10 §G](specs/10-triage-workflows.md)). It is **not a download route**: no
route returns the original bytes, and what this one returns is always an image of the server's own making.

## What it serves

| kind | for | size | made by |
|---|---|---|---|
| `thumb` | pictures (JPEG, PNG, GIF first frame, WebP, BMP, TIFF) | 256 px | Go decoders |
| `page` | the first page of a PDF | 768 px | `pdftoppm` |
| `poster` | a frame of a video, at a tenth of its duration | 512 px | `ffprobe` and `ffmpeg` |
| `preview` | the larger variant of the three | 1024 px | the same |

The output is a JPEG of at most 1024 px and 512 KB, turned upright, with **no EXIF, GPS, colour profile or
name**: only the pixels are kept. The type is decided from the bytes, not from the name or the claimed type; SVG,
HTML, an encrypted PDF, HEIC (no decoder) and anything off the list are `unsupported`. A decompression bomb (more
than `max_pixels`, 100 MP) or an input over the limit (512 MB, PDFs 200 MB, videos 8 GB) is `413`.

PDF and video tools run in the same sandbox as the content processors (a private directory, rlimits, a
watchdog; **no network isolation of its own**: denied egress is a deployment prerequisite, see
[processors.md](processors.md#sandbox-and-deployment)). They are the ones of the extraction toolchain: a server
without them answers `unsupported` for those kinds. A file of a local source is first copied to a private
snapshot whose BLAKE3 is checked, and that snapshot is the only thing sniffed, decoded and rendered: a file
changed since the scan is `changed`, and replacing or swapping the path afterwards changes nothing
([processing-integrity.md](processing-integrity.md), D203).

## Files of a remote source

The server never mounts a remote source (the NAS): the bytes of its files only reach it through the pulls of
content indexation, into staging, where they are verified, read by the processors and purged. **The previews are made
then.** For every pulled blob of a type previews are made of (pictures, PDFs, videos), the worker makes the two
renditions of its type (`thumb` and `preview`, `page` and `preview`, `poster` and `preview`) before the processors
run, under the same sandbox and limits, and keeps them in the **artifact store**, `CAFI_PREVIEWS_DIR/artifacts`. A
blob that no processor matches is still pulled for its previews (a preview-only queue row: the extraction
processors are not run for it). Nothing is ever served but those renditions: no route returns the bytes, and
staging is empty afterwards.

The artifact store is not the cache: it is **never evicted** (a preview of a file the server cannot read again
cannot be remade), it has its own quota (`CAFI_PREVIEWS_ARTIFACT_SIZE`, default 5 GiB; when it is used up nothing
more is made, and the log says so), and a preview is deleted only with the last live path of its blob (hourly sweep).
Files the server can read itself (local sources) need none: they are made on demand into the evictable cache.

A preview that does not exist yet for a remote file (it was pulled before previews were on, the quota was full, or
the artifact was lost) is **asked for**: the route answers `404 preview_unavailable` with `reason: pending` and
`Retry-After: 300`, and queues the blob as a preview-only row, pulled at the next session of the client that holds the
file. At startup the same is done for every finished remote blob whose previews are missing. Content indexation
must be enabled (`CAFI_PROCESSORS_FILE`) for any of this: it is what pulls the files.

## Who may see one

A preview needs the `content` permission on **at least one live path** of the blob; the answer never says which.
A blob the caller cannot see is `403 preview_forbidden`, exactly like one that does not exist. The check runs on
every request, cached or not. Pictures that Immich manages come from Immich's own thumbnails (the importer
knows the asset) and **nothing is read from the NAS for them**; a file under an Immich subtree that is not
matched is `unsupported`.

## Links for `<img>`

A browser cannot send `Authorization` on an image, so the cards carry **signed links**:
`/api/v1/blobs/{b3}/preview?kind=thumb&u=<user>&exp=<unix>&sig=<hmac>`, an HMAC-SHA-256 over
`blake3|kind|user|exp` with a key derived from `CAFI_JWT_SECRET`, five minutes, bound to the user and the blob. The signature
replaces the bearer token and nothing else: the user is looked up and their rights checked when the link is
used, so disabling a user or removing a grant stops it at once.

## Limits and cache

120 previews a minute per user, a daily budget of cache misses, two generations at a time, one per blob and
kind at once, 20 s of tool time. Results are kept in `CAFI_PREVIEWS_DIR/cache`, keyed by (BLAKE3, kind, generator
version), bounded by `CAFI_PREVIEWS_CACHE_SIZE` (2 GiB, least recently used out); a failure is remembered for an
hour (`preview_failed`, `Retry-After`). Deleting the cache is always safe; deleting the artifacts is not (they are re-asked for, one pull each). The responses are
`Cache-Control: private, max-age=31536000, immutable` with an `ETag`, `X-Content-Type-Options: nosniff`,
`Content-Security-Policy: sandbox; default-src 'none'` and `Content-Disposition: inline`.

Nothing about content, names or paths is logged: a serve is logged by the first 12 characters of the blob's
hash.

## Turning it on

Set `CAFI_PREVIEWS_DIR` (and keep `CAFI_PROCESSORS_FILE` set for remote sources). `CAFI_IMMICH_URL` and `CAFI_IMMICH_API_KEY` (a key that only needs the `asset.view`
permission) add the Immich thumbnails. The capability `previews` is advertised when the directory is set.

## Errors

| status | code | meaning |
|---|---|---|
| 403 | `preview_forbidden` | no `content` on any live path of the blob, or no such blob |
| 404 | `preview_unavailable` | `details.reason`: `pending` (asked for: pulled at the next session of the file's client; `Retry-After`), `not_local` (no path the server reads and previews cannot be asked for), `changed`, `unsupported`, `disabled` |
| 413 | `preview_too_large` | over the input or pixel limits |
| 422 | `preview_failed` | the tool refused or timed out; remembered, `Retry-After` |
