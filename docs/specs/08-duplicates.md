# Duplicates — pHash, clusters, likely original

Find the files that are the same thing, in three senses, and say which of them
is probably the one to keep. Nothing here moves or deletes a file: the output
is information (clusters, a score, bytes that could be freed) that a later
milestone turns into proposals.

| kind | meaning | members | built from |
|---|---|---|---|
| `exact` | the same bytes at several paths | the **file paths** of one blob (same BLAKE3) | `file_paths` |
| `near` | the same picture, another encoding (resized, recompressed, converted, stripped of EXIF) | **blobs** with close pHashes | `blob_phash` |
| `visual` | what Immich considers duplicates | **blobs** of a duplicate group of Immich | the Immich import (spec 07) |

The three are computed independently and can overlap: a picture can be in an
exact cluster (copies of the same file) and a near cluster (its resized
versions). Empty files are never an exact cluster (every empty file is "the
same"). Blobs without a live path are left out.

## 1. Where the pixels come from

The hash is a property of the pixels of one image, so it needs an image. Where
the bytes are read is behind one interface (`duplicates.Provider`), never in
the hashing code:

| provider | origin recorded | status |
|---|---|---|
| `LocalFiles`: files the server can read (sources of strategy `local`, or `--root CODE=DIR`), **verified against the BLAKE3 of the blob**, except under `--skip-local-prefix SOURCE:PREFIX` (below) | `server` | implemented; also the fixture implementation of the tests |
| `ImmichPreviews`: Immich's **preview** of the matched asset, `GET /api/assets/{id}/thumbnail?size=preview` with an API key that only needs `asset.view` | `immich-preview` | implemented |
| content pulled from a client into the staging area (phase 3, remote pull) | `server` | **to plug in**: implement `Provider` over the staging store; nothing else changes |
| a probe run by the client next to the file (plan §4: "pHash of images outside Photos/") | `client` | **later**: the column accepts the origin; needs a protocol field |

`Chain` tries providers in order. Photos are hashed on the Immich **preview**,
never on the original (plan §4): a 12 MP original over the network is what the
preview exists to avoid, and the 1440 px preview hashes the same as the
original (the hash reduces to 32×32).

**Subtrees never read locally** (D270). `--skip-local-prefix SOURCE:PREFIX`
(repeatable, whole path elements: `home:Photos` is `Photos` and what is below it,
not `Photos2`) takes the paths under PREFIX out of what `LocalFiles` may read,
roots given with `--root` included. This is how an instance keeps `Photos/` on
the Immich preview even when the preview is missing: the blob stays
`unavailable` rather than being hashed from the original. The paths are
removed before the server picks which copies of a blob to try, so a copy outside
the subtree is still used. The owner is the one of `--user` (required with
several owners); SOURCE must be one of that owner's sources, and a malformed or
ambiguous value is refused before any file is read.

Rules for every provider: the bytes are verified (a file changed since the
scan is `changed`, not hashed as the blob it used to be), the HTTP client says
nothing about the asset on failure, **nothing about content, paths or asset ids
is logged**; reports are counts. A blob nobody can serve is `unavailable` and
tried again by the next run; one that cannot be decoded (corrupt, unsupported,
above 150 megapixels) is remembered in `blob_phash_errors` with an error class
and not retried unless `--retry`.

## 2. The hash

`internal/phash`: luma reduced to 32×32 by area averaging, 2-D DCT-II, the 8×8
low-frequency block compared with the median of its 63 AC terms: 64 bits.
It is the algorithm of the hash that the fixture tests already used to check
their oracle, promoted to a package (the test now calls it: one
implementation). JPEG is read through its Y plane, so a large JPEG costs one
decode and a 32×32 reduction.

It is **not** bit-compatible with other libraries (for instance
`goimagehash`, which resizes and transforms at other sizes): the hashes are only
ever compared with each other, never with an external one, so a dependency
would only add a resize step to keep in sync. Formats: JPEG, PNG, GIF (first
frame), WebP.

Properties verified on the fixtures (`internal/fixtures`, `internal/phash`):
variants of one picture (resized 50 %, recompressed q35, brightness +10, PNG
re-encode, 480×360 messaging copy) are at most 2 bits apart; different pictures
at least 20 bits apart (the oracle test requires ≤ 6 and ≥ 14).

- **Threshold.** Default **6 bits** (`--near-threshold`, 1–15): wide margin
  over the 2 bits of variants, far from the 20 of unrelated pictures.
- **Flat images** (luma standard deviation below 3 on the 32×32 reduction:
  blank pages, solid backgrounds) have a hash that is noise: every blank page
  would collide. They are stored with `flat = true` and never grouped.
- EXIF orientation is not applied: a rotated copy is not a near duplicate. (An
  Immich preview is already oriented.)

## 3. Near-duplicate search: multi-index hashing, not a BK-tree

The question is "which hashes are within `t` bits of this one", for all hashes
against all hashes. Two candidates:

- **BK-tree** on the Hamming metric: exact, simple, but a query visits a large
  share of the tree as soon as `t` grows, because Hamming distances between
  random 64-bit hashes concentrate around 32.
- **Multi-index hashing** (pigeonhole on bands): split the hash in four 16-bit
  bands; two hashes within `t` bits differ by at most `⌊t/4⌋` bits in at least
  one band (otherwise they would differ by more than `t` in total). Look the
  query up in four tables (band value → hashes), probing the values within
  `⌊t/4⌋` bits of the query's band (1 value for `t` < 4, 17 for `t` < 8, 137 for
  `t` < 12), then verify the candidates on 64 bits. Exact, with no false
  negative. For `t ≤ 3` this is the "4 × 16-bit bands, equal in one of them"
  scheme; the probing of near values extends it to the useful range.

Benchmark (`go test ./internal/phash -bench Index`, AMD Ryzen 9 5900X, **1,000,000
hashes**, one query, single thread; "clustered" = 50 000 pictures with ~20
variants each, up to 8 bits of noise):

| distribution | t | multi-index | BK-tree | BK-tree nodes visited |
|---|---|---|---|---|
| uniform | 3 | 8 µs | 423 µs | 7,616 |
| uniform | 6 | 19 µs | 5.8 ms | 145,807 |
| uniform | 10 | 76 µs | 20.5 ms | 623,970 |
| clustered | 3 | 3 µs | 678 µs | 7,135 |
| clustered | 6 | 30 µs | 8.4 ms | 135,056 |
| clustered | 10 | 90 µs | 19.4 ms | 577,211 |

At the default threshold the multi-index is ~300× faster, builds in ~15 ms
(four counting sorts), and needs 4 × (1M ids + 64 K offsets) ≈ 17 MB. Clustering
**all 1,000,000 hashes** against each other (single linkage, all CPUs) takes
**2.6 s** (`BenchmarkCluster`: 50,147 clusters). The BK-tree only exists in the
benchmark file, to document the choice.

Single linkage can chain: A~B and B~C without A~C. Each near cluster records
its largest pairwise distance (`max_distance`), the build counts the clusters
above the threshold (`chained_near`), and the API returns it; on the fixtures it
is 0. Splitting such clusters is not done: a chain of cumulative edits of one
picture is still one picture, and no cluster is ever acted on automatically.

The same bands are stored as generated columns of `blob_phash` (indexed) so
that the API can answer "neighbours of this blob" live in SQL, including for
images hashed since the last build.

## 4. Schema (migration `00030`)

- `blob_phash(blob_id, phash, width, height, flat, origin, band0..3)`; the hash
  is stored as the same 64 bits in a signed `bigint`.
- `blob_phash_errors(blob_id, origin, reason)`.
- `duplicate_builds`, `duplicate_clusters`, `duplicate_members`. A build
  is the owner's (`duplicate_builds.owner_id`, D247) and replaces that owner's previous one in a transaction. Exact members are file paths
  (`file_path_id`), the others blobs.

## 5. Likely original

Exact clusters: among the paths, the **oldest mtime**, then the shallowest path,
then the shortest name, then lexicographic order. A copy keeps the content, not
always the mtime; when it does, `photo.jpg` at the top of the photos folder
beats `Copy of photo (2).jpg` in a downloads folder.

Near and visual clusters: a score in [0, 1], components relative to the cluster:

| component | weight | value |
|---|---|---|
| resolution | 0.50 | pixels / the largest in the cluster (original dimensions; the Immich asset's when known, not the preview's) |
| size | 0.20 | bytes / the largest **of the same MIME type** (a PNG re-encode of a JPEG is always bigger: sizes of different formats say nothing) |
| EXIF | 0.20 | fields with a value / the richest in the cluster (Immich EXIF row, or `exif*` metadata) |
| age | 0.10 | 1 for the oldest path, 0 for the newest (1 when all equal) |

The highest score is the likely original; ties go to the older path, the larger
file, then the lower blob id (deterministic). Resolution weighs most because
it cannot be recovered; age least, because copying resets mtimes. The score and
its components are stored per member (`details`) so that the UI can show why.
This is a guess to rank candidates, not a verdict.

`reclaimable_bytes`: exact = `(paths − 1) × size`; near and visual = the sizes of
the members other than the original.

## 6. API (read-only)

All endpoints are scoped to the sources of the authenticated user: a cluster is
visible when one of its blobs has a live path in one of the user's sources, and
only those paths are returned.

| endpoint | content |
|---|---|
| `GET /api/v1/duplicates?source=` | build date, threshold, per kind: clusters, members, reclaimable bytes |
| `GET /api/v1/duplicates/clusters?kind=&source=&order=&state=&limit=&offset=` | clusters (`order` = `reclaimable`, default, or `members`; `state` = `all`, default, `unresolved` or `decided` by the caller's own latest decision); each with its original and its `decision` (null when none; D281) |
| `GET /api/v1/duplicates/clusters/{id}` | members, the likely original first, with score components, dimensions and paths |
| `GET /api/v1/blobs/{blake3}/duplicates?threshold=&limit=` | clusters containing the blob, and its live near neighbours |

Conventions of `docs/api.md`: JSON, `{ "error": { "code", "message" } }`,
unknown query parameters rejected (400), invalid values 422, `limit` ≤ 200.

**Mounting.** The HTTP server (`internal/httpapi`, milestone C1) is not on this
branch's stack. `internal/duplicates/api` therefore does not depend on it:
`Routes()` returns `{pattern, handler(w, r, userID)}`, and `Handler()` wraps them
with a caller-supplied user resolver (used by the tests). After the rebase onto
C1/C2, the integration is: register each route in `Server.routes()` behind
`authenticated`, passing `principal.UserID`; add `"duplicates"` to
`Capabilities`; describe the four endpoints in the OpenAPI document (the
route/OpenAPI test will ask for it).

**UI.** A read-only view in `web/` (C12, D129): summary by kind with reclaimable space;
the cluster list, filtered by kind and source and sorted by recoverable space or by
members; a cluster page with the members side by side, the likely original marked, the
score components, and paths. Nothing in the API is shaped for it beyond what the domain
says. No thumbnails: the API serves no image content (D129).

## 7. CLI

```
cafi-server duplicates phash [--user U] [--root CODE=DIR]... [--skip-local-prefix SOURCE:PREFIX]... [--immich-url URL --api-key-env VAR] [--workers N] [--limit N] [--retry]
cafi-server duplicates build [--near-threshold N]
cafi-server duplicates report --user U --source CODE
```

Outputs are counts only. `phash` is incremental; `build` recomputes everything
from the current index (seconds for a million hashes).

## 8. Not in scope

- Acting on clusters (moving, deleting, proposing): later milestones.
- Perceptual hashing of video and audio.
- Pulling content from clients, and the client probe (see §1).
- An ANN index on the CLIP embeddings of the Immich import (visual similarity
  beyond Immich's own groups).
